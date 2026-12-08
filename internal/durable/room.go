package durable

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/triageagent-dev/alwayson/internal/matrix"
)

// The rooms: one for the team, where reflections and decisions are posted and
// a person can ask for an investigation, and one for each job.
const (
	leaderUser    = "alwayson"
	teamRoom      = "alwayson"
	jobRoomPrefix = "job-"
	SignalMessage = "message"
)

// Message is what a person wrote to a job.
type Message struct {
	From string
	Text string
}

func newMatrix(o Options) (*matrix.Client, error) {
	if o.MatrixURL == "" {
		return nil, nil
	}
	token, err := os.ReadFile(o.MatrixTokenFile)
	if err != nil {
		return nil, fmt.Errorf("--matrix-token-file: %w", err)
	}
	return &matrix.Client{Base: o.MatrixURL, ServerName: o.MatrixServerName, Token: strings.TrimSpace(string(token))}, nil
}

// OpenRoom returns the room with this alias, making it with the operator
// invited. Without a messenger it returns an empty id.
func (a *LeaderActivities) OpenRoom(ctx context.Context, alias, name string) (string, error) {
	if a.matrix == nil {
		return "", nil
	}
	if err := a.matrix.EnsureUser(ctx, leaderUser, "alwayson (leader)"); err != nil {
		return "", err
	}
	return a.matrix.EnsureRoom(ctx, leaderUser, alias, truncate(name, 100), name, a.o.MatrixOperator)
}

// Post says something in a room as the leader or as a spot. A retried activity
// does not post twice.
func (a *LeaderActivities) Post(ctx context.Context, room, speaker, text string) error {
	if a.matrix == nil || room == "" || strings.TrimSpace(text) == "" {
		return nil
	}
	if speaker != leaderUser {
		if err := a.matrix.EnsureUser(ctx, speaker, speaker+" (spot)"); err != nil {
			return err
		}
		if err := a.matrix.Join(ctx, room, leaderUser, speaker); err != nil {
			return err
		}
	}
	info := activity.GetInfo(ctx)
	return a.matrix.Send(ctx, room, speaker, info.WorkflowExecution.RunID+"-"+info.ActivityID, truncate(text, 8000))
}

// spotUser is the Matrix user of a spot.
func spotUser(name string) string { return "spot-" + name }

// chatCtx is for posting: worth a few tries, never worth failing a job.
func chatCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithScheduleToCloseTimeout(leaderCtx(ctx), time.Minute)
}

func openRoom(ctx workflow.Context, alias, name string) string {
	var room string
	if err := workflow.ExecuteActivity(chatCtx(ctx), leaderActs.OpenRoom, alias, name).Get(ctx, &room); err != nil {
		workflow.GetLogger(ctx).Warn("room not opened", "room", alias, "error", err)
	}
	return room
}

func post(ctx workflow.Context, room, speaker, text string) {
	if room == "" {
		return
	}
	if err := workflow.ExecuteActivity(chatCtx(ctx), leaderActs.Post, room, speaker, text).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("message not posted", "error", err)
	}
}

// listen passes what a person writes on to the job it is written to: the
// leader reads the rooms, the spots do not.
func (l *Leader) listen(ctx context.Context, c client.Client, m *matrix.Client) {
	since := ""
	pause := func() {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
	for ctx.Err() == nil {
		if since == "" {
			err := m.EnsureUser(ctx, leaderUser, "alwayson (leader)")
			if err == nil {
				_, err = m.EnsureRoom(ctx, leaderUser, teamRoom, "alwayson team", "Reflections and decisions. Write here to ask for an investigation.", l.o.MatrixOperator)
			}
			if err != nil {
				l.o.Log.Warn().Err(err).Str("component", "matrix").Msg("messenger not ready")
				pause()
				continue
			}
		}
		msgs, next, err := m.Sync(ctx, leaderUser, since)
		if err != nil {
			if ctx.Err() == nil {
				l.o.Log.Warn().Err(err).Str("component", "matrix").Msg("sync failed")
				pause()
			}
			continue
		}
		since = next
		for _, msg := range msgs {
			from := matrix.Localpart(msg.Sender)
			if from != l.o.MatrixOperator { // our own posts and the spots'
				continue
			}
			if err := l.deliver(ctx, c, m, msg, from); err != nil {
				l.o.Log.Warn().Err(err).Str("component", "matrix").Msg("message not delivered")
			}
		}
	}
}

func (l *Leader) deliver(ctx context.Context, c client.Client, m *matrix.Client, msg matrix.Message, from string) error {
	alias, err := m.Alias(ctx, leaderUser, msg.Room)
	if err != nil {
		return err
	}
	switch {
	case alias == teamRoom:
		id, err := l.StartRCA(ctx, RCARequest{Subject: msg.Body})
		say := "Started " + id + "; it has its own room."
		if err != nil {
			say = "I could not start that: " + err.Error()
		}
		return m.Send(ctx, msg.Room, leaderUser, fmt.Sprintf("reply-%d", time.Now().UnixNano()), say)
	case strings.HasPrefix(alias, jobRoomPrefix):
		id := strings.TrimPrefix(alias, jobRoomPrefix)
		err := c.SignalWorkflow(ctx, id, "", SignalMessage, Message{From: from, Text: msg.Body})
		if err != nil {
			return m.Send(ctx, msg.Room, leaderUser, fmt.Sprintf("reply-%d", time.Now().UnixNano()), "This job is over; ask again in the team room.")
		}
	}
	return nil
}
