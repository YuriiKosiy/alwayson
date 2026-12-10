package durable

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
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

	// idleSave is how often the sync position is saved while nobody writes.
	idleSave = 10 * time.Minute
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
	// A spot has no token: it sends a placeholder the egress gateway replaces.
	token := []byte(os.Getenv("MATRIX_TOKEN"))
	if o.MatrixTokenFile != "" {
		var err error
		if token, err = os.ReadFile(o.MatrixTokenFile); err != nil {
			return nil, fmt.Errorf("--matrix-token-file: %w", err)
		}
	}
	return &matrix.Client{Base: o.MatrixURL, ServerName: o.MatrixServerName, Token: strings.TrimSpace(string(token)), TokenHeader: o.MatrixTokenHeader}, nil
}

// NewSpotMatrix is the Matrix client of a spot, from the same flags.
func NewSpotMatrix(o Options) (*matrix.Client, error) { return newMatrix(o) }

// OpenRoom returns the room with this alias, making it with the operator
// invited. Without a messenger it returns an empty id.
func (a *LeaderActivities) OpenRoom(ctx context.Context, alias, name string) (string, error) {
	if a.matrix == nil {
		return "", nil
	}
	if err := a.matrix.EnsureUser(ctx, leaderUser, "alwayson (leader)"); err != nil {
		return "", matrixRetry(err)
	}
	room, err := a.matrix.EnsureRoom(ctx, leaderUser, alias, truncate(name, 100), name, a.o.MatrixOperator)
	return room, matrixRetry(err)
}

// Post says something in a room as the leader or as a spot. A retried activity
// does not post twice.
func (a *LeaderActivities) Post(ctx context.Context, room, speaker, text string) error {
	if a.matrix == nil || room == "" || strings.TrimSpace(text) == "" {
		return nil
	}
	if speaker != leaderUser {
		if err := a.matrix.EnsureUser(ctx, speaker, speaker+" (spot)"); err != nil {
			return matrixRetry(err)
		}
		if err := a.matrix.Join(ctx, room, leaderUser, speaker); err != nil {
			return matrixRetry(err)
		}
	}
	info := activity.GetInfo(ctx)
	return matrixRetry(a.matrix.Send(ctx, room, speaker, info.WorkflowExecution.RunID+"-"+info.ActivityID, truncate(text, 8000)))
}

// matrixRetry tells Temporal which failures to try again, and when.
func matrixRetry(err error) error {
	switch {
	case err == nil:
		return nil
	case matrix.Permanent(err):
		return temporal.NewNonRetryableApplicationError(err.Error(), "MatrixRejected", err)
	case matrix.RetryAfter(err) > 0:
		return temporal.NewApplicationErrorWithOptions(err.Error(), "MatrixLimit",
			temporal.ApplicationErrorOptions{NextRetryDelay: matrix.RetryAfter(err), Cause: err})
	}
	return err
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
// leader reads the rooms, the spots do not. The position it has read up to is
// kept on the server and only moves past a message that was delivered, so what
// is written while the leader is away is delivered when it is back.
func (l *Leader) listen(ctx context.Context, c client.Client, m *matrix.Client) {
	since, ready := "", false
	delivered := map[string]bool{}
	// The position is account data, and writing account data is itself a sync
	// update: saved after every sync, it ends the next long poll at once and
	// the leader syncs in a loop. It is saved after messages, and now and then
	// so that a restart starts close to where the leader was.
	var saved time.Time
	pause := func() {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
	warn := func(err error, what string) {
		if ctx.Err() == nil {
			l.o.Log.Warn().Err(err).Str("component", "matrix").Msg(what)
			pause()
		}
	}
	for ctx.Err() == nil {
		if !ready {
			err := m.EnsureUser(ctx, leaderUser, "alwayson (leader)")
			if err == nil {
				_, err = m.EnsureRoom(ctx, leaderUser, teamRoom, "alwayson team", "The same chat as the web UI.", l.o.MatrixOperator)
			}
			for alias, name := range map[string]string{reflectionRoom: "Reflection spot", reasoningRoom: "Reasoning spot", rcaRoom: "Investigation spot"} {
				if err == nil {
					_, err = m.EnsureRoom(ctx, leaderUser, alias, name, name, l.o.MatrixOperator)
				}
			}
			if err == nil {
				since, err = m.LoadSince(ctx, leaderUser)
			}
			if err != nil {
				warn(err, "messenger not ready")
				continue
			}
			ready = true
		}
		msgs, next, err := m.Sync(ctx, leaderUser, since)
		if err != nil {
			if matrix.Permanent(err) {
				since = "" // the server no longer knows the position
			}
			warn(err, "sync failed")
			continue
		}
		failed := false
		for _, msg := range msgs {
			from := matrix.Localpart(msg.Sender)
			if from != l.o.MatrixOperator || delivered[msg.ID] { // our own posts and the spots'
				continue
			}
			if err := l.deliver(ctx, c, m, msg, from); err != nil {
				warn(err, "message not delivered; it will be tried again")
				failed = true
				break
			}
			delivered[msg.ID] = true
		}
		if failed || next == since {
			continue
		}
		since = next
		clear(delivered)
		if len(msgs) == 0 && time.Since(saved) < idleSave {
			continue
		}
		if err := m.SaveSince(ctx, leaderUser, since); err != nil {
			warn(err, "sync position not saved")
		} else {
			saved = time.Now()
		}
	}
}

// deliver returns an error only when trying again could help.
func (l *Leader) deliver(ctx context.Context, c client.Client, m *matrix.Client, msg matrix.Message, from string) error {
	alias, err := m.Alias(ctx, leaderUser, msg.Room)
	if err != nil {
		return err
	}
	reply := func(text string) error {
		return m.Send(ctx, msg.Room, leaderUser, "reply-"+shortHash(msg.ID), text)
	}
	switch {
	case alias == teamRoom:
		past, err := m.History(ctx, leaderUser, msg.Room, historyLen)
		if err != nil {
			return err
		}
		conversation := turns(past, l.o.MatrixOperator)
		if n := len(conversation); n == 0 || conversation[n-1].Text != msg.Body {
			conversation = append(conversation, Turn{"user", msg.Body})
		}
		said, err := l.hear(ctx, conversation)
		if errors.Is(err, ErrNotReady) {
			return err
		}
		if err != nil {
			return reply("I could not start that: " + err.Error())
		}
		return reply(said)
	case alias == rcaRoom:
		// The spot reads the room itself. The jobs are told too, for "stop" and
		// for a watch that should check now: the one answered, or all of them.
		var ids []string
		if msg.ReplyTo != "" {
			task, err := m.Event(ctx, leaderUser, msg.Room, msg.ReplyTo)
			if err != nil {
				return err
			}
			if task.Job != "" {
				ids = []string{strings.TrimPrefix(task.Job, "watch-")}
			}
		}
		if ids == nil {
			res, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
				Query: "ExecutionStatus='Running' AND WorkflowType='RCAWorkflow'", PageSize: 20,
			})
			if err != nil {
				return err
			}
			for _, e := range res.Executions {
				ids = append(ids, e.GetExecution().GetWorkflowId())
			}
		}
		told := 0
		for _, id := range ids {
			err := c.SignalWorkflow(ctx, id, "", SignalMessage, Message{From: from, Text: msg.Body})
			var gone *serviceerror.NotFound
			if errors.As(err, &gone) {
				continue
			}
			if err != nil {
				return err
			}
			told++
		}
		if told == 0 {
			return reply("No investigation is running. Ask in the team room.")
		}
	}
	return nil
}
