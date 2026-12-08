// How the leader and a spot talk: over a Matrix room. The leader writes the task
// there, the spot reads it, writes what it finds and answers there, and the
// leader reads the answer. Temporal holds the job; it does not carry the words.
package durable

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/triageagent-dev/alwayson/internal/matrix"
)

// The rooms a leader and a spot talk in. One for each investigation, one for
// all reflections and one for all reviews.
const (
	busRoomPrefix  = "bus-"
	reflectionRoom = busRoomPrefix + "reflection"
	reviewRoom     = busRoomPrefix + "review"
)

// Names of the spot's own room activities.
const (
	actRoomTask = "SpotRoomTask"
	actRoomSay  = "SpotRoomSay"
	actRoomNews = "SpotRoomNews"
)

const maxRoomText = 24000

// spotRoom is a spot's own access to Matrix, as its own user.
type spotRoom struct {
	m    *matrix.Client
	user string
}

func (s *spotRoom) register(register func(any, activity.RegisterOptions)) {
	register(s.Task, activity.RegisterOptions{Name: actRoomTask})
	register(s.Say, activity.RegisterOptions{Name: actRoomSay})
	register(s.News, activity.RegisterOptions{Name: actRoomNews})
}

// Task joins the room and reads the task the leader wrote there.
func (s *spotRoom) Task(ctx context.Context, room, request string) (string, error) {
	if err := s.m.EnsureUser(ctx, s.user, strings.TrimPrefix(s.user, "spot-")+" (spot)"); err != nil {
		return "", matrixRetry(err)
	}
	if err := s.m.JoinOpen(ctx, room, s.user); err != nil {
		return "", matrixRetry(err)
	}
	msgs, err := s.m.History(ctx, s.user, room, 50)
	if err != nil {
		return "", matrixRetry(err)
	}
	for _, msg := range msgs {
		if msg.ID == request {
			return msg.Body, nil
		}
	}
	return "", temporal.NewNonRetryableApplicationError("the task is not in the room", "NoTask", nil)
}

// Say writes in the room. replyTo and final mark the answer to a task.
func (s *spotRoom) Say(ctx context.Context, room, text, replyTo string, final bool) error {
	info := activity.GetInfo(ctx)
	_, err := s.m.Say(ctx, room, s.user, info.WorkflowExecution.RunID+"-"+info.ActivityID, truncate(text, maxRoomText), replyTo, final)
	return matrixRetry(err)
}

// News returns what others wrote after the message seen.
func (s *spotRoom) News(ctx context.Context, room, seen string) ([]matrix.Message, error) {
	msgs, err := s.m.History(ctx, s.user, room, 30)
	if err != nil {
		return nil, matrixRetry(err)
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].ID == seen {
			msgs = msgs[i+1:]
			break
		}
	}
	var out []matrix.Message
	for _, msg := range msgs {
		if matrix.Localpart(msg.Sender) != s.user {
			msg.Body = truncate(msg.Body, 2000)
			out = append(out, msg)
		}
	}
	return out, nil
}

// roomActivity is for a spot's room calls: worth a few tries, never worth
// holding up the work for long.
func roomActivity(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout:    30 * time.Second,
		ScheduleToCloseTimeout: 2 * time.Minute,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 2 * time.Second, BackoffCoefficient: 2, MaximumAttempts: 4},
	})
}

// Ask writes a task in a room and returns the message's id.
func (a *LeaderActivities) Ask(ctx context.Context, room, text string) (string, error) {
	if a.matrix == nil || room == "" {
		return "", nil
	}
	info := activity.GetInfo(ctx)
	id, err := a.matrix.Say(ctx, room, leaderUser, info.WorkflowExecution.RunID+"-"+info.ActivityID, truncate(text, maxRoomText), "", false)
	return id, matrixRetry(err)
}

// Answer reads the spot's answer to a task from the room.
func (a *LeaderActivities) Answer(ctx context.Context, room, request string) (string, error) {
	if a.matrix == nil {
		return "", nil
	}
	msgs, err := a.matrix.History(ctx, leaderUser, room, 100)
	if err != nil {
		return "", matrixRetry(err)
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if m := msgs[i]; m.Final && m.ReplyTo == request && strings.HasPrefix(matrix.Localpart(m.Sender), "spot-") {
			return m.Body, nil
		}
	}
	return "", fmt.Errorf("no answer in the room yet")
}
