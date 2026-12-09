// The team room is the chat of the web UI in Matrix: a message there goes to the
// same chat engine, with the room as its history.
package durable

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/triageagent-dev/alwayson/internal/matrix"
)

// Turn is one message of a conversation.
type Turn struct {
	Role string // user or model
	Text string
}

// webPrefix marks what was typed in the web UI and copied into the room.
const webPrefix = "operator (web): "

const historyLen = 20

// turns reads room messages as a conversation with the leader.
func turns(msgs []matrix.Message, operator string) []Turn {
	var out []Turn
	for _, m := range msgs {
		switch from := matrix.Localpart(m.Sender); {
		case from == operator:
			out = append(out, Turn{"user", m.Body})
		case from == leaderUser && strings.HasPrefix(m.Body, webPrefix):
			out = append(out, Turn{"user", strings.TrimPrefix(m.Body, webPrefix)})
		case from == leaderUser:
			out = append(out, Turn{"model", m.Body})
		}
	}
	return out
}

// hear returns what the leader says to a conversation in the team room.
func (l *Leader) hear(ctx context.Context, conversation []Turn) (string, error) {
	if l.chat == nil {
		return "Chat is off.", nil
	}
	if l.traces != nil {
		if err := l.traces.up(ctx); err != nil {
			return "I am not answering: traces are not reaching ego, and I spend nothing I cannot account for.", nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	said, err := l.chat(ctx, conversation)
	if errors.Is(err, ErrNotReady) {
		return "", err
	}
	if err != nil {
		return "I could not answer: " + truncate(err.Error(), 300), nil
	}
	return said, nil
}

func (l *Leader) teamRoom(ctx context.Context) (*matrix.Client, string, error) {
	m, err := newMatrix(l.o)
	if err != nil {
		return nil, "", err
	}
	if m == nil {
		return nil, "", errors.New("no messenger")
	}
	if err := m.EnsureUser(ctx, leaderUser, "alwayson (leader)"); err != nil {
		return nil, "", err
	}
	room, err := m.EnsureRoom(ctx, leaderUser, teamRoom, "alwayson team", "alwayson team", l.o.MatrixOperator)
	return m, room, err
}

// RoomHistory is the team room's conversation.
func (l *Leader) RoomHistory(ctx context.Context) ([]Turn, error) {
	m, room, err := l.teamRoom(ctx)
	if err != nil {
		return nil, err
	}
	msgs, err := m.History(ctx, leaderUser, room, historyLen)
	if err != nil {
		return nil, err
	}
	return turns(msgs, l.o.MatrixOperator), nil
}

// Mirror copies a question asked in the web UI, and its answer, into the team room.
func (l *Leader) Mirror(ctx context.Context, question, answer string) error {
	m, room, err := l.teamRoom(ctx)
	if err != nil {
		return err
	}
	id := shortHash(question + answer + time.Now().String())
	if err := m.Send(ctx, room, leaderUser, "web-q-"+id, truncate(webPrefix+question, 4000)); err != nil {
		return err
	}
	return m.Send(ctx, room, leaderUser, "web-a-"+id, truncate(answer, 8000))
}
