package matrix

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strconv"
)

// JoinOpen joins a room whose join rule is public, as one of the application
// service's users.
func (c *Client) JoinOpen(ctx context.Context, room, localpart string) error {
	return c.do(ctx, http.MethodPost, api+"/join/"+url.PathEscape(room), localpart, map[string]any{}, nil)
}

// content is a message's content as this package reads it.
type content struct {
	MsgType   string `json:"msgtype"`
	Body      string `json:"body"`
	Final     bool   `json:"dev.alwayson.final"`
	Details   string `json:"dev.alwayson.details"`
	Job       string `json:"dev.alwayson.job"`
	RelatesTo struct {
		InReplyTo struct {
			EventID string `json:"event_id"`
		} `json:"m.in_reply_to"`
	} `json:"m.relates_to"`
}

func (c content) message(id, room, sender string) Message {
	return Message{ID: id, Room: room, Sender: sender, Body: c.Body, ReplyTo: c.RelatesTo.InReplyTo.EventID,
		Final: c.Final, Details: c.Details, Job: c.Job}
}

// Event reads one message of a room.
func (c *Client) Event(ctx context.Context, localpart, room, id string) (Message, error) {
	var out struct {
		Sender  string  `json:"sender"`
		Content content `json:"content"`
	}
	err := c.do(ctx, http.MethodGet, api+"/rooms/"+url.PathEscape(room)+"/event/"+url.PathEscape(id), localpart, nil, &out)
	return out.Content.message(id, room, out.Sender), err
}

// Task posts a task: a short line people see, with the whole of it and its job
// beside it. It returns the message's id.
func (c *Client) Task(ctx context.Context, room, localpart, txn, line, details, job string) (string, error) {
	return c.send(ctx, room, localpart, txn, map[string]any{"msgtype": "m.text", "body": line, "dev.alwayson.details": details, "dev.alwayson.job": job})
}

// Say posts a text, optionally as the reply to a message, and returns its id.
// final marks the answer that ends a task. The same txn sends once.
func (c *Client) Say(ctx context.Context, room, localpart, txn, text, replyTo string, final bool) (string, error) {
	content := map[string]any{"msgtype": "m.text", "body": text}
	if replyTo != "" {
		content["m.relates_to"] = map[string]any{"m.in_reply_to": map[string]string{"event_id": replyTo}}
	}
	if final {
		content[finalKey] = true
	}
	return c.send(ctx, room, localpart, txn, content)
}

func (c *Client) send(ctx context.Context, room, localpart, txn string, content map[string]any) (string, error) {
	var out struct {
		EventID string `json:"event_id"`
	}
	err := c.do(ctx, http.MethodPut, api+"/rooms/"+url.PathEscape(room)+"/send/m.room.message/"+url.PathEscape(txn), localpart, content, &out)
	return out.EventID, err
}

const finalKey = "dev.alwayson.final"

// History returns the newest messages of a room, oldest first, as one of its
// members sees them.
func (c *Client) History(ctx context.Context, localpart, room string, limit int) ([]Message, error) {
	var out struct {
		Chunk []struct {
			EventID string  `json:"event_id"`
			Type    string  `json:"type"`
			Sender  string  `json:"sender"`
			Content content `json:"content"`
		} `json:"chunk"`
	}
	path := api + "/rooms/" + url.PathEscape(room) + "/messages?dir=b&limit=" + strconv.Itoa(limit)
	if err := c.do(ctx, http.MethodGet, path, localpart, nil, &out); err != nil {
		return nil, err
	}
	var msgs []Message
	for _, e := range out.Chunk {
		if e.Type != "m.room.message" || e.Content.MsgType != "m.text" {
			continue
		}
		msgs = append(msgs, e.Content.message(e.EventID, room, e.Sender))
	}
	slices.Reverse(msgs)
	return msgs, nil
}
