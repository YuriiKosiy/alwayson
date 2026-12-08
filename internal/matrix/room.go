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
			EventID string `json:"event_id"`
			Type    string `json:"type"`
			Sender  string `json:"sender"`
			Content struct {
				MsgType   string `json:"msgtype"`
				Body      string `json:"body"`
				Final     bool   `json:"dev.alwayson.final"`
				RelatesTo struct {
					InReplyTo struct {
						EventID string `json:"event_id"`
					} `json:"m.in_reply_to"`
				} `json:"m.relates_to"`
			} `json:"content"`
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
		msgs = append(msgs, Message{ID: e.EventID, Room: room, Sender: e.Sender, Body: e.Content.Body,
			ReplyTo: e.Content.RelatesTo.InReplyTo.EventID, Final: e.Content.Final})
	}
	slices.Reverse(msgs)
	return msgs, nil
}
