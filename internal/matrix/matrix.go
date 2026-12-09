// Package matrix is the leader's side of a Matrix server, as its application
// service: every call carries the as_token, and a call made for a spot names
// that user. Spots hold no Matrix credential.
package matrix

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const api = "/_matrix/client/v3"

// openPrefix starts the alias of a room the leader and spots talk in.
const openPrefix = "bus-"

// Client talks to one Matrix server.
type Client struct {
	Base       string // http://host:port
	ServerName string
	Token      string // the application service's as_token
	// TokenHeader, when set, carries the token instead of Authorization: a
	// gateway on the way turns it into one.
	TokenHeader string
	HTTP        *http.Client

	syncToken string // the sender's own session, for /sync
}

// Message is a text message in a room.
type Message struct {
	ID      string // the event id
	Room    string
	Sender  string // full user id
	Body    string
	ReplyTo string // the message this one answers
	Final   bool   // the answer that ends a task
	Details string // the whole task, which chat clients do not show
	Job     string // the job a task belongs to
}

type apiError struct {
	Status       int
	ErrCode      string `json:"errcode"`
	Message      string `json:"error"`
	RetryAfterMS int64  `json:"retry_after_ms"`
}

// Permanent reports an answer that trying again will not change.
func Permanent(err error) bool {
	var e *apiError
	return errors.As(err, &e) && e.Status >= 400 && e.Status < 500 &&
		e.Status != http.StatusTooManyRequests && e.Status != http.StatusRequestTimeout
}

// RetryAfter is how long the server asks to wait, zero when it does not say.
func RetryAfter(err error) time.Duration {
	var e *apiError
	if errors.As(err, &e) && e.Status == http.StatusTooManyRequests {
		return time.Duration(e.RetryAfterMS) * time.Millisecond
	}
	return 0
}

func (e *apiError) Error() string {
	return fmt.Sprintf("matrix %d %s: %s", e.Status, e.ErrCode, e.Message)
}

func hasCode(err error, code string) bool {
	var e *apiError
	return errors.As(err, &e) && e.ErrCode == code
}

// UserID is the full id of a local user.
func (c *Client) UserID(localpart string) string { return "@" + localpart + ":" + c.ServerName }

// Localpart is the name part of a full user id.
func Localpart(userID string) string {
	name, _, _ := strings.Cut(strings.TrimPrefix(userID, "@"), ":")
	return name
}

func (c *Client) do(ctx context.Context, method, path, asUser string, body, out any) error {
	return c.call(ctx, c.Token, method, path, asUser, body, out)
}

func (c *Client) call(ctx context.Context, token, method, path, asUser string, body, out any) error {
	u := strings.TrimRight(c.Base, "/") + path
	if asUser != "" {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		u += sep + "user_id=" + url.QueryEscape(c.UserID(asUser))
	}
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return err
	}
	if c.TokenHeader != "" {
		req.Header.Set(c.TokenHeader, token)
	} else {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: time.Minute}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		e := &apiError{Status: resp.StatusCode}
		_ = json.Unmarshal(data, e)
		return e
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

// EnsureUser makes a user of the application service, with a display name.
func (c *Client) EnsureUser(ctx context.Context, localpart, name string) error {
	err := c.do(ctx, http.MethodPost, api+"/register", "", map[string]any{
		"type": "m.login.application_service", "username": localpart, "inhibit_login": true,
	}, nil)
	if err != nil && !hasCode(err, "M_USER_IN_USE") {
		return err
	}
	return c.do(ctx, http.MethodPut, api+"/profile/"+url.PathEscape(c.UserID(localpart))+"/displayname", localpart,
		map[string]string{"displayname": name}, nil)
}

// EnsureRoom returns the room with this alias, making it as sender with the
// invited users when it is not there.
func (c *Client) EnsureRoom(ctx context.Context, sender, alias, name, topic string, invite ...string) (string, error) {
	var found struct {
		RoomID string `json:"room_id"`
	}
	full := "#" + alias + ":" + c.ServerName
	err := c.do(ctx, http.MethodGet, api+"/directory/room/"+url.PathEscape(full), "", nil, &found)
	if err == nil {
		return found.RoomID, nil
	}
	if !hasCode(err, "M_NOT_FOUND") {
		return "", err
	}
	var users []string
	for _, u := range invite {
		users = append(users, c.UserID(u))
	}
	preset := "private_chat"
	if strings.HasPrefix(alias, openPrefix) {
		// A spot joins by itself. The server has no sign-up: only its own
		// agents and the operator exist to join.
		preset = "public_chat"
	}
	err = c.do(ctx, http.MethodPost, api+"/createRoom", sender, map[string]any{
		"room_alias_name": alias, "name": name, "topic": topic, "preset": preset, "invite": users,
	}, &found)
	return found.RoomID, err
}

// Join brings a user of the application service into a room.
func (c *Client) Join(ctx context.Context, room, inviter, localpart string) error {
	err := c.do(ctx, http.MethodPost, api+"/rooms/"+url.PathEscape(room)+"/invite", inviter, map[string]string{"user_id": c.UserID(localpart)}, nil)
	if err != nil && !hasCode(err, "M_FORBIDDEN") { // already in the room
		return err
	}
	return c.do(ctx, http.MethodPost, api+"/join/"+url.PathEscape(room), localpart, map[string]any{}, nil)
}

// Send posts a text. The same txn sends once, however often it is tried.
func (c *Client) Send(ctx context.Context, room, localpart, txn, text string) error {
	return c.do(ctx, http.MethodPut, api+"/rooms/"+url.PathEscape(room)+"/send/m.room.message/"+url.PathEscape(txn), localpart,
		map[string]string{"msgtype": "m.text", "body": text}, nil)
}

// Alias is a room's local alias, empty when it has none.
func (c *Client) Alias(ctx context.Context, sender, room string) (string, error) {
	var out struct {
		Alias string `json:"alias"`
	}
	err := c.do(ctx, http.MethodGet, api+"/rooms/"+url.PathEscape(room)+"/state/m.room.canonical_alias/", sender, nil, &out)
	if hasCode(err, "M_NOT_FOUND") {
		return "", nil
	}
	name, _, _ := strings.Cut(strings.TrimPrefix(out.Alias, "#"), ":")
	return name, err
}

const sinceType = "dev.alwayson.sync"

func (c *Client) accountData(localpart string) string {
	return api + "/user/" + url.PathEscape(c.UserID(localpart)) + "/account_data/" + sinceType
}

// LoadSince is the sync position saved for a user, empty when none is. It is
// kept on the server, so a restart goes on where it stopped.
func (c *Client) LoadSince(ctx context.Context, localpart string) (string, error) {
	var out struct {
		Since string `json:"since"`
	}
	err := c.do(ctx, http.MethodGet, c.accountData(localpart), localpart, nil, &out)
	if hasCode(err, "M_NOT_FOUND") {
		return "", nil
	}
	return out.Since, err
}

// SaveSince keeps the sync position.
func (c *Client) SaveSince(ctx context.Context, localpart, since string) error {
	return c.do(ctx, http.MethodPut, c.accountData(localpart), localpart, map[string]string{"since": since}, nil)
}

// session signs the application service in as one of its users.
func (c *Client) session(ctx context.Context, localpart string) (string, error) {
	var out struct {
		AccessToken string `json:"access_token"`
	}
	err := c.do(ctx, http.MethodPost, api+"/login", "", map[string]any{
		"type":       "m.login.application_service",
		"identifier": map[string]string{"type": "m.id.user", "user": localpart},
		"device_id":  "alwayson",
	}, &out)
	return out.AccessToken, err
}

// Sync waits for new messages in the rooms sender is in. With an empty since it
// returns only the position to go on from. A server does not let an application
// service sync by naming a user, so it signs in as sender; call it from one
// goroutine.
func (c *Client) Sync(ctx context.Context, sender, since string) ([]Message, string, error) {
	q := url.Values{"timeout": {"25000"}, "filter": {`{"room":{"timeline":{"limit":100}}}`}}
	if since == "" {
		q.Set("timeout", "0")
	} else {
		q.Set("since", since)
	}
	var out struct {
		NextBatch string `json:"next_batch"`
		Rooms     struct {
			Join map[string]struct {
				Timeline struct {
					Events []struct {
						EventID string  `json:"event_id"`
						Type    string  `json:"type"`
						Sender  string  `json:"sender"`
						Content content `json:"content"`
					} `json:"events"`
				} `json:"timeline"`
			} `json:"join"`
		} `json:"rooms"`
	}
	if c.syncToken == "" {
		token, err := c.session(ctx, sender)
		if err != nil {
			return nil, since, err
		}
		c.syncToken = token
	}
	if err := c.call(ctx, c.syncToken, http.MethodGet, api+"/sync?"+q.Encode(), "", nil, &out); err != nil {
		if hasCode(err, "M_UNKNOWN_TOKEN") {
			c.syncToken = ""
		}
		return nil, since, err
	}
	var msgs []Message
	if since != "" {
		for room, r := range out.Rooms.Join {
			for _, e := range r.Timeline.Events {
				if e.Type == "m.room.message" && e.Content.MsgType == "m.text" {
					msgs = append(msgs, e.Content.message(e.EventID, room, e.Sender))
				}
			}
		}
	}
	return msgs, out.NextBatch, nil
}
