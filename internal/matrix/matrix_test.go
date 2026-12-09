package matrix

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRoomsMessagesAndSync(t *testing.T) {
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := "Bearer tok"
		if strings.HasSuffix(r.URL.Path, "/sync") {
			want = "Bearer session" // not the application service's token
			require.Empty(t, r.URL.Query().Get("user_id"))
		}
		require.Equal(t, want, r.Header.Get("Authorization"))
		body, _ := io.ReadAll(r.Body)
		calls = append(calls, r.Method+" "+r.URL.Path+" "+r.URL.Query().Get("user_id")+" "+string(body))
		reply := func(code int, v any) { w.WriteHeader(code); _ = json.NewEncoder(w).Encode(v) }
		switch {
		case strings.Contains(r.URL.Path, "/directory/room/"):
			reply(404, map[string]string{"errcode": "M_NOT_FOUND"})
		case strings.HasSuffix(r.URL.Path, "/createRoom"):
			reply(200, map[string]string{"room_id": "!r:s"})
		case strings.HasSuffix(r.URL.Path, "/login"):
			reply(200, map[string]string{"access_token": "session"})
		case strings.HasSuffix(r.URL.Path, "/register"):
			reply(400, map[string]string{"errcode": "M_USER_IN_USE"})
		case strings.HasSuffix(r.URL.Path, "/sync"):
			msg := map[string]any{"type": "m.room.message", "sender": "@operator:s", "content": map[string]string{"msgtype": "m.text", "body": "hi"}}
			reply(200, map[string]any{"next_batch": "n1", "rooms": map[string]any{"join": map[string]any{
				"!r:s": map[string]any{"timeline": map[string]any{"events": []any{msg}}}}}})
		default:
			reply(200, map[string]any{})
		}
	}))
	defer srv.Close()
	c := &Client{Base: srv.URL, ServerName: "s", Token: "tok"}
	ctx := context.Background()

	require.NoError(t, c.EnsureUser(ctx, "spot-a", "a"))
	room, err := c.EnsureRoom(ctx, "alwayson", "job-1", "n", "t", "operator")
	require.NoError(t, err)
	require.Equal(t, "!r:s", room)
	require.NoError(t, c.Send(ctx, room, "spot-a", "txn-1", "hello"))

	msgs, since, err := c.Sync(ctx, "alwayson", "")
	require.NoError(t, err)
	require.Empty(t, msgs, "what was there before is not delivered")
	require.Equal(t, "n1", since)
	msgs, _, err = c.Sync(ctx, "alwayson", since)
	require.NoError(t, err)
	require.Equal(t, []Message{{Room: "!r:s", Sender: "@operator:s", Body: "hi"}}, msgs)
	require.Equal(t, "operator", Localpart(msgs[0].Sender))

	all := strings.Join(calls, "\n")
	require.Contains(t, all, `"@operator:s"`)
	require.Contains(t, all, "PUT /_matrix/client/v3/rooms/!r:s/send/m.room.message/txn-1 @spot-a:s")
}

func TestTheSyncPositionIsKeptOnTheServer(t *testing.T) {
	saved := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Contains(t, r.URL.Path, "/account_data/")
		switch {
		case r.Method == http.MethodPut:
			b, _ := io.ReadAll(r.Body)
			saved = string(b)
			_, _ = w.Write([]byte("{}"))
		case saved == "":
			w.WriteHeader(404)
			_, _ = w.Write([]byte(`{"errcode":"M_NOT_FOUND"}`))
		default:
			_, _ = w.Write([]byte(saved))
		}
	}))
	defer srv.Close()
	c := &Client{Base: srv.URL, ServerName: "s", Token: "tok"}
	ctx := context.Background()

	since, err := c.LoadSince(ctx, "alwayson")
	require.NoError(t, err)
	require.Empty(t, since)
	require.NoError(t, c.SaveSince(ctx, "alwayson", "n7"))
	since, err = c.LoadSince(ctx, "alwayson")
	require.NoError(t, err)
	require.Equal(t, "n7", since)
}

func TestWhichFailuresAreWorthAnotherTry(t *testing.T) {
	require.True(t, Permanent(&apiError{Status: 403}))
	require.False(t, Permanent(&apiError{Status: 429, RetryAfterMS: 2000}))
	require.False(t, Permanent(&apiError{Status: 502}))
	require.Equal(t, 2*time.Second, RetryAfter(&apiError{Status: 429, RetryAfterMS: 2000}))
}

func TestASpotSendsItsTokenInItsOwnHeader(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "tok", r.Header.Get("x-matrix-token"))
		require.Empty(t, r.Header.Get("Authorization"))
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()
	c := &Client{Base: srv.URL, ServerName: "s", Token: "tok", TokenHeader: "x-matrix-token"}

	require.NoError(t, c.JoinOpen(context.Background(), "!r:s", "spot-a"))
}
