package durable

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/triageagent-dev/alwayson/internal/matrix"
)

// quietServer is a homeserver nobody writes to. Like a real one it holds a
// sync until something changes for the user, and a write to the user's account
// data is such a change.
type quietServer struct {
	mu      sync.Mutex
	pos     int
	changed chan struct{}
	since   string
	syncs   int
}

func (h *quietServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	path := strings.TrimPrefix(r.URL.Path, "/_matrix/client/v3")
	switch {
	case strings.HasPrefix(path, "/directory/room/"):
		reply(map[string]string{"room_id": "!room"})
	case path == "/login":
		reply(map[string]string{"access_token": "sync"})
	case strings.Contains(path, "/account_data/") && r.Method == http.MethodPut:
		var body struct {
			Since string `json:"since"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		h.mu.Lock()
		h.since = body.Since
		h.pos++
		close(h.changed)
		h.changed = make(chan struct{})
		h.mu.Unlock()
		reply(map[string]any{})
	case strings.Contains(path, "/account_data/"):
		h.mu.Lock()
		since := h.since
		h.mu.Unlock()
		if since == "" {
			w.WriteHeader(http.StatusNotFound)
			reply(map[string]string{"errcode": "M_NOT_FOUND"})
			return
		}
		reply(map[string]string{"since": since})
	case path == "/sync":
		h.mu.Lock()
		h.syncs++
		at, changed := fmt.Sprintf("s%d", h.pos), h.changed
		h.mu.Unlock()
		if since := r.URL.Query().Get("since"); since == at {
			select {
			case <-changed:
			case <-r.Context().Done():
				return
			}
		}
		h.mu.Lock()
		at = fmt.Sprintf("s%d", h.pos)
		h.mu.Unlock()
		reply(map[string]any{"next_batch": at})
	default:
		reply(map[string]any{})
	}
}

func TestAnIdleLeaderWaitsForAMessageInsteadOfSyncingInALoop(t *testing.T) {
	hs := &quietServer{changed: make(chan struct{})}
	srv := httptest.NewServer(hs)
	ctx, cancel := context.WithCancel(context.Background())
	l := &Leader{o: Options{MatrixOperator: "operator"}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.listen(ctx, nil, &matrix.Client{Base: srv.URL, ServerName: "abox", Token: "t"})
	}()

	time.Sleep(500 * time.Millisecond)
	cancel()
	srv.CloseClientConnections()
	<-done
	srv.Close()

	hs.mu.Lock()
	defer hs.mu.Unlock()
	require.NotEmpty(t, hs.since, "the position is saved once, for a restart")
	require.LessOrEqual(t, hs.syncs, 5, "with nothing said the leader waits in one long poll")
}
