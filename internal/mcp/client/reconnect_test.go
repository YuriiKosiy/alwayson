package client_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/rs/zerolog"
	mcpclient "github.com/triageagent-dev/alwayson/internal/mcp/client"
)

// A server that restarts keeps its address and forgets its sessions.
// recall only reads, so the call that finds the session gone is repeated.
func TestACallAfterTheServerRestartedReconnects(t *testing.T) {
	start := func() http.Handler {
		srv := mcp.NewServer(&mcp.Implementation{Name: "memory", Version: "1"}, nil)
		mcp.AddTool(srv, &mcp.Tool{Name: "recall"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil, nil
		})
		return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	}
	var running atomic.Pointer[http.Handler]
	serve := func(h http.Handler) { running.Store(&h) }
	serve(start())
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(*running.Load()).ServeHTTP(w, r)
	}))
	t.Cleanup(hs.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	mgr := mcpclient.Connect(ctx, []mcpclient.ServerSpec{{Name: "local", URL: hs.URL}}, zerolog.Nop())
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.CallTool(ctx, "local", "recall", map[string]any{}); err != nil {
		t.Fatal(err)
	}

	// Down: the call fails, and the next one must not be stuck with it.
	serve(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		_ = c.Close()
	}))
	if _, err := mgr.CallTool(ctx, "local", "recall", map[string]any{}); err == nil {
		t.Fatal("a call to a server that is down succeeded")
	}

	serve(start())

	for i := 0; i < 2; i++ {
		res, err := mgr.CallTool(ctx, "local", "recall", map[string]any{})
		if err != nil {
			t.Fatalf("call %d after the restart: %v", i+1, err)
		}
		if res == nil || res.IsError {
			t.Fatalf("call %d after the restart: %+v", i+1, res)
		}
	}
}

// restartableServer serves recall (read-only) and remember (a write) and
// counts how many times each ran. restart replaces it with a fresh server
// that has forgotten its sessions, as a restarted server would.
type restartableServer struct {
	running  atomic.Pointer[http.Handler]
	remember atomic.Int32
	recall   atomic.Int32
	other    atomic.Int32
}

func (s *restartableServer) restart() {
	srv := mcp.NewServer(&mcp.Implementation{Name: "memory", Version: "1"}, nil)
	ok := func(text string) *mcp.CallToolResult {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}
	}
	mcp.AddTool(srv, &mcp.Tool{Name: "remember"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
		s.remember.Add(1)
		return ok("saved"), nil, nil
	})
	mcp.AddTool(srv, &mcp.Tool{Name: "recall"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
		s.recall.Add(1)
		return ok("notes"), nil, nil
	})
	mcp.AddTool(srv, &mcp.Tool{Name: "update_code_graph"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
		s.other.Add(1)
		return ok("updated"), nil, nil
	})
	var h http.Handler = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	s.running.Store(&h)
}

func (s *restartableServer) down() {
	var h http.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		_ = c.Close()
	})
	s.running.Store(&h)
}

func startRestartable(t *testing.T) (*restartableServer, *mcpclient.Manager, context.Context) {
	s := &restartableServer{}
	s.restart()
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(*s.running.Load()).ServeHTTP(w, r)
	}))
	t.Cleanup(hs.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	mgr := mcpclient.Connect(ctx, []mcpclient.ServerSpec{{Name: "local", URL: hs.URL}}, zerolog.Nop())
	t.Cleanup(func() { _ = mgr.Close() })
	return s, mgr, ctx
}

// restartAfterACall runs remember once, takes the server down for one call,
// and brings it back with a new server.
func restartAfterACall(t *testing.T, s *restartableServer, mgr *mcpclient.Manager, ctx context.Context) {
	t.Helper()
	if _, err := mgr.CallTool(ctx, "local", "remember", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	s.down()
	if _, err := mgr.CallTool(ctx, "local", "recall", map[string]any{}); err == nil {
		t.Fatal("a call to a server that is down succeeded")
	}
	s.restart()
}

// A write tool is not sent again after the reconnect: the server may have
// run it before the connection dropped. The client still reconnects, so the
// next call works.
func TestAWriteCallAfterTheServerRestartedIsNotRepeated(t *testing.T) {
	s, mgr, ctx := startRestartable(t)
	restartAfterACall(t, s, mgr, ctx)

	if _, err := mgr.CallTool(ctx, "local", "remember", map[string]any{}); err == nil {
		t.Fatal("remember was repeated after the reconnect")
	}
	if n := s.remember.Load(); n != 1 {
		t.Fatalf("remember ran %d times, want 1 (not sent again)", n)
	}

	if _, err := mgr.CallTool(ctx, "local", "remember", map[string]any{}); err != nil {
		t.Fatalf("the call after the reconnect: %v", err)
	}
	if n := s.remember.Load(); n != 2 {
		t.Fatalf("remember ran %d times, want 2", n)
	}
}

// A read-only tool is sent again after the reconnect, so its caller does not
// see the lost session.
func TestAReadOnlyCallAfterTheServerRestartedIsRepeated(t *testing.T) {
	s, mgr, ctx := startRestartable(t)
	restartAfterACall(t, s, mgr, ctx)

	res, err := mgr.CallTool(ctx, "local", "recall", map[string]any{})
	if err != nil {
		t.Fatalf("recall after the restart: %v", err)
	}
	if res == nil || res.IsError {
		t.Fatalf("recall after the restart: %+v", res)
	}
	if n := s.recall.Load(); n != 1 {
		t.Fatalf("recall ran %d times on the new server, want 1", n)
	}
}

// A tool that is not known to be read-only is treated like a write.
func TestAnUnknownCallAfterTheServerRestartedIsNotRepeated(t *testing.T) {
	s, mgr, ctx := startRestartable(t)
	restartAfterACall(t, s, mgr, ctx)

	if _, err := mgr.CallTool(ctx, "local", "update_code_graph", map[string]any{}); err == nil {
		t.Fatal("update_code_graph was repeated after the reconnect")
	}
	if n := s.other.Load(); n != 0 {
		t.Fatalf("update_code_graph ran %d times on the new server, want 0", n)
	}
	// The reconnect still happened: the next call works.
	if _, err := mgr.CallTool(ctx, "local", "update_code_graph", map[string]any{}); err != nil {
		t.Fatalf("the call after the reconnect: %v", err)
	}
}
