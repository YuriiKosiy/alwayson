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
func TestACallAfterTheServerRestartedReconnects(t *testing.T) {
	start := func() http.Handler {
		srv := mcp.NewServer(&mcp.Implementation{Name: "memory", Version: "1"}, nil)
		mcp.AddTool(srv, &mcp.Tool{Name: "ping"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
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
	if _, err := mgr.CallTool(ctx, "local", "ping", map[string]any{}); err != nil {
		t.Fatal(err)
	}

	// Down: the call fails, and the next one must not be stuck with it.
	serve(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		_ = c.Close()
	}))
	if _, err := mgr.CallTool(ctx, "local", "ping", map[string]any{}); err == nil {
		t.Fatal("a call to a server that is down succeeded")
	}

	serve(start())

	for i := 0; i < 2; i++ {
		res, err := mgr.CallTool(ctx, "local", "ping", map[string]any{})
		if err != nil {
			t.Fatalf("call %d after the restart: %v", i+1, err)
		}
		if res == nil || res.IsError {
			t.Fatalf("call %d after the restart: %+v", i+1, res)
		}
	}
}
