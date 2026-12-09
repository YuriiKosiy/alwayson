package durable

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/adk/v2/model"

	"github.com/triageagent-dev/alwayson/internal/matrix"
)

type event struct {
	id, room, sender string
	content          map[string]any
}

// homeserver keeps rooms and messages the way the client uses them.
type homeserver struct {
	mu     sync.Mutex
	events []event
}

func (h *homeserver) say(room, sender, body string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, event{id: fmt.Sprintf("$%d", len(h.events)), room: room, sender: sender, content: map[string]any{"msgtype": "m.text", "body": body}})
}

func (h *homeserver) in(room string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, e := range h.events {
		if e.room == room {
			out = append(out, matrix.Localpart(e.sender)+": "+e.content["body"].(string))
		}
	}
	return out
}

func (h *homeserver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reply := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	path := strings.TrimPrefix(r.URL.Path, "/_matrix/client/v3")
	user := r.URL.Query().Get("user_id")
	var body map[string]any
	raw, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(raw, &body)
	parts := strings.Split(strings.Trim(path, "/"), "/")
	switch {
	case strings.HasPrefix(path, "/directory/room/"):
		alias, _, _ := strings.Cut(strings.TrimPrefix(path, "/directory/room/#"), ":")
		reply(map[string]string{"room_id": "!" + alias})
	case len(parts) == 5 && parts[2] == "send":
		h.mu.Lock()
		id := fmt.Sprintf("$%d", len(h.events))
		h.events = append(h.events, event{id: id, room: parts[1], sender: user, content: body})
		h.mu.Unlock()
		reply(map[string]string{"event_id": id})
	case len(parts) == 3 && parts[2] == "messages":
		h.mu.Lock()
		var chunk []map[string]any
		for i := len(h.events) - 1; i >= 0; i-- {
			if e := h.events[i]; e.room == parts[1] {
				chunk = append(chunk, map[string]any{"event_id": e.id, "type": "m.room.message", "sender": e.sender, "content": e.content})
			}
		}
		h.mu.Unlock()
		reply(map[string]any{"chunk": chunk})
	default:
		reply(map[string]any{})
	}
}

// reader answers with what it was told, so a test can see what reached it.
type reader struct {
	hs    *homeserver
	task  string
	calls int
}

func (m *reader) Name() string { return fake }

func (m *reader) GenerateContent(_ context.Context, req *model.LLMRequest, _ bool) iter.Seq2[*model.LLMResponse, error] {
	var heard []string
	for _, c := range req.Contents {
		for _, p := range c.Parts {
			if p.Text != "" {
				heard = append(heard, p.Text)
			}
		}
	}
	return func(yield func(*model.LLMResponse, error) bool) {
		m.task = heard[0]
		m.calls++
		for _, h := range heard {
			if said, ok := strings.CutPrefix(h, "Message from operator: "); ok && m.calls > 3 {
				yield(text("root cause found; you said: "+said), nil)
				return
			}
		}
		// A person writes while the spot is working.
		if m.calls == 1 {
			m.hs.say("!bus-rca", "@operator:abox", "look at the registry")
		}
		yield(call("report_progress", map[string]any{"note": fmt.Sprintf("guess %d", m.calls), "hypothesis": true}), nil)
	}
}

func TestLeaderAndSpotTalkInTheRoom(t *testing.T) {
	hs := &homeserver{}
	srv := httptest.NewServer(hs)
	defer srv.Close()
	client := &matrix.Client{Base: srv.URL, ServerName: "abox", Token: "t"}

	var s testsuite.WorkflowTestSuite
	e := s.NewTestWorkflowEnvironment()
	llm := &reader{hs: hs}
	acts, err := googleadk.NewActivities(googleadk.Config{
		Models: map[string]googleadk.ModelFactory{fake: func(context.Context, string) (model.LLM, error) { return llm, nil }},
	})
	require.NoError(t, err)
	acts.Register(e)
	e.RegisterActivity(&LeaderActivities{matrix: client, o: Options{MatrixOperator: "operator"}})
	(&spotRoom{m: client, user: "spot-" + roleOf("ao-rca-1"), operator: "operator"}).register(e.RegisterActivityWithOptions)
	e.RegisterWorkflowWithOptions((&spotHost{}).Run, workflow.RegisterOptions{Name: SpotWorkflowName})
	e.RegisterWorkflow(RCAWorkflow)
	spawns(e)
	remembers(e)

	e.ExecuteWorkflow(RCAWorkflow, RCARequest{Subject: "web is down", Namespace: "demo", Model: fake})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "root cause found; you said: look at the registry", r.Text, "the leader read the answer in the room")
	require.Contains(t, llm.task, "web is down", "the spot read its task in the room")

	room := hs.in("!bus-rca")
	require.Equal(t, []string{
		"alwayson: Task: web is down [default-test-workflow-id]",
		"operator: look at the registry",
		"spot-rca: First guess: guess 1",
		"spot-rca: root cause found; you said: look at the registry",
	}, room, "four lines: the task, the person, one guess, the answer")
	require.NotContains(t, strings.Join(hs.in("!alwayson"), "\n"), "spot-", "spots stay out of the team room")
}
