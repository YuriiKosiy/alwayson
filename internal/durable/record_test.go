//go:build record

// Records the histories that TestRunningJobsSurviveAnUpgrade replays. Run it on
// the code that is deployed, before changing a workflow:
//
//	go test -tags record -run TestRecordHistories ./internal/durable
//
// Everything in them is made up: a fake model, fake tools and fake activities.
package durable

import (
	"context"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/adk/v2/model"
	"google.golang.org/adk/v2/tool"
	"google.golang.org/genai"
)

type scripted struct{ checks atomic.Int32 }

func (s *scripted) Name() string { return fake }

func (s *scripted) GenerateContent(_ context.Context, req *model.LLMRequest, _ bool) iter.Seq2[*model.LLMResponse, error] {
	system := ""
	if req.Config != nil && req.Config.SystemInstruction != nil {
		for _, p := range req.Config.SystemInstruction.Parts {
			system += p.Text
		}
	}
	answered := false
	for _, c := range req.Contents {
		for _, p := range c.Parts {
			answered = answered || p.FunctionResponse != nil
		}
	}
	return func(yield func(*model.LLMResponse, error) bool) {
		switch {
		case answered:
			yield(googleadk.TextResponse("made-up finding"), nil)
		case strings.Contains(system, "the leader of"):
			yield(googleadk.FunctionCallResponse("d", "decide", map[string]any{"escalate": false, "namespace": "demo", "object": "Deployment/web", "subject": "web is down", "reason": "it passed"}), nil)
		case strings.Contains(system, "whether a known problem"):
			yield(googleadk.FunctionCallResponse("v", "report_verdict", map[string]any{"resolved": s.checks.Add(1) > 1, "summary": "made-up check"}), nil)
		default:
			yield(googleadk.FunctionCallResponse("e", "events_list", map[string]any{}), nil)
		}
	}
}

type stubs struct {
	spawn func(string) error
}

func (s *stubs) Spawn(_ context.Context, name string) error { return s.spawn(name) }
func (s *stubs) Suspend(context.Context, string) error      { return nil }
func (s *stubs) Remove(context.Context, string) error       { return nil }
func (s *stubs) Remember(context.Context, string, string, string, string) error {
	return nil
}
func (s *stubs) Snapshot(context.Context) (string, error) { return "one made-up warning", nil }
func (s *stubs) Awareness(context.Context, []Observation) (string, error) {
	return "made-up situation", nil
}
func (s *stubs) OpenRoom(context.Context, string, string) (string, error) { return "!room", nil }
func (s *stubs) Post(context.Context, string, string, string) error       { return nil }
func (s *stubs) Ask(context.Context, string, string, string, string) (string, error) {
	return "$task", nil
}
func (s *stubs) Answer(context.Context, string, string) (string, error) {
	return "made-up answer", nil
}
func (s *stubs) Check(context.Context, string, string) (Health, error) {
	return Health{Known: true, Healthy: true, Detail: "made up"}, nil
}

func TestRecordHistories(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{LogLevel: "error", ClientOptions: &client.Options{Identity: "recorder"}})
	require.NoError(t, err)
	defer func() { _ = srv.Stop() }()
	c := srv.Client()

	llm := &scripted{}
	newPlugin := func() worker.Plugin {
		k8s := googleadk.NewFakeMCPServer("k8s").AddTool("events_list", "list events", &genai.Schema{Type: genai.TypeObject},
			func(map[string]any) (map[string]any, error) { return map[string]any{"events": "none"}, nil })
		p, err := googleadk.NewPlugin(googleadk.Config{
			Models:      map[string]googleadk.ModelFactory{fake: func(context.Context, string) (model.LLM, error) { return llm, nil }},
			MCPToolsets: map[string]googleadk.MCPFactory{"k8s": func(context.Context) (tool.Toolset, error) { return k8s, nil }},
		})
		require.NoError(t, err)
		return p
	}
	var mu sync.Mutex
	spots := map[string]worker.Worker{}
	spawn := func(name string) error {
		mu.Lock()
		defer mu.Unlock()
		if spots[name] != nil {
			return nil
		}
		w := worker.New(c, name, worker.Options{Plugins: []worker.Plugin{newPlugin()}})
		host := &spotHost{servers: []string{"k8s"}}
		w.RegisterWorkflowWithOptions(host.Run, workflow.RegisterOptions{Name: SpotWorkflowName})
		spots[name] = w
		return w.Start()
	}
	leader := worker.New(c, LeaderQueue, worker.Options{Plugins: []worker.Plugin{newPlugin()}})
	leader.RegisterWorkflow(RCAWorkflow)
	leader.RegisterWorkflow(ReflectionWorkflow)
	leader.RegisterWorkflow(ReasoningWorkflow)
	leader.RegisterWorkflow(WatchWorkflow)
	leader.RegisterActivity(&stubs{spawn: spawn})
	require.NoError(t, leader.Start())
	defer leader.Stop()

	host, err := os.Hostname()
	require.NoError(t, err)
	save := func(name, id string) {
		h := &historypb.History{}
		it := c.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, e)
		}
		raw, err := temporalproto.CustomJSONMarshalOptions{}.Marshal(h)
		require.NoError(t, err)
		s := strings.ReplaceAll(string(raw), host, "host") // sticky queue names carry it
		require.NoError(t, os.MkdirAll("testdata/histories", 0o755))
		require.NoError(t, os.WriteFile(filepath.Join("testdata/histories", name+".json"), []byte(s), 0o644))
	}
	run := func(id string, wf any, args any) client.WorkflowRun {
		r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: LeaderQueue}, wf, args)
		require.NoError(t, err)
		return r
	}

	rca := run("rec-rca", RCAWorkflow, RCARequest{Subject: "web is down", Namespace: "demo", Model: fake, Watch: true, Every: 30 * time.Second, For: 5 * time.Minute})
	time.Sleep(15 * time.Second) // investigating is over, the watch waits
	save("rca-watching", "rec-rca")
	save("watch-waiting", "watch-rec-rca")
	require.NoError(t, rca.Get(ctx, nil))
	save("rca-done", "rec-rca")
	save("watch-done", "watch-rec-rca")

	asked := run("rec-asked", RCAWorkflow, RCARequest{Subject: "api is slow", Model: fake})
	require.NoError(t, c.SignalWorkflow(ctx, "rec-asked", "", SignalMessage, Message{From: "operator", Text: "look at the database"}))
	require.NoError(t, asked.Get(ctx, nil))
	save("rca-with-message", "rec-asked")

	refl, err := c.SignalWithStartWorkflow(ctx, "rec-reflection", SignalObservations, []Observation{{Kind: "event", Namespace: "demo", Object: "Pod/web", Reason: "BackOff", Message: "made up"}},
		client.StartWorkflowOptions{ID: "rec-reflection", TaskQueue: LeaderQueue}, ReflectionWorkflow,
		ReflectionInput{Model: fake, Quiet: time.Second, MaxWait: 5 * time.Second, MinGap: time.Second, Escalate: true})
	require.NoError(t, err)
	require.NoError(t, refl.Get(ctx, nil))
	save("reflection", "rec-reflection")

	reason := run("rec-reasoning", ReasoningWorkflow, ReasoningInput{Model: fake})
	require.NoError(t, reason.Get(ctx, nil))
	save("reasoning", "rec-reasoning")
}
