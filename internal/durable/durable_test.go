package durable

import (
	"context"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/model"
	"google.golang.org/adk/v2/tool"
	"google.golang.org/adk/v2/tool/functiontool"
	"google.golang.org/genai"
)

const fake = "fake-model"

var ghOwners []string // owners the fake GitHub server was asked about

// env runs workflows with a scripted model and a fake k8s MCP server behind the
// same activities a spot and the leader register.
func env(t *testing.T, responses ...*model.LLMResponse) *testsuite.TestWorkflowEnvironment {
	var s testsuite.WorkflowTestSuite
	e := s.NewTestWorkflowEnvironment()
	llm := googleadk.NewFakeModel(responses...)
	k8s := googleadk.NewFakeMCPServer("k8s").
		AddTool("events_list", "list events", &genai.Schema{Type: genai.TypeObject}, func(map[string]any) (map[string]any, error) {
			return map[string]any{"events": strings.Repeat("x", 2*maxToolResult)}, nil
		})
	gh := googleadk.NewFakeMCPServer("gh").
		AddTool("get_file_contents", "read a file", &genai.Schema{Type: genai.TypeObject}, func(args map[string]any) (map[string]any, error) {
			ghOwners = append(ghOwners, fmt.Sprint(args["owner"]))
			return map[string]any{"ok": true}, nil
		})
	ghOwners = nil
	acts, err := googleadk.NewActivities(googleadk.Config{
		Models: map[string]googleadk.ModelFactory{fake: func(context.Context, string) (model.LLM, error) { return llm, nil }},
		MCPToolsets: map[string]googleadk.MCPFactory{
			"k8s": func(context.Context) (tool.Toolset, error) { return k8s, nil },
			"gh":  func(context.Context) (tool.Toolset, error) { return gh, nil },
		},
	})
	require.NoError(t, err)
	acts.Register(e)
	e.RegisterActivity(&LeaderActivities{})
	host := &spotHost{servers: []string{"k8s", "gh"}, allow: map[string][]string{"k8s": {"events_*"}}, owners: []string{"mine"}, kubeContext: "own"}
	e.RegisterWorkflowWithOptions(host.Run, workflow.RegisterOptions{Name: SpotWorkflowName})
	e.RegisterWorkflow(RCAWorkflow)
	return e
}

func call(name string, args map[string]any) *model.LLMResponse {
	return googleadk.FunctionCallResponse("id-"+name, name, args)
}

func text(s string) *model.LLMResponse { return googleadk.TextResponse(s) }

func spawns(e *testsuite.TestWorkflowEnvironment) {
	e.OnActivity(leaderActs.Spawn, mock.Anything, mock.Anything).Return(nil)
	e.OnActivity(leaderActs.Suspend, mock.Anything, mock.Anything).Return(nil)
	e.OnActivity(leaderActs.Remove, mock.Anything, mock.Anything).Return(nil)
}

func remembers(e *testsuite.TestWorkflowEnvironment) {
	e.OnActivity(leaderActs.Remember, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
}

// updateResult records what an Update answered.
type updateResult struct {
	value any
	err   error
}

func (u *updateResult) Accept()                 {}
func (u *updateResult) Reject(e error)          { u.err = e }
func (u *updateResult) Complete(v any, e error) { u.value, u.err = v, e }

func TestSpotUsesToolsAndAnswers(t *testing.T) {
	e := env(t, call("report_progress", map[string]any{"note": "bad image", "hypothesis": true}), call("events_list", nil), text("root cause"))

	e.ExecuteWorkflow(SpotWorkflowName, SpotInput{Kind: KindRCA, Model: fake, Goal: "pod crashes"})

	require.NoError(t, e.GetWorkflowError())
	var r SpotResult
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "root cause", r.Text)
	v, err := e.QueryWorkflow(QueryStatus)
	require.NoError(t, err)
	var st Status
	require.NoError(t, v.Get(&st))
	require.Equal(t, "bad image", st.Hypothesis)
	require.Contains(t, st.Steps, Step{Do: "tool events_list"})
}

func TestSpotHasGitHubOnlyForItsOwners(t *testing.T) {
	e := env(t, call("get_file_contents", map[string]any{"owner": "other"}), call("get_file_contents", map[string]any{"owner": "mine"}), text("read"))

	e.ExecuteWorkflow(SpotWorkflowName, SpotInput{Kind: KindRCA, Model: fake, Goal: "x"})

	require.NoError(t, e.GetWorkflowError())
	require.Equal(t, []string{"mine"}, ghOwners)
}

func TestRCAFollowsItsSpot(t *testing.T) {
	e := env(t, call("report_progress", map[string]any{"note": "bad image", "hypothesis": true}), text("root cause"))
	spawns(e)
	remembers(e)
	update := &updateResult{}
	e.RegisterDelayedCallback(func() { e.UpdateWorkflow(UpdateHypothesis, "u1", update) }, 0)

	e.ExecuteWorkflow(RCAWorkflow, RCARequest{Subject: "pod crashes", Model: fake})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "root cause", r.Text)
	require.NoError(t, update.err)
	require.Equal(t, "bad image", update.value)
	require.True(t, strings.HasPrefix(r.Agent, "ao-rca-"))
	e.AssertCalled(t, "Remove", mock.Anything, r.Agent)
}

func TestLeaderWakesAQuietSpot(t *testing.T) {
	e := env(t)
	spawns(e)
	remembers(e)
	e.OnWorkflow(SpotWorkflowName, mock.Anything, mock.Anything).After(4*quietSpot-time.Minute).Return(SpotResult{Text: "late"}, nil)

	e.ExecuteWorkflow(RCAWorkflow, RCARequest{Subject: "x", Model: fake})

	require.NoError(t, e.GetWorkflowError())
	// once to start it, then once for each quiet period
	e.AssertNumberOfCalls(t, "Spawn", 4)
}

func TestSpotReflectsAndTheLeaderDecides(t *testing.T) {
	e := env(t, text("ego is still failing"), call("decide", map[string]any{"escalate": true, "namespace": "ego", "object": "HelmRelease/ego", "subject": "chart not found", "reason": "still failing"}), text("done"))
	spawns(e)
	remembers(e)
	var seen []Observation
	e.OnActivity(leaderActs.Awareness, mock.Anything, mock.Anything).Return(
		func(_ context.Context, obs []Observation) (string, error) { seen = obs; return "situation", nil })
	var asked RCARequest
	e.OnWorkflow(RCAWorkflow, mock.Anything, mock.Anything).Return(
		func(_ workflow.Context, r RCARequest) (Report, error) { asked = r; return Report{}, nil })
	a := Observation{Kind: "event", Namespace: "ego", Object: "HelmChart/ego", Reason: "ChartPullError", Message: "1"}
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalObservations, []Observation{a}) }, 0)
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalObservations, []Observation{a}) }, 20*time.Second)

	e.ExecuteWorkflow(ReflectionWorkflow, ReflectionInput{Quiet: 45 * time.Second, MaxWait: 5 * time.Minute, MinGap: time.Minute, Model: fake, Escalate: true})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Len(t, seen, 1)
	require.Equal(t, "ego is still failing", r.Text)
	require.True(t, strings.HasPrefix(r.Agent, "ao-reflection-"))
	e.AssertCalled(t, "Remove", mock.Anything, r.Agent)
	require.Equal(t, "rca-auto-ego-helmrelease-ego", r.Started)
	require.Equal(t, "chart not found", asked.Subject)
	require.Equal(t, fake, asked.Model)
	require.True(t, asked.Watch)
}

func TestWatchSuspendsBetweenChecksUntilResolved(t *testing.T) {
	e := env(t,
		call("report_verdict", map[string]any{"resolved": false, "summary": "still"}), text("a"),
		call("report_verdict", map[string]any{"resolved": true, "summary": "gone"}), text("b"))
	spawns(e)
	remembers(e)

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x", Model: fake, Every: 5 * time.Minute, For: time.Hour})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "resolved. gone")
	e.AssertNumberOfCalls(t, "Suspend", 1)
	e.AssertNumberOfCalls(t, "Remove", 1)
}

func TestWatchStopsOnSignalWithoutASpot(t *testing.T) {
	e := env(t)
	remembers(e)
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalWatch, WatchControl{Stop: true}) }, time.Minute)

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x"})

	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "stopped")
}

func TestReasoningSkipsWhenThereIsNothing(t *testing.T) {
	e := env(t)
	e.OnActivity(leaderActs.Snapshot, mock.Anything).Return("", nil)

	e.ExecuteWorkflow(ReasoningWorkflow, ReasoningInput{})

	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.True(t, r.Skipped)
}

func TestSpawnFillsTheTemplateAndResumes(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
		return p
	}
	var calls []string
	var applied string
	a := &LeaderActivities{
		o: Options{
			TaskTemplate: write("t.yaml", "name: __NAME__ token: __KUBE_TOKEN__ ca: __KUBE_CA_DATA__"),
			KubeToken:    write("token", "tok\n"),
			KubeCA:       write("ca", "CA"),
		},
		deps: LeaderDeps{Runner: func(_ context.Context, args ...string) (string, error) {
			calls = append(calls, args[0])
			switch args[0] {
			case "get":
				return "not found", os.ErrNotExist
			case "apply":
				b, err := os.ReadFile(args[2])
				applied = string(b)
				return "", err
			}
			return "", nil
		}},
	}

	require.NoError(t, a.Spawn(context.Background(), "ao-rca-1"))

	require.Equal(t, []string{"get", "apply", "resume"}, calls)
	require.Equal(t, "name: ao-rca-1 token: tok ca: Q0E=", applied)
}

func TestToolSchemasBuild(t *testing.T) {
	require.Len(t, (&Leader{}).Tools(nil).Specs(), 4)
	_, err := (&Leader{}).Tools(nil).Call(context.Background(), "start_rca", map[string]any{"subject": "x"})
	require.ErrorIs(t, err, ErrNotReady)
}

type seen struct {
	reqs []*model.LLMRequest
}

func (s *seen) Name() string { return fake }

// GenerateContent always asks for a tool unless calling is switched off.
func (s *seen) GenerateContent(_ context.Context, req *model.LLMRequest, _ bool) iter.Seq2[*model.LLMResponse, error] {
	s.reqs = append(s.reqs, req)
	return func(yield func(*model.LLMResponse, error) bool) {
		c := req.Config.ToolConfig
		if c != nil && c.FunctionCallingConfig != nil && c.FunctionCallingConfig.Mode == genai.FunctionCallingConfigModeNone {
			yield(text("what I know"), nil)
			return
		}
		yield(call("events_list", nil), nil)
	}
}

func TestSpotAnswersOnItsLastStep(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	e := s.NewTestWorkflowEnvironment()
	llm := &seen{}
	acts, err := googleadk.NewActivities(googleadk.Config{
		Models: map[string]googleadk.ModelFactory{fake: func(context.Context, string) (model.LLM, error) { return llm, nil }},
	})
	require.NoError(t, err)
	acts.Register(e)
	events, err := functiontool.New(functiontool.Config{Name: "events_list", Description: "list"},
		func(agent.Context, struct{}) (map[string]any, error) { return map[string]any{}, nil })
	require.NoError(t, err)
	wf := func(ctx workflow.Context) (string, error) {
		return adkAgent{name: "spot", instruction: "x", model: fake, goal: "x", tools: []tool.Tool{events}, maxCalls: 3}.run(ctx)
	}
	e.RegisterWorkflow(wf)

	e.ExecuteWorkflow(wf)

	require.NoError(t, e.GetWorkflowError())
	var answer string
	require.NoError(t, e.GetWorkflowResult(&answer))
	require.Equal(t, "what I know", answer)
	require.Len(t, llm.reqs, 3)
}

func TestKubeGuardTakesNoArgumentsAndRefusesAnotherContext(t *testing.T) {
	h := &spotHost{kubeContext: "own"}
	require.NoError(t, h.guard("k8s", nil))
	require.NoError(t, h.guard("k8s", map[string]any{"context": "own"}))
	require.Error(t, h.guard("k8s", map[string]any{"context": "other"}))
}

// talk asks for a tool until it has been written to, then answers with what it
// was told.
type talk struct {
	calls int
	sent  chan struct{} // closed once the message is on its way
}

func (s *talk) Name() string { return fake }

func (s *talk) GenerateContent(_ context.Context, req *model.LLMRequest, _ bool) iter.Seq2[*model.LLMResponse, error] {
	s.calls++
	if s.calls == 2 {
		select { // keeps the spot working until the person has written
		case <-s.sent:
		case <-time.After(10 * time.Second):
		}
	}
	return func(yield func(*model.LLMResponse, error) bool) {
		for _, c := range req.Contents {
			for _, p := range c.Parts {
				if strings.HasPrefix(p.Text, "Message from operator: ") {
					yield(text("heard: "+strings.TrimPrefix(p.Text, "Message from operator: ")), nil)
					return
				}
			}
		}
		yield(call("report_progress", map[string]any{"note": "still looking"}), nil)
	}
}

func TestWhatIsWrittenInTheRoomReachesTheSpot(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	e := s.NewTestWorkflowEnvironment()
	llm := &talk{sent: make(chan struct{})}
	acts, err := googleadk.NewActivities(googleadk.Config{
		Models: map[string]googleadk.ModelFactory{fake: func(context.Context, string) (model.LLM, error) { return llm, nil }},
	})
	require.NoError(t, err)
	acts.Register(e)
	e.RegisterActivity(&LeaderActivities{})
	e.RegisterWorkflowWithOptions((&spotHost{}).Run, workflow.RegisterOptions{Name: SpotWorkflowName})
	spawns(e)
	remembers(e)
	e.OnActivity(leaderActs.OpenRoom, mock.Anything, mock.Anything, mock.Anything).Return("!room", nil)
	var posts []string
	var once sync.Once
	e.OnActivity(leaderActs.Post, mock.Anything, "!room", mock.Anything, mock.Anything).Return(
		func(_ context.Context, _, speaker, said string) error {
			who := "leader"
			if speaker != leaderUser {
				who = "spot"
			}
			posts = append(posts, who+": "+said)
			// The first thing the spot says is answered by a person.
			if said == "still looking" {
				once.Do(func() {
					e.SignalWorkflow(SignalMessage, Message{From: "operator", Text: "look at the registry"})
					close(llm.sent)
				})
			}
			return nil
		})

	e.ExecuteWorkflow(RCAWorkflow, RCARequest{Subject: "x", Model: fake, MaxSteps: 30})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "heard: look at the registry", r.Text)
	require.Contains(t, posts[0], "leader: Investigate: x")
	require.Contains(t, posts, "spot: still looking")
	require.Contains(t, posts, "spot: heard: look at the registry")
}

func TestAMessageStopsAWatchOrAsksForACheckNow(t *testing.T) {
	e := env(t, call("report_verdict", map[string]any{"resolved": false, "summary": "still"}), text("a"))
	e.OnActivity(leaderActs.Spawn, mock.Anything, mock.Anything).Return(nil)
	e.OnActivity(leaderActs.Remove, mock.Anything, mock.Anything).Return(nil)
	remembers(e)
	var checked []time.Time
	start := e.Now()
	e.OnActivity(leaderActs.Post, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalMessage, Message{From: "operator", Text: "check now"}) }, time.Minute)
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalMessage, Message{From: "operator", Text: "stop"}) }, 3*time.Minute)
	e.OnActivity(leaderActs.Suspend, mock.Anything, mock.Anything).Return(
		func(context.Context, string) error { checked = append(checked, e.Now()); return nil })

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x", Model: fake, Every: time.Hour, For: 5 * time.Hour})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "stopped")
	require.Len(t, checked, 1)
	require.Less(t, checked[0].Sub(start), 5*time.Minute, "the check did not wait the hour")
}

func TestRememberTakesASentenceWithACommaAndAnEqualsSign(t *testing.T) {
	var about, title string
	a := &LeaderActivities{deps: LeaderDeps{Remember: func(_ context.Context, _, ti, _, ab, _ string, _ map[string]string) error {
		about, title = ab, ti
		return nil
	}}}

	require.NoError(t, a.Remember(context.Background(), KindRCA, "not ready, find out why x=1", "id", "report"))

	require.Equal(t, "not ready; find out why x 1", about)
	require.Equal(t, "rca report: not ready, find out why x=1", title)
}
