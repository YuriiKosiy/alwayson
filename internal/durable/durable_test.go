package durable

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"iter"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	axv1 "github.com/google/ax/pkg/apis/v1alpha1"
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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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
	e := env(t, call("decide", map[string]any{"reflect": true, "reason": "cannot tell"}), text("ok"), text("ego is still failing"), call("decide", map[string]any{"escalate": true, "namespace": "ego", "object": "HelmRelease/ego", "subject": "chart not found", "reason": "still failing"}), text("done"))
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

func TestTheLeaderDecidesBeforeAnySpot(t *testing.T) {
	e := env(t, call("decide", map[string]any{"escalate": false, "reason": "start-up noise"}), text("ok"))
	e.OnActivity(leaderActs.Awareness, mock.Anything, mock.Anything).Return("situation", nil)
	spawns(e)
	e.RegisterDelayedCallback(func() {
		e.SignalWorkflow(SignalObservations, []Observation{{Kind: "event", Namespace: "d", Object: "Pod/a", Reason: "BackOff"}})
	}, 0)

	e.ExecuteWorkflow(ReflectionWorkflow, ReflectionInput{Quiet: time.Second, MaxWait: time.Minute, MinGap: time.Second, Model: fake, Escalate: true})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "start-up noise", r.Text)
	e.AssertNotCalled(t, "Spawn", mock.Anything, mock.Anything)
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

type fakeTasks struct {
	calls   []string
	applied string
	exists  bool
	busy    int
}

func (f *fakeTasks) State(context.Context, string) (axv1.TaskState, bool, error) {
	return 0, f.exists, nil
}
func (f *fakeTasks) Create(_ context.Context, m []byte) error {
	f.calls, f.applied = append(f.calls, "create"), string(m)
	return nil
}
func (f *fakeTasks) Resume(context.Context, string) error {
	f.calls = append(f.calls, "resume")
	return nil
}
func (f *fakeTasks) Suspend(context.Context, string) error     { return nil }
func (f *fakeTasks) Delete(context.Context, string) error      { return nil }
func (f *fakeTasks) Busy(context.Context, string) (int, error) { return f.busy, nil }

func spawner(t *testing.T, tasks Tasks) *LeaderActivities {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
		return p
	}
	return &LeaderActivities{
		o: Options{
			MaxSpots:     2,
			TaskTemplate: write("t.yaml", "name: __NAME__ token: __KUBE_TOKEN__ ca: __KUBE_CA_DATA__"),
			KubeToken:    write("token", "tok\n"),
			KubeCA:       write("ca", "CA"),
		},
		deps: LeaderDeps{Tasks: tasks},
	}
}

func TestSpawnFillsTheTemplateAndResumes(t *testing.T) {
	tasks := &fakeTasks{}

	require.NoError(t, spawner(t, tasks).Spawn(context.Background(), "ao-rca-1"))

	require.Equal(t, []string{"create", "resume"}, tasks.calls)
	require.Equal(t, "name: ao-rca-1 token: tok ca: Q0E=", tasks.applied)
}

func TestSpawnWaitsWhenEverySpotIsBusyButWakesItsOwn(t *testing.T) {
	full := &fakeTasks{busy: 2}
	require.ErrorContains(t, spawner(t, full).Spawn(context.Background(), "ao-rca-1"), "busy")
	require.Empty(t, full.calls)

	mine := &fakeTasks{busy: 2, exists: true}
	require.NoError(t, spawner(t, mine).Spawn(context.Background(), "ao-watch-1"))
	require.Equal(t, []string{"resume"}, mine.calls)
}

func TestAnUnreachableToolServerIsLeftOut(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	e := s.NewTestWorkflowEnvironment()
	attempts := 0
	llm := googleadk.NewFakeModel(text("answered without them"))
	acts, err := googleadk.NewActivities(googleadk.Config{
		Models: map[string]googleadk.ModelFactory{fake: func(context.Context, string) (model.LLM, error) { return llm, nil }},
		MCPToolsets: map[string]googleadk.MCPFactory{"k8s": func(context.Context) (tool.Toolset, error) {
			attempts++
			return nil, errors.New("connection refused")
		}},
	})
	require.NoError(t, err)
	acts.Register(e)
	e.RegisterWorkflowWithOptions((&spotHost{servers: []string{"k8s"}}).Run, workflow.RegisterOptions{Name: SpotWorkflowName})

	e.ExecuteWorkflow(SpotWorkflowName, SpotInput{Kind: KindRCA, Model: fake, Goal: "x"})

	require.NoError(t, e.GetWorkflowError())
	var r SpotResult
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "answered without them", r.Text)
	require.Equal(t, 3, attempts, "tried a bounded number of times, once")
}

func TestTheClusterHasTheLastWordOnResolved(t *testing.T) {
	e := env(t,
		call("report_verdict", map[string]any{"resolved": true, "summary": "looks fine"}), text("a"),
		call("report_verdict", map[string]any{"resolved": true, "summary": "really fine"}), text("b"))
	spawns(e)
	remembers(e)
	e.OnActivity(leaderActs.Check, mock.Anything, "demo", "Deployment/web").Return(Health{Known: true, Detail: "0 of 1 ready"}, nil).Once()
	e.OnActivity(leaderActs.Check, mock.Anything, "demo", "Deployment/web").Return(Health{Known: true, Healthy: true, Detail: "1 of 1 ready"}, nil)

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x", Namespace: "demo", Object: "Deployment/web", Model: fake, Every: time.Minute, For: time.Hour})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "The cluster agrees: 1 of 1 ready")
	e.AssertNumberOfCalls(t, "Check", 2)
}

func TestANoisyNamespaceDoesNotPushOutAQuietOne(t *testing.T) {
	have := []Observation{{Namespace: "quiet", Object: "Pod/a"}}
	for i := range 100 {
		have = capObservations(have, []Observation{{Namespace: "noisy", Object: fmt.Sprintf("Pod/%d", i)}}, 10)
	}
	require.Len(t, have, 10)
	require.Equal(t, "quiet", have[0].Namespace)
	require.Equal(t, "Pod/99", have[9].Object)
}

func TestTheSameQuestionNamesTheSameJob(t *testing.T) {
	require.Equal(t, rcaID(RCARequest{Subject: "Web is  down", Namespace: "d"}), rcaID(RCARequest{Subject: "web is down", Namespace: "d"}))
	require.NotEqual(t, rcaID(RCARequest{Subject: "web is down"}), rcaID(RCARequest{Subject: "api is down"}))
	require.Equal(t, "rca-auto-demo-deployment-web", rcaID(RCARequest{Subject: "anything", Namespace: "demo", Object: "Deployment/web"}))
}

func TestJudgeReadsTheControllersStatus(t *testing.T) {
	obj := func(kind string, status map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"kind": kind, "metadata": map[string]any{"name": "x"}, "status": status}}
	}
	ready := func(v string) map[string]any {
		return map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": v}}}
	}
	require.True(t, judge(obj("HelmRelease", ready("True"))).Healthy)
	require.True(t, judge(obj("HelmRelease", ready("False"))).Known)
	require.False(t, judge(obj("HelmRelease", ready("False"))).Healthy)
	require.False(t, judge(obj("Deployment", map[string]any{"readyReplicas": int64(0)})).Healthy)
	require.False(t, judge(obj("ConfigMap", map[string]any{})).Known)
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

func TestAFailedCheckDoesNotEndTheWatch(t *testing.T) {
	e := env(t)
	spawns(e)
	remembers(e)
	e.OnActivity(leaderActs.Check, mock.Anything, mock.Anything, mock.Anything).Return(Health{Known: true, Healthy: true, Detail: "ok"}, nil)
	e.OnWorkflow(SpotWorkflowName, mock.Anything, mock.Anything).Return(SpotResult{}, errors.New("model quota")).Once()
	e.OnWorkflow(SpotWorkflowName, mock.Anything, mock.Anything).Return(SpotResult{Resolved: true, Summary: "gone"}, nil)

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x", Model: fake, Every: time.Minute, For: time.Hour})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "resolved. gone")
}

func TestAWatchThatCannotLookGivesUp(t *testing.T) {
	e := env(t)
	spawns(e)
	remembers(e)
	e.OnWorkflow(SpotWorkflowName, mock.Anything, mock.Anything).Return(SpotResult{}, errors.New("model quota"))

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x", Model: fake, Every: time.Minute, For: time.Hour})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "could not be checked")
	e.AssertNumberOfCalls(t, "Suspend", maxFailedChecks-1)
}

func TestNoTracesNoSpend(t *testing.T) {
	status := http.StatusServiceUnavailable
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/traces", r.URL.Path)
		require.Equal(t, "Bearer tok", r.Header.Get("Authorization"))
		w.WriteHeader(status)
	}))
	defer srv.Close()
	t.Setenv("OTLP_TOKEN", "tok")
	tr, err := newTraces(Options{OTLPEndpoint: srv.URL})
	require.NoError(t, err)
	tasks := &fakeTasks{}
	a := spawner(t, tasks)
	a.traces = tr

	require.ErrorContains(t, a.Spawn(context.Background(), "ao-rca-1"), "nothing was spent")
	require.Empty(t, tasks.calls, "no spot is started")

	status, tr.at = http.StatusOK, time.Time{}
	require.NoError(t, a.Spawn(context.Background(), "ao-rca-1"))
	require.Equal(t, []string{"create", "resume"}, tasks.calls)

	_, err = newTraces(Options{})
	require.Error(t, err, "no endpoint, no spend")
}

func TestTheLeaderAnswersASimpleQuestionItself(t *testing.T) {
	var asked string
	l := &Leader{o: Options{Model: "m"}, activities: &LeaderActivities{}, decider: func(_ context.Context, model, _, known, message string) (Front, error) {
		asked = known + "|" + message
		return Front{Answer: "I run " + model + "."}, nil
	}}

	said, err := l.hear(context.Background(), "c", "which model are you running")

	require.NoError(t, err)
	require.Equal(t, "I run m.", said)
	require.Contains(t, asked, "You run model m.")
}

func TestClaudeIdentityIsSignedAndExchangedOnce(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "key.pem")
	require.NoError(t, os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600))
	exchanges, life := 0, 600
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		parts := strings.Split(body["assertion"], ".")
		require.Len(t, parts, 3)
		sig, err := base64.RawURLEncoding.DecodeString(parts[2])
		require.NoError(t, err)
		digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
		require.True(t, ecdsa.Verify(&key.PublicKey, digest[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])))
		claims, err := base64.RawURLEncoding.DecodeString(parts[1])
		require.NoError(t, err)
		require.Contains(t, string(claims), `"sub":"alwayson:leader"`)
		require.Equal(t, "fdrl_x", body["federation_rule_id"])
		exchanges++
		fmt.Fprintf(w, `{"access_token":"tok-%d","expires_in":%d}`, exchanges, life)
	}))
	defer srv.Close()
	a, err := newClaudeAuth(Options{AnthropicKeyFile: file, AnthropicIssuer: "https://i", AnthropicRule: "fdrl_x", AnthropicOrg: "o"})
	require.NoError(t, err)
	a.tokenURL = srv.URL

	for range 3 {
		got, err := a.access(context.Background())
		require.NoError(t, err)
		require.Equal(t, "tok-1", got)
	}
	a.expires = time.Now().Add(time.Minute) // close to its end
	got, err := a.access(context.Background())
	require.NoError(t, err)
	require.Equal(t, "tok-2", got)
}
