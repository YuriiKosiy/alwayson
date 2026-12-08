package durable

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/genai"

	"github.com/triageagent-dev/alwayson/internal/llm"
)

func env(t *testing.T) *testsuite.TestWorkflowEnvironment {
	var s testsuite.WorkflowTestSuite
	e := s.NewTestWorkflowEnvironment()
	e.RegisterActivity(&LeaderActivities{})
	e.RegisterActivity(&AgentActivities{})
	return e
}

func spawns(e *testsuite.TestWorkflowEnvironment) {
	e.OnActivity(leaderActs.Spawn, mock.Anything, mock.Anything).Return(nil)
	e.OnActivity(leaderActs.Remove, mock.Anything, mock.Anything).Return(nil)
}

// updateResult records what an Update answered.
type updateResult struct {
	value any
	err   error
	done  bool
}

func (u *updateResult) Accept()        {}
func (u *updateResult) Reject(e error) { u.err, u.done = e, true }
func (u *updateResult) Complete(v any, e error) {
	u.value, u.err, u.done = v, e, true
}

func TestRCAGivesHypothesisThenInvestigates(t *testing.T) {
	e := env(t)
	spawns(e)
	e.OnActivity(agentActs.CallTool, mock.Anything, mock.Anything, mock.Anything).Return(map[string]any{"ok": true}, nil)
	turn := 0
	e.OnActivity(agentActs.Generate, mock.Anything, mock.Anything).Return(
		func(_ context.Context, in GenerateInput) (GenerateOutput, error) {
			turn++
			switch turn {
			case 1:
				require.False(t, in.WithTools)
				return GenerateOutput{Text: "first guess"}, nil
			case 2:
				return GenerateOutput{Calls: []llm.ToolCall{{ID: "1", Name: "k8s_pods_log"}}, Raw: json.RawMessage(`{"role":"model"}`)}, nil
			default:
				require.Len(t, in.Turns, 3) // question, the model's call, the result
				return GenerateOutput{Text: "root cause"}, nil
			}
		})
	var saved string
	e.OnActivity(leaderActs.Remember, mock.Anything, KindRCA, "pod crashes", mock.Anything, mock.Anything).Return(
		func(_ context.Context, _, _, _, text string) error { saved = text; return nil })
	update := &updateResult{}
	e.RegisterDelayedCallback(func() { e.UpdateWorkflow(UpdateHypothesis, "u1", update) }, 0)

	e.ExecuteWorkflow(RCAWorkflow, RCARequest{Subject: "pod crashes", Namespace: "default"})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "root cause", r.Text)
	require.Equal(t, "root cause", saved)
	require.True(t, update.done)
	require.NoError(t, update.err)
	require.Equal(t, "first guess", update.value)
	require.True(t, strings.HasPrefix(r.Agent, "ao-rca-"))
	e.AssertCalled(t, "Remove", mock.Anything, r.Agent)
}

func TestRCARemovesTheAgentWhenTheModelRefuses(t *testing.T) {
	e := env(t)
	spawns(e)
	e.OnActivity(agentActs.CallTool, mock.Anything, mock.Anything, mock.Anything).Return(map[string]any{}, nil)
	e.OnActivity(agentActs.Generate, mock.Anything, mock.Anything).Return(
		GenerateOutput{}, temporal.NewNonRetryableApplicationError("model refused the call: bad key", "ModelRefused", nil)).Once()

	e.ExecuteWorkflow(RCAWorkflow, RCARequest{Subject: "x"})

	require.ErrorContains(t, e.GetWorkflowError(), "bad key")
	e.AssertCalled(t, "Remove", mock.Anything, mock.Anything)
}

func TestReflectionTurnsABurstIntoOneRun(t *testing.T) {
	e := env(t)
	spawns(e)
	runs, prompt := 0, ""
	e.OnActivity(agentActs.Generate, mock.Anything, mock.Anything).Return(
		func(_ context.Context, in GenerateInput) (GenerateOutput, error) {
			runs++
			prompt = in.Turns[0].Text
			return GenerateOutput{Text: "noise"}, nil
		})
	e.OnActivity(leaderActs.Remember, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	a := Observation{Kind: "event", Namespace: "a", Object: "Pod/x", Reason: "BackOff", Message: "1"}
	b := Observation{Kind: "event", Namespace: "b", Object: "Pod/y", Reason: "Failed", Message: "2"}
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalObservations, []Observation{a}) }, 0)
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalObservations, []Observation{a, b}) }, 20*time.Second)

	e.ExecuteWorkflow(ReflectionWorkflow, ReflectionInput{Quiet: 45 * time.Second, MaxWait: 5 * time.Minute, MinGap: time.Minute})

	require.NoError(t, e.GetWorkflowError())
	require.Equal(t, 1, runs)
	require.Equal(t, 1, strings.Count(prompt, "Pod/x"))
	require.Contains(t, prompt, "Pod/y")
}

func TestReasoningSkipsWhenThereIsNothing(t *testing.T) {
	e := env(t)
	e.OnActivity(leaderActs.Snapshot, mock.Anything).Return("", nil)

	e.ExecuteWorkflow(ReasoningWorkflow, ReasoningInput{})

	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.True(t, r.Skipped)
	e.AssertNotCalled(t, "Spawn", mock.Anything, mock.Anything)
}

type seenLLM struct{ req llm.Request }

func (s *seenLLM) Generate(_ context.Context, req llm.Request) (llm.Response, error) {
	s.req = req
	return llm.Response{Text: "ok", Raw: &genai.Content{Role: "model", Parts: []*genai.Part{{Text: "ok", ThoughtSignature: []byte("sig")}}}}, nil
}

func TestThoughtSignatureSurvivesHistory(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	ae := s.NewTestActivityEnvironment()
	m := &seenLLM{}
	acts := &AgentActivities{LLM: m, Model: "m"}
	ae.RegisterActivity(acts)

	v, err := ae.ExecuteActivity(acts.Generate, GenerateInput{Turns: []Turn{{Role: "user", Text: "q"}}})
	require.NoError(t, err)
	var out GenerateOutput
	require.NoError(t, v.Get(&out))
	_, err = ae.ExecuteActivity(acts.Generate, GenerateInput{Turns: []Turn{{Role: "model", Raw: out.Raw}}})
	require.NoError(t, err)

	c, ok := m.req.Turns[0].Raw.(*genai.Content)
	require.True(t, ok)
	require.Equal(t, []byte("sig"), c.Parts[0].ThoughtSignature)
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

func decision(name string, args map[string]any) GenerateOutput {
	return GenerateOutput{Calls: []llm.ToolCall{{Name: name, Args: args}}}
}

func TestReflectionEscalatesToAnRCAThatOutlivesIt(t *testing.T) {
	e := env(t)
	spawns(e)
	e.RegisterWorkflow(RCAWorkflow)
	e.OnActivity(agentActs.Generate, mock.Anything, mock.Anything).Return(
		func(_ context.Context, in GenerateInput) (GenerateOutput, error) {
			if in.Decide == DecideEscalate {
				return decision(DecideEscalate, map[string]any{"escalate": true, "namespace": "ego", "object": "HelmRelease/ego", "subject": "chart not found"}), nil
			}
			return GenerateOutput{Text: "ego is broken"}, nil
		})
	e.OnActivity(leaderActs.Remember, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	var asked RCARequest
	e.OnWorkflow(RCAWorkflow, mock.Anything, mock.Anything).Return(
		func(_ workflow.Context, r RCARequest) (Report, error) { asked = r; return Report{}, nil })
	e.RegisterDelayedCallback(func() {
		e.SignalWorkflow(SignalObservations, []Observation{{Kind: "event", Namespace: "ego", Object: "HelmChart/ego-ego", Reason: "ChartPullError"}})
	}, 0)

	e.ExecuteWorkflow(ReflectionWorkflow, ReflectionInput{Quiet: time.Second, MaxWait: time.Minute, MinGap: time.Minute, Escalate: true})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Equal(t, "rca-auto-ego-helmrelease-ego", r.Started)
	require.Equal(t, "chart not found", asked.Subject)
	require.True(t, asked.Watch)
}

func TestWatchSuspendsBetweenChecksUntilResolved(t *testing.T) {
	e := env(t)
	spawns(e)
	e.OnActivity(leaderActs.Suspend, mock.Anything, mock.Anything).Return(nil)
	checks := 0
	e.OnActivity(agentActs.Generate, mock.Anything, mock.Anything).Return(
		func(_ context.Context, in GenerateInput) (GenerateOutput, error) {
			if in.Decide == DecideVerdict {
				checks++
				return decision(DecideVerdict, map[string]any{"resolved": checks == 3, "summary": "looked"}), nil
			}
			return GenerateOutput{Text: "looked"}, nil
		})
	e.OnActivity(leaderActs.Remember, mock.Anything, KindWatch, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x", Every: 5 * time.Minute, For: time.Hour})

	require.NoError(t, e.GetWorkflowError())
	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "resolved")
	require.Equal(t, 3, checks)
	e.AssertNumberOfCalls(t, "Suspend", 2)
	e.AssertNumberOfCalls(t, "Remove", 1)
}

func TestWatchStopsOnSignalWithoutStartingAnAgent(t *testing.T) {
	e := env(t)
	e.OnActivity(leaderActs.Remember, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	e.RegisterDelayedCallback(func() { e.SignalWorkflow(SignalWatch, WatchControl{Stop: true}) }, time.Minute)

	e.ExecuteWorkflow(WatchWorkflow, WatchInput{Subject: "x"})

	var r Report
	require.NoError(t, e.GetWorkflowResult(&r))
	require.Contains(t, r.Text, "stopped")
	e.AssertNotCalled(t, "Spawn", mock.Anything, mock.Anything)
}

func TestDecisionForcesTheTool(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	ae := s.NewTestActivityEnvironment()
	m := &seenLLM{}
	acts := &AgentActivities{LLM: m, Model: "m"}
	ae.RegisterActivity(acts)

	_, err := ae.ExecuteActivity(acts.Generate, GenerateInput{Decide: DecideVerdict, WithTools: true})

	require.NoError(t, err)
	require.Equal(t, DecideVerdict, m.req.ForceTool)
	require.Len(t, m.req.Tools, 1)
}

func TestToolSchemasBuild(t *testing.T) {
	specs := (&Leader{}).Tools(nil).Specs()
	require.Len(t, specs, 4)
	_, err := (&Leader{}).Tools(nil).Call(context.Background(), "start_rca", map[string]any{"subject": "x"})
	require.ErrorIs(t, err, ErrNotReady)
}
