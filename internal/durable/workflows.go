package durable

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/triageagent-dev/alwayson/internal/llm"
)

const (
	defaultMaxSteps = 6
	maxObservations = 40
)

const baseSystem = "You are a sub-agent of alwayson, a read-only Kubernetes triage agent. " +
	"Use your tools to look at the cluster and at x-ray memory; never guess a fact you can read. " +
	"You cannot change anything. Answer in plain, short text: what is wrong, the evidence, " +
	"and what a person should do next. Say so when you do not know."

var systems = map[string]string{
	KindRCA:        baseSystem + " Task: find the root cause of the problem you are given.",
	KindReflection: baseSystem + " Task: reflect on the new observations. Say which belong together, which are noise, and which need attention.",
	KindWatch:      baseSystem + " Task: check whether a known problem is still there.",
	KindReasoning:  baseSystem + " Task: routine review of the cluster's current state. Report only what needs attention.",
}

// Activity references (the workflows only need the method names).
var (
	leaderActs *LeaderActivities
	agentActs  *AgentActivities
)

// subAgent is one AX Task made for one run, with a task queue of its own.
type subAgent struct {
	name  string
	steps []Step
}

func leaderCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           LeaderQueue,
		StartToCloseTimeout: 2 * time.Minute,
		// Spawning waits here while every Substrate worker is taken.
		ScheduleToCloseTimeout: 20 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 1.5,
			MaximumInterval:    time.Minute,
		},
	})
}

func agentCtx(ctx workflow.Context, queue string) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:              queue,
		ScheduleToStartTimeout: 3 * time.Minute,
		StartToCloseTimeout:    4 * time.Minute,
		HeartbeatTimeout:       30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    30 * time.Second,
			MaximumAttempts:    4, // every model attempt costs money
		},
	})
}

// agentName is a task name unique to this run. Run ids are time ordered, so
// the end of the id is what tells two runs apart.
func agentName(kind, runID string) string {
	id := strings.ReplaceAll(runID, "-", "")
	if len(id) > 10 {
		id = id[len(id)-10:]
	}
	return "ao-" + kind + "-" + id
}

func startAgent(ctx workflow.Context, kind string) (*subAgent, error) {
	a := &subAgent{name: agentName(kind, workflow.GetInfo(ctx).WorkflowExecution.RunID)}
	err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Spawn, a.name).Get(ctx, nil)
	if err != nil {
		a.stop(ctx)
		return nil, fmt.Errorf("start sub-agent %s: %w", a.name, err)
	}
	return a, nil
}

// stop removes the sub-agent, also when the workflow is cancelled.
func (a *subAgent) stop(ctx workflow.Context) {
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	if err := workflow.ExecuteActivity(leaderCtx(dctx), leaderActs.Remove, a.name).Get(dctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("sub-agent not removed", "agent", a.name, "error", err)
	}
}

// retryAfterWake runs f, and once more after waking the sub-agent when it
// stopped answering (suspended or restarted).
func (a *subAgent) retryAfterWake(ctx workflow.Context, f func() error) error {
	err := f()
	var timeout *temporal.TimeoutError
	if errors.As(err, &timeout) && timeout.TimeoutType() != enumspb.TIMEOUT_TYPE_START_TO_CLOSE {
		if werr := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Spawn, a.name).Get(ctx, nil); werr != nil {
			return werr
		}
		return f()
	}
	return err
}

func (a *subAgent) generate(ctx workflow.Context, in GenerateInput) (GenerateOutput, error) {
	var out GenerateOutput
	err := a.retryAfterWake(ctx, func() error {
		return workflow.ExecuteActivity(agentCtx(ctx, a.name), agentActs.Generate, in).Get(ctx, &out)
	})
	step := Step{Do: "model"}
	if err != nil {
		step.Error = errText(err)
	}
	a.steps = append(a.steps, step)
	return out, err
}

// callTools runs the calls side by side. A failed tool is an answer for the
// model, not a failed run.
func (a *subAgent) callTools(ctx workflow.Context, calls []llm.ToolCall) []llm.ToolResult {
	actx := agentCtx(ctx, a.name)
	futures := make([]workflow.Future, len(calls))
	for i, c := range calls {
		futures[i] = workflow.ExecuteActivity(actx, agentActs.CallTool, c.Name, c.Args)
	}
	results := make([]llm.ToolResult, len(calls))
	for i, c := range calls {
		var res map[string]any
		first := true
		err := a.retryAfterWake(ctx, func() error {
			if first {
				first = false
				return futures[i].Get(ctx, &res)
			}
			return workflow.ExecuteActivity(actx, agentActs.CallTool, c.Name, c.Args).Get(ctx, &res)
		})
		step := Step{Do: c.Name}
		if err != nil {
			step.Error = errText(err)
			res = map[string]any{"error": step.Error}
		}
		a.steps = append(a.steps, step)
		results[i] = llm.ToolResult{ID: c.ID, Name: c.Name, Response: res}
	}
	return results
}

// investigate is the agent loop: model, tools, model, until the model answers
// without asking for a tool. The last step has no tools, so it must answer.
func (a *subAgent) investigate(ctx workflow.Context, system string, turns []Turn, maxSteps int) (string, error) {
	if maxSteps <= 0 {
		maxSteps = defaultMaxSteps
	}
	for step := 1; ; step++ {
		out, err := a.generate(ctx, GenerateInput{System: system, Turns: turns, WithTools: step < maxSteps})
		if err != nil {
			return "", err
		}
		if len(out.Calls) == 0 || step >= maxSteps {
			return out.Text, nil
		}
		turns = append(turns, Turn{Role: "model", Text: out.Text, Calls: out.Calls, Raw: out.Raw})
		turns = append(turns, Turn{Role: "tool", Results: a.callTools(ctx, out.Calls)})
	}
}

// decide has the model answer with a structured decision.
func (a *subAgent) decide(ctx workflow.Context, system, decision, prompt string, into any) error {
	out, err := a.generate(ctx, GenerateInput{System: system, Turns: []Turn{{Role: "user", Text: prompt}}, Decide: decision})
	if err != nil {
		return err
	}
	for _, c := range out.Calls {
		if c.Name == decision {
			return json.Unmarshal([]byte(toJSON(c.Args)), into)
		}
	}
	return fmt.Errorf("the model made no %s decision", decision)
}

func (a *subAgent) suspend(ctx workflow.Context) {
	if err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Suspend, a.name).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("sub-agent not suspended", "agent", a.name, "error", err)
	}
}

// slug makes a workflow id part out of a namespace and an object name.
func slug(parts ...string) string {
	s := strings.ToLower(strings.Join(parts, "-"))
	s = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		return '-'
	}, s)
	return truncate(strings.Trim(s, "-"), 80)
}

func remember(ctx workflow.Context, kind, about, text string) {
	if strings.TrimSpace(text) == "" {
		return
	}
	id := workflow.GetInfo(ctx).WorkflowExecution.ID
	opts := leaderCtx(ctx)
	opts = workflow.WithScheduleToCloseTimeout(opts, 2*time.Minute)
	if err := workflow.ExecuteActivity(opts, leaderActs.Remember, kind, about, id, text).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("report not saved to memory", "error", err)
	}
}

// errText is the cause of an activity error, without Temporal's wrapping.
func errText(err error) string {
	var app *temporal.ApplicationError
	if errors.As(err, &app) {
		return app.Message()
	}
	return err.Error()
}

// RCAWorkflow collects evidence side by side, gives a first hypothesis early,
// then lets the sub-agent investigate.
func RCAWorkflow(ctx workflow.Context, req RCARequest) (Report, error) {
	st := Status{State: "starting"}
	var agent *subAgent
	done := false
	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (Status, error) {
		s := st
		if agent != nil {
			s.Steps = agent.steps
		}
		return s, nil
	}); err != nil {
		return Report{}, err
	}
	if err := workflow.SetUpdateHandler(ctx, UpdateHypothesis, func(ctx workflow.Context) (string, error) {
		if err := workflow.Await(ctx, func() bool { return st.Hypothesis != "" || done }); err != nil {
			return "", err
		}
		if st.Hypothesis == "" {
			return "", temporal.NewApplicationError("no hypothesis: "+st.State, "NoHypothesis")
		}
		return st.Hypothesis, nil
	}); err != nil {
		return Report{}, err
	}
	fail := func(err error) (Report, error) {
		st.State, done = "failed: "+errText(err), true
		_ = workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })
		return Report{}, err
	}

	st.State = "starting sub-agent"
	a, err := startAgent(ctx, KindRCA)
	if err != nil {
		return fail(err)
	}
	agent, st.Agent = a, a.name
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			a.stop(ctx)
		}
	}
	defer stop()

	st.State = "collecting evidence"
	events := map[string]any{}
	pods := llm.ToolCall{ID: "pods", Name: "k8s_pods_list", Args: map[string]any{}}
	if req.Namespace != "" {
		events["namespace"] = req.Namespace
		pods = llm.ToolCall{ID: "pods", Name: "k8s_pods_list_in_namespace", Args: map[string]any{"namespace": req.Namespace}}
	}
	evidence := a.callTools(ctx, []llm.ToolCall{
		{ID: "events", Name: "k8s_events_list", Args: events},
		pods,
		{ID: "memory", Name: "xray_recall", Args: map[string]any{"query": req.Subject}},
	})
	prompt := fmt.Sprintf("Problem: %s\nNamespace: %s\n\nEvidence collected so far:\n%s",
		req.Subject, orAll(req.Namespace), formatResults(evidence))

	st.State = "first hypothesis"
	first, err := a.generate(ctx, GenerateInput{
		System: systems[KindRCA],
		Turns:  []Turn{{Role: "user", Text: prompt + "\n\nGive your first hypothesis in at most three sentences."}},
	})
	if err != nil {
		return fail(err)
	}
	st.Hypothesis = first.Text

	st.State = "investigating"
	text, err := a.investigate(ctx, systems[KindRCA], []Turn{{Role: "user",
		Text: prompt + "\n\nFirst hypothesis: " + first.Text + "\n\nCheck it with your tools, then report the root cause."}}, req.MaxSteps)
	if err != nil {
		return fail(err)
	}
	st.Report, done = text, true
	remember(ctx, KindRCA, req.Subject, text)
	stop() // free the worker before the long wait
	report := Report{Kind: KindRCA, Agent: a.name, Text: text, Steps: a.steps}
	if req.Watch {
		// The RCA stays open while the watch runs, so the same problem is not
		// escalated again.
		id := "watch-" + workflow.GetInfo(ctx).WorkflowExecution.ID
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: id, TaskQueue: LeaderQueue})
		st.State, st.Watch, report.Started = "watching", id, id
		var watched Report
		if err := workflow.ExecuteChildWorkflow(cctx, WatchWorkflow, WatchInput{
			Subject: req.Subject, Namespace: req.Namespace, Report: text, Every: req.Every, For: req.For, MaxSteps: req.MaxSteps,
		}).Get(ctx, &watched); err != nil {
			workflow.GetLogger(ctx).Warn("watch failed", "error", err)
		}
	}
	st.State = "done"
	if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
		return Report{}, err
	}
	return report, nil
}

const (
	defaultWatchEvery = 5 * time.Minute
	defaultWatchFor   = 30 * time.Minute
	minWatchEvery     = 30 * time.Second
)

// WatchWorkflow is the long-running task: wait on a durable timer (which a
// signal can change or end), wake the sub-agent, check, suspend it again,
// until the problem is gone or the time is up.
func WatchWorkflow(ctx workflow.Context, in WatchInput) (Report, error) {
	every, length := in.Every, in.For
	if every <= 0 {
		every = defaultWatchEvery
	}
	every = max(every, minWatchEvery)
	if length <= 0 {
		length = defaultWatchFor
	}
	st := Status{State: "waiting"}
	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (Status, error) { return st, nil }); err != nil {
		return Report{}, err
	}
	control := workflow.GetSignalChannel(ctx, SignalWatch)
	deadline := workflow.Now(ctx).Add(length)
	var a *subAgent
	defer func() {
		if a != nil {
			a.stop(ctx)
		}
	}()

	outcome := "stopped"
	for {
		stop, err := waitForCheck(ctx, control, &every, deadline)
		if err != nil {
			return Report{}, err
		}
		if stop {
			break
		}
		st.State = "checking"
		if a == nil {
			if a, err = startAgent(ctx, KindWatch); err != nil {
				return Report{}, err
			}
			st.Agent = a.name
		} else if err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Spawn, a.name).Get(ctx, nil); err != nil {
			return Report{}, err
		}
		prompt := fmt.Sprintf("Problem: %s\nNamespace: %s\nEarlier report:\n%s", in.Subject, orAll(in.Namespace), truncate(in.Report, 3000))
		text, err := a.investigate(ctx, systems[KindWatch], []Turn{{Role: "user", Text: prompt + "\n\nCheck with your tools whether it is still there."}}, min(in.MaxSteps, 4))
		if err != nil {
			return Report{}, err
		}
		var v Verdict
		if err := a.decide(ctx, systems[KindWatch], DecideVerdict, prompt+"\n\nWhat you found now:\n"+text, &v); err != nil {
			return Report{}, err
		}
		st.Checks = append(st.Checks, v.Summary)
		if v.Resolved {
			outcome = "resolved"
			break
		}
		if !workflow.Now(ctx).Before(deadline) {
			outcome = "still there when the watch ended"
			break
		}
		a.suspend(ctx)
		st.State = "waiting (sub-agent suspended)"
	}
	st.State = outcome
	text := fmt.Sprintf("%s: %s", in.Subject, outcome)
	if n := len(st.Checks); n > 0 {
		text += ". " + st.Checks[n-1]
	}
	remember(ctx, KindWatch, in.Subject, text)
	return Report{Kind: KindWatch, Text: text}, nil
}

// waitForCheck waits until the next check is due. A signal can move it or end
// the watch.
func waitForCheck(ctx workflow.Context, control workflow.ReceiveChannel, every *time.Duration, deadline time.Time) (stop bool, err error) {
	next := workflow.Now(ctx).Add(*every)
	for {
		until := next
		if deadline.Before(until) {
			until = deadline
		}
		wait := until.Sub(workflow.Now(ctx))
		if wait <= 0 {
			return false, nil
		}
		due := false
		tctx, cancel := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(control, func(c workflow.ReceiveChannel, _ bool) {
			var m WatchControl
			c.Receive(ctx, &m)
			stop = m.Stop
			if m.Every > 0 {
				*every = max(m.Every, minWatchEvery)
				next = workflow.Now(ctx).Add(*every)
			}
		})
		sel.AddFuture(workflow.NewTimer(tctx, wait), func(workflow.Future) { due = true })
		sel.Select(ctx)
		cancel()
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if stop || due {
			return stop, nil
		}
	}
}

// ReflectionWorkflow gathers observations until they go quiet, then has a
// sub-agent reflect on them once.
func ReflectionWorkflow(ctx workflow.Context, in ReflectionInput) (Report, error) {
	pending := in.Pending
	ch := workflow.GetSignalChannel(ctx, SignalObservations)
	drain := func() {
		for {
			var batch []Observation
			if !ch.ReceiveAsync(&batch) {
				return
			}
			pending = appendObservations(pending, batch)
		}
	}

	deadline := workflow.Now(ctx).Add(in.MaxWait)
	for {
		wait := min(in.Quiet, deadline.Sub(workflow.Now(ctx)))
		if wait <= 0 {
			break
		}
		more := false
		tctx, cancel := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(ch, func(c workflow.ReceiveChannel, _ bool) {
			var batch []Observation
			c.Receive(ctx, &batch)
			pending = appendObservations(pending, batch)
			more = true
		})
		sel.AddFuture(workflow.NewTimer(tctx, wait), func(workflow.Future) {})
		sel.Select(ctx)
		cancel()
		if ctx.Err() != nil {
			return Report{}, ctx.Err()
		}
		if !more {
			break
		}
	}
	drain()
	if len(pending) == 0 {
		return Report{Kind: KindReflection, Skipped: true}, nil
	}

	report, escalation, err := reflectOnce(ctx, pending, in.MaxSteps, in.Escalate)
	if err == nil && escalation.Escalate {
		report.Started = escalate(ctx, in, escalation)
	}
	if err != nil {
		// Keep the cool-down below, so a broken model is not retried at once.
		workflow.GetLogger(ctx).Warn("reflection failed", "error", err)
		report = Report{Kind: KindReflection, Text: "failed: " + errText(err)}
	}

	pending = nil
	if err := workflow.Sleep(ctx, in.MinGap); err != nil {
		return report, err
	}
	drain()
	if len(pending) > 0 {
		in.Pending = pending
		return Report{}, workflow.NewContinueAsNewError(ctx, ReflectionWorkflow, in)
	}
	return report, nil
}

// escalate starts an RCA for the problem the reflection picked. The RCA runs
// on after this workflow ends; one that is already open is left alone.
func escalate(ctx workflow.Context, in ReflectionInput, e Escalation) string {
	id := "rca-auto-" + slug(e.Namespace, e.Object)
	cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:               id,
		TaskQueue:                LeaderQueue,
		ParentClosePolicy:        enumspb.PARENT_CLOSE_POLICY_ABANDON,
		WorkflowExecutionTimeout: 2 * time.Hour,
	})
	child := workflow.ExecuteChildWorkflow(cctx, RCAWorkflow, RCARequest{
		Subject: e.Subject, Namespace: e.Namespace, MaxSteps: in.MaxSteps, Watch: true, Every: in.Every, For: in.For,
	})
	if err := child.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
		if temporal.IsWorkflowExecutionAlreadyStartedError(err) {
			workflow.GetLogger(ctx).Info("already investigating", "workflow", id)
		} else {
			workflow.GetLogger(ctx).Warn("RCA not started", "workflow", id, "error", err)
		}
		return ""
	}
	return id
}

func reflectOnce(ctx workflow.Context, obs []Observation, maxSteps int, mayEscalate bool) (Report, Escalation, error) {
	var e Escalation
	a, err := startAgent(ctx, KindReflection)
	if err != nil {
		return Report{}, e, err
	}
	defer a.stop(ctx)
	var b strings.Builder
	b.WriteString("New observations from the cluster:\n")
	for _, o := range obs {
		fmt.Fprintf(&b, "- %s %s/%s %s: %s\n", o.Kind, o.Namespace, o.Object, o.Reason, o.Message)
	}
	text, err := a.investigate(ctx, systems[KindReflection], []Turn{{Role: "user", Text: b.String()}}, maxSteps)
	if err != nil {
		return Report{}, e, err
	}
	remember(ctx, KindReflection, "cluster", text)
	if mayEscalate {
		prompt := b.String() + "\nYour reflection:\n" + text + "\n\nDecide whether one problem needs a root cause analysis now. " +
			"Escalate only a problem that is still breaking something, never start-up noise that has passed."
		if err := a.decide(ctx, systems[KindReflection], DecideEscalate, prompt, &e); err != nil {
			workflow.GetLogger(ctx).Warn("no escalation decision", "error", err)
			e = Escalation{}
		}
		if e.Subject == "" || e.Object == "" {
			e.Escalate = false
		}
	}
	return Report{Kind: KindReflection, Agent: a.name, Text: text, Steps: a.steps}, e, nil
}

// ReasoningWorkflow is the routine pass. It starts a sub-agent only when the
// leader has something to look at.
func ReasoningWorkflow(ctx workflow.Context, in ReasoningInput) (Report, error) {
	var snapshot string
	if err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Snapshot).Get(ctx, &snapshot); err != nil {
		return Report{}, err
	}
	if snapshot == "" {
		return Report{Kind: KindReasoning, Skipped: true, Text: "nothing to review"}, nil
	}
	a, err := startAgent(ctx, KindReasoning)
	if err != nil {
		return Report{}, err
	}
	defer a.stop(ctx)
	text, err := a.investigate(ctx, systems[KindReasoning], []Turn{{Role: "user", Text: "Current state:\n" + snapshot}}, in.MaxSteps)
	if err != nil {
		return Report{}, err
	}
	remember(ctx, KindReasoning, "cluster", text)
	return Report{Kind: KindReasoning, Agent: a.name, Text: text, Steps: a.steps}, nil
}

// appendObservations keeps one entry per object and reason, newest message.
func appendObservations(have, more []Observation) []Observation {
next:
	for _, o := range more {
		for i, h := range have {
			if h.Kind == o.Kind && h.Namespace == o.Namespace && h.Object == o.Object && h.Reason == o.Reason {
				have[i] = o
				continue next
			}
		}
		have = append(have, o)
	}
	if len(have) > maxObservations {
		have = have[len(have)-maxObservations:]
	}
	return have
}

func formatResults(rs []llm.ToolResult) string {
	var b strings.Builder
	for _, r := range rs {
		fmt.Fprintf(&b, "## %s\n%s\n", r.Name, truncate(toJSON(r.Response), 4000))
	}
	return b.String()
}

func orAll(ns string) string {
	if ns == "" {
		return "(all)"
	}
	return ns
}
