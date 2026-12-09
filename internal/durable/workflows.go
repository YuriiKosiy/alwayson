package durable

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/tool"
	"google.golang.org/adk/v2/tool/functiontool"
)

// Changes to a workflow's commands are made behind one of these, so that a job
// started by an earlier release still replays (replay_test.go).
const (
	changeSayFailure    = "rca-says-why-it-failed"
	changeSayUnread     = "rca-says-what-it-did-not-pass-on"
	changeCheck         = "watch-checks-the-cluster"
	changeWatchGoesOn   = "watch-goes-on-after-a-failed-check"
	changeSayLoopFailed = "loops-say-why-they-failed"
	changeTalk          = "spots-talk-in-rooms"
	changeQuiet         = "rooms-hold-only-what-matters"
	changeDecideFirst   = "leader-decides-before-any-spot"
)

// maxFailedChecks ends a watch that cannot look any more.
const maxFailedChecks = 3

const (
	spotPrefix      = "ao-"
	maxPending      = 200
	maxObservations = 40
	// A spot reports every model and tool call. This long without a word and
	// the leader wakes it: it may be suspended or restarted.
	quietSpot = 3 * time.Minute
	maxWakes  = 5
)

const leaderSystem = "You are alwayson, the leader of a read-only Kubernetes triage team. " +
	"First decide from what you are given: escalate when one problem clearly needs a root cause analysis now; " +
	"reflect when a spot must look at the events before you can tell; neither when it is noise or already handled. " +
	"You are given new observations, what x-ray memory knows, what is already being worked on and " +
	"what your reflection spot found. You only decide; spots do the work. " +
	"Decide whether one problem needs a root cause analysis now, and answer by calling decide exactly once. " +
	"Escalate only a problem that is still breaking something and that nobody is working on; " +
	"never start-up noise that has passed."

// leaderAgent is the name the leader's decisions go by, in ego too.
const leaderAgent = "leader_decision"

// Activity references (the workflows only need the method names).
var leaderActs *LeaderActivities

// spot is one AX Task made for one job, with a task queue of its own.
type spot struct {
	talked bool // the last task was given and answered in the room
	name   string
	tasks  int
	steps  []Step
	room   string    // the job's room, empty without a messenger
	inbox  []Message // written while no task was running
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

// agentName is a task name unique to this run. Run ids are time ordered, so
// the end of the id is what tells two runs apart.
func agentName(kind, runID string) string {
	id := strings.ReplaceAll(runID, "-", "")
	if len(id) > 10 {
		id = id[len(id)-10:]
	}
	return "ao-" + kind + "-" + id
}

func startSpot(ctx workflow.Context, kind string) (*spot, error) {
	a := &spot{name: agentName(kind, workflow.GetInfo(ctx).WorkflowExecution.RunID)}
	err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Spawn, a.name).Get(ctx, nil)
	if err != nil {
		a.stop(ctx)
		return nil, fmt.Errorf("start spot %s: %w", a.name, err)
	}
	return a, nil
}

// stop removes the spot, also when the workflow is cancelled.
func (a *spot) stop(ctx workflow.Context) {
	dctx, cancel := workflow.NewDisconnectedContext(ctx)
	defer cancel()
	if err := workflow.ExecuteActivity(leaderCtx(dctx), leaderActs.Remove, a.name).Get(dctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("spot not removed", "agent", a.name, "error", err)
	}
}

func (a *spot) suspend(ctx workflow.Context) {
	if err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Suspend, a.name).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("spot not suspended", "agent", a.name, "error", err)
	}
}

// wake resumes (or makes again) a spot. A failure is not the job's failure:
// the next quiet period tries again.
func (a *spot) wake(ctx workflow.Context) {
	wctx := workflow.WithScheduleToCloseTimeout(leaderCtx(ctx), time.Minute)
	if err := workflow.ExecuteActivity(wctx, leaderActs.Spawn, a.name).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("spot not woken", "agent", a.name, "error", err)
	}
}

// run gives the spot one task and follows it: its progress comes as signals,
// and a spot that goes quiet is woken. The work itself is the spot's own
// workflow, so it goes on while this one is not running.
func (a *spot) run(ctx workflow.Context, in SpotInput, onProgress func(Progress)) (SpotResult, error) {
	a.tasks++
	var res SpotResult
	id := fmt.Sprintf("%s-%d", a.name, a.tasks)
	messages := workflow.GetSignalChannel(ctx, SignalMessage)
	for _, m := range a.inbox {
		in.Goal += fmt.Sprintf("\nMessage from %s: %s", m.From, m.Text)
	}
	a.inbox = nil
	a.talked = false
	if a.room != "" && workflow.GetVersion(ctx, changeTalk, workflow.DefaultVersion, 1) == 1 {
		var request string
		job := workflow.GetInfo(ctx).WorkflowExecution.ID
		if err := workflow.ExecuteActivity(chatCtx(ctx), leaderActs.Ask, a.room, taskLine(in, job), in.Goal, job).Get(ctx, &request); err != nil {
			workflow.GetLogger(ctx).Warn("task not written to the room", "error", err)
		} else if request != "" {
			in.Room, in.Request, a.talked = a.room, request, true
		}
	}
	child := workflow.ExecuteChildWorkflow(workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: id,
		TaskQueue:  a.name,
	}), SpotWorkflowName, in)
	progress := workflow.GetSignalChannel(ctx, SignalProgress)
	take := func(p Progress) {
		a.steps = append(a.steps, Step{Do: p.Note})
		if p.Say && !a.talked { // a spot that talks has written it itself
			post(ctx, a.room, spotUser(a.name), p.Note)
		}
		if onProgress != nil {
			onProgress(p)
		}
	}
	wakes := 0
	for !child.IsReady() {
		quiet := false
		tctx, cancel := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddFuture(child, func(workflow.Future) {})
		sel.AddReceive(progress, func(c workflow.ReceiveChannel, _ bool) {
			var p Progress
			c.Receive(ctx, &p)
			take(p)
			wakes = 0
		})
		sel.AddReceive(messages, func(c workflow.ReceiveChannel, _ bool) {
			var m Message
			c.Receive(ctx, &m)
			if a.talked {
				return // the spot reads the room itself
			}
			// Waits for a child that is still starting, where a signal by id is refused.
			if err := child.SignalChildWorkflow(ctx, SignalMessage, m).Get(ctx, nil); err != nil {
				a.inbox = append(a.inbox, m) // for the next task
			}
		})
		sel.AddFuture(workflow.NewTimer(tctx, quietSpot), func(workflow.Future) { quiet = true })
		sel.Select(ctx)
		cancel()
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		if quiet && !child.IsReady() {
			if wakes++; wakes > maxWakes {
				return res, temporal.NewApplicationError(fmt.Sprintf("spot %s does not answer", a.name), "SpotSilent")
			}
			a.wake(ctx)
		}
	}
	for {
		var p Progress
		if !progress.ReceiveAsync(&p) {
			break
		}
		take(p)
	}
	if err := child.Get(ctx, &res); err != nil {
		return res, err
	}
	if a.talked && res.Text == "" {
		var answer string
		if err := workflow.ExecuteActivity(chatCtx(ctx), leaderActs.Answer, a.room, in.Request).Get(ctx, &answer); err != nil {
			return res, fmt.Errorf("answer of %s: %w", a.name, err)
		}
		res.Text = answer
		if res.Summary == "" {
			res.Summary = answer
		}
	}
	return res, nil
}

// decide is the leader's own ADK agent.
func decide(ctx workflow.Context, model, situation string) (Escalation, error) {
	var e Escalation
	decided := false
	t, err := functiontool.New(functiontool.Config{Name: "decide", Description: "State your decision."},
		func(_ agent.Context, in Escalation) (map[string]any, error) {
			e, decided = in, true
			return map[string]any{"ok": true}, nil
		})
	if err != nil {
		return e, err
	}
	if _, err := (adkAgent{name: leaderAgent, instruction: leaderSystem, model: model, goal: situation, tools: []tool.Tool{t}, maxCalls: 3}).run(ctx); err != nil {
		return Escalation{}, err
	}
	if !decided {
		return Escalation{}, errors.New("the model made no decision")
	}
	if e.Subject == "" || e.Object == "" {
		if e.Escalate {
			e.Reflect = true // not enough to name a job: have a spot look
		}
		e.Escalate = false
	}
	return e, nil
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
	opts = workflow.WithRetryPolicy(opts, temporal.RetryPolicy{InitialInterval: 5 * time.Second, BackoffCoefficient: 2, MaximumAttempts: 5})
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
// then lets the spot investigate.
func RCAWorkflow(ctx workflow.Context, req RCARequest) (Report, error) {
	st := Status{State: "starting"}
	var agent_ *spot
	done := false
	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (Status, error) {
		s := st
		if agent_ != nil {
			s.Steps = agent_.steps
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
		if req.Room != "" && ctx.Err() == nil && workflow.GetVersion(ctx, changeSayFailure, workflow.DefaultVersion, 1) == 1 {
			post(ctx, req.Room, leaderUser, "I could not finish this: "+truncate(errText(err), 500))
		}
		_ = workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })
		return Report{}, err
	}

	st.State = "starting spot"
	a, err := startSpot(ctx, KindRCA)
	if err != nil {
		return fail(err)
	}
	agent_, st.Agent = a, a.name
	req.Room = openRoom(ctx, rcaRoom, "Investigations")
	a.room = req.Room
	if !quiet(ctx) {
		post(ctx, req.Room, leaderUser, fmt.Sprintf("Investigate: %s (namespace %s). %s, it is yours.", req.Subject, orAll(req.Namespace), a.name))
	}
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			a.stop(ctx)
		}
	}
	defer stop()

	st.State = "investigating"
	res, err := a.run(ctx, SpotInput{Kind: KindRCA, Model: req.Model, MaxCalls: req.MaxSteps,
		Goal: fmt.Sprintf("Problem: %s\nNamespace: %s", req.Subject, orAll(req.Namespace))},
		func(p Progress) {
			if p.Hypothesis && st.Hypothesis == "" {
				st.Hypothesis = p.Note
			}
		})
	if err != nil {
		return fail(err)
	}
	text := res.Text
	if st.Hypothesis == "" {
		st.Hypothesis = truncate(text, 400)
	}
	st.Report, done = text, true
	if a.talked {
		tellTeam(ctx, "Result of "+workflow.GetInfo(ctx).WorkflowExecution.ID+": "+truncate(text, 1500))
	} else {
		post(ctx, req.Room, spotUser(a.name), text)
	}
	remember(ctx, KindRCA, req.Subject, text)
	stop() // free the worker before the long wait
	report := Report{Kind: KindRCA, Agent: a.name, Text: text, Steps: a.steps}
	if req.Watch {
		// The RCA stays open while the watch runs, so the same problem is not
		// escalated again.
		id := "watch-" + workflow.GetInfo(ctx).WorkflowExecution.ID
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: id, TaskQueue: LeaderQueue})
		st.State, st.Watch, report.Started = "watching", id, id
		if !quiet(ctx) {
			post(ctx, req.Room, leaderUser, "I will keep watching it. Write here to ask for a check now, or write stop.")
		}
		watch := workflow.ExecuteChildWorkflow(cctx, WatchWorkflow, WatchInput{
			Subject: req.Subject, Namespace: req.Namespace, Object: req.Object, Report: text, Room: req.Room, Model: req.Model, Every: req.Every, For: req.For, MaxSteps: req.MaxSteps,
		})
		messages := workflow.GetSignalChannel(ctx, SignalMessage)
		for !watch.IsReady() {
			sel := workflow.NewSelector(ctx)
			sel.AddFuture(watch, func(workflow.Future) {})
			sel.AddReceive(messages, func(c workflow.ReceiveChannel, _ bool) {
				var m Message
				c.Receive(ctx, &m)
				if err := workflow.SignalExternalWorkflow(ctx, id, "", SignalMessage, m).Get(ctx, nil); err != nil {
					workflow.GetLogger(ctx).Warn("message not passed to the watch", "error", err)
				}
			})
			sel.Select(ctx)
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
		}
		var watched Report
		if err := watch.Get(ctx, &watched); err != nil {
			workflow.GetLogger(ctx).Warn("watch failed", "error", err)
		}
	}
	st.State = "done"
	// What was written too late to reach the spot is said, not dropped.
	unread := a.inbox
	for late := workflow.GetSignalChannel(ctx, SignalMessage); ; {
		var m Message
		if !late.ReceiveAsync(&m) {
			break
		}
		unread = append(unread, m)
	}
	if len(unread) > 0 && req.Room != "" && workflow.GetVersion(ctx, changeSayUnread, workflow.DefaultVersion, 1) == 1 {
		texts := make([]string, len(unread))
		for i, m := range unread {
			texts[i] = m.Text
		}
		post(ctx, req.Room, leaderUser, "The work was over before this reached anyone: "+truncate(strings.Join(texts, " | "), 500)+" Ask again in the team room.")
	}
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
// signal can change or end), wake the spot, check, suspend it again,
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
	var a *spot
	var asked []Message
	defer func() {
		if a != nil {
			a.stop(ctx)
		}
	}()

	outcome := "stopped"
	failed := 0 // checks in a row
	for {
		stop, err := waitForCheck(ctx, control, &every, deadline, &asked)
		if err != nil {
			return Report{}, err
		}
		if stop {
			break
		}
		st.State = "checking"
		if a == nil {
			if a, err = startSpot(ctx, KindWatch); err != nil {
				return Report{}, err
			}
			st.Agent, a.room = a.name, in.Room
		} else {
			a.wake(ctx)
		}
		a.inbox, asked = append(a.inbox, asked...), nil
		v, err := a.run(ctx, SpotInput{Kind: KindWatch, Model: in.Model, MaxCalls: in.MaxSteps,
			Goal: fmt.Sprintf("Problem: %s\nNamespace: %s\nEarlier report:\n%s\n\nCheck whether it is still there.",
				in.Subject, orAll(in.Namespace), truncate(in.Report, 3000))}, nil)
		if err != nil {
			if ctx.Err() != nil || workflow.GetVersion(ctx, changeWatchGoesOn, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
				return Report{}, err
			}
			// One failed check is not the end of a long watch.
			failed++
			note := "This check failed: " + truncate(errText(err), 300)
			st.Checks = append(st.Checks, note)
			post(ctx, in.Room, leaderUser, note)
			if failed >= maxFailedChecks || !workflow.Now(ctx).Before(deadline) {
				outcome = "could not be checked"
				break
			}
			a.suspend(ctx)
			st.State = "waiting (spot suspended)"
			continue
		}
		failed = 0
		if v.Resolved && workflow.GetVersion(ctx, changeCheck, workflow.DefaultVersion, 1) == 1 {
			var h Health
			err := workflow.ExecuteActivity(chatCtx(ctx), leaderActs.Check, in.Namespace, in.Object).Get(ctx, &h)
			switch {
			case err != nil:
				v.Summary += " (Not checked against the cluster: " + truncate(errText(err), 200) + ")"
			case !h.Known:
				v.Summary += " (The spot's word only: " + h.Detail + ")"
			case h.Healthy:
				v.Summary += " (The cluster agrees: " + h.Detail + ")"
			default:
				v.Resolved = false
				v.Summary = "The spot said resolved, the cluster does not: " + h.Detail + ". Spot: " + v.Summary
			}
		}
		st.Checks = append(st.Checks, v.Summary)
		if !a.talked {
			post(ctx, in.Room, spotUser(a.name), v.Summary)
		}
		if v.Resolved {
			outcome = "resolved"
			break
		}
		if !workflow.Now(ctx).Before(deadline) {
			outcome = "still there when the watch ended"
			break
		}
		a.suspend(ctx)
		st.State = "waiting (spot suspended)"
	}
	st.State = outcome
	text := fmt.Sprintf("%s: %s", in.Subject, outcome)
	if n := len(st.Checks); n > 0 {
		text += ". " + st.Checks[n-1]
	}
	if quiet(ctx) {
		tellTeam(ctx, "Watch ended. "+truncate(text, 600))
	} else {
		post(ctx, in.Room, leaderUser, text)
	}
	remember(ctx, KindWatch, in.Subject, text)
	return Report{Kind: KindWatch, Text: text}, nil
}

// waitForCheck waits until the next check is due. A signal can move it or end
// the watch.
func waitForCheck(ctx workflow.Context, control workflow.ReceiveChannel, every *time.Duration, deadline time.Time, asked *[]Message) (stop bool, err error) {
	messages := workflow.GetSignalChannel(ctx, SignalMessage)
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
		sel.AddReceive(messages, func(c workflow.ReceiveChannel, _ bool) {
			var m Message
			c.Receive(ctx, &m)
			if strings.EqualFold(strings.TrimSpace(m.Text), "stop") {
				stop = true
				return
			}
			*asked = append(*asked, m)
			due = true // a person asked: check now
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

// ReflectionWorkflow gathers observations until they go quiet, then reflects on
// them once.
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

	report, err := reflectOnce(ctx, in, pending)
	if err != nil {
		// Keep the cool-down below, so a broken model is not retried at once.
		workflow.GetLogger(ctx).Warn("reflection failed", "error", err)
		report = Report{Kind: KindReflection, Text: "failed: " + errText(err)}
		sayFailed(ctx, fmt.Sprintf("I could not reflect on %d observations", len(pending)), err)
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
		Subject: e.Subject, Namespace: e.Namespace, Object: e.Object, Model: in.Model, MaxSteps: in.MaxSteps, Watch: true, Every: in.Every, For: in.For,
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

// reflectOnce has a spot reflect on what the leader saw, and the leader decide
// on that: with what x-ray remembers and what is already running in front of it.
func reflectOnce(ctx workflow.Context, in ReflectionInput, obs []Observation) (Report, error) {
	var situation string
	if err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Awareness, obs).Get(ctx, &situation); err != nil {
		return Report{}, err
	}
	// The leader decides. A spot costs far more than a decision, so one is only
	// started when the decision asks for it.
	if workflow.GetVersion(ctx, changeDecideFirst, workflow.DefaultVersion, 1) == 1 {
		e, err := decide(ctx, in.Model, situation)
		if err != nil {
			return Report{}, err
		}
		if e.Escalate && in.Escalate {
			report := Report{Kind: KindReflection, Text: e.Reason, Started: escalate(ctx, in, e)}
			if report.Started != "" {
				tellTeam(ctx, "Investigating: "+e.Subject+" ("+report.Started+")")
			}
			return report, nil
		}
		if !e.Reflect {
			return Report{Kind: KindReflection, Text: e.Reason}, nil
		}
	}
	a, err := startSpot(ctx, KindReflection)
	if err != nil {
		return Report{}, err
	}
	if workflow.GetVersion(ctx, changeTalk, workflow.DefaultVersion, 1) == 1 {
		a.room = openRoom(ctx, reflectionRoom, "Reflection spot")
	}
	res, err := a.run(ctx, SpotInput{Kind: KindReflection, Model: in.Model, MaxCalls: in.MaxSteps, Goal: situation}, nil)
	a.stop(ctx) // free the worker before anything else is started
	if err != nil {
		return Report{}, err
	}
	remember(ctx, KindReflection, "cluster", res.Text)
	// The reflection itself is in the spot's room; the team gets the decisions
	// that start something.
	calm := quiet(ctx)
	team := ""
	if !calm {
		team = openRoom(ctx, teamRoom, "alwayson team")
		if a.talked {
			post(ctx, team, leaderUser, "Reflection: "+truncate(res.Text, 1500))
		} else {
			post(ctx, team, spotUser(a.name), res.Text)
		}
	}
	report := Report{Kind: KindReflection, Agent: a.name, Text: res.Text, Steps: a.steps}
	e, err := decide(ctx, in.Model, situation+"\nYour reflection spot found:\n"+truncate(res.Text, 6000))
	if err != nil {
		return report, err
	}
	if e.Escalate && in.Escalate {
		report.Started = escalate(ctx, in, e)
	}
	switch {
	case report.Started != "" && calm:
		tellTeam(ctx, "Investigating: "+e.Subject+" ("+report.Started+")")
	case report.Started != "":
		post(ctx, team, leaderUser, "Decision: investigate. "+e.Reason+" ("+report.Started+")")
	case !calm:
		post(ctx, team, leaderUser, "Decision: nothing new to start. "+e.Reason)
	}
	return report, nil
}

// quiet is whether this run keeps the rooms to what matters.
func quiet(ctx workflow.Context) bool {
	return workflow.GetVersion(ctx, changeQuiet, workflow.DefaultVersion, 1) == 1
}

// taskLine is the one line people read for a task.
func taskLine(in SpotInput, job string) string {
	first, _, _ := strings.Cut(in.Goal, "\n")
	switch in.Kind {
	case KindReflection:
		return "Task: check the new cluster events."
	case KindReasoning:
		return "Task: routine review of the cluster."
	case KindWatch:
		return "Task: is it still broken? " + truncate(strings.TrimPrefix(first, "Problem: "), 160) + " [" + job + "]"
	}
	return "Task: " + truncate(strings.TrimPrefix(first, "Problem: "), 160) + " [" + job + "]"
}

// tellTeam is the leader speaking to people.
func tellTeam(ctx workflow.Context, text string) {
	post(ctx, openRoom(ctx, teamRoom, "alwayson team"), leaderUser, text)
}

// sayFailed tells the team room about a loop nobody is waiting on.
func sayFailed(ctx workflow.Context, what string, err error) {
	if ctx.Err() == nil && workflow.GetVersion(ctx, changeSayLoopFailed, workflow.DefaultVersion, 1) == 1 {
		post(ctx, openRoom(ctx, teamRoom, "alwayson team"), leaderUser, what+": "+truncate(errText(err), 300))
	}
}

// ReasoningWorkflow is the routine pass. It starts a spot only when the
// leader has something to look at.
func ReasoningWorkflow(ctx workflow.Context, in ReasoningInput) (Report, error) {
	var snapshot string
	if err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Snapshot).Get(ctx, &snapshot); err != nil {
		return Report{}, err
	}
	if snapshot == "" {
		return Report{Kind: KindReasoning, Skipped: true, Text: "nothing to review"}, nil
	}
	a, err := startSpot(ctx, KindReasoning)
	if err != nil {
		return Report{}, err
	}
	defer a.stop(ctx)
	if workflow.GetVersion(ctx, changeTalk, workflow.DefaultVersion, 1) == 1 {
		a.room = openRoom(ctx, reviewRoom, "Review spot")
	}
	res, err := a.run(ctx, SpotInput{Kind: KindReasoning, Model: in.Model, MaxCalls: in.MaxSteps, Goal: "Current state:\n" + snapshot}, nil)
	if err != nil {
		sayFailed(ctx, "The routine review failed", err)
		return Report{}, err
	}
	text := res.Text
	remember(ctx, KindReasoning, "cluster", text)
	if a.talked {
		if !quiet(ctx) {
			tellTeam(ctx, "Routine review: "+truncate(text, 1500))
		}
	} else {
		post(ctx, openRoom(ctx, teamRoom, "alwayson team"), spotUser(a.name), text)
	}
	return Report{Kind: KindReasoning, Agent: a.name, Text: text, Steps: a.steps}, nil
}

// appendObservations keeps one entry per object and reason, newest message.
func appendObservations(have, more []Observation) []Observation {
	return capObservations(have, more, maxObservations)
}

// capObservations merges more into have and keeps at most limit. Room is taken
// from the namespace that has most, so a noisy one cannot push out a quiet one.
func capObservations(have, more []Observation, limit int) []Observation {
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
	for len(have) > limit {
		count := map[string]int{}
		for _, o := range have {
			count[o.Namespace]++
		}
		drop := 0
		for i, o := range have {
			if count[o.Namespace] > count[have[drop].Namespace] {
				drop = i
			}
		}
		have = slices.Delete(have, drop, drop+1)
	}
	return have
}

func orAll(ns string) string {
	if ns == "" {
		return "(all)"
	}
	return ns
}
