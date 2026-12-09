package durable

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Changes to a workflow's commands are made behind one of these, so that a job
// started by an earlier release still replays (replay_test.go).
const (
	changeSayFailure  = "rca-says-why-it-failed"
	changeSayUnread   = "rca-says-what-it-did-not-pass-on"
	changeCheck       = "watch-checks-the-cluster"
	changeWatchGoesOn = "watch-goes-on-after-a-failed-check"
	changeTalk        = "spots-talk-in-rooms"
	changeQuiet       = "rooms-hold-only-what-matters"
)

// maxFailedChecks ends a watch that cannot look any more.
const maxFailedChecks = 3

const (
	spotPrefix = "ao-"
	// A spot reports every model and tool call. This long without a word and
	// the leader wakes it: it may be suspended or restarted.
	quietSpot = 3 * time.Minute
	maxWakes  = 5
)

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

// ReflectionWorkflow is the periodic pass over what the decisions left: the
// issues that changed. A spot looks for what they have in common.
func ReflectionWorkflow(ctx workflow.Context, in ReasoningInput) (Report, error) {
	return pass(ctx, KindReflection, reflectionRoom, "Reflection spot", in)
}

// ReasoningWorkflow is the periodic pass over issues and patterns: a spot
// builds knowledge from them.
func ReasoningWorkflow(ctx workflow.Context, in ReasoningInput) (Report, error) {
	return pass(ctx, KindReasoning, reasoningRoom, "Reasoning spot", in)
}

// pass gives a spot the material of one loop. The spot saves what it finds in
// memory itself and answers briefly in its room.
func pass(ctx workflow.Context, kind, alias, name string, in ReasoningInput) (Report, error) {
	a, err := startSpot(ctx, kind)
	if err != nil {
		return Report{}, err
	}
	defer a.stop(ctx)
	a.room = openRoom(ctx, alias, name)
	res, err := a.run(ctx, SpotInput{Kind: kind, Model: in.Model, MaxCalls: in.MaxSteps, Goal: in.Material}, nil)
	if err != nil {
		return Report{}, err
	}
	if !a.talked {
		post(ctx, a.room, spotUser(a.name), res.Text)
	}
	return Report{Kind: kind, Agent: a.name, Text: res.Text, Steps: a.steps}, nil
}

// loopTurns is how many intervals a loop lives through before it starts its
// history again.
const loopTurns = 500

// LoopWorkflow is one periodic loop: it waits, looks at what changed and starts
// a pass only when something did. Temporal so shows two loops, and a job for
// every piece of work, not one for every empty turn.
func LoopWorkflow(ctx workflow.Context, in LoopInput) error {
	settings := workflow.GetSignalChannel(ctx, SignalLoop)
	for range loopTurns {
		for settings.ReceiveAsync(&in) {
		}
		if in.Every <= 0 {
			return nil
		}
		due := false
		tctx, cancel := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(settings, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, &in) })
		sel.AddFuture(workflow.NewTimer(tctx, in.Every), func(workflow.Future) { due = true })
		sel.Select(ctx)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !due {
			continue
		}
		var material string
		if err := workflow.ExecuteActivity(leaderCtx(ctx), leaderActs.Material, in.Kind, in.Every).Get(ctx, &material); err != nil {
			workflow.GetLogger(ctx).Warn("loop could not look", "loop", in.Kind, "error", err)
			continue
		}
		issues, _, _ := strings.Cut(material, patternsHeading)
		if material == "" || !hasNewLine(issues, in.Seen) {
			continue // the same problem going on is no reason for another spot
		}
		run := ReflectionWorkflow
		if in.Kind == KindReasoning {
			run = ReasoningWorkflow
		}
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:               fmt.Sprintf("%s-%s", in.Kind, workflow.Now(ctx).UTC().Format("0102-150405")),
			TaskQueue:                LeaderQueue,
			WorkflowExecutionTimeout: time.Hour,
		})
		args := ReasoningInput{Model: in.Model, MaxSteps: in.MaxSteps, Material: material}
		if err := workflow.ExecuteChildWorkflow(cctx, run, args).Get(ctx, nil); err != nil {
			workflow.GetLogger(ctx).Warn("pass failed", "loop", in.Kind, "error", err)
			continue
		}
		in.Seen = issues
	}
	for settings.ReceiveAsync(&in) {
	}
	return workflow.NewContinueAsNewError(ctx, LoopWorkflow, in)
}

// hasNewLine is whether lines holds one that seen does not.
func hasNewLine(lines, seen string) bool {
	old := strings.Split(seen, "\n")
	for _, line := range strings.Split(lines, "\n") {
		if !slices.Contains(old, line) {
			return true
		}
	}
	return false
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
		return "Task: find the patterns in the recent issues."
	case KindReasoning:
		return "Task: build knowledge from the issues and patterns."
	case KindWatch:
		return "Task: is it still broken? " + truncate(strings.TrimPrefix(first, "Problem: "), 160) + " [" + job + "]"
	}
	return "Task: " + truncate(strings.TrimPrefix(first, "Problem: "), 160) + " [" + job + "]"
}

// tellTeam is the leader speaking to people.
func tellTeam(ctx workflow.Context, text string) {
	post(ctx, openRoom(ctx, teamRoom, "alwayson team"), leaderUser, text)
}

func orAll(ns string) string {
	if ns == "" {
		return "(all)"
	}
	return ns
}
