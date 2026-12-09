package durable

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/triageagent-dev/alwayson/internal/matrix"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"google.golang.org/adk/v2/model"
)

const reflectionID = "alwayson-reflection"

// LeaderDeps are what the leader gives the workflows.
type LeaderDeps struct {
	Remember func(ctx context.Context, text, title, typ, about, ttl string, extra map[string]string) error
	Snapshot func() string                                             // open issues and recent warnings; empty: nothing to review
	Recall   func(ctx context.Context, query string) ([]string, error) // x-ray memory
	Tasks    Tasks                                                     // nil: ax-server at --ax-server
	Decide   Decider                                                   // nil: the model
	// KeepToken stores the access token where the spots' egress reads it.
	KeepToken func(ctx context.Context, token string) error
	Check     ObjectChecker // nil: a watch has only the spot's word
}

// LeaderActivities run in the always-on process: spot lifecycle, memory and
// what the leader knows.
type LeaderActivities struct {
	o      Options
	deps   LeaderDeps
	client client.Client
	matrix *matrix.Client // nil: no messenger
	traces *traces        // nil only in tests
}

// Awareness is what the leader decides on: the observations, what x-ray
// remembers about them and what is running in Temporal.
func (a *LeaderActivities) Awareness(ctx context.Context, obs []Observation) (string, error) {
	var b strings.Builder
	b.WriteString("New observations:\n")
	var query []string
	for _, o := range obs {
		fmt.Fprintf(&b, "- %s %s/%s %s: %s\n", o.Kind, o.Namespace, o.Object, o.Reason, o.Message)
		if len(query) < 8 {
			query = append(query, o.Namespace+" "+o.Object+" "+o.Reason)
		}
	}
	b.WriteString("\nWhat x-ray memory knows:\n")
	if a.deps.Recall == nil {
		b.WriteString("(x-ray is not connected)\n")
	} else if notes, err := a.deps.Recall(ctx, strings.Join(query, "; ")); err != nil {
		fmt.Fprintf(&b, "(recall failed: %s)\n", truncate(err.Error(), 200))
	} else if len(notes) == 0 {
		b.WriteString("(nothing)\n")
	} else {
		for _, n := range notes {
			fmt.Fprintf(&b, "- %s\n", truncate(strings.ReplaceAll(n, "\n", " "), 600))
		}
	}
	b.WriteString("\nAlready being worked on:\n")
	b.WriteString(a.running(ctx))
	return truncate(b.String(), 12000), nil
}

// running lists the open investigations and watches with how far they are.
func (a *LeaderActivities) running(ctx context.Context) string {
	if a.client == nil {
		return "(unknown)\n"
	}
	res, err := a.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Query: "ExecutionStatus='Running' AND (WorkflowType='RCAWorkflow' OR WorkflowType='WatchWorkflow')", PageSize: 20,
	})
	if err != nil {
		return "(unknown: " + truncate(err.Error(), 200) + ")\n"
	}
	var b strings.Builder
	for _, e := range res.Executions {
		id := e.GetExecution().GetWorkflowId()
		var st Status
		if v, err := a.client.QueryWorkflow(ctx, id, "", QueryStatus); err == nil {
			_ = v.Get(&st)
		}
		fmt.Fprintf(&b, "- %s: %s %s\n", id, st.State, truncate(st.Hypothesis, 200))
	}
	if b.Len() == 0 {
		return "(nothing)\n"
	}
	return b.String()
}

// Spawn creates the spot's AX Task if it is not there and resumes it.
func (a *LeaderActivities) Spawn(ctx context.Context, name string) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	_, found, err := a.deps.Tasks.State(ctx, name)
	if err != nil {
		return err
	}
	// A spot costs money: none is started or woken while it cannot be accounted for.
	if a.traces != nil {
		if err := a.traces.up(ctx); err != nil {
			return noTraces(err)
		}
	}
	if !found {
		// Every spot has its own rate limit, so the number of spots is what
		// bounds the load on the model provider.
		if a.o.MaxSpots > 0 {
			busy, err := a.deps.Tasks.Busy(ctx, spotPrefix)
			if err != nil {
				return err
			}
			if busy >= a.o.MaxSpots {
				return temporal.NewApplicationError(fmt.Sprintf("all %d spots are busy", a.o.MaxSpots), "NoFreeSpot")
			}
		}
		manifest, err := a.manifest(name)
		if err != nil {
			return temporal.NewNonRetryableApplicationError(err.Error(), "BadTemplate", nil)
		}
		if err := a.deps.Tasks.Create(ctx, []byte(manifest)); err != nil {
			if isBadTemplate(err) {
				return temporal.NewNonRetryableApplicationError(err.Error(), "BadTemplate", nil)
			}
			return fmt.Errorf("create task: %w", err)
		}
	}
	if err := a.deps.Tasks.Resume(ctx, name); err != nil {
		return fmt.Errorf("resume task: %w", err)
	}
	return nil
}

// Suspend checkpoints a spot and frees its worker until Spawn resumes it.
func (a *LeaderActivities) Suspend(ctx context.Context, name string) error {
	return a.deps.Tasks.Suspend(ctx, name)
}

// Remove deletes the spot's task. A task that is gone is fine.
func (a *LeaderActivities) Remove(ctx context.Context, name string) error {
	return a.deps.Tasks.Delete(ctx, name)
}

// Check asks the cluster about an object, so that "resolved" does not rest on a
// model alone.
func (a *LeaderActivities) Check(ctx context.Context, namespace, object string) (Health, error) {
	if a.deps.Check == nil {
		return Health{Detail: "no cluster check available"}, nil
	}
	return a.deps.Check(ctx, namespace, object)
}

func (a *LeaderActivities) manifest(name string) (string, error) {
	tmpl, err := os.ReadFile(a.o.TaskTemplate)
	if err != nil {
		return "", fmt.Errorf("--agent-task-template: %w", err)
	}
	token, err := os.ReadFile(a.o.KubeToken)
	if err != nil {
		return "", fmt.Errorf("--agent-kube-token: %w", err)
	}
	ca, err := os.ReadFile(a.o.KubeCA)
	if err != nil {
		return "", fmt.Errorf("--agent-kube-ca: %w", err)
	}
	return strings.NewReplacer(
		"__NAME__", name,
		"__KUBE_TOKEN__", strings.TrimSpace(string(token)),
		"__KUBE_CA_DATA__", base64.StdEncoding.EncodeToString(ca),
	).Replace(string(tmpl)), nil
}

// Remember saves a report in x-ray memory.
func (a *LeaderActivities) Remember(ctx context.Context, kind, about, workflowID, text string) error {
	if a.deps.Remember == nil {
		return nil
	}
	// x-ray reads about as part of "key=value,key=value": a person's sentence
	// may hold both signs.
	attr := strings.NewReplacer(",", ";", "=", " ", "\n", " ").Replace(about)
	err := a.deps.Remember(ctx, text, kind+" report: "+truncate(about, 80), kind, truncate(attr, 120), "7d",
		map[string]string{"source": "alwayson-durable", "workflow": workflowID})
	if err != nil && strings.HasPrefix(err.Error(), "tool error:") {
		// x-ray read the call and refused it: it will refuse it again.
		return temporal.NewNonRetryableApplicationError(err.Error(), "MemoryRejected", err)
	}
	return err
}

// Snapshot describes what the leader currently sees.
func (a *LeaderActivities) Snapshot(context.Context) (string, error) {
	if a.deps.Snapshot == nil {
		return "", nil
	}
	return truncate(a.deps.Snapshot(), 8000), nil
}

// Leader starts the loops. It is usable at once: until Temporal answers,
// starting work fails and observations wait.
type Leader struct {
	o      Options
	client atomic.Pointer[clientHolder]

	mu      sync.Mutex
	pending []Observation // seen and not yet sent to the reflection loop
	arrived chan struct{}

	traces     *traces // nil only in tests
	decider    Decider
	activities *LeaderActivities
}

type clientHolder struct{ c client.Client }

// ErrNotReady means Temporal has not been reached yet.
var ErrNotReady = errors.New("temporal is not connected yet")

// StartLeader runs the leader's worker, the reasoning schedule and the
// observation feed in the background until ctx ends.
func StartLeader(ctx context.Context, o Options, deps LeaderDeps) *Leader {
	l := &Leader{o: o, arrived: make(chan struct{}, 1), decider: deps.Decide}
	if l.decider == nil {
		l.decider = genaiDecider
	}
	t, err := newTraces(o)
	if err != nil {
		o.Log.Error().Err(err).Str("component", "durable").Msg("no traces, no spend: the loops are off")
		return l
	}
	l.traces = t
	if deps.Tasks == nil {
		tasks, err := newAXTasks(o.AXServer)
		if err != nil {
			o.Log.Error().Err(err).Str("component", "durable").Msg("no spots: AX is not reachable")
			return l
		}
		deps.Tasks = tasks
	}
	go func() {
		for t.up(ctx) != nil {
			o.Log.Warn().Err(t.up(ctx)).Str("component", "durable").Msg("no traces, no spend: waiting for ego")
			select {
			case <-ctx.Done():
				return
			case <-time.After(20 * time.Second):
			}
		}
		flush, err := t.start(ctx, "alwayson-leader", o.Tenant, leaderAgent)
		if err != nil {
			o.Log.Error().Err(err).Str("component", "durable").Msg("no traces, no spend: the loops are off")
			return
		}
		defer flush()
		c, err := dial(ctx, o)
		if err != nil {
			return
		}
		defer c.Close()
		// The leader's own ADK agent.
		config := googleadk.Config{}
		if isClaude(o.Model) {
			auth, err := newClaudeAuth(o)
			if err != nil {
				o.Log.Error().Err(err).Str("component", "durable").Msg("no Claude credential: the loops are off")
				return
			}
			config.Models = map[string]googleadk.ModelFactory{o.Model: func(ctx context.Context, name string) (model.LLM, error) {
				return claudeModel(ctx, name, auth)
			}}
			if deps.Decide == nil {
				l.decider = modelDecider(func(ctx context.Context, name string) (model.LLM, error) { return claudeModel(ctx, name, auth) })
			}
			if deps.KeepToken != nil {
				go auth.publish(ctx, deps.KeepToken, func(err error) {
					o.Log.Warn().Err(err).Str("component", "durable").Msg("access token for the spots not renewed")
				})
			}
		}
		plugin, err := googleadk.NewPlugin(config)
		if err != nil {
			o.Log.Error().Err(err).Str("component", "durable").Msg("leader agent not set up")
			return
		}
		messenger, err := newMatrix(o)
		if err != nil {
			o.Log.Error().Err(err).Str("component", "matrix").Msg("messenger off")
		}
		activities := &LeaderActivities{o: o, deps: deps, client: c, matrix: messenger, traces: t}
		l.activities = activities
		alerts := &retryAlerts{log: o.Log, tell: activities.alert}
		w := worker.New(c, LeaderQueue, worker.Options{
			Plugins:      []worker.Plugin{plugin},
			Interceptors: []interceptor.WorkerInterceptor{&spendGate{t: t}, alerts},
		})
		w.RegisterWorkflow(RCAWorkflow)
		w.RegisterWorkflow(ReflectionWorkflow)
		w.RegisterWorkflow(ReasoningWorkflow)
		w.RegisterWorkflow(WatchWorkflow)
		w.RegisterActivity(activities)
		if err := w.Start(); err != nil {
			o.Log.Error().Err(err).Str("component", "durable").Msg("leader worker not started")
			return
		}
		defer w.Stop()
		l.client.Store(&clientHolder{c})
		if err := l.ensureSchedule(ctx, c); err != nil {
			o.Log.Warn().Err(err).Str("component", "durable").Msg("reasoning schedule not set")
		}
		o.Log.Info().Str("component", "durable").Str("temporal", o.Address).Dur("reasoningInterval", o.ReasoningInterval).Msg("leader started")
		if messenger != nil {
			go l.listen(ctx, c, messenger)
		}
		l.feed(ctx, c)
	}()
	return l
}

// ensureSchedule makes the reasoning schedule match the flag.
func (l *Leader) ensureSchedule(ctx context.Context, c client.Client) error {
	sc := c.ScheduleClient()
	err := sc.GetHandle(ctx, ReasoningSchedule).Delete(ctx)
	var notFound *serviceerror.NotFound
	if err != nil && !errors.As(err, &notFound) {
		return err
	}
	if l.o.ReasoningInterval <= 0 {
		return nil
	}
	_, err = sc.Create(ctx, client.ScheduleOptions{
		ID:      ReasoningSchedule,
		Spec:    client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: l.o.ReasoningInterval}}},
		Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		Action: &client.ScheduleWorkflowAction{
			ID:        "alwayson-reasoning",
			Workflow:  ReasoningWorkflow,
			Args:      []any{ReasoningInput{Model: l.o.Model, MaxSteps: l.o.MaxSteps}},
			TaskQueue: LeaderQueue,
		},
	})
	return err
}

// Observe queues an observation for the reflection loop. It never blocks.
func (l *Leader) Observe(o Observation) {
	o.Message = truncate(o.Message, 300)
	l.mu.Lock()
	l.pending = capObservations(l.pending, []Observation{o}, maxPending)
	l.mu.Unlock()
	l.notify()
}

func (l *Leader) notify() {
	select {
	case l.arrived <- struct{}{}:
	default:
	}
}

// feed sends observations in batches, so that a burst of events is a few
// signals and one reflection. A batch Temporal did not take is sent again.
func (l *Leader) feed(ctx context.Context, c client.Client) {
	sleep := func(d time.Duration) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d):
			return true
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.arrived:
		}
		if !sleep(2 * time.Second) {
			return
		}
		l.mu.Lock()
		batch := l.pending
		l.pending = nil
		l.mu.Unlock()
		if len(batch) == 0 {
			continue
		}
		_, err := c.SignalWithStartWorkflow(ctx, reflectionID, SignalObservations, batch,
			client.StartWorkflowOptions{ID: reflectionID, TaskQueue: LeaderQueue}, ReflectionWorkflow, ReflectionInput{
				Model: l.o.Model,
				Quiet: l.o.ReflectionQuiet, MaxWait: l.o.ReflectionMaxWait, MinGap: l.o.ReflectionMinGap, MaxSteps: l.o.MaxSteps,
				Escalate: l.o.Escalate, Every: l.o.WatchEvery, For: l.o.WatchFor,
			})
		if err != nil {
			l.o.Log.Warn().Err(err).Str("component", "durable").Int("observations", len(batch)).Msg("reflection signal failed; will send again")
			l.mu.Lock()
			l.pending = capObservations(batch, l.pending, maxPending)
			l.mu.Unlock()
			if !sleep(10 * time.Second) {
				return
			}
			l.notify()
		}
	}
}

func (l *Leader) conn() (client.Client, error) {
	h := l.client.Load()
	if h == nil {
		return nil, ErrNotReady
	}
	return h.c, nil
}

// StartRCA starts an investigation and returns its workflow id.
func (l *Leader) StartRCA(ctx context.Context, req RCARequest) (string, error) {
	if strings.TrimSpace(req.Subject) == "" {
		return "", errors.New("subject is required")
	}
	c, err := l.conn()
	if err != nil {
		return "", err
	}
	if req.MaxSteps <= 0 || req.MaxSteps > l.o.MaxSteps {
		req.MaxSteps = l.o.MaxSteps
	}
	req.Model = l.o.Model
	if req.Every <= 0 {
		req.Every = l.o.WatchEvery
	}
	if req.For <= 0 || req.For > l.o.WatchFor {
		req.For = l.o.WatchFor
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		// The same question about the same thing joins the job that is running.
		ID:                       rcaID(req),
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		TaskQueue:                LeaderQueue,
		WorkflowExecutionTimeout: 2 * time.Hour,
	}, RCAWorkflow, req)
	if err != nil {
		return "", err
	}
	return run.GetID(), nil
}

// Hypothesis waits for the first hypothesis of an RCA.
func (l *Leader) Hypothesis(ctx context.Context, id string) (string, error) {
	c, err := l.conn()
	if err != nil {
		return "", err
	}
	h, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: id, UpdateName: UpdateHypothesis, WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return "", err
	}
	var out string
	err = h.Get(ctx, &out)
	return out, err
}

// Status returns where an RCA is.
func (l *Leader) Status(ctx context.Context, id string) (Status, error) {
	c, err := l.conn()
	if err != nil {
		return Status{}, err
	}
	v, err := c.QueryWorkflow(ctx, id, "", QueryStatus)
	if err != nil {
		return Status{}, err
	}
	var st Status
	err = v.Get(&st)
	return st, err
}

// ControlWatch stops a watch or changes how often it checks.
func (l *Leader) ControlWatch(ctx context.Context, id string, m WatchControl) error {
	c, err := l.conn()
	if err != nil {
		return err
	}
	if !strings.HasPrefix(id, "watch-") {
		return errors.New("id is not a watch")
	}
	return c.SignalWorkflow(ctx, id, "", SignalWatch, m)
}

// Reason runs the routine pass now.
func (l *Leader) Reason(ctx context.Context) error {
	c, err := l.conn()
	if err != nil {
		return err
	}
	return c.ScheduleClient().GetHandle(ctx, ReasoningSchedule).Trigger(ctx, client.ScheduleTriggerOptions{})
}

// rcaID names an investigation after what it is about. With an object it is the
// name the leader's own escalation uses.
func rcaID(req RCARequest) string {
	if req.Object != "" {
		return "rca-auto-" + slug(req.Namespace, req.Object)
	}
	return "rca-req-" + shortHash(strings.ToLower(strings.Join(strings.Fields(req.Subject), " "))+"|"+req.Namespace)
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}

// alert says in the team room that something keeps failing.
func (a *LeaderActivities) alert(ctx context.Context, key, text string) {
	if a.matrix == nil {
		return
	}
	room, err := a.matrix.EnsureRoom(ctx, leaderUser, teamRoom, "alwayson team", "alwayson team", a.o.MatrixOperator)
	if err == nil {
		err = a.matrix.Send(ctx, room, leaderUser, key, text)
	}
	if err != nil {
		a.o.Log.Warn().Err(err).Str("component", "matrix").Msg("alert not posted")
	}
}
