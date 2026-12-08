package durable

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"github.com/triageagent-dev/alwayson/internal/matrix"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

const reflectionID = "alwayson-reflection"

// LeaderDeps are what the leader gives the workflows.
type LeaderDeps struct {
	Remember func(ctx context.Context, text, title, typ, about, ttl string, extra map[string]string) error
	Snapshot func() string                                             // open issues and recent warnings; empty: nothing to review
	Recall   func(ctx context.Context, query string) ([]string, error) // x-ray memory
	// Runner runs the ax CLI; tests replace it.
	Runner func(ctx context.Context, args ...string) (string, error)
}

// LeaderActivities run in the always-on process: spot lifecycle, memory and
// what the leader knows.
type LeaderActivities struct {
	o      Options
	deps   LeaderDeps
	client client.Client
	matrix *matrix.Client // nil: no messenger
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
	if _, err := a.deps.Runner(ctx, "get", "task", name); err != nil {
		manifest, err := a.manifest(name)
		if err != nil {
			return temporal.NewNonRetryableApplicationError(err.Error(), "BadTemplate", nil)
		}
		f, err := os.CreateTemp("", "agent-*.yaml")
		if err != nil {
			return err
		}
		defer os.Remove(f.Name())
		_, werr := f.WriteString(manifest)
		if err := errors.Join(werr, f.Close()); err != nil {
			return err
		}
		if out, err := a.deps.Runner(ctx, "apply", "-f", f.Name()); err != nil {
			return fmt.Errorf("ax apply: %w: %s", err, truncate(out, 400))
		}
	}
	out, err := a.deps.Runner(ctx, "resume", "task", name)
	if err != nil && !strings.Contains(strings.ToLower(out), "already running") {
		return fmt.Errorf("ax resume: %w: %s", err, truncate(out, 400))
	}
	return nil
}

// Suspend checkpoints a spot and frees its worker until Spawn resumes it.
func (a *LeaderActivities) Suspend(ctx context.Context, name string) error {
	out, err := a.deps.Runner(ctx, "suspend", "task", name)
	if err != nil && !strings.Contains(strings.ToLower(out), "suspended") {
		return fmt.Errorf("ax suspend: %w: %s", err, truncate(out, 400))
	}
	return nil
}

// Remove deletes the spot's task. A task that is gone is fine.
func (a *LeaderActivities) Remove(ctx context.Context, name string) error {
	out, err := a.deps.Runner(ctx, "delete", "task", name)
	if err != nil && !strings.Contains(strings.ToLower(out), "notfound") && !strings.Contains(strings.ToLower(out), "not found") {
		return fmt.Errorf("ax delete: %w: %s", err, truncate(out, 400))
	}
	return nil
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
	return a.deps.Remember(ctx, text, kind+" report: "+truncate(about, 80), kind, truncate(attr, 120), "7d",
		map[string]string{"source": "alwayson-durable", "workflow": workflowID})
}

// Snapshot describes what the leader currently sees.
func (a *LeaderActivities) Snapshot(context.Context) (string, error) {
	if a.deps.Snapshot == nil {
		return "", nil
	}
	return truncate(a.deps.Snapshot(), 8000), nil
}

func axRunner(ctx context.Context, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ax", args...).CombinedOutput()
	return string(out), err
}

// Leader starts the loops. It is usable at once: until Temporal answers,
// starting work fails and observations wait.
type Leader struct {
	o      Options
	client atomic.Pointer[clientHolder]
	obs    chan Observation
}

type clientHolder struct{ c client.Client }

// ErrNotReady means Temporal has not been reached yet.
var ErrNotReady = errors.New("temporal is not connected yet")

// StartLeader runs the leader's worker, the reasoning schedule and the
// observation feed in the background until ctx ends.
func StartLeader(ctx context.Context, o Options, deps LeaderDeps) *Leader {
	if deps.Runner == nil {
		deps.Runner = axRunner
	}
	l := &Leader{o: o, obs: make(chan Observation, 256)}
	go func() {
		c, err := dial(ctx, o)
		if err != nil {
			return
		}
		defer c.Close()
		// The leader's own ADK agent; the model is built from GEMINI_API_KEY.
		plugin, err := googleadk.NewPlugin(googleadk.Config{})
		if err != nil {
			o.Log.Error().Err(err).Str("component", "durable").Msg("leader agent not set up")
			return
		}
		w := worker.New(c, LeaderQueue, worker.Options{Plugins: []worker.Plugin{plugin}})
		w.RegisterWorkflow(RCAWorkflow)
		w.RegisterWorkflow(ReflectionWorkflow)
		w.RegisterWorkflow(ReasoningWorkflow)
		w.RegisterWorkflow(WatchWorkflow)
		messenger, err := newMatrix(o)
		if err != nil {
			o.Log.Error().Err(err).Str("component", "matrix").Msg("messenger off")
		}
		w.RegisterActivity(&LeaderActivities{o: o, deps: deps, client: c, matrix: messenger})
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
	select {
	case l.obs <- o:
	default: // a storm: the ones queued already say enough
	}
}

// feed sends observations in batches, so that a burst of events is a few
// signals and one reflection.
func (l *Leader) feed(ctx context.Context, c client.Client) {
	const window = 2 * time.Second
	var batch []Observation
	var flush <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case o := <-l.obs:
			batch = appendObservations(batch, []Observation{o})
			if flush == nil {
				flush = time.After(window)
			}
		case <-flush:
			flush = nil
			_, err := c.SignalWithStartWorkflow(ctx, reflectionID, SignalObservations, batch,
				client.StartWorkflowOptions{ID: reflectionID, TaskQueue: LeaderQueue}, ReflectionWorkflow, ReflectionInput{
					Model: l.o.Model,
					Quiet: l.o.ReflectionQuiet, MaxWait: l.o.ReflectionMaxWait, MinGap: l.o.ReflectionMinGap, MaxSteps: l.o.MaxSteps,
					Escalate: l.o.Escalate, Every: l.o.WatchEvery, For: l.o.WatchFor,
				})
			if err != nil {
				l.o.Log.Warn().Err(err).Str("component", "durable").Int("observations", len(batch)).Msg("reflection signal failed")
			}
			batch = nil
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
		ID:                       fmt.Sprintf("rca-%d", time.Now().UnixNano()),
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
