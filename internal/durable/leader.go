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

// LeaderDeps are what the leader gives the workflows.
type LeaderDeps struct {
	Remember func(ctx context.Context, text, title, typ, about, ttl string, extra map[string]string) error
	// Issues describes the issues that changed within since; empty when none did.
	Issues func(since time.Duration) string
	Recall func(ctx context.Context, query string) ([]string, error) // x-ray memory
	Tasks  Tasks                                                     // nil: ax-server at --ax-server
	// Chat answers the team room.
	Chat func(context.Context, []Turn) (string, error)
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

// keepFinished is how many finished spots stay, suspended, to be seen in AX Studio.
const keepFinished = 10

// Remove ends a spot: it is suspended, which frees its worker, and the oldest
// of the finished ones are deleted. A spot that cannot be suspended is deleted.
func (a *LeaderActivities) Remove(ctx context.Context, name string) error {
	if err := a.deps.Tasks.Suspend(ctx, name); err != nil {
		return a.deps.Tasks.Delete(ctx, name)
	}
	done, err := a.deps.Tasks.Finished(ctx, spotPrefix)
	if err != nil {
		return err
	}
	for _, old := range done[:max(0, len(done)-keepFinished)] {
		if err := a.deps.Tasks.Delete(ctx, old); err != nil {
			return err
		}
	}
	return nil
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

// Material is what one loop works on: for reflection the issues that changed,
// patternsHeading starts the second part of what a reasoning pass is given.
const patternsHeading = "\n\nPatterns in memory:"

// for reasoning those and the patterns in memory. Empty means nothing is new.
func (a *LeaderActivities) Material(ctx context.Context, kind string, since time.Duration) (string, error) {
	if a.deps.Issues == nil {
		return "", nil
	}
	issues := a.deps.Issues(since)
	if issues == "" {
		return "", nil
	}
	out := "Issues:\n" + issues
	if kind == KindReasoning && a.deps.Recall != nil {
		notes, err := a.deps.Recall(ctx, "pattern")
		if err != nil {
			return "", err
		}
		out += patternsHeading + "\n" + strings.Join(notes, "\n")
	}
	return truncate(out, 8000), nil
}

// Leader starts the loops. It is usable at once: until Temporal answers,
// starting work fails and observations wait.
type Leader struct {
	o      Options
	client atomic.Pointer[clientHolder]

	traces     *traces // nil only in tests
	chat       func(context.Context, []Turn) (string, error)
	activities *LeaderActivities
}

type clientHolder struct{ c client.Client }

// ErrNotReady means Temporal has not been reached yet.
var ErrNotReady = errors.New("temporal is not connected yet")

// StartLeader runs the leader's worker, the reasoning schedule and the
// observation feed in the background until ctx ends.
func StartLeader(ctx context.Context, o Options, deps LeaderDeps) *Leader {
	l := &Leader{o: o, chat: deps.Chat}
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
		flush, err := t.start(ctx, "alwayson-leader", o.Tenant, "")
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
		w.RegisterWorkflow(LoopWorkflow)
		w.RegisterWorkflow(WatchWorkflow)
		w.RegisterActivity(activities)
		if err := w.Start(); err != nil {
			o.Log.Error().Err(err).Str("component", "durable").Msg("leader worker not started")
			return
		}
		defer w.Stop()
		l.client.Store(&clientHolder{c})
		if err := l.ensureLoops(ctx, c); err != nil {
			o.Log.Warn().Err(err).Str("component", "durable").Msg("loops not started")
		}
		o.Log.Info().Str("component", "durable").Str("temporal", o.Address).Dur("reasoningInterval", o.ReasoningInterval).Msg("leader started")
		if messenger != nil {
			go l.listen(ctx, c, messenger)
		}
		<-ctx.Done()
	}()
	return l
}

// ensureLoops starts the two loops, or tells running ones their settings.
func (l *Leader) ensureLoops(ctx context.Context, c client.Client) error {
	for kind, every := range map[string]time.Duration{KindReflection: l.o.SpotReflectionInterval, KindReasoning: l.o.ReasoningInterval} {
		id := "alwayson-" + kind + "-loop"
		in := LoopInput{Kind: kind, Every: every, Model: l.o.Model, MaxSteps: l.o.MaxSteps}
		if every <= 0 {
			var notFound *serviceerror.NotFound
			if err := c.SignalWorkflow(ctx, id, "", SignalLoop, in); err != nil && !errors.As(err, &notFound) {
				return err
			}
			continue
		}
		if _, err := c.SignalWithStartWorkflow(ctx, id, SignalLoop, in,
			client.StartWorkflowOptions{ID: id, TaskQueue: LeaderQueue}, LoopWorkflow, in); err != nil {
			return err
		}
	}
	return nil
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

// Reason runs a reasoning pass now.
func (l *Leader) Reason(ctx context.Context) error {
	c, err := l.conn()
	if err != nil {
		return err
	}
	material, err := l.activities.Material(ctx, KindReasoning, 24*time.Hour)
	if err != nil {
		return err
	}
	if material == "" {
		return errors.New("no issue changed in the last day: nothing to reason about")
	}
	_, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: KindReasoning + "-now", TaskQueue: LeaderQueue},
		ReasoningWorkflow, ReasoningInput{Model: l.o.Model, MaxSteps: l.o.MaxSteps, Material: material})
	return err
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
