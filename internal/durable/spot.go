package durable

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/model"
	"google.golang.org/adk/v2/tool"
	"google.golang.org/adk/v2/tool/functiontool"
	"google.golang.org/adk/v2/tool/mcptoolset"

	"github.com/triageagent-dev/alwayson/internal/matrix"
	mcpclient "github.com/triageagent-dev/alwayson/internal/mcp/client"
	mcpserver "github.com/triageagent-dev/alwayson/internal/mcp/server"
)

const spotSystem = "You are a spot: a worker of alwayson, a read-only Kubernetes triage agent. " +
	"Use your tools to look at the cluster and at x-ray memory; never guess a fact you can read. " +
	"You cannot change anything. Report milestones to your leader with report_progress as you go. " +
	"Your final answer is read in a chat. It is two or three short sentences of plain text, under 60 words: " +
	"what you found, then what a person should do next. No headings, no lists, nothing about your tools, " +
	"your method or your notes, no closing remark. Say so when you do not know. " +
	"A person may write to you while you work: take it into account, and answer if they asked something. "

var tasks = map[string]string{
	KindReflection: "Task: find the patterns in the issues you are given: what they share, what causes what, what is noise. " +
		"Check with your tools. Save each pattern worth keeping with the remember tool, in a type that tool accepts, " +
		"and start the note with \"Pattern:\" so it can be found.",
	KindRCA: "Task: find the root cause of the problem you are given. Early on, give your first hypothesis " +
		"with report_progress and hypothesis=true, then check it.",
	KindReasoning: "Task: from the issues and patterns you are given, build knowledge that helps decide next time. " +
		"Save what is worth keeping with the remember tool, in a type that tool accepts, " +
		"and start the note with \"Knowledge:\" so it can be found.",
	KindWatch: "Task: check whether a known problem is still there, then state your finding with report_verdict.",
}

type progressArgs struct {
	Note       string `json:"note" jsonschema:"what you found or are doing, in one or two sentences"`
	Hypothesis bool   `json:"hypothesis,omitempty" jsonschema:"true when the note is your hypothesis for the cause"`
}

type verdictArgs struct {
	Resolved bool   `json:"resolved" jsonschema:"true when the problem is gone"`
	Summary  string `json:"summary" jsonschema:"what you see now, in one or two sentences"`
}

// spotHost holds what this spot was started with: its MCP servers, the tools
// each may offer and the limits on their calls. It must not change between a
// restart and the replay.
type spotHost struct {
	servers     []string
	allow       map[string][]string // a server without an entry offers every tool
	owners      []string            // GitHub owners a gh call may name
	kubeContext string              // the only context a k8s call may use
}

// guard applies the limits alwayson puts on upstream tools (see mcpserver's
// gateway) to a call of one server's tool.
func (h *spotHost) guard(server string, args map[string]any) error {
	switch strings.ToLower(server) {
	case "gh", "github":
		return mcpserver.CheckGitHubOwner(args, h.owners)
	case "k8s", "kubernetes", "kube":
		// Refuse another context. Nothing is filled in: args may be nil, and a
		// spot's kubeconfig has only its own context.
		_, err := mcpserver.PinKubeContext(args, h.kubeContext)
		return err
	}
	return nil
}

// tracked notes which server each tool of a toolset comes from.
type tracked struct {
	tool.Toolset
	server string
	from   map[string]string
	// down is set once the server could not be reached: the task goes on without
	// its tools rather than fail, or spend retries on every later step.
	down        *bool
	unavailable func(server string)
}

// lost reports whether err means the server is unreachable, and notes it.
func (t tracked) lost(err error) bool {
	if err == nil || temporal.IsCanceledError(err) || errors.Is(err, context.Canceled) {
		return false
	}
	*t.down = true
	t.unavailable(t.server)
	return true
}

// Tools implements tool.Toolset.
func (t tracked) Tools(ctx agent.ReadonlyContext) ([]tool.Tool, error) {
	if *t.down {
		return nil, nil
	}
	list, err := t.Toolset.Tools(ctx)
	if t.lost(err) {
		return nil, nil
	}
	for _, x := range list {
		t.from[x.Name()] = t.server
	}
	return list, err
}

// ProcessRequest keeps the library toolset's own request processing.
func (t tracked) ProcessRequest(ctx agent.Context, req *model.LLMRequest) error {
	if p, ok := t.Toolset.(interface {
		ProcessRequest(agent.Context, *model.LLMRequest) error
	}); ok && !*t.down {
		if err := p.ProcessRequest(ctx, req); !t.lost(err) {
			return err
		}
	}
	return nil
}

// Run is one task: an ADK agent as a workflow.
func (h *spotHost) Run(ctx workflow.Context, in SpotInput) (SpotResult, error) {
	var res SpotResult
	st := Status{State: "working", Agent: workflow.GetInfo(ctx).TaskQueueName}
	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (Status, error) { return st, nil }); err != nil {
		return res, err
	}
	// The task is in the room: read it there, and answer there.
	talking, seen := false, in.Request
	if in.Room != "" && in.Request != "" {
		var task string
		if err := workflow.ExecuteActivity(roomActivity(ctx), actRoomTask, in.Room, in.Request).Get(ctx, &task); err != nil {
			workflow.GetLogger(ctx).Warn("task not read from the room", "error", err)
		} else {
			talking, in.Goal = true, task
		}
	}
	say := func(wctx workflow.Context, text string, final bool) bool {
		if !talking {
			return false
		}
		replyTo := ""
		if final {
			replyTo = in.Request
		}
		if err := workflow.ExecuteActivity(roomActivity(wctx), actRoomSay, in.Room, text, replyTo, final).Get(wctx, nil); err != nil {
			workflow.GetLogger(wctx).Warn("not written to the room", "error", err)
			return false
		}
		return true
	}
	tell := func(p Progress) {
		if parent := workflow.GetInfo(ctx).ParentWorkflowExecution; parent != nil {
			// Not waited for: a leader that is away must not hold up the work.
			workflow.SignalExternalWorkflow(ctx, parent.ID, parent.RunID, SignalProgress, p)
		}
	}
	note := func(s string) {
		st.Steps = append(st.Steps, Step{Do: s})
		tell(Progress{Note: s})
	}

	var findings []string
	progress, err := functiontool.New(functiontool.Config{Name: "report_progress", Description: "Tell your leader a milestone."},
		func(_ agent.Context, a progressArgs) (map[string]any, error) {
			// Steps are in the job's status and history, not in the room: the
			// room gets the result.
			st.Steps = append(st.Steps, Step{Do: a.Note})
			findings = append(findings, a.Note)
			if a.Hypothesis {
				st.Hypothesis = a.Note
			}
			tell(Progress{Note: a.Note, Hypothesis: a.Hypothesis, Say: true})
			return map[string]any{"ok": true}, nil
		})
	if err != nil {
		return res, err
	}
	tools := []tool.Tool{progress}
	if in.Kind == KindWatch {
		verdict, err := functiontool.New(functiontool.Config{Name: "report_verdict", Description: "State whether the watched problem is gone."},
			func(_ agent.Context, a verdictArgs) (map[string]any, error) {
				res.Resolved, res.Summary = a.Resolved, a.Summary
				return map[string]any{"ok": true}, nil
			})
		if err != nil {
			return res, err
		}
		tools = append(tools, verdict)
	}
	var toolsets []tool.Toolset
	from := map[string]string{} // tool name -> server
	for _, name := range h.servers {
		patterns := h.allow[strings.ToLower(name)]
		toolsets = append(toolsets, tracked{server: name, from: from, down: new(bool), unavailable: func(server string) {
			note("the " + server + " tools are unreachable; going on without them")
		}, Toolset: googleadk.NewMCPToolset(googleadk.MCPToolsetOptions{
			Name: name,
			// Without a limit Temporal would retry an unreachable server for ever.
			ActivityOptions: workflow.ActivityOptions{
				StartToCloseTimeout: time.Minute,
				RetryPolicy:         &temporal.RetryPolicy{InitialInterval: 2 * time.Second, BackoffCoefficient: 2, MaximumInterval: 10 * time.Second, MaximumAttempts: 3},
			},
			ToolFilter: func(_ agent.ReadonlyContext, t tool.Tool) bool { return mcpserver.ToolAllowed(patterns, t.Name()) },
		})})
	}

	// Messages the leader passed on. Kept, so every later call sees them.
	var written []string
	messages := workflow.GetSignalChannel(ctx, SignalMessage)
	inbox := func(callCtx agent.Context) []string {
		if wctx, ok := googleadk.WorkflowContext(callCtx); ok && talking {
			var news []matrix.Message
			if err := workflow.ExecuteActivity(roomActivity(wctx), actRoomNews, in.Room, in.Request, seen).Get(wctx, &news); err != nil {
				workflow.GetLogger(wctx).Warn("room not read", "error", err)
			}
			for _, m := range news {
				seen = m.ID
				written = append(written, fmt.Sprintf("Message from %s: %s", matrix.Localpart(m.Sender), m.Body))
			}
		}
		for {
			var m Message
			if !messages.ReceiveAsync(&m) {
				return written
			}
			written = append(written, fmt.Sprintf("Message from %s: %s", m.From, m.Text))
		}
	}
	limit := in.MaxCalls
	if limit <= 0 {
		limit = defaultMaxSteps
	}
	text, err := adkAgent{
		name: agentOf(in.Kind), instruction: spotSystem + tasks[in.Kind] + fmt.Sprintf(" You have at most %d steps: answer as soon as you know.", limit), model: in.Model, goal: in.Goal,
		tools: tools, toolsets: toolsets, maxCalls: in.MaxCalls, progress: note,
		guard: func(t string, args map[string]any) error { return h.guard(from[t], args) },
		inbox: inbox,
	}.run(ctx)
	if err != nil {
		st.State = "failed"
		say(ctx, "I could not finish: "+truncate(errText(err), 500), true)
		return res, err
	}
	if text == "" || text == stoppedAtLimit {
		text = "No final answer within the step limit. Findings so far: " + strings.Join(findings, " ")
	}
	answer := text
	if in.Kind == KindWatch && res.Summary != "" {
		answer = res.Summary
	}
	st.State, st.Report = "done", text
	if say(ctx, answer, true) {
		// The leader reads the answer in the room.
		res.Text, res.Summary = "", ""
		return res, nil
	}
	res.Text = text
	if res.Summary == "" {
		res.Summary = text
	}
	return res, nil
}

// SpotConfig is what a spot works with.
type SpotConfig struct {
	Matrix *matrix.Client // nil: the spot cannot talk in rooms

	Servers     []mcpclient.ServerSpec
	Allow       map[string][]string // per server; a server without an entry offers every tool
	AllowOwners []string
	KubeContext string
}

// RunSpot serves the spot's own task queue until ctx ends: its ADK workflow and
// the model and tool activities of that workflow.
func RunSpot(ctx context.Context, o Options, cfg SpotConfig) error {
	host := &spotHost{allow: cfg.Allow, owners: cfg.AllowOwners, kubeContext: cfg.KubeContext}
	factories := map[string]googleadk.MCPFactory{}
	for _, spec := range cfg.Servers {
		host.servers = append(host.servers, spec.Name)
		factories[spec.Name] = func(context.Context) (tool.Toolset, error) {
			t, err := mcpclient.Transport(spec)
			if err != nil {
				return nil, fmt.Errorf("mcp server %s: %w", spec.Name, err)
			}
			return mcptoolset.New(mcptoolset.Config{Transport: t})
		}
	}
	// The model is built from GEMINI_API_KEY; in a spot that is a placeholder
	// the egress gateway replaces.
	config := googleadk.Config{MCPToolsets: factories}
	if isClaude(o.Model) {
		config.Models = map[string]googleadk.ModelFactory{o.Model: func(ctx context.Context, name string) (model.LLM, error) {
			return claudeModel(ctx, name, nil)
		}}
	}
	plugin, err := googleadk.NewPlugin(config)
	if err != nil {
		return err
	}
	t, err := newTraces(o)
	if err != nil {
		return fmt.Errorf("no traces, no spend: %w", err)
	}
	flush, err := t.start(ctx, "alwayson-spot-"+roleOf(o.AgentQueue), o.Tenant, "spot_"+roleOf(o.AgentQueue),
		// A spot is one job: its spans are one session in ego.
		attribute.String("ego.session_name", o.AgentQueue))
	if err != nil {
		return err
	}
	defer flush()
	c, err := dial(ctx, o)
	if err != nil {
		return err
	}
	defer c.Close()
	w := worker.New(c, o.AgentQueue, worker.Options{
		Plugins:                            []worker.Plugin{plugin},
		Interceptors:                       []interceptor.WorkerInterceptor{&spendGate{t: t}, &retryAlerts{log: o.Log}},
		MaxConcurrentActivityExecutionSize: 4,
		TaskQueueActivitiesPerSecond:       2,
	})
	w.RegisterWorkflowWithOptions(host.Run, workflow.RegisterOptions{Name: SpotWorkflowName})
	if cfg.Matrix != nil {
		(&spotRoom{m: cfg.Matrix, user: "spot-" + roleOf(o.AgentQueue), operator: o.MatrixOperator}).register(w.RegisterActivityWithOptions)
	}
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	o.Log.Info().Str("component", "durable").Str("taskQueue", o.AgentQueue).Str("temporal", o.Address).Strs("mcp", host.servers).Msg("spot started")
	<-ctx.Done()
	return nil
}

// agentOf names a spot's agent: what ego groups its calls under.
func agentOf(kind string) string {
	if kind == KindReasoning {
		kind = "review"
	}
	return "spot_" + kind
}
