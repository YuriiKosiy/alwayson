package durable

import (
	"fmt"
	"strings"
	"time"

	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/adk/v2/agent"
	"google.golang.org/adk/v2/agent/llmagent"
	"google.golang.org/adk/v2/model"
	"google.golang.org/adk/v2/runner"
	"google.golang.org/adk/v2/session"
	"google.golang.org/adk/v2/tool"
	"google.golang.org/genai"
)

const lastStep = "This is your last step. Answer now from what you have; call no tool."

// stoppedAtLimit stands in for an answer the model never gave.
const stoppedAtLimit = "Stopped at the step limit."

const (
	defaultMaxSteps = 12
	maxToolResult   = 6000 // bytes of one tool result the model is given
)

// adkAgent is one ADK agent run inside a workflow. Its model calls are Temporal
// activities on the workflow's own task queue.
type adkAgent struct {
	name        string
	instruction string // ADK reads {x} in it as a state variable: no braces
	model       string
	goal        string
	tools       []tool.Tool
	toolsets    []tool.Toolset
	maxCalls    int
	progress    func(note string) // told before every model call and tool call
	// inbox is what was written to the agent so far; it goes with every call.
	inbox func(agent.Context) []string
	// guard may change a tool call's arguments, or refuse it.
	guard func(tool string, args map[string]any) error
}

func (a adkAgent) run(ctx workflow.Context) (string, error) {
	if a.maxCalls <= 0 {
		a.maxCalls = defaultMaxSteps
	}
	if a.progress == nil {
		a.progress = func(string) {}
	}
	calls := 0
	root, err := llmagent.New(llmagent.Config{
		Name:        a.name,
		Description: a.name,
		Instruction: a.instruction,
		Model: googleadk.NewModel(a.model, googleadk.WithModelActivityOptions(workflow.ActivityOptions{
			StartToCloseTimeout: 3 * time.Minute,
			HeartbeatTimeout:    30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    5 * time.Second,
				BackoffCoefficient: 2,
				MaximumInterval:    30 * time.Second,
				MaximumAttempts:    4, // every model attempt costs money
			},
		})),
		GenerateContentConfig: generateConfig(a.model),
		Tools:                 a.tools,
		Toolsets:              a.toolsets,
		BeforeToolCallbacks: []llmagent.BeforeToolCallback{func(_ agent.Context, t tool.Tool, args map[string]any) (map[string]any, error) {
			if a.guard != nil {
				if err := a.guard(t.Name(), args); err != nil {
					return map[string]any{"error": err.Error()}, nil // refused: the call is not made
				}
			}
			return nil, nil
		}},
		BeforeModelCallbacks: []llmagent.BeforeModelCallback{func(callCtx agent.Context, req *model.LLMRequest) (*model.LLMResponse, error) {
			calls++
			a.progress(fmt.Sprintf("model call %d", calls))
			if a.inbox != nil {
				for _, m := range a.inbox(callCtx) {
					req.Contents = append(req.Contents, genai.NewContentFromText(m, genai.RoleUser))
				}
			}
			if calls == a.maxCalls {
				// The last call must answer: calling is switched off, the tool
				// declarations stay for the history that names them.
				if req.Config == nil {
					req.Config = &genai.GenerateContentConfig{}
				}
				req.Config.ToolConfig = &genai.ToolConfig{FunctionCallingConfig: &genai.FunctionCallingConfig{Mode: genai.FunctionCallingConfigModeNone}}
				req.Contents = append(req.Contents, genai.NewContentFromText(lastStep, genai.RoleUser))
			}
			if calls > a.maxCalls {
				return &model.LLMResponse{Content: genai.NewContentFromText(stoppedAtLimit, genai.RoleModel)}, nil
			}
			return nil, nil
		}},
		AfterToolCallbacks: []llmagent.AfterToolCallback{func(_ agent.Context, t tool.Tool, _, result map[string]any, err error) (map[string]any, error) {
			if t.Name() != "report_progress" { // it tells the leader itself
				a.progress("tool " + t.Name())
			}
			if s := toJSON(result); err == nil && len(s) > maxToolResult {
				return map[string]any{"truncated": true, "text": truncate(s, maxToolResult)}, nil
			}
			return nil, nil
		}},
		OnToolErrorCallbacks: []llmagent.OnToolErrorCallback{func(_ agent.Context, _ tool.Tool, _ map[string]any, err error) (map[string]any, error) {
			return map[string]any{"error": truncate(err.Error(), 1000)}, nil
		}},
	})
	if err != nil {
		return "", err
	}
	r, err := runner.New(runner.Config{AppName: "alwayson", Agent: root, SessionService: session.InMemoryService(), AutoCreateSession: true})
	if err != nil {
		return "", err
	}
	var answer string
	msg := genai.NewContentFromText(a.goal, genai.RoleUser)
	for ev, err := range r.Run(googleadk.NewContext(ctx), "alwayson", workflow.GetInfo(ctx).WorkflowExecution.ID, msg, agent.RunConfig{}) {
		if err != nil {
			return "", err
		}
		if ev == nil || ev.Content == nil || ev.Content.Role != genai.RoleModel {
			continue
		}
		var b strings.Builder
		for _, p := range ev.Content.Parts {
			if p != nil && !p.Thought {
				b.WriteString(p.Text)
			}
		}
		if s := strings.TrimSpace(b.String()); s != "" {
			answer = s
		}
	}
	return answer, nil
}

// generateConfig turns Claude's thinking off: messages are added to a request
// without being kept in the history, which Claude refuses to see around a
// thinking block, and the answers here do not need it.
func generateConfig(name string) *genai.GenerateContentConfig {
	if !isClaude(name) {
		return nil
	}
	off := int32(0)
	return &genai.GenerateContentConfig{ThinkingConfig: &genai.ThinkingConfig{ThinkingBudget: &off}}
}
