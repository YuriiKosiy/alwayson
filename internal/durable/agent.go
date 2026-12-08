package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"google.golang.org/genai"

	"github.com/triageagent-dev/alwayson/internal/llm"
	mcpserver "github.com/triageagent-dev/alwayson/internal/mcp/server"
)

const (
	maxToolResult  = 6000 // bytes kept of one tool result; history is not free
	heartbeatEvery = 5 * time.Second
)

// AgentActivities run inside a sub-agent: the model call and the tool calls.
type AgentActivities struct {
	LLM   llm.LLM
	Model string
	Tools mcpserver.ToolRunner
}

// Generate runs one model turn.
func (a *AgentActivities) Generate(ctx context.Context, in GenerateInput) (GenerateOutput, error) {
	defer heartbeat(ctx)()
	req := llm.Request{Model: a.Model, System: in.System}
	for _, t := range in.Turns {
		turn := llm.Turn{Role: t.Role, Text: t.Text, Calls: t.Calls, Results: t.Results}
		if len(t.Raw) > 0 {
			var c genai.Content
			if err := json.Unmarshal(t.Raw, &c); err != nil {
				return GenerateOutput{}, fmt.Errorf("model content in history: %w", err)
			}
			turn.Raw = &c
		}
		req.Turns = append(req.Turns, turn)
	}
	if in.Decide != "" {
		d, ok := decisions[in.Decide]
		if !ok {
			return GenerateOutput{}, temporal.NewNonRetryableApplicationError("unknown decision "+in.Decide, "BadDecision", nil)
		}
		req.Tools, req.ForceTool = []llm.ToolDecl{d}, d.Name
	} else if in.WithTools && a.Tools != nil {
		for _, s := range a.Tools.Specs() {
			req.Tools = append(req.Tools, llm.ToolDecl{Name: s.Name, Description: s.Description, Schema: s.InputSchema})
		}
	}
	resp, err := a.LLM.Generate(ctx, req)
	if err != nil {
		var api genai.APIError
		if errors.As(err, &api) && api.Code >= 400 && api.Code < 500 && api.Code != 429 {
			return GenerateOutput{}, temporal.NewNonRetryableApplicationError("model refused the call: "+api.Message, "ModelRefused", nil)
		}
		return GenerateOutput{}, err
	}
	out := GenerateOutput{Text: resp.Text, Calls: resp.Calls}
	if resp.Raw != nil {
		if out.Raw, err = json.Marshal(resp.Raw); err != nil {
			return GenerateOutput{}, err
		}
	}
	return out, nil
}

func object(required []string, props map[string]any) map[string]any {
	return map[string]any{"type": "object", "properties": props, "required": required}
}

func property(kind, description string) map[string]any {
	return map[string]any{"type": kind, "description": description}
}

var decisions = map[string]llm.ToolDecl{
	DecideEscalate: {Name: DecideEscalate, Description: "Decide whether to start a root cause analysis.", Schema: object(
		[]string{"escalate", "namespace", "object", "subject"}, map[string]any{
			"escalate":  property("boolean", "true to start one"),
			"namespace": property("string", "namespace of the broken object"),
			"object":    property("string", "Kind/name of the broken object"),
			"subject":   property("string", "the problem in one sentence"),
		})},
	DecideVerdict: {Name: DecideVerdict, Description: "State whether the watched problem is gone.", Schema: object(
		[]string{"resolved", "summary"}, map[string]any{
			"resolved": property("boolean", "true when the problem is gone"),
			"summary":  property("string", "what you see now, in one or two sentences"),
		})},
}

// CallTool runs one tool.
func (a *AgentActivities) CallTool(ctx context.Context, name string, args map[string]any) (map[string]any, error) {
	defer heartbeat(ctx)()
	if a.Tools == nil {
		return nil, temporal.NewNonRetryableApplicationError("this sub-agent has no tools", "NoTools", nil)
	}
	res, err := a.Tools.Call(ctx, name, args)
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError(truncate(err.Error(), 1000), "ToolFailed", nil)
	}
	if s := toJSON(res); len(s) > maxToolResult {
		return map[string]any{"truncated": true, "text": truncate(s, maxToolResult)}, nil
	}
	return res, nil
}

// heartbeat reports that the activity is alive until the returned stop is
// called. A suspended sub-agent stops reporting and its step is run again.
func heartbeat(ctx context.Context) (stop func()) {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(heartbeatEvery)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	}()
	return func() { close(done) }
}

// RunSubAgent serves the sub-agent's own task queue until ctx ends.
func RunSubAgent(ctx context.Context, o Options, acts *AgentActivities) error {
	c, err := dial(ctx, o)
	if err != nil {
		return err
	}
	defer c.Close()
	w := worker.New(c, o.AgentQueue, worker.Options{
		DisableWorkflowWorker:              true,
		MaxConcurrentActivityExecutionSize: 4,
		TaskQueueActivitiesPerSecond:       2,
	})
	w.RegisterActivity(acts)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	o.Log.Info().Str("component", "durable").Str("taskQueue", o.AgentQueue).Str("temporal", o.Address).Msg("sub-agent worker started")
	<-ctx.Done()
	return nil
}

func toJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(b)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "…"
}
