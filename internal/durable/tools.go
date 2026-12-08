package durable

import (
	"context"
	"fmt"
	"time"

	"github.com/google/jsonschema-go/jsonschema"

	mcpserver "github.com/triageagent-dev/alwayson/internal/mcp/server"
)

type rcaArgs struct {
	Subject   string `json:"subject" jsonschema:"what is broken, in one sentence"`
	Namespace string `json:"namespace,omitempty" jsonschema:"namespace of the broken object"`
	Object    string `json:"object,omitempty" jsonschema:"Kind/name of the broken object, when known"`
	Watch     bool   `json:"watch,omitempty" jsonschema:"keep checking after the report until the problem is gone"`
}

type idArgs struct {
	ID string `json:"id" jsonschema:"workflow id of an investigation or watch"`
}

type watchArgs struct {
	ID           string `json:"id" jsonschema:"workflow id of the watch"`
	Stop         bool   `json:"stop,omitempty" jsonschema:"end the watch"`
	EveryMinutes int    `json:"every_minutes,omitempty" jsonschema:"minutes between checks"`
}

type noArgs struct{}

// The on-demand tools, for the chat, voice and MCP clients.
const (
	toolStartRCA  = "start_rca"
	toolGetRun    = "get_investigation"
	toolWatch     = "control_watch"
	toolReasonNow = "run_reasoning"
)

// leaderTools adds the leader's tools to another runner's.
type leaderTools struct {
	l    *Leader
	next mcpserver.ToolRunner
}

// Tools returns next with the leader's tools added; next may be nil.
func (l *Leader) Tools(next mcpserver.ToolRunner) mcpserver.ToolRunner { return leaderTools{l, next} }

func schema[T any]() *jsonschema.Schema {
	s, err := jsonschema.For[T](nil)
	if err != nil {
		panic(err)
	}
	return s
}

// Specs implements mcpserver.ToolRunner.
func (r leaderTools) Specs() []mcpserver.ToolSpec {
	var out []mcpserver.ToolSpec
	if r.next != nil {
		out = r.next.Specs()
	}
	return append(out,
		mcpserver.ToolSpec{Name: toolStartRCA, Description: "Start a root cause analysis by a spot. Returns its id and first hypothesis; the full report comes later.", InputSchema: schema[rcaArgs]()},
		mcpserver.ToolSpec{Name: toolGetRun, Description: "Where an investigation or watch is: state, hypothesis, report, checks.", InputSchema: schema[idArgs]()},
		mcpserver.ToolSpec{Name: toolWatch, Description: "Stop a watch or change how often it checks.", InputSchema: schema[watchArgs]()},
		mcpserver.ToolSpec{Name: toolReasonNow, Description: "Run the routine reasoning pass now.", InputSchema: schema[noArgs]()},
	)
}

// Call implements mcpserver.ToolRunner.
func (r leaderTools) Call(ctx context.Context, name string, args map[string]any) (map[string]any, error) {
	str := func(k string) string { s, _ := args[k].(string); return s }
	flag := func(k string) bool { b, _ := args[k].(bool); return b }
	switch name {
	case toolStartRCA:
		id, err := r.l.StartRCA(ctx, RCARequest{Subject: str("subject"), Namespace: str("namespace"), Object: str("object"), Watch: flag("watch")})
		if err != nil {
			return nil, err
		}
		wctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		out := map[string]any{"id": id}
		if h, err := r.l.Hypothesis(wctx, id); err != nil {
			out["pending"] = err.Error()
		} else {
			out["hypothesis"] = h
		}
		return out, nil
	case toolGetRun:
		st, err := r.l.Status(ctx, str("id"))
		if err != nil {
			return nil, err
		}
		return map[string]any{"state": st.State, "agent": st.Agent, "hypothesis": st.Hypothesis, "report": st.Report, "watch": st.Watch, "checks": st.Checks}, nil
	case toolWatch:
		minutes, _ := args["every_minutes"].(float64)
		if err := r.l.ControlWatch(ctx, str("id"), WatchControl{Stop: flag("stop"), Every: time.Duration(minutes) * time.Minute}); err != nil {
			return nil, err
		}
		return map[string]any{"state": "sent"}, nil
	case toolReasonNow:
		if err := r.l.Reason(ctx); err != nil {
			return nil, err
		}
		return map[string]any{"state": "triggered"}, nil
	}
	if r.next == nil {
		return nil, fmt.Errorf("unknown tool %q", name)
	}
	return r.next.Call(ctx, name, args)
}
