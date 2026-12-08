// Package durable runs alwayson's loops on Temporal. The leader (the always-on
// alwayson) sees the cluster's events and decides when to start work; the work
// runs in sub-agents, each an AX Task on Agent Substrate with its own task
// queue. Every model call and every tool call is one activity, so a sub-agent
// that is suspended, killed or restarted resumes from its last finished step.
//
//   - reflection: started by events (Signal with Start, event accumulator)
//   - reasoning: started by a Temporal Schedule
//   - RCA: started on demand; its first hypothesis comes back early (Update)
package durable

import (
	"encoding/json"
	"time"

	"github.com/triageagent-dev/alwayson/internal/llm"
)

// Names shared by the leader, the sub-agents and the clients.
const (
	LeaderQueue        = "alwayson-leader"
	ReasoningSchedule  = "alwayson-reasoning"
	SignalObservations = "observations"
	QueryStatus        = "status"
	UpdateHypothesis   = "first_hypothesis"
)

// Kinds of work.
const (
	KindRCA        = "rca"
	KindReflection = "reflection"
	KindReasoning  = "reasoning"
)

// Turn is llm.Turn in a form that survives Temporal's JSON: the provider's own
// model content (Gemini thought signatures) is carried as raw JSON.
type Turn struct {
	Role    string
	Text    string           `json:",omitempty"`
	Calls   []llm.ToolCall   `json:",omitempty"`
	Results []llm.ToolResult `json:",omitempty"`
	Raw     json.RawMessage  `json:",omitempty"`
}

// GenerateInput is one model turn run by a sub-agent.
type GenerateInput struct {
	System    string
	Turns     []Turn
	WithTools bool // offer the sub-agent's tools to the model
}

// GenerateOutput is the model's reply.
type GenerateOutput struct {
	Text  string
	Calls []llm.ToolCall
	Raw   json.RawMessage
}

// Observation is a cluster event or issue change that may be worth a look.
type Observation struct {
	Kind      string // event or issue
	Namespace string
	Object    string
	Reason    string
	Message   string
}

// Step is one thing a sub-agent did, for the status query.
type Step struct {
	Do    string
	Error string `json:",omitempty"`
}

// Status is the answer to the status query.
type Status struct {
	State      string
	Agent      string
	Hypothesis string `json:",omitempty"`
	Report     string `json:",omitempty"`
	Steps      []Step `json:",omitempty"`
}

// Report is a loop's result.
type Report struct {
	Kind    string
	Agent   string `json:",omitempty"`
	Text    string
	Steps   []Step `json:",omitempty"`
	Skipped bool   `json:",omitempty"`
}

// RCARequest asks why something is broken.
type RCARequest struct {
	Subject   string
	Namespace string
	MaxSteps  int
}

// ReflectionInput configures one accumulate-then-reflect run.
type ReflectionInput struct {
	Quiet    time.Duration // run after this long without a new observation
	MaxWait  time.Duration // run at the latest this long after the first one
	MinGap   time.Duration // no second run sooner than this
	MaxSteps int
	Pending  []Observation
}

// ReasoningInput configures one scheduled pass.
type ReasoningInput struct {
	MaxSteps int
}
