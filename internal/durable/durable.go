// Package durable runs alwayson's loops on Temporal. The leader (the always-on
// alwayson) sees the cluster's events and decides when to start work; the work
// runs in sub-agents, each an AX Task on Agent Substrate with its own task
// queue. Every model call and every tool call is one activity, so a sub-agent
// that is suspended, killed or restarted resumes from its last finished step.
//
//   - reflection: started by events (Signal with Start, event accumulator)
//   - reasoning: started by a Temporal Schedule
//   - RCA: started on demand, or by a reflection that decides one is needed;
//     its first hypothesis comes back early (Update)
//   - watch: the long-running one, after an RCA: durable timers between checks,
//     the sub-agent suspended while it waits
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
	SignalWatch        = "watch"
	QueryStatus        = "status"
	UpdateHypothesis   = "first_hypothesis"
)

// Kinds of work.
const (
	KindRCA        = "rca"
	KindReflection = "reflection"
	KindReasoning  = "reasoning"
	KindWatch      = "watch"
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
	WithTools bool   // offer the sub-agent's tools to the model
	Decide    string // set: the model must answer by calling this decision
}

// Decisions a model is made to answer with.
const (
	DecideEscalate = "escalate"
	DecideVerdict  = "verdict"
)

// Escalation is a reflection's decision about starting an RCA.
type Escalation struct {
	Escalate  bool   `json:"escalate"`
	Namespace string `json:"namespace"`
	Object    string `json:"object"` // Kind/name, so one problem is one RCA
	Subject   string `json:"subject"`
}

// Verdict is a watch's decision after a check.
type Verdict struct {
	Resolved bool   `json:"resolved"`
	Summary  string `json:"summary"`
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
	Hypothesis string   `json:",omitempty"`
	Report     string   `json:",omitempty"`
	Steps      []Step   `json:",omitempty"`
	Watch      string   `json:",omitempty"` // id of the watch that follows
	Checks     []string `json:",omitempty"` // a watch's findings, one a check
}

// Report is a loop's result.
type Report struct {
	Kind    string
	Agent   string `json:",omitempty"`
	Text    string
	Steps   []Step `json:",omitempty"`
	Skipped bool   `json:",omitempty"`
	Started string `json:",omitempty"` // id of the workflow this one started
}

// RCARequest asks why something is broken.
type RCARequest struct {
	Subject   string
	Namespace string
	MaxSteps  int
	Watch     bool          // keep watching after the report
	Every     time.Duration // time between checks
	For       time.Duration // give up watching after this long
}

// WatchInput configures a watch.
type WatchInput struct {
	Subject   string
	Namespace string
	Report    string // what the RCA found
	Every     time.Duration
	For       time.Duration
	MaxSteps  int
}

// WatchControl changes a running watch.
type WatchControl struct {
	Stop  bool
	Every time.Duration
}

// ReflectionInput configures one accumulate-then-reflect run.
type ReflectionInput struct {
	Quiet    time.Duration // run after this long without a new observation
	MaxWait  time.Duration // run at the latest this long after the first one
	MinGap   time.Duration // no second run sooner than this
	MaxSteps int
	Pending  []Observation
	Escalate bool          // may start an RCA
	Every    time.Duration // for that RCA's watch
	For      time.Duration
}

// ReasoningInput configures one scheduled pass.
type ReasoningInput struct {
	MaxSteps int
}
