// Package durable runs alwayson's loops on Temporal, with ADK agents.
//
// The leader (the always-on alwayson) sees the cluster's events, reads what
// x-ray remembers and what is already running, and decides. The work is done by
// spots: each is an AX Task on Agent Substrate that runs an ADK agent as a
// Temporal workflow on its own task queue. Every model and tool call is in that
// workflow's history, so a spot that restarts continues from its last finished
// call, with or without the leader.
//
//   - reflection: started by events (Signal with Start); a spot reflects and
//     the leader only decides
//   - reasoning: started by a Temporal Schedule; a spot reviews
//   - RCA: on demand or by the leader's decision; the first hypothesis comes
//     back early (Update)
//   - watch: the long-running one: durable timers, the spot suspended between
//     checks
package durable

import (
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"
)

// Names shared by the leader, the spots and the clients.
const (
	LeaderQueue        = "alwayson-leader"
	ReasoningSchedule  = "alwayson-reasoning"
	SpotWorkflowName   = "SpotWorkflow"
	SignalObservations = "observations"
	SignalProgress     = "progress"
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

// SpotInput is one task for a spot.
type SpotInput struct {
	Kind     string
	Goal     string // used only when the room cannot be read
	Room     string // where the leader wrote the task
	Request  string // the id of that message
	Model    string
	MaxCalls int
}

// SpotResult is what a spot brings back.
type SpotResult struct {
	Text     string
	Resolved bool   // a watch's verdict
	Summary  string // what a watch saw
}

// Progress is what a spot tells the leader while it works.
type Progress struct {
	Note       string
	Hypothesis bool
	Say        bool // the spot's own words, to be posted in the job's room
}

// Escalation is the leader's decision about starting an RCA.
type Escalation struct {
	Escalate  bool   `json:"escalate,omitempty" jsonschema:"true to start a root cause analysis"`
	Reflect   bool   `json:"reflect,omitempty" jsonschema:"true when a spot must look at the events before you can tell"`
	Namespace string `json:"namespace,omitempty" jsonschema:"namespace of the broken object"`
	Object    string `json:"object,omitempty" jsonschema:"Kind/name of the broken object"`
	Subject   string `json:"subject,omitempty" jsonschema:"the problem in one sentence"`
	Reason    string `json:"reason" jsonschema:"why, in one or two sentences"`
}

// Observation is a cluster event or issue change that may be worth a look.
type Observation struct {
	Kind      string // event or issue
	Namespace string
	Object    string
	Reason    string
	Message   string
}

// Step is one thing a spot reported, for the status query.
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
	Object    string // Kind/name, when known: a watch checks it
	Model     string
	MaxSteps  int
	Watch     bool          // keep watching after the report
	Room      string        // set by the workflow: the job's room
	Every     time.Duration // time between checks
	For       time.Duration // give up watching after this long
}

// WatchInput configures a watch.
type WatchInput struct {
	Subject   string
	Namespace string
	Object    string
	Report    string // what the RCA found
	Room      string
	Model     string
	Every     time.Duration
	For       time.Duration
	MaxSteps  int
}

// WatchControl changes a running watch.
type WatchControl struct {
	Stop  bool
	Every time.Duration
}

// ReflectionInput configures one accumulate-then-decide run.
type ReflectionInput struct {
	Quiet    time.Duration // decide after this long without a new observation
	MaxWait  time.Duration // decide at the latest this long after the first one
	MinGap   time.Duration // no second decision sooner than this
	Model    string
	MaxSteps int
	Pending  []Observation
	Escalate bool          // may start an RCA
	Every    time.Duration // for that RCA's watch
	For      time.Duration
}

// ReasoningInput configures one scheduled pass.
type ReasoningInput struct {
	Model    string
	MaxSteps int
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
