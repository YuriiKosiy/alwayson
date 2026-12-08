package main

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/triageagent-dev/alwayson/internal/controller"
	"github.com/triageagent-dev/alwayson/internal/durable"
	"github.com/triageagent-dev/alwayson/internal/issue"
	"github.com/triageagent-dev/alwayson/internal/observe"
)

// observer passes warnings on to the event pipeline and tells the durable
// leader about them.
type observer struct {
	next   controller.WarningHandler
	leader *durable.Leader
}

// HandleWarning implements controller.WarningHandler.
func (o observer) HandleWarning(s controller.Summary) {
	if o.next != nil {
		o.next.HandleWarning(s)
	}
	o.leader.Observe(durable.Observation{
		Kind: "event", Namespace: s.InvolvedNamespace, Object: s.InvolvedKind + "/" + s.InvolvedName,
		Reason: s.Reason, Message: s.Message,
	})
}

// observeIssues feeds issue changes to the reflection loop.
func observeIssues(store *issue.Store, leader *durable.Leader) {
	store.OnChange(func(c issue.ChangeEvent) {
		for _, id := range c.IssueIDs {
			iss, ok := store.Get(id)
			if !ok {
				continue
			}
			leader.Observe(durable.Observation{
				Kind: "issue", Object: iss.ID + " " + iss.Key.Service, Reason: string(c.Kind),
				Message: fmt.Sprintf("severity %s, %d events", iss.Severity, len(iss.Events)),
			})
		}
	})
}

// snapshot is what the routine reasoning pass looks at.
func snapshot(store *issue.Store, events *observe.EventBuffer) string {
	var lines []string
	for _, iss := range store.List() {
		if issue.StatusOf(iss) == issue.StatusOpen {
			lines = append(lines, fmt.Sprintf("issue %s %s severity %s, %d events", iss.ID, iss.Key.Service, iss.Severity, len(iss.Events)))
		}
	}
	for i, e := range events.Query(observe.EventQuery{Limit: 30}) {
		if i >= 30 {
			break
		}
		lines = append(lines, fmt.Sprintf("warning %s %s", e.Reason, truncateLine(e.Message, 200)))
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func truncateLine(s string, n int) string {
	r := []rune(strings.ReplaceAll(s, "\n", " "))
	if len(r) > n {
		return string(r[:n])
	}
	return string(r)
}

// subAgent runs this process as a sub-agent: tools and a model, on its own
// task queue, and nothing else.
func subAgent(ctx context.Context, opts durable.Options, acts *durable.AgentActivities) error {
	return durable.RunSubAgent(ctx, opts, acts)
}
