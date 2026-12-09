package main

import (
	"context"
	"encoding/json"
	"fmt"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sort"
	"strings"

	"github.com/triageagent-dev/alwayson/internal/controller"
	"github.com/triageagent-dev/alwayson/internal/durable"
	"github.com/triageagent-dev/alwayson/internal/issue"
	"github.com/triageagent-dev/alwayson/internal/observe"
	"github.com/triageagent-dev/alwayson/internal/xray"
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

// recallNotes is x-ray memory as the leader reads it before a decision.
func recallNotes(xr *xray.Client) func(context.Context, string) ([]string, error) {
	return func(ctx context.Context, query string) ([]string, error) {
		notes, err := xr.Recall(ctx, query, 6)
		if err != nil {
			return nil, err
		}
		out := make([]string, 0, len(notes))
		for _, n := range notes {
			out = append(out, n.Title+": "+n.Text)
		}
		return out, nil
	}
}

// tokenKeeper writes the model access token into the Secret the spots' egress
// gateway reads (namespace/name, key ACCESS_TOKEN). The Secret exists already:
// the leader may only change it.
func tokenKeeper(cfg *rest.Config, ref string) (func(context.Context, string) error, error) {
	namespace, name, ok := strings.Cut(ref, "/")
	if !ok {
		return nil, fmt.Errorf("want namespace/name, got %q", ref)
	}
	clients, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, token string) error {
		patch, err := json.Marshal(map[string]any{"stringData": map[string]string{"ACCESS_TOKEN": token}})
		if err != nil {
			return err
		}
		_, err = clients.CoreV1().Secrets(namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
		return err
	}, nil
}
