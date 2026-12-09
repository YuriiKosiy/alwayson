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
	"sync/atomic"
	"time"

	"github.com/triageagent-dev/alwayson/internal/chat"
	"github.com/triageagent-dev/alwayson/internal/durable"
	"github.com/triageagent-dev/alwayson/internal/issue"
	"github.com/triageagent-dev/alwayson/internal/xray"
)

// roomChat answers the team room with the same chat as the web UI.
func roomChat(engine *atomic.Pointer[chat.Engine]) func(context.Context, []durable.Turn) (string, error) {
	return func(ctx context.Context, turns []durable.Turn) (string, error) {
		e := engine.Load()
		if e == nil {
			return "", durable.ErrNotReady
		}
		history := make([]chat.Message, 0, len(turns))
		for _, t := range turns {
			history = append(history, chat.Message{Role: t.Role, Text: t.Text})
		}
		var answer, failed strings.Builder
		err := e.Run(ctx, history, func(ev chat.Event) {
			switch ev.Type {
			case "text":
				answer.WriteString(ev.Text)
			case "error":
				failed.WriteString(ev.Text)
			}
		})
		if answer.Len() > 0 {
			return answer.String(), nil
		}
		if failed.Len() > 0 {
			return failed.String(), nil
		}
		return "", err
	}
}

// webRoom is the team room as the web UI's chat sees it.
type webRoom struct{ leader *durable.Leader }

func (r webRoom) History(ctx context.Context) ([]chat.Message, error) {
	turns, err := r.leader.RoomHistory(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]chat.Message, 0, len(turns))
	for _, t := range turns {
		out = append(out, chat.Message{Role: t.Role, Text: t.Text})
	}
	return out, nil
}

func (r webRoom) Mirror(ctx context.Context, question, answer string) error {
	return r.leader.Mirror(ctx, question, answer)
}

// recentIssues is what the loops work on: the issues that changed within since.
// A line holds nothing that moves while a problem merely goes on (a count, the
// latest message): a loop starts a pass when a line is new.
func recentIssues(store *issue.Store) func(time.Duration) string {
	return func(since time.Duration) string {
		var lines []string
		for _, iss := range store.List() {
			if time.Since(iss.Updated) > since {
				continue
			}
			note := ""
			if len(iss.Events) > 0 {
				note = truncateLine(iss.Events[0].Note, 200)
			}
			lines = append(lines, fmt.Sprintf("%s %s %s %s/%s severity %s, %s: %s", iss.ID, issue.StatusOf(iss),
				iss.Key.Service, iss.Key.InvolvedNamespace, iss.Key.InvolvedName, iss.Severity, iss.Key.Reason, note))
		}
		sort.Strings(lines)
		return strings.Join(lines, "\n")
	}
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
