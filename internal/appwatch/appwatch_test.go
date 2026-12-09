package appwatch

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/triageagent-dev/alwayson/internal/issue"
	"github.com/triageagent-dev/alwayson/internal/observe"
)

type rec struct {
	mu  sync.Mutex
	got []observe.EventRecord
}

func (r *rec) Record(e observe.EventRecord) { r.mu.Lock(); r.got = append(r.got, e); r.mu.Unlock() }

func app(ns, name, ready, reason, msg, comps string, components ...string) *unstructured.Unstructured {
	var list []interface{}
	for _, c := range components {
		list = append(list, map[string]interface{}{"group": "apps", "kind": "Deployment", "name": c})
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "app.k8s.io/v1beta1", "kind": "Application",
		"metadata": map[string]interface{}{"name": name, "namespace": ns},
		"status": map[string]interface{}{
			"componentsReady": comps,
			"components":      list,
			"conditions":      []interface{}{map[string]interface{}{"type": "Ready", "status": ready, "reason": reason, "message": msg}},
		},
	}}
}

func open(t *testing.T, s *issue.Store, ns, pod string) string {
	t.Helper()
	svc := pod[:strings.Index(pod, "-")]
	if strings.HasPrefix(pod, "demo-web") {
		svc = "demo-web"
	}
	iss, _ := s.OpenOrAppend(issue.Key{Service: svc, Reason: "Failed", InvolvedKind: "Pod", InvolvedNamespace: ns, InvolvedName: pod},
		"abox", issue.ServiceInfo{}, issue.EventRef{}, issue.Severity("warning"), time.Now())
	return iss.ID
}

func TestReadyClosesTheOpenIssuesOfItsComponents(t *testing.T) {
	store, events := issue.NewStore(), &rec{}
	mine := open(t, store, "default", "demo-web-6768749f44-9vq9k")
	other := open(t, store, "default", "api-5d4f-abcde")
	elsewhere := open(t, store, "prod", "demo-web-6768749f44-zzzzz")
	w := New(nil, Options{Events: events, Issues: store}, zerolog.Nop())

	w.seen(app("default", "demo-web", "False", "ComponentsNotReady", "0/1 workloads not ready", "0/1", "demo-web"))
	require.Equal(t, issue.StatusOpen, issue.StatusOf(get(t, store, mine)), "not ready closes nothing")
	require.Equal(t, "Warning", events.got[0].Type)
	require.Equal(t, "ApplicationNotReady", events.got[0].Reason)

	w.seen(app("default", "demo-web", "True", "ComponentsReady", "all components ready", "1/1", "demo-web"))
	closed := get(t, store, mine)
	require.Equal(t, issue.StatusClosed, issue.StatusOf(closed))
	require.Contains(t, closed.CloseReason, "recovered: application demo-web is Ready")
	require.Equal(t, issue.StatusOpen, issue.StatusOf(get(t, store, other)), "another app's issue stays")
	require.Equal(t, issue.StatusOpen, issue.StatusOf(get(t, store, elsewhere)), "another namespace's issue stays")
	last := events.got[len(events.got)-1]
	require.Equal(t, "ApplicationReady", last.Reason)
	require.Equal(t, "Normal", last.Type)
	require.Equal(t, "closed:"+mine, last.Outcome)
}

func TestTheSameStateIsRecordedOnce(t *testing.T) {
	events := &rec{}
	w := New(nil, Options{Events: events, Issues: issue.NewStore()}, zerolog.Nop())
	a := app("default", "demo-web", "False", "ComponentsNotReady", "0/1 workloads not ready", "0/1", "demo-web")
	w.seen(a)
	w.seen(a)
	require.Len(t, events.got, 1)
}

func TestAnApplicationTheControllerHasNotJudgedYetIsNotAnEvent(t *testing.T) {
	events := &rec{}
	w := New(nil, Options{Events: events}, zerolog.Nop())
	w.seen(&unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "x", "namespace": "default"}}})
	require.Empty(t, events.got)
}

func TestARemovedApplicationClosesItsIssues(t *testing.T) {
	store, events := issue.NewStore(), &rec{}
	id := open(t, store, "default", "demo-web-6768749f44-9vq9k")
	w := New(nil, Options{Events: events, Issues: store}, zerolog.Nop())
	w.removed(app("default", "demo-web", "False", "ComponentsNotReady", "x", "0/1", "demo-web"))
	require.Equal(t, issue.StatusClosed, issue.StatusOf(get(t, store, id)))
	require.Equal(t, "ApplicationRemoved", events.got[0].Reason)
}

func get(t *testing.T, s *issue.Store, id string) issue.Issue {
	t.Helper()
	iss, ok := s.Get(id)
	require.True(t, ok)
	return iss
}
