// Package appwatch lets the leader see the state of Applications (app.k8s.io
// v1beta1). A Kubernetes Warning event says something broke; nothing says it
// recovered. The Application controller aggregates the health of a workload's
// components into one Ready condition, so a change of that condition is the
// missing half: the leader records it as an event, and when an Application
// becomes Ready the open issues of its components are closed.
package appwatch

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	"github.com/triageagent-dev/alwayson/internal/issue"
	"github.com/triageagent-dev/alwayson/internal/observe"
)

// GVR is the Application resource.
var GVR = schema.GroupVersionResource{Group: "app.k8s.io", Version: "v1beta1", Resource: "applications"}

// Reporter is the controller name the recorded events carry.
const Reporter = "application-controller"

// Issues is the part of the issue store the watcher uses.
type Issues interface {
	List() []issue.Issue
	Close(id, reason string, at time.Time) (issue.Issue, bool)
}

// Recorder takes the events the watcher makes (the event buffer).
type Recorder interface {
	Record(observe.EventRecord)
}

// Options configure a Watcher.
type Options struct {
	// Namespace restricts the watch. Empty watches all namespaces.
	Namespace string
	Resync    time.Duration
	Events    Recorder
	Issues    Issues
	Now       func() time.Time
}

// State is what an Application says about its health.
type State struct {
	Ready      string // True, False, Unknown, or empty before the controller wrote one
	Reason     string
	Message    string
	Components string // "1/2"
}

func (s State) String() string {
	out := s.Reason
	if s.Message != "" {
		out += ": " + s.Message
	}
	if s.Components != "" {
		out += " (" + s.Components + " components ready)"
	}
	return strings.TrimPrefix(out, ": ")
}

// Watcher follows Applications.
type Watcher struct {
	dyn  dynamic.Interface
	opts Options
	log  zerolog.Logger

	mu   sync.Mutex
	last map[string]State
}

// New returns a Watcher; Start runs it.
func New(dyn dynamic.Interface, opts Options, log zerolog.Logger) *Watcher {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Watcher{dyn: dyn, opts: opts, log: log.With().Str("component", "applications").Logger(), last: map[string]State{}}
}

// Start begins watching and returns at once. The informer waits for the
// Application CRD to exist: the leader may start before it is installed.
func (w *Watcher) Start(ctx context.Context) {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(w.dyn, w.opts.Resync, w.opts.Namespace, nil)
	inf := factory.ForResource(GVR).Informer()
	_, _ = inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(o interface{}) { w.seen(o) },
		UpdateFunc: func(_, o interface{}) { w.seen(o) },
		DeleteFunc: w.removed,
	})
	factory.Start(ctx.Done())
	w.log.Info().Str("resource", GVR.String()).Msg("watching Applications")
}

func asApp(o interface{}) (*unstructured.Unstructured, bool) {
	if u, ok := o.(*unstructured.Unstructured); ok {
		return u, true
	}
	if t, ok := o.(cache.DeletedFinalStateUnknown); ok {
		u, ok := t.Obj.(*unstructured.Unstructured)
		return u, ok
	}
	return nil, false
}

// StateOf reads the Ready condition and the component count.
func StateOf(u *unstructured.Unstructured) State {
	var s State
	s.Components, _, _ = unstructured.NestedString(u.Object, "status", "componentsReady")
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]interface{})
		if !ok || m["type"] != "Ready" {
			continue
		}
		s.Ready, _ = m["status"].(string)
		s.Reason, _ = m["reason"].(string)
		s.Message, _ = m["message"].(string)
	}
	return s
}

func (w *Watcher) seen(o interface{}) {
	u, ok := asApp(o)
	if !ok {
		return
	}
	st := StateOf(u)
	if st.Ready == "" {
		return // the controller has not judged it yet
	}
	key := u.GetNamespace() + "/" + u.GetName()
	w.mu.Lock()
	prev, had := w.last[key]
	if had && prev == st {
		w.mu.Unlock()
		return
	}
	w.last[key] = st
	w.mu.Unlock()

	reason, typ := "ApplicationNotReady", "Warning"
	switch st.Ready {
	case "True":
		reason, typ = "ApplicationReady", "Normal"
	case "Unknown":
		reason = "ApplicationUnknown"
	}
	var closed []string
	if st.Ready == "True" {
		closed = w.closeIssues(u, fmt.Sprintf("recovered: application %s is Ready, %s", u.GetName(), st))
	}
	w.record(u, typ, reason, st.String(), closed)
	ev := w.log.Info().Str("application", key).Str("ready", st.Ready).Str("reason", st.Reason).Str("components", st.Components)
	if had {
		ev = ev.Str("was", prev.Ready)
	}
	if len(closed) > 0 {
		ev = ev.Strs("closed", closed)
	}
	ev.Msg("application state")
}

func (w *Watcher) removed(o interface{}) {
	u, ok := asApp(o)
	if !ok {
		return
	}
	key := u.GetNamespace() + "/" + u.GetName()
	w.mu.Lock()
	delete(w.last, key)
	w.mu.Unlock()
	closed := w.closeIssues(u, fmt.Sprintf("application %s was removed", u.GetName()))
	w.record(u, "Normal", "ApplicationRemoved", "the Application was deleted", closed)
	ev := w.log.Info().Str("application", key)
	if len(closed) > 0 {
		ev = ev.Strs("closed", closed)
	}
	ev.Msg("application removed")
}

func (w *Watcher) record(u *unstructured.Unstructured, typ, reason, msg string, closed []string) {
	if w.opts.Events == nil {
		return
	}
	now := w.opts.Now()
	rec := observe.EventRecord{
		EventName:           fmt.Sprintf("application.%s.%d", u.GetName(), now.UnixNano()),
		EventNamespace:      u.GetNamespace(),
		Type:                typ,
		Reason:              reason,
		Message:             msg,
		InvolvedKind:        "Application",
		InvolvedNamespace:   u.GetNamespace(),
		InvolvedName:        u.GetName(),
		ReportingController: Reporter,
		Count:               1,
		FirstSeen:           now,
		LastSeen:            now,
		Service:             u.GetName(),
	}
	if len(closed) > 0 {
		rec.Outcome = "closed:" + strings.Join(closed, ",")
	}
	w.opts.Events.Record(rec)
}

// components are the names the Application groups, from its status.
func components(u *unstructured.Unstructured) []string {
	list, _, _ := unstructured.NestedSlice(u.Object, "status", "components")
	var out []string
	for _, c := range list {
		if m, ok := c.(map[string]interface{}); ok {
			if n, _ := m["name"].(string); n != "" {
				out = append(out, n)
			}
		}
	}
	return out
}

// belongs is whether an issue is about one of the Application's components: the
// issue's object is a component or a pod made by it (name-hash-hash).
func belongs(iss issue.Issue, app string, comps []string) bool {
	if iss.Key.Service == app {
		return true
	}
	name := iss.Key.InvolvedName
	for _, c := range append([]string{app}, comps...) {
		if name == c || strings.HasPrefix(name, c+"-") {
			return true
		}
	}
	return false
}

func (w *Watcher) closeIssues(u *unstructured.Unstructured, reason string) []string {
	if w.opts.Issues == nil {
		return nil
	}
	comps := components(u)
	var closed []string
	for _, iss := range w.opts.Issues.List() {
		if issue.StatusOf(iss) != issue.StatusOpen || iss.Key.InvolvedNamespace != u.GetNamespace() || !belongs(iss, u.GetName(), comps) {
			continue
		}
		if _, ok := w.opts.Issues.Close(iss.ID, reason, w.opts.Now()); ok {
			closed = append(closed, iss.ID)
		}
	}
	return closed
}
