package observe

import (
	"testing"
	"time"
)

func TestEventBufferExactLookupsAndListFilters(t *testing.T) {
	b := NewEventBuffer(10)
	t0 := time.Date(2026, 12, 1, 16, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	t2 := t0.Add(20 * time.Minute)

	b.Record(EventRecord{
		EventName: "frontend-1", EventUID: "uid-1", EventNamespace: "edge",
		Type: "Warning", Reason: "BackOff", Message: "ImagePullBackOff",
		InvolvedKind: "Pod", InvolvedNamespace: "edge", InvolvedName: "frontend-abc",
		Count: 1, FirstSeen: t0, LastSeen: t0,
	})
	b.Record(EventRecord{
		EventName: "frontend-1", EventUID: "uid-1", EventNamespace: "edge",
		Type: "Warning", Reason: "BackOff", Message: "ImagePullBackOff",
		InvolvedKind: "Pod", InvolvedNamespace: "edge", InvolvedName: "frontend-abc",
		Count: 4, FirstSeen: t0, LastSeen: t1,
	})
	b.SetOutcome(EventRecord{EventName: "frontend-1", EventUID: "uid-1"}, "issue:iss-1", "frontend")

	b.Record(EventRecord{
		EventName: "frontend-10", EventUID: "uid-10", EventNamespace: "edge",
		Type: "Warning", Reason: "Unhealthy", Message: "probe failed",
		InvolvedKind: "Pod", InvolvedNamespace: "edge", InvolvedName: "frontend-xyz",
		Count: 1, FirstSeen: t2, LastSeen: t2, Outcome: "remembered", Service: "frontend",
	})
	b.Record(EventRecord{
		EventName: "postgres-1", EventUID: "uid-pg", EventNamespace: "data",
		Type: "Warning", Reason: "BackOff", Message: "CrashLoopBackOff",
		InvolvedKind: "Pod", InvolvedNamespace: "data", InvolvedName: "postgres-0",
		Count: 1, FirstSeen: t2, LastSeen: t2, Outcome: "dropped_noise",
	})

	got := b.Query(EventQuery{EventName: "frontend-1"})
	if len(got) != 1 {
		t.Fatalf("event_name exact: %d results, want 1: %+v", len(got), got)
	}
	if got[0].Count != 4 || got[0].Outcome != "issue:iss-1" || got[0].Service != "frontend" {
		t.Fatalf("collapsed record: %+v", got[0])
	}
	if got[0].EventName != "frontend-1" || got[0].EventUID != "uid-1" {
		t.Fatalf("identity: %+v", got[0])
	}

	// Substring must not match.
	if hits := b.Query(EventQuery{EventName: "frontend"}); len(hits) != 0 {
		t.Fatalf("substring event_name matched: %+v", hits)
	}
	if hits := b.Query(EventQuery{EventName: "missing"}); len(hits) != 0 {
		t.Fatalf("unknown event_name matched: %+v", hits)
	}

	got = b.Query(EventQuery{UID: "uid-10"})
	if len(got) != 1 || got[0].EventName != "frontend-10" {
		t.Fatalf("uid exact: %+v", got)
	}

	got = b.Query(EventQuery{
		InvolvedNamespace: "edge", InvolvedKind: "Pod", InvolvedName: "frontend-abc",
		ExactInvolved: true,
		// list filters must be ignored for exact involved lookup
		Reason: "Unhealthy", Namespace: "data", Service: "nope",
	})
	if len(got) != 1 || got[0].EventName != "frontend-1" {
		t.Fatalf("involved exact: %+v", got)
	}

	// Partial involved fields are not an exact lookup.
	got = b.Query(EventQuery{InvolvedName: "frontend-abc"})
	if len(got) != 3 {
		t.Fatalf("partial involved should list all (limit default): %d", len(got))
	}

	got = b.Query(EventQuery{Namespace: "edge", Reason: "BackOff"})
	if len(got) != 1 || got[0].EventName != "frontend-1" {
		t.Fatalf("list namespace+reason: %+v", got)
	}
	got = b.Query(EventQuery{Service: "frontend"})
	if len(got) != 2 {
		t.Fatalf("list service: %d", len(got))
	}
	got = b.Query(EventQuery{Since: t1.Add(time.Minute)})
	if len(got) != 2 {
		t.Fatalf("list since: %d %+v", len(got), names(got))
	}
	got = b.Query(EventQuery{Limit: 1})
	if len(got) != 1 || got[0].LastSeen != t2 {
		t.Fatalf("limit newest first: %+v", got)
	}
	if got := b.Query(EventQuery{Reason: "NoSuch"}); len(got) != 0 {
		t.Fatalf("empty list filter: %+v", got)
	}
}

func TestEventBufferCapAndNil(t *testing.T) {
	b := NewEventBuffer(2)
	t0 := time.Date(2026, 12, 1, 17, 0, 0, 0, time.UTC)
	for i, name := range []string{"a", "b", "c"} {
		b.Record(EventRecord{
			EventName: name, EventUID: name, Type: "Warning", Reason: name,
			InvolvedName: name, LastSeen: t0.Add(time.Duration(i) * time.Second),
		})
	}
	got := b.Query(EventQuery{})
	if len(got) != 2 || got[0].EventName != "c" || got[1].EventName != "b" {
		t.Fatalf("cap eviction newest first: %v", names(got))
	}
	// Normal events are ignored.
	b.Record(EventRecord{EventName: "n", Type: "Normal", Reason: "Created", LastSeen: t0})
	if hits := b.Query(EventQuery{EventName: "n"}); len(hits) != 0 {
		t.Fatalf("recorded Normal: %+v", hits)
	}
	var n *EventBuffer
	n.Record(EventRecord{EventName: "x"})
	if got := n.Query(EventQuery{}); got != nil {
		t.Fatalf("nil Query = %v", got)
	}
}

func names(recs []EventRecord) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.EventName
	}
	return out
}

func TestOnlyApplicationStateIsKeptBesideWarnings(t *testing.T) {
	b := NewEventBuffer(10)
	b.Record(EventRecord{EventName: "a", Type: "Normal", Reason: "Pulled", InvolvedKind: "Pod", InvolvedName: "p"})
	b.Record(EventRecord{EventName: "b", Type: "Normal", Reason: "ApplicationReady", ReportingController: StateReporter, InvolvedKind: "Application", InvolvedName: "demo-web"})
	b.Record(EventRecord{EventName: "c", Type: "Warning", Reason: "Failed", InvolvedKind: "Pod", InvolvedName: "p"})
	got := b.List()
	if len(got) != 2 || got[0].Reason != "ApplicationReady" || got[1].Reason != "Failed" {
		t.Fatalf("kept %+v, want the Application state event and the Warning only", got)
	}
}
