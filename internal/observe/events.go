package observe

import (
	"strings"
	"sync"
	"time"
)

const defaultEventBuffer = 1000

// EventRecord is one Warning the controller saw, with later pipeline outcome.
type EventRecord struct {
	EventName           string
	EventUID            string
	EventNamespace      string
	Type                string
	Reason              string
	Message             string
	InvolvedKind        string
	InvolvedNamespace   string
	InvolvedName        string
	ReportingController string
	Count               int32
	FirstSeen           time.Time
	LastSeen            time.Time
	Outcome             string // dropped_noise | remembered | issue:<id>
	Service             string
	Names               []string // event names collapsed into this entry
	UIDs                []string
}

// EventQuery filters the event buffer. Exact lookups (EventName, UID, or the
// full involved object) are exact string matches and ignore list filters.
type EventQuery struct {
	EventName         string
	UID               string
	InvolvedNamespace string
	InvolvedKind      string
	InvolvedName      string
	Namespace         string // list filter: event namespace
	Reason            string
	Service           string
	Since             time.Time
	Limit             int
	ExactInvolved     bool // all three involved fields were set
}

// EventBuffer is a bounded, thread-safe log of Warning events. Repeats that
// share the controller dedup key (type, reason, involved object, message,
// reporting controller) collapse into one entry with an updated count.
type EventBuffer struct {
	mu    sync.Mutex
	cap   int
	items []EventRecord
}

// NewEventBuffer returns a buffer of at most cap entries (default 1000).
func NewEventBuffer(cap int) *EventBuffer {
	if cap <= 0 {
		cap = defaultEventBuffer
	}
	return &EventBuffer{cap: cap}
}

// StateReporter is the reporting controller of Application state events. They
// are the one kind of non-Warning event the buffer keeps: a Warning says a
// workload broke, an Application becoming Ready again says it recovered.
const StateReporter = "application-controller"

// Record adds or merges a Warning event, or an Application state event.
func (b *EventBuffer) Record(r EventRecord) {
	if b == nil {
		return
	}
	if r.Type != "" && !strings.EqualFold(r.Type, "Warning") && r.ReportingController != StateReporter {
		return
	}
	if r.LastSeen.IsZero() {
		r.LastSeen = r.FirstSeen
	}
	if r.FirstSeen.IsZero() {
		r.FirstSeen = r.LastSeen
	}
	if r.Count <= 0 {
		r.Count = 1
	}
	r.Names = uniqueAppend(nil, r.EventName)
	r.UIDs = uniqueAppend(nil, r.EventUID)

	b.mu.Lock()
	defer b.mu.Unlock()
	if i := b.findLocked(r); i >= 0 {
		cur := b.items[i]
		if r.Count > cur.Count {
			cur.Count = r.Count
		}
		if r.LastSeen.After(cur.LastSeen) {
			cur.LastSeen = r.LastSeen
			if r.EventName != "" {
				cur.EventName = r.EventName
			}
			if r.EventUID != "" {
				cur.EventUID = r.EventUID
			}
			if r.Message != "" {
				cur.Message = r.Message
			}
		}
		if !r.FirstSeen.IsZero() && (cur.FirstSeen.IsZero() || r.FirstSeen.Before(cur.FirstSeen)) {
			cur.FirstSeen = r.FirstSeen
		}
		cur.Names = uniqueAppend(cur.Names, r.EventName)
		cur.UIDs = uniqueAppend(cur.UIDs, r.EventUID)
		if r.Outcome != "" {
			cur.Outcome = r.Outcome
		}
		if r.Service != "" {
			cur.Service = r.Service
		}
		b.items[i] = cur
		return
	}
	b.items = append(b.items, r)
	if len(b.items) > b.cap {
		b.items = append([]EventRecord(nil), b.items[len(b.items)-b.cap:]...)
	}
}

// SetOutcome updates the pipeline outcome and matched service for an event
// already in the buffer. If the event is not yet recorded, it is inserted.
func (b *EventBuffer) SetOutcome(r EventRecord, outcome, service string) {
	if b == nil {
		return
	}
	r.Outcome = outcome
	r.Service = service
	b.Record(r)
}

// List returns a copy of every record, newest last_seen first, with no limit.
func (b *EventBuffer) List() []EventRecord {
	return b.Query(EventQuery{Limit: 1 << 30})
}

// Query returns a copy of matching records, newest last_seen first.
func (b *EventBuffer) Query(q EventQuery) []EventRecord {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []EventRecord
	exact := q.EventName != "" || q.UID != "" || q.ExactInvolved
	for _, r := range b.items {
		if exact {
			if !exactEventMatch(r, q) {
				continue
			}
		} else if !listEventMatch(r, q) {
			continue
		}
		out = append(out, cloneEvent(r))
	}
	sortEventsNewest(out)
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

func exactEventMatch(r EventRecord, q EventQuery) bool {
	if q.EventName != "" && !hasExact(r.EventName, r.Names, q.EventName) {
		return false
	}
	if q.UID != "" && !hasExact(r.EventUID, r.UIDs, q.UID) {
		return false
	}
	if q.ExactInvolved {
		if r.InvolvedNamespace != q.InvolvedNamespace ||
			r.InvolvedKind != q.InvolvedKind ||
			r.InvolvedName != q.InvolvedName {
			return false
		}
	}
	return true
}

func listEventMatch(r EventRecord, q EventQuery) bool {
	if q.Namespace != "" && r.EventNamespace != q.Namespace {
		return false
	}
	if q.Reason != "" && r.Reason != q.Reason {
		return false
	}
	if q.Service != "" && r.Service != q.Service {
		return false
	}
	if !q.Since.IsZero() && r.LastSeen.Before(q.Since) {
		return false
	}
	return true
}

func hasExact(primary string, aliases []string, want string) bool {
	if primary == want {
		return true
	}
	for _, a := range aliases {
		if a == want {
			return true
		}
	}
	return false
}

func eventKey(r EventRecord) string {
	return strings.Join([]string{
		r.Type, r.Reason, r.InvolvedKind, r.InvolvedNamespace, r.InvolvedName,
		r.Message, r.ReportingController,
	}, "\x00")
}

func (b *EventBuffer) findLocked(r EventRecord) int {
	key := eventKey(r)
	for i, cur := range b.items {
		if eventKey(cur) == key {
			return i
		}
		if r.EventName != "" && hasExact(cur.EventName, cur.Names, r.EventName) {
			return i
		}
		if r.EventUID != "" && hasExact(cur.EventUID, cur.UIDs, r.EventUID) {
			return i
		}
	}
	return -1
}

func uniqueAppend(in []string, v string) []string {
	v = strings.TrimSpace(v)
	if v == "" {
		return in
	}
	for _, s := range in {
		if s == v {
			return in
		}
	}
	return append(in, v)
}

func cloneEvent(r EventRecord) EventRecord {
	c := r
	c.Names = append([]string(nil), r.Names...)
	c.UIDs = append([]string(nil), r.UIDs...)
	return c
}

func sortEventsNewest(out []EventRecord) {
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j].LastSeen.After(out[i].LastSeen) {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
}
