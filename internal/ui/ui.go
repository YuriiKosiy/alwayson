// Package ui serves the web UI: plain JavaScript ES modules (no build step,
// no framework) embedded in the binary, read-only JSON endpoints under /api/
// that reuse the MCP tool handlers, a streaming chat (SSE) and a voice
// WebSocket proxied to the Gemini Live API. The Gemini key never leaves the
// server.
package ui

import (
	"context"
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"github.com/triageagent-dev/alwayson/internal/chat"
	"github.com/triageagent-dev/alwayson/internal/filter"
	"github.com/triageagent-dev/alwayson/internal/issue"
	"github.com/triageagent-dev/alwayson/internal/observe"
	"github.com/triageagent-dev/alwayson/internal/usage"
)

//go:embed static
var staticFS embed.FS

// Tools are the in-process tool handlers (*mcpserver.Internal).
type Tools interface {
	Call(ctx context.Context, name string, args map[string]any) (map[string]any, error)
}

// ServiceLister lists cached services for the graph (*observe.Catalog).
type ServiceLister interface {
	ListCached() []observe.ServiceRecord
}

// ServiceQuerier loads the full x-ray catalog (*observe.Catalog.Query).
type ServiceQuerier interface {
	Query(ctx context.Context, q observe.ServiceQuery) ([]observe.ServiceRecord, string)
}

// IssueLister lists issues for graph severity (*issue.Store).
type IssueLister interface {
	List() []issue.Issue
}

// EventLister lists recent events for graph signal counts (*observe.EventBuffer).
type EventLister interface {
	List() []observe.EventRecord
}

// Room is the chat room the web chat is joined to.
type Room interface {
	History(ctx context.Context) ([]chat.Message, error)
	Mirror(ctx context.Context, question, answer string) error
}

// Options configure the UI.
type Options struct {
	Tools       Tools
	Services    ServiceLister
	Catalog     ServiceQuerier // optional; used when the cache is empty or stale
	CatalogTTL  time.Duration  // default 5m; ignored when Catalog is nil
	Issues      IssueLister
	Events      EventLister
	Chat        *chat.Engine // nil disables chat
	Room        Room         // optional
	ChatModel   string
	ChatTimeout time.Duration // whole chat request, default 4m
	Live        LiveDialer    // nil disables voice
	VoiceModel  string
	Usage       *usage.Tracker
	Workspace   string
	Version     string
	Log         zerolog.Logger

	refresh *refreshState
}

// refreshState tracks the last live catalog load so /api/graph can reuse it
// for CatalogTTL (default 5m).
type refreshState struct {
	mu  sync.Mutex
	at  time.Time
	ttl time.Duration
}

// Handler returns the UI handler. Mount it at "/" next to /mcp.
func Handler(o Options) http.Handler {
	if o.ChatTimeout <= 0 {
		o.ChatTimeout = 4 * time.Minute
	}
	if o.CatalogTTL <= 0 {
		o.CatalogTTL = 5 * time.Minute
	}
	o.refresh = &refreshState{ttl: o.CatalogTTL}
	o.Log = o.Log.With().Str("component", "ui").Logger()
	sub, err := fs.Sub(staticFS, "static")
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	files := http.FileServer(http.FS(sub))
	mux.Handle("GET /", secure(noCache(files)))
	mux.HandleFunc("GET /api/config", o.config)
	mux.HandleFunc("GET /api/issues", o.tool("get_issues"))
	mux.HandleFunc("GET /api/events", o.tool("get_events"))
	mux.HandleFunc("GET /api/services", o.tool("get_services"))
	mux.HandleFunc("GET /api/health", o.tool("get_health"))
	mux.HandleFunc("GET /api/dependencies", o.tool("get_dependencies"))
	mux.HandleFunc("GET /api/graph", o.graph)
	mux.HandleFunc("GET /api/usage", o.usage)
	mux.HandleFunc("POST /api/chat", o.chat)
	mux.HandleFunc("GET /api/chat/history", o.history)
	mux.HandleFunc("GET /api/voice", o.voice)
	return mux
}

func secure(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data:; media-src 'self' blob:")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		h.ServeHTTP(w, r)
	})
}

func noCache(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (o Options) config(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"chat":        o.Chat != nil && o.Chat.LLM != nil,
		"voice":       o.Live != nil && o.Chat != nil,
		"chat_model":  o.ChatModel,
		"voice_model": o.VoiceModel,
		"workspace":   o.Workspace,
		"version":     o.Version,
	})
}

var (
	numberArgs = map[string]bool{"limit": true, "offset": true, "min_tier": true, "max_tier": true, "min_blast_radius": true, "max_blast_radius": true, "depth": true}
	boolArgs   = map[string]bool{"refresh": true, "has_open_issues": true}
)

// queryArgs maps URL query params onto tool arguments: numeric and boolean
// keys are typed, repeated keys become lists, everything else is a string
// (comma-separated lists work as in the MCP tools).
func queryArgs(q map[string][]string) (map[string]any, error) {
	args := map[string]any{}
	for k, vals := range q {
		if len(vals) == 0 {
			continue
		}
		switch {
		case numberArgs[k]:
			f, err := strconv.ParseFloat(vals[0], 64)
			if err != nil {
				return nil, &argError{k + " must be a number"}
			}
			args[k] = f
		case boolArgs[k]:
			b, err := strconv.ParseBool(vals[0])
			if err != nil {
				return nil, &argError{k + " must be true or false"}
			}
			args[k] = b
		case len(vals) > 1:
			args[k] = vals
		default:
			args[k] = vals[0]
		}
	}
	return args, nil
}

type argError struct{ msg string }

func (e *argError) Error() string { return e.msg }

func (o Options) tool(name string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if o.Tools == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "tools are not configured"})
			return
		}
		args, err := queryArgs(r.URL.Query())
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		out, err := o.Tools.Call(r.Context(), name, args)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// GraphNode is one service in /api/graph.
type GraphNode struct {
	ID         string   `json:"id"`
	QN         string   `json:"qn,omitempty"`
	Namespace  string   `json:"namespace,omitempty"`
	Tier       *int     `json:"tier,omitempty"`
	Team       string   `json:"team,omitempty"`
	Domain     string   `json:"domain,omitempty"`
	Blast      *float64 `json:"blast_radius,omitempty"`
	Severity   string   `json:"severity,omitempty"` // highest open-issue severity
	OpenIssues int      `json:"open_issues"`
	EventCount int      `json:"event_count"`
	External   bool     `json:"external,omitempty"` // only seen as a neighbour
}

// GraphEdge points from a service to a service it depends on.
type GraphEdge struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

func (o Options) usage(w http.ResponseWriter, _ *http.Request) {
	if o.Usage == nil {
		writeJSON(w, http.StatusOK, usage.Snapshot{Note: "usage tracking is not configured", Models: []usage.ModelSnap{}, Capped: []usage.CapEvent{}})
		return
	}
	writeJSON(w, http.StatusOK, o.Usage.Snapshot())
}

func (o Options) graph(w http.ResponseWriter, r *http.Request) {
	force := false
	if v := r.URL.Query().Get("refresh"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "refresh must be true or false"})
			return
		}
		force = b
	}
	recs, note := o.servicesForGraph(r.Context(), force)

	nodes := map[string]*GraphNode{}
	edges := map[GraphEdge]bool{}
	add := func(name string) *GraphNode {
		n, ok := nodes[name]
		if !ok {
			n = &GraphNode{ID: name, External: true}
			nodes[name] = n
		}
		return n
	}
	link := func(from string, ups, downs []string) {
		for _, u := range ups {
			if u = strings.TrimSpace(u); u != "" && u != from {
				add(u)
				edges[GraphEdge{Source: from, Target: u}] = true
			}
		}
		for _, d := range downs {
			if d = strings.TrimSpace(d); d != "" && d != from {
				add(d)
				edges[GraphEdge{Source: d, Target: from}] = true
			}
		}
	}
	for _, rec := range recs {
		if rec.Name == "" {
			continue
		}
		n := add(rec.Name)
		n.External = false
		n.QN, n.Namespace, n.Team, n.Domain = rec.QN, rec.Namespace, rec.Team, rec.Domain
		if rec.TierKnown {
			t := rec.Tier
			n.Tier = &t
		}
		if rec.BlastKnown {
			b := rec.Blast
			n.Blast = &b
		}
		link(rec.Name, rec.Upstream, rec.Downstream)
	}
	if o.Events != nil {
		for _, ev := range o.Events.List() {
			name := strings.TrimSpace(ev.Service)
			if name == "" {
				continue
			}
			n := add(name)
			n.External = false
			c := int(ev.Count)
			if c <= 0 {
				c = 1
			}
			n.EventCount += c
		}
	}
	if o.Issues != nil {
		for _, iss := range o.Issues.List() {
			name := firstNonEmpty(iss.Key.Service, iss.Service.Name)
			if name == "" {
				continue
			}
			n := add(name)
			n.External = false
			if n.QN == "" {
				n.QN = iss.Service.QN
			}
			if n.Namespace == "" {
				n.Namespace = iss.Service.Namespace
			}
			if n.Domain == "" {
				n.Domain = iss.Service.Domain
			}
			link(name, iss.Service.Upstream, iss.Service.Downstream)
			if issue.StatusOf(iss) != issue.StatusOpen {
				continue
			}
			n.OpenIssues++
			if issue.Rank(iss.Severity) > rank(n.Severity) {
				n.Severity = string(iss.Severity)
			}
		}
	}
	outNodes := make([]GraphNode, 0, len(nodes))
	for _, n := range nodes {
		outNodes = append(outNodes, *n)
	}
	sort.Slice(outNodes, func(i, j int) bool { return outNodes[i].ID < outNodes[j].ID })
	outEdges := make([]GraphEdge, 0, len(edges))
	for e := range edges {
		outEdges = append(outEdges, e)
	}
	sort.Slice(outEdges, func(i, j int) bool {
		if outEdges[i].Source != outEdges[j].Source {
			return outEdges[i].Source < outEdges[j].Source
		}
		return outEdges[i].Target < outEdges[j].Target
	})
	out := map[string]any{"nodes": outNodes, "edges": outEdges}
	if note != "" {
		out["note"] = note
	}
	writeJSON(w, http.StatusOK, out)
}

// servicesForGraph returns catalog records for the graph. It queries x-ray
// (Refresh, up to filter.MaxLimit) when the cache is empty, the last load is
// older than CatalogTTL, or force is set (?refresh=true). Query results are
// merged with any cached records (event-matched services, open-issue counts).
func (o Options) servicesForGraph(ctx context.Context, force bool) ([]observe.ServiceRecord, string) {
	var cached []observe.ServiceRecord
	if o.Services != nil {
		cached = o.Services.ListCached()
	}
	need := force || len(cached) == 0
	if !need && o.refresh != nil {
		o.refresh.mu.Lock()
		need = o.refresh.at.IsZero() || time.Since(o.refresh.at) > o.refresh.ttl
		o.refresh.mu.Unlock()
	}
	if !need || o.Catalog == nil {
		return cached, ""
	}
	recs, note := o.Catalog.Query(ctx, observe.ServiceQuery{Refresh: true, Limit: filter.MaxLimit})
	if o.refresh != nil {
		o.refresh.mu.Lock()
		o.refresh.at = time.Now()
		o.refresh.mu.Unlock()
	}
	have := map[string]bool{}
	for _, r := range recs {
		if r.Name != "" {
			have[r.Name] = true
		}
	}
	for _, r := range cached {
		if r.Name != "" && !have[r.Name] {
			recs = append(recs, r)
		}
	}
	return recs, note
}

func rank(s string) int {
	if sev, ok := issue.ParseSeverity(s); ok {
		return issue.Rank(sev)
	}
	return -1
}

type chatRequest struct {
	Messages []chat.Message `json:"messages"`
}

// chat streams one answer as Server-Sent Events: event tool (a read-only
// tool call), text (the answer), done, or error.
func (o Options) chat(w http.ResponseWriter, r *http.Request) {
	if o.Chat == nil || o.Chat.LLM == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "chat is disabled (start with --gemini)"})
		return
	}
	var req chatRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "streaming unsupported"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()
	ctx, cancel := context.WithTimeout(r.Context(), o.ChatTimeout)
	defer cancel()
	var answer strings.Builder
	emit := func(ev chat.Event) {
		if ev.Type == "text" {
			answer.WriteString(ev.Text)
		}
		b, err := json.Marshal(ev)
		if err != nil {
			return
		}
		_, _ = w.Write([]byte("event: " + ev.Type + "\ndata: " + string(b) + "\n\n"))
		flusher.Flush()
	}
	start := time.Now()
	err := o.Chat.Run(ctx, req.Messages, emit)
	ev := o.Log.Info().Int("messages", len(req.Messages)).Int64("latency_ms", time.Since(start).Milliseconds())
	if err != nil {
		ev = o.Log.Warn().Err(err).Int("messages", len(req.Messages))
	}
	ev.Msg("chat request")
	if o.Room != nil && answer.Len() > 0 && len(req.Messages) > 0 {
		mctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if err := o.Room.Mirror(mctx, req.Messages[len(req.Messages)-1].Text, answer.String()); err != nil {
			o.Log.Warn().Err(err).Msg("chat not copied into the room")
		}
	}
}

// history is the room's conversation, so the web chat shows what was said there.
func (o Options) history(w http.ResponseWriter, r *http.Request) {
	msgs := []chat.Message{}
	if o.Room != nil {
		got, err := o.Room.History(r.Context())
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
			return
		}
		msgs = append(msgs, got...)
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs, "joined": o.Room != nil})
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}
