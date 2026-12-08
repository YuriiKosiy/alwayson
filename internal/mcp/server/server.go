package server

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/google/jsonschema-go/jsonschema"
	"net"
	"net/http"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/rs/zerolog"
	"github.com/triageagent-dev/alwayson/internal/usage"
	"github.com/triageagent-dev/alwayson/internal/version"
)

// Server serves alwayson as an MCP server over Streamable HTTP.
type Server struct {
	addr    string
	info    version.Info
	log     zerolog.Logger
	src     Sources
	mcp     *mcp.Server
	http    *http.Server
	handler http.Handler
	mux     *http.ServeMux
}

const (
	descGetIssues       = "List open issues in the agent, or look up one issue by exact issue_id. List filters: minimum severity, exact service name, status, limit."
	descGetEvents       = "List recent Warning events the controller saw, or look up one event by exact event_name or uid, or by exact involved object (involved_namespace + involved_kind + involved_name). List filters: namespace, reason, service, since, limit."
	descGetServices     = "List services from the x-ray catalog, or look up one by exact name or qn. Each service includes name, qn, tier, team, domain, blast_radius and dependents when known, open_issue_count, last_looked_up, severity, upstream (services this one depends on) and downstream (services that depend on this one). An exact name or qn lookup always loads the full x-ray node (get_graph_node) so those edges are populated even if a search preview lacks them. Set refresh=true on a list query to search x-ray live (optional query, order like blast_radius:desc, and limit). For a multi-hop walk use get_dependencies."
	descGetHealth       = "Latest reflection health summary per workspace: summary, when and why the pass ran, model, risk assessment for predicted problems, and counts of memory updates, messages and actions."
	descGetDependencies = "Walk the service dependency graph from one service (name or qn required). direction is up (what it depends on), down (what depends on it), or both (default). depth is 1-3 hops (default 1). Uses the x-ray catalog and loads the full node so edges are populated. Read-only."
	descGetUsage        = "Current per-model usage versus configured caps (requests, tokens, voice minutes, estimated cost). Optional model filter. Windows are the current calendar minute, hour and day. Daily and hourly counts persist in x-ray memory; minute windows reset on restart. Costs are estimates, not billed amounts. Read-only."
)

// New builds a Streamable HTTP MCP server that exposes get_version,
// get_issues, get_events, get_services, get_health, get_dependencies, and get_usage. It does not listen until Start.
// A nil Sources field makes that tool return an empty list and a note.
func New(addr string, info version.Info, log zerolog.Logger, src Sources) *Server {
	impl := &mcp.Implementation{Name: "alwayson", Version: info.Version}
	srv := mcp.NewServer(impl, nil)
	s := &Server{addr: addr, info: info, log: log.With().Str("component", "mcp-server").Logger(), src: src, mcp: srv}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "get_version",
		Description: "Return alwayson build version, commit, build date, Go version, and optional kube context.",
	}, s.getVersion)
	mcp.AddTool(srv, &mcp.Tool{
		Name:         "get_issues",
		OutputSchema: listOutputSchema[getIssuesOut]("issues"),
		Description:  descGetIssues,
	}, s.getIssues)
	mcp.AddTool(srv, &mcp.Tool{
		Name:         "get_events",
		OutputSchema: listOutputSchema[getEventsOut]("events"),
		Description:  descGetEvents,
	}, s.getEvents)
	mcp.AddTool(srv, &mcp.Tool{
		Name:         "get_services",
		OutputSchema: listItemSchema[getServicesOut, ServiceView]("services"),
		Description:  descGetServices,
	}, s.getServices)
	mcp.AddTool(srv, &mcp.Tool{
		Name:         "get_health",
		OutputSchema: listOutputSchema[getHealthOut]("health"),
		Description:  descGetHealth,
	}, s.getHealth)
	mcp.AddTool(srv, &mcp.Tool{
		Name:         "get_dependencies",
		OutputSchema: depOutputSchema(),
		Description:  descGetDependencies,
	}, s.getDependencies)
	mcp.AddTool(srv, &mcp.Tool{
		Name:         "get_usage",
		OutputSchema: listItemSchema[getUsageOut, usage.ModelSnap]("models"),
		Description:  descGetUsage,
	}, s.getUsage)

	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return srv
	}, &mcp.StreamableHTTPOptions{Stateless: true})
	mux := http.NewServeMux()
	mux.Handle("/mcp", handler)
	mux.Handle("/mcp/", handler)
	s.handler = mux
	s.mux = mux
	s.http = &http.Server{Addr: addr, Handler: mux}
	return s
}

// Handle mounts an extra handler on the same listener (for example the web
// UI at "/"). /mcp stays registered and, being more specific, keeps winning.
// Call before Start.
func (s *Server) Handle(pattern string, h http.Handler) {
	s.mux.Handle(pattern, h)
}

// AddRunner offers a runner's tools on /mcp too. Call before Start.
func (s *Server) AddRunner(r ToolRunner) {
	for _, spec := range r.Specs() {
		name := spec.Name
		s.mcp.AddTool(&mcp.Tool{Name: name, Description: spec.Description, InputSchema: spec.InputSchema},
			func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				args := map[string]any{}
				if raw := req.Params.Arguments; len(raw) > 0 {
					if err := json.Unmarshal(raw, &args); err != nil {
						return nil, err
					}
				}
				out, err := r.Call(ctx, name, args)
				if err != nil {
					res := &mcp.CallToolResult{}
					res.SetError(err)
					return res, nil
				}
				b, err := json.Marshal(out)
				if err != nil {
					return nil, err
				}
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}, StructuredContent: out}, nil
			})
	}
}

// Handler returns the HTTP handler (for tests).
func (s *Server) Handler() http.Handler { return s.handler }

func (s *Server) getVersion(_ context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, version.Info, error) {
	return nil, s.info, nil
}

// Start binds addr and serves in the background until ctx is cancelled, then
// shuts down gracefully. It returns as soon as the listener is bound, so the
// controller keeps running; bind errors are returned immediately.
func (s *Server) Start(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.log.Info().Str("listen", ln.Addr().String()).Str("path", "/mcp").Msg("mcp server listening")
	go func() {
		<-ctx.Done()
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.http.Shutdown(shCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Warn().Err(err).Msg("mcp server shutdown")
		}
	}()
	go func() {
		if err := s.http.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.log.Error().Err(err).Msg("mcp server stopped")
		}
	}()
	return nil
}

// ServeHTTP implements http.Handler (tests).
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// listOutputSchema infers the output schema of T and pins the list property to
// a plain array of objects. The inferred ["null","array"] type (from a Go
// slice) is rejected by some MCP clients, such as the MCP Inspector; handlers
// always return a non-nil list.
func listOutputSchema[T any](prop string) *jsonschema.Schema {
	sch, err := jsonschema.For[T](nil)
	if err != nil {
		panic(err)
	}
	if p, ok := sch.Properties[prop]; ok {
		p.Type = "array"
		p.Types = nil
		if !contains(sch.Required, prop) {
			sch.Required = append(sch.Required, prop)
		}
	}
	return sch
}

// listItemSchema is listOutputSchema with object items described by Item
// (so get_services advertises upstream, downstream, blast_radius, ...).
func listItemSchema[Out, Item any](prop string) *jsonschema.Schema {
	sch := listOutputSchema[Out](prop)
	item, err := jsonschema.For[Item](nil)
	if err != nil {
		panic(err)
	}
	item.Type = "object"
	item.Types = nil
	if p, ok := sch.Properties[prop]; ok {
		p.Items = item
	}
	return sch
}

func depOutputSchema() *jsonschema.Schema {
	sch, err := jsonschema.For[getDependenciesOut](nil)
	if err != nil {
		panic(err)
	}
	for _, prop := range []string{"upstream", "downstream"} {
		if p, ok := sch.Properties[prop]; ok {
			p.Type = "array"
			p.Types = nil
		}
	}
	return sch
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
