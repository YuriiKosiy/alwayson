package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/rs/zerolog"
	"github.com/triageagent-dev/alwayson/internal/version"
)

// ErrDisabled is returned when methods are called on a nil Manager.
var ErrDisabled = errors.New("mcp client is disabled")

// ServerSpec describes one upstream MCP server to connect to.
type ServerSpec struct {
	Name    string
	URL     string   // Streamable HTTP endpoint, if set
	Command []string // stdio command, if set
	Headers http.Header
	Env     map[string]string // extra env for a stdio command (not logged)
}

// ToolInfo is a tool advertised by a connected server.
type ToolInfo struct {
	Server      string
	Name        string
	Description string
	// InputSchema is the tool's JSON Schema (if the server advertised one).
	InputSchema any
}

type conn struct {
	name    string
	spec    ServerSpec
	session *mcp.ClientSession
	info    *mcp.Implementation
	tools   []ToolInfo
}

// Manager holds sessions to one or more MCP servers.
type Manager struct {
	mu      sync.RWMutex
	conns   map[string]*conn
	log     zerolog.Logger
	timeout time.Duration
	client  *mcp.Client
	redial  sync.Mutex // one reconnect at a time
}

// Connect dials every spec. Individual failures are logged at warn and skipped
// so the controller can still start. Returns nil if no connection succeeds
// (or specs is empty).
func Connect(ctx context.Context, specs []ServerSpec, log zerolog.Logger) *Manager {
	if len(specs) == 0 {
		return nil
	}
	m := &Manager{
		conns:   make(map[string]*conn),
		log:     log.With().Str("component", "mcp-client").Logger(),
		timeout: 15 * time.Second,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "alwayson", Version: version.Version}, nil)
	m.client = client
	for _, spec := range specs {
		if err := m.connectOne(ctx, client, spec); err != nil {
			m.log.Warn().Err(err).Str("server", spec.Name).Msg("mcp server connect failed")
		}
	}
	if len(m.conns) == 0 {
		return m // non-nil, empty: CallTool fails with not found; Close is a no-op
	}
	return m
}

func (m *Manager) connectOne(ctx context.Context, client *mcp.Client, spec ServerSpec) error {
	if spec.Name == "" {
		return fmt.Errorf("server name is required")
	}
	transport, err := transportFor(spec)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	session, err := client.Connect(cctx, transport, nil)
	if err != nil {
		return err
	}
	tools, err := listAllTools(cctx, session)
	if err != nil {
		_ = session.Close()
		return fmt.Errorf("list tools: %w", err)
	}
	info := &mcp.Implementation{}
	if res := session.InitializeResult(); res != nil && res.ServerInfo != nil {
		info = res.ServerInfo
	}
	names := make([]string, 0, len(tools))
	out := make([]ToolInfo, 0, len(tools))
	for _, t := range tools {
		if t == nil {
			continue
		}
		names = append(names, t.Name)
		out = append(out, ToolInfo{Server: spec.Name, Name: t.Name, Description: t.Description, InputSchema: t.InputSchema})
	}
	m.mu.Lock()
	if prev, ok := m.conns[spec.Name]; ok {
		m.mu.Unlock()
		_ = session.Close()
		_ = prev
		return fmt.Errorf("duplicate mcp server name %q", spec.Name)
	}
	m.conns[spec.Name] = &conn{name: spec.Name, spec: spec, session: session, info: info, tools: out}
	m.mu.Unlock()
	m.log.Info().
		Str("server", spec.Name).
		Str("serverName", info.Name).
		Str("serverVersion", info.Version).
		Strs("tools", names).
		Msg("mcp server connected")
	return nil
}

func transportFor(spec ServerSpec) (mcp.Transport, error) {
	if len(spec.Command) > 0 {
		cmd := exec.Command(spec.Command[0], spec.Command[1:]...)
		if len(spec.Env) > 0 {
			cmd.Env = os.Environ()
			for k, v := range spec.Env {
				if k == "" {
					continue
				}
				cmd.Env = append(cmd.Env, k+"="+v)
			}
		}
		return &mcp.CommandTransport{Command: cmd}, nil
	}
	if spec.URL == "" {
		return nil, fmt.Errorf("server %q has no url or command", spec.Name)
	}
	t := &mcp.StreamableClientTransport{Endpoint: spec.URL}
	if len(spec.Headers) > 0 {
		t.HTTPClient = &http.Client{Transport: headerRoundTripper{base: http.DefaultTransport, headers: spec.Headers.Clone()}}
	}
	return t, nil
}

type headerRoundTripper struct {
	base    http.RoundTripper
	headers http.Header
}

func (h headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	r2 := req.Clone(req.Context())
	for k, vs := range h.headers {
		for _, v := range vs {
			r2.Header.Add(k, v)
		}
	}
	base := h.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(r2)
}

func listAllTools(ctx context.Context, session *mcp.ClientSession) ([]*mcp.Tool, error) {
	var tools []*mcp.Tool
	var cursor *string
	for {
		params := &mcp.ListToolsParams{}
		if cursor != nil {
			params.Cursor = *cursor
		}
		res, err := session.ListTools(ctx, params)
		if err != nil {
			return nil, err
		}
		if res != nil {
			tools = append(tools, res.Tools...)
			if res.NextCursor == "" {
				break
			}
			c := res.NextCursor
			cursor = &c
			continue
		}
		break
	}
	return tools, nil
}

// readOnlyTools are the upstream tools that only read. Only these are sent
// again after a reconnect: any other tool (remember, forget,
// update_code_graph, or one this list does not know) may already have run on
// the server before the connection dropped, and repeating it could apply the
// write twice.
var readOnlyTools = map[string]bool{
	"search_graph":      true,
	"search_graph_docs": true,
	"get_graph_node":    true,
	"get_graph_impact":  true,
	"get_graph_risk":    true,
	"get_graph_stats":   true,
	"recall":            true,
	"list_skills":       true,
	"get_skill":         true,
}

// retryAfterReconnect reports whether tool may be repeated after the client
// reconnected. Tools not known to be read-only are not repeated.
func retryAfterReconnect(tool string) bool {
	return readOnlyTools[tool]
}

// CallTool invokes a tool on a named server. Nil-safe. When the server no
// longer knows the session (it restarted) or the connection is closed, it
// connects again once. A read-only tool (see readOnlyTools) is then repeated;
// any other tool is not sent again and the original error is returned, so a
// write that may have run is not applied twice. The next call uses the new
// session. A tool's own error is not repeated.
func (m *Manager) CallTool(ctx context.Context, server, tool string, args map[string]any) (*mcp.CallToolResult, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	m.mu.RLock()
	c, ok := m.conns[server]
	m.mu.RUnlock()
	if !ok || c == nil || c.session == nil {
		return nil, fmt.Errorf("mcp server %q is not connected", server)
	}
	params := &mcp.CallToolParams{Name: tool, Arguments: args}
	res, err := c.session.CallTool(ctx, params)
	if err == nil || !sessionGone(err) || ctx.Err() != nil {
		return res, err
	}
	session, rerr := m.reconnect(ctx, c)
	if rerr != nil {
		m.log.Warn().Err(rerr).Str("server", server).Msg("mcp server reconnect failed")
		return nil, err
	}
	if !retryAfterReconnect(tool) {
		m.log.Warn().Err(err).Str("server", server).Str("tool", tool).
			Msg("mcp server reconnected; tool is not known to be read-only and was not repeated")
		return nil, err
	}
	return session.CallTool(ctx, params)
}

// sessionGone tells a lost session or connection from an error of the call.
func sessionGone(err error) bool {
	return errors.Is(err, mcp.ErrSessionMissing) || errors.Is(err, mcp.ErrConnectionClosed)
}

// reconnect replaces c's session with a new one to the same server. Calls
// that fail together share one reconnect: the later ones take the new session.
func (m *Manager) reconnect(ctx context.Context, c *conn) (*mcp.ClientSession, error) {
	m.redial.Lock()
	defer m.redial.Unlock()
	m.mu.RLock()
	cur := m.conns[c.name]
	m.mu.RUnlock()
	if cur == nil {
		return nil, fmt.Errorf("mcp server %q is not connected", c.name)
	}
	if cur.session != c.session {
		return cur.session, nil
	}
	transport, err := transportFor(c.spec)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	session, err := m.client.Connect(cctx, transport, nil)
	if err != nil {
		return nil, err
	}
	next := *cur
	next.session = session
	m.mu.Lock()
	m.conns[c.name] = &next
	m.mu.Unlock()
	_ = cur.session.Close()
	m.log.Info().Str("server", c.name).Msg("mcp server reconnected")
	return session, nil
}

// ListTools returns tools for one server, or all servers if server is empty. Nil-safe.
func (m *Manager) ListTools(_ context.Context, server string) ([]ToolInfo, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if server != "" {
		c, ok := m.conns[server]
		if !ok {
			return nil, fmt.Errorf("mcp server %q is not connected", server)
		}
		out := make([]ToolInfo, len(c.tools))
		copy(out, c.tools)
		return out, nil
	}
	var out []ToolInfo
	for _, c := range m.conns {
		out = append(out, c.tools...)
	}
	return out, nil
}

// Servers returns the names of connected servers. Nil-safe.
func (m *Manager) Servers() []string {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	names := make([]string, 0, len(m.conns))
	for name := range m.conns {
		names = append(names, name)
	}
	return names
}

// HasServer reports whether a named server is connected. Nil-safe.
func (m *Manager) HasServer(name string) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	c, ok := m.conns[name]
	return ok && c != nil && c.session != nil
}

// Close ends every session. Nil-safe.
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var errs []string
	for name, c := range m.conns {
		if c != nil && c.session != nil {
			if err := c.session.Close(); err != nil {
				errs = append(errs, name+": "+err.Error())
			}
		}
		delete(m.conns, name)
	}
	if len(errs) > 0 {
		return fmt.Errorf("mcp close: %s", strings.Join(errs, "; "))
	}
	return nil
}
