package config

import (
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/triageagent-dev/alwayson/internal/usage"
)

// Config holds process flags for alwayson.
type Config struct {
	Kubeconfig          string
	Context             string
	Master              string
	Namespace           string
	Resync              time.Duration
	WatchApplications   bool
	LogLevel            string
	LogFormat           string
	SkipInfo            bool
	Dedup               bool
	DedupWindow         time.Duration
	DedupMaxKeys        int
	Gemini              bool
	GeminiAuth          string
	GeminiProject       string
	GeminiLocation      string
	GeminiDecisionModel string
	GeminiFastModel     string
	GeminiLiveModel     string
	GeminiTimeout       time.Duration
	MCPServers          []MCPServer
	MCPHeaders          []MCPHeader
	MCPAllowTools       []MCPToolAllow
	MCPListen           string
	EventsBuffer        int
	XRayServer          string
	XRayMap             string
	XRayMemoryMap       string
	Workspace           string
	ThresholdWarning    float64
	ThresholdCritical   float64
	DecisionsSeverity   bool
	DecisionTimeout     time.Duration
	QPS                 float64
	Burst               int

	Reflection                bool
	ReflectionModel           string
	ReflectionInterval        time.Duration
	ReflectionCheckInterval   time.Duration
	ReflectionMinEarlyGap     time.Duration
	ReflectionIssueDebounce   time.Duration
	ReflectionCriticalBypass  bool
	ReflectionStaleAfter      time.Duration
	ReflectionTimeout         time.Duration
	ReflectionCallTimeout     time.Duration
	ReflectionMaxMemoryWrites int
	ReflectionMaxMessages     int
	ReflectionIssueActions    bool
	ReflectionRules           bool
	ReflectionDryRun          bool
	ReflectionRuleMaxTTL      time.Duration
	ReflectionPromptKey       string
	ReflectionPromptQN        string
	ReflectionPromptTTL       time.Duration
	ReflectionPromptSeed      string
	ReflectionPredictions     string

	UI             bool
	ChatModel      string
	ChatTimeout    time.Duration
	ChatPromptKey  string
	ChatPromptSeed string
	VoiceModel     string

	ModelLimits        []string
	ModelPrices        []string
	DailyCostLimit     float64
	UsageFlushInterval time.Duration
	UsageTTL           string
}

// Default returns flag defaults. An empty Kubeconfig means "use the KUBECONFIG
// env var if set, otherwise ~/.kube/config". In-cluster config is used only
// when no kubeconfig file is found.
func Default() Config {
	return Config{
		Resync:              0,
		LogLevel:            "info",
		LogFormat:           "console",
		SkipInfo:            true,
		Dedup:               true,
		DedupWindow:         5 * time.Minute,
		DedupMaxKeys:        10000,
		Gemini:              false,
		GeminiAuth:          "auto",
		GeminiLocation:      "global",
		GeminiDecisionModel: "gemini-decision-1",
		GeminiFastModel:     "gemini-3.5-flash-lite",
		GeminiLiveModel:     "gemini-3.8-live",
		GeminiTimeout:       30 * time.Second,
		EventsBuffer:        1000,
		XRayServer:          "xray",
		XRayMemoryMap:       "session",
		ThresholdWarning:    0.2,
		ThresholdCritical:   0.5,
		DecisionsSeverity:   true,
		DecisionTimeout:     20 * time.Second,
		QPS:                 50,
		Burst:               100,

		Reflection:                true,
		ReflectionModel:           "gemini-3.8-flash",
		ReflectionInterval:        3 * time.Hour,
		ReflectionCheckInterval:   10 * time.Minute,
		ReflectionMinEarlyGap:     30 * time.Minute,
		ReflectionIssueDebounce:   45 * time.Second,
		ReflectionCriticalBypass:  true,
		ReflectionStaleAfter:      6 * time.Hour,
		ReflectionTimeout:         5 * time.Minute,
		ReflectionCallTimeout:     2 * time.Minute,
		ReflectionMaxMemoryWrites: 3,
		ReflectionMaxMessages:     3,
		ReflectionRuleMaxTTL:      6 * time.Hour,
		ReflectionPromptKey:       "reflection-system-prompt",
		ReflectionPromptTTL:       5 * time.Minute,
		ReflectionPredictions:     "xray",

		UI:            true,
		ChatModel:     "gemini-3-flash-preview",
		ChatTimeout:   2 * time.Minute,
		ChatPromptKey: "chat-system-prompt",

		UsageFlushInterval: time.Minute,
		UsageTTL:           "35d",
	}
}

// AddFlags registers flags on fs.
func (c *Config) AddFlags(fs *flag.FlagSet) {
	fs.StringVar(&c.Kubeconfig, "kubeconfig", c.Kubeconfig,
		"Path to a kubeconfig file. Defaults to $KUBECONFIG or ~/.kube/config. If no file is found, in-cluster config is used.")
	fs.StringVar(&c.Context, "context", c.Context,
		"Kubeconfig context to use. Defaults to the current-context.")
	fs.StringVar(&c.Master, "master", c.Master,
		"Optional Kubernetes API server URL, overriding the value in the selected context.")
	fs.StringVar(&c.Namespace, "namespace", c.Namespace,
		"Namespace to watch. Empty (default) watches Events in all namespaces.")
	fs.BoolVar(&c.WatchApplications, "watch-applications", c.WatchApplications,
		"Also watch Applications (app.k8s.io v1beta1): their Ready changes are recorded as events, and an Application that becomes Ready (or is removed) closes the open issues of its components. Needs the Application CRD and its controller; off by default.")
	fs.DurationVar(&c.Resync, "resync", c.Resync,
		"Informer resync period. 0 disables periodic resync (default).")
	fs.StringVar(&c.LogLevel, "log-level", c.LogLevel,
		"Log level: trace, debug, info, warn, or error.")
	fs.StringVar(&c.LogFormat, "log-format", c.LogFormat,
		"Log format: json or console.")
	fs.BoolVar(&c.SkipInfo, "skip-info", c.SkipInfo,
		"Skip logging events that would be written at info level (Normal event adds). Warning events and controller lifecycle logs are still written. Normal update/delete logs stay at debug and still follow --log-level.")
	fs.BoolVar(&c.Dedup, "dedup", c.Dedup,
		"Deduplicate repeated Events that share type, reason, involved object, note, and reporting controller. The first occurrence is logged; later adds/updates in --dedup-window are suppressed and summarized.")
	fs.DurationVar(&c.DedupWindow, "dedup-window", c.DedupWindow,
		"Window for Event deduplication. After it expires, a summary line is logged for any suppressed repeats.")
	fs.IntVar(&c.DedupMaxKeys, "dedup-max-keys", c.DedupMaxKeys,
		"Maximum number of Event keys to track for deduplication. Idle keys older than twice --dedup-window are dropped; if the cap is hit, the least recently updated keys are evicted.")
	fs.BoolVar(&c.Gemini, "gemini", c.Gemini,
		"Enable the Gemini client at startup. Required for the EventAnalyzer decision loop (decisions.severity). Auth is --gemini-auth (auto, apikey, or adc).")
	fs.StringVar(&c.GeminiAuth, "gemini-auth", c.GeminiAuth,
		"Gemini auth: auto (default; GEMINI_API_KEY if set, otherwise ADC), apikey (GEMINI_API_KEY, Developer API), or adc (gcloud application-default credentials, Vertex AI).")
	fs.StringVar(&c.GeminiProject, "gemini-project", c.GeminiProject,
		"Google Cloud project for ADC/Vertex. Defaults to $GOOGLE_CLOUD_PROJECT, then the current gcloud project.")
	fs.StringVar(&c.GeminiLocation, "gemini-location", c.GeminiLocation,
		"Vertex AI location for ADC auth. Defaults to global (use us-central1 if a model requires a regional endpoint).")
	fs.StringVar(&c.GeminiDecisionModel, "gemini-decision-model", c.GeminiDecisionModel,
		"Model ID for Decide (default gemini-decision-1, Decisions API).")
	fs.StringVar(&c.GeminiFastModel, "gemini-fast-model", c.GeminiFastModel,
		"Model ID for Summarize/Classify (default gemini-3.5-flash-lite).")
	fs.StringVar(&c.GeminiLiveModel, "gemini-live-model", c.GeminiLiveModel,
		"Model ID for Live sessions (default gemini-3.8-live).")
	fs.DurationVar(&c.GeminiTimeout, "gemini-timeout", c.GeminiTimeout,
		"Timeout for each Gemini request (default 30s).")
	fs.Var((*mcpServerList)(&c.MCPServers), "mcp-server",
		"Upstream MCP server to call, repeatable. Format name=url (Streamable HTTP) or name=cmd:command args (stdio). A URL with an empty path gets /mcp appended.")
	fs.Var((*mcpHeaderList)(&c.MCPHeaders), "mcp-header",
		"Extra HTTP header for an upstream MCP server, repeatable. Format name:Key=Value. A bearer token can also come from MCP_<NAME>_TOKEN.")
	fs.Var((*mcpToolAllowList)(&c.MCPAllowTools), "mcp-allow-tools",
		"Limit which tools of an upstream MCP server chat, voice and reflection may use, repeatable. Format server=tool,tool,prefix_* (names as the server reports them, * wildcards allowed, bare * means all). A server without this flag exposes all its tools.")
	fs.StringVar(&c.MCPListen, "mcp-listen", c.MCPListen,
		"Listen address for the alwayson MCP server (Streamable HTTP at /mcp). Empty (default) disables it. Example: :8090.")
	fs.IntVar(&c.EventsBuffer, "events-buffer", c.EventsBuffer,
		"Number of recent Warning events kept for the get_events MCP tool (default 1000). Dedup repeats collapse into one entry.")
	fs.StringVar(&c.XRayServer, "xray-server", c.XRayServer,
		"Name of the --mcp-server that exposes x-ray tools (search_graph, remember, recall, ...). Default xray. The ingest pipeline is enabled only when this name is configured as an --mcp-server.")
	fs.StringVar(&c.XRayMap, "xray-map", c.XRayMap,
		"x-ray graph map to search for services (search_graph map parameter). Empty (default) omits map and searches the server default. Example: trial-triage-services. get_graph_node does not send map; the qn already starts with the map name.")
	fs.StringVar(&c.XRayMemoryMap, "xray-memory-map", c.XRayMemoryMap,
		"x-ray map used to look up saved history before remember (search_graph map, default session). recall does not send map. Service details still use --xray-map.")
	fs.StringVar(&c.Workspace, "workspace", c.Workspace,
		"Workspace name used as the decisions.severity config key and on remembered issues. Defaults to the kube context.")
	fs.Float64Var(&c.ThresholdWarning, "threshold-warning", c.ThresholdWarning,
		"Blast-radius lower bound for a warning issue (default 0.2). Blast in [warning, critical) opens a warning issue; below this the event is only remembered.")
	fs.Float64Var(&c.ThresholdCritical, "threshold-critical", c.ThresholdCritical,
		"Blast-radius lower bound for a critical issue (default 0.5, inclusive).")
	fs.BoolVar(&c.DecisionsSeverity, "decisions-severity", c.DecisionsSeverity,
		"Run the decision model (gemini-decision-1) on new issues (decisions.severity). On by default. If off, Gemini is disabled, the call fails, or it exceeds --decision-timeout, the starting severity stays.")
	fs.DurationVar(&c.DecisionTimeout, "decision-timeout", c.DecisionTimeout,
		"Timeout for a decision-model call (default 20s). On timeout the starting severity stays.")
	fs.Float64Var(&c.QPS, "qps", c.QPS,
		"Maximum queries per second to the API server.")
	fs.IntVar(&c.Burst, "burst", c.Burst,
		"Burst size for API server rate limiting.")

	fs.BoolVar(&c.Reflection, "reflection", c.Reflection,
		"Run the reflection loop (needs --gemini and the x-ray pipeline). On by default; --reflection=false disables it entirely.")
	fs.StringVar(&c.ReflectionModel, "reflection-model", c.ReflectionModel,
		"Gemini model for reflection passes (Models.GenerateContent with function calling). Default gemini-3.8-flash.")
	fs.DurationVar(&c.ReflectionInterval, "reflection-interval", c.ReflectionInterval,
		"Scheduled reflection pass interval for workspaces that need review (open issues, resource pressure, or an out-of-date summary). Default 3h.")
	fs.DurationVar(&c.ReflectionCheckInterval, "reflection-check-interval", c.ReflectionCheckInterval,
		"How often to check the current state for changes; a change can start an early pass. Default 10m.")
	fs.DurationVar(&c.ReflectionMinEarlyGap, "reflection-min-early-gap", c.ReflectionMinEarlyGap,
		"Minimum time between early (change-triggered) passes per workspace. Default 30m.")
	fs.DurationVar(&c.ReflectionIssueDebounce, "reflection-issue-debounce", c.ReflectionIssueDebounce,
		"How long to batch issue status/severity changes before starting a reflection pass. Default 45s.")
	fs.BoolVar(&c.ReflectionCriticalBypass, "reflection-critical-bypass", c.ReflectionCriticalBypass,
		"New critical or warning (high) issues, and severity rises to high, bypass the early gap once. Other issue changes wait until the gap expires and are never dropped. Default true.")
	fs.DurationVar(&c.ReflectionStaleAfter, "reflection-stale-after", c.ReflectionStaleAfter,
		"A health summary older than this is out of date and needs review. Default 6h.")
	fs.DurationVar(&c.ReflectionTimeout, "reflection-timeout", c.ReflectionTimeout,
		"Timeout for one whole reflection pass (all model turns and tool calls). Default 5m.")
	fs.DurationVar(&c.ReflectionCallTimeout, "reflection-call-timeout", c.ReflectionCallTimeout,
		"Timeout for one reflection model turn, bounded by the time left in the pass. Default 2m. Independent of --gemini-timeout (decision model).")
	fs.IntVar(&c.ReflectionMaxMemoryWrites, "reflection-max-memory-writes", c.ReflectionMaxMemoryWrites,
		"Memory adds/replaces per pass, 1-3 (default and hard maximum 3).")
	fs.IntVar(&c.ReflectionMaxMessages, "reflection-max-messages", c.ReflectionMaxMessages,
		"Maximum team messages per pass after grouping by cause (default 3). Staying quiet is the normal answer.")
	fs.BoolVar(&c.ReflectionIssueActions, "reflection-issue-actions", c.ReflectionIssueActions,
		"Allow reflection to open, close, merge or update issues (default off). Each action is validated against the workspace, capped at 3 per pass and logged.")
	fs.BoolVar(&c.ReflectionRules, "reflection-rules", c.ReflectionRules,
		"Allow reflection to create temporary rules that suppress or downgrade matching events (default off). Rules are wired into the event pipeline only when on.")
	fs.BoolVar(&c.ReflectionDryRun, "reflection-dry-run", c.ReflectionDryRun,
		"Log reflection issue actions and rules without applying them.")
	fs.DurationVar(&c.ReflectionRuleMaxTTL, "reflection-rule-max-ttl", c.ReflectionRuleMaxTTL,
		"Maximum lifetime of a reflection rule (default 6h).")
	fs.StringVar(&c.ReflectionPromptKey, "reflection-prompt-key", c.ReflectionPromptKey,
		"Name of the reflection system prompt in x-ray memory: a note in --xray-memory-map with type=prompt and memory_key=prompt:<key>. Default reflection-system-prompt.")
	fs.StringVar(&c.ReflectionPromptQN, "reflection-prompt-qn", c.ReflectionPromptQN,
		"Exact qn of the reflection system prompt note (read with get_graph_node). Overrides --reflection-prompt-key.")
	fs.DurationVar(&c.ReflectionPromptTTL, "reflection-prompt-ttl", c.ReflectionPromptTTL,
		"How long a loaded system prompt is cached before it is reloaded from x-ray (default 5m).")
	fs.StringVar(&c.ReflectionPromptSeed, "reflection-prompt-seed", c.ReflectionPromptSeed,
		"Local file to seed the system prompt into x-ray memory once, only if it is missing. Example: docs/reflection-system-prompt.md.")
	fs.StringVar(&c.ReflectionPredictions, "reflection-predictions", c.ReflectionPredictions,
		"Prediction source: xray (read type=prediction notes from the memory map, default) or none.")

	fs.BoolVar(&c.UI, "ui", c.UI,
		"Serve the web UI (service graph, events, issues, health, chat, voice) at / on the --mcp-listen server. On by default; needs --mcp-listen.")
	fs.StringVar(&c.ChatModel, "chat-model", c.ChatModel,
		"Gemini model for the UI chat (Models.GenerateContent with tool calling). Default gemini-3-flash-preview (Gemini 3 Flash).")
	fs.DurationVar(&c.ChatTimeout, "chat-timeout", c.ChatTimeout,
		"Timeout for one chat model turn (default 2m). A whole chat request gets twice that.")
	fs.StringVar(&c.ChatPromptKey, "chat-prompt-key", c.ChatPromptKey,
		"Name of the chat/voice system prompt in x-ray memory: type=prompt, memory_key=prompt:<key> in --xray-memory-map. Default chat-system-prompt. If missing, a short built-in prompt is used.")
	fs.StringVar(&c.ChatPromptSeed, "chat-prompt-seed", c.ChatPromptSeed,
		"Local file that is the chat system prompt. On every start it is saved into x-ray memory under --chat-prompt-key, replacing the stored note when the text changed (unchanged text is skipped). Example: docs/chat-system-prompt.md.")
	fs.StringVar(&c.VoiceModel, "voice-model", c.VoiceModel,
		"Gemini Live model for UI voice. Empty (default) uses --gemini-live-model (gemini-3.8-live).")
	fs.Var((*stringList)(&c.ModelLimits), "model-limit",
		"Per-model usage cap, repeatable. Format name=rpm:10,tpm:200000,rph:200,tph:1000000,rpd:500,tpd:2000000,vpd:30,cpd:2. 0 means unlimited. name=default or * changes the conservative built-in defaults applied to every model.")
	fs.Var((*stringList)(&c.ModelPrices), "model-price",
		"Estimated USD rates, repeatable, for the cost cap and usage page. Format name=in:0.15,out:0.60,think:0.60,audio_min:0.01 (per 1M tokens / per voice minute). Estimates, not billed amounts.")
	fs.Float64Var(&c.DailyCostLimit, "daily-cost-limit", c.DailyCostLimit,
		"Estimated USD cap across all models per calendar day. 0 (default) means unlimited. Clearly an estimate, not a billed amount.")
	fs.DurationVar(&c.UsageFlushInterval, "usage-flush-interval", c.UsageFlushInterval,
		"How often to write dirty usage buckets to x-ray memory. Also flushed on shutdown. Default 1m. Not on every call.")
	fs.StringVar(&c.UsageTTL, "usage-ttl", c.UsageTTL,
		"TTL for usage notes in --xray-memory-map (type=usage, memory_key=usage:<model>:<yyyy-mm-dd>). Default 35d.")
}

// stringList is a repeatable string flag.
type stringList []string

func (l *stringList) String() string {
	if l == nil {
		return ""
	}
	return strings.Join(*l, ",")
}

func (l *stringList) Set(v string) error {
	*l = append(*l, v)
	return nil
}

// Validate checks flag values that can be rejected without talking to a cluster.
func (c *Config) Validate() error {
	if err := ParseLogLevel(c.LogLevel); err != nil {
		return err
	}
	switch strings.ToLower(c.LogFormat) {
	case "json", "console":
	default:
		return fmt.Errorf("invalid --log-format %q (want json or console)", c.LogFormat)
	}
	if c.QPS < 0 {
		return fmt.Errorf("invalid --qps %v (must be >= 0)", c.QPS)
	}
	if c.Burst < 0 {
		return fmt.Errorf("invalid --burst %d (must be >= 0)", c.Burst)
	}
	if c.Resync < 0 {
		return fmt.Errorf("invalid --resync %s (must be >= 0)", c.Resync)
	}
	if c.DedupWindow < 0 {
		return fmt.Errorf("invalid --dedup-window %s (must be >= 0)", c.DedupWindow)
	}
	if c.DedupMaxKeys < 0 {
		return fmt.Errorf("invalid --dedup-max-keys %d (must be >= 0)", c.DedupMaxKeys)
	}
	if c.EventsBuffer < 0 {
		return fmt.Errorf("invalid --events-buffer %d (must be >= 0)", c.EventsBuffer)
	}
	switch strings.ToLower(strings.TrimSpace(c.GeminiAuth)) {
	case "", "auto", "apikey", "adc":
	default:
		return fmt.Errorf("invalid --gemini-auth %q (want auto, apikey, or adc)", c.GeminiAuth)
	}
	if c.GeminiTimeout < 0 {
		return fmt.Errorf("invalid --gemini-timeout %s (must be >= 0)", c.GeminiTimeout)
	}
	if c.DecisionTimeout < 0 {
		return fmt.Errorf("invalid --decision-timeout %s (must be >= 0)", c.DecisionTimeout)
	}
	if c.ThresholdWarning < 0 || c.ThresholdWarning > 1 {
		return fmt.Errorf("invalid --threshold-warning %v (must be in [0,1])", c.ThresholdWarning)
	}
	if c.ThresholdCritical < 0 || c.ThresholdCritical > 1 {
		return fmt.Errorf("invalid --threshold-critical %v (must be in [0,1])", c.ThresholdCritical)
	}
	if c.ThresholdWarning > c.ThresholdCritical {
		return fmt.Errorf("invalid thresholds: --threshold-warning %v must be <= --threshold-critical %v", c.ThresholdWarning, c.ThresholdCritical)
	}
	if c.ReflectionMaxMemoryWrites < 1 || c.ReflectionMaxMemoryWrites > 3 {
		return fmt.Errorf("invalid --reflection-max-memory-writes %d (must be 1-3)", c.ReflectionMaxMemoryWrites)
	}
	for name, d := range map[string]time.Duration{
		"--reflection-interval":       c.ReflectionInterval,
		"--reflection-check-interval": c.ReflectionCheckInterval,
		"--reflection-min-early-gap":  c.ReflectionMinEarlyGap,
		"--reflection-issue-debounce": c.ReflectionIssueDebounce,
		"--reflection-stale-after":    c.ReflectionStaleAfter,
		"--reflection-timeout":        c.ReflectionTimeout,
		"--reflection-call-timeout":   c.ReflectionCallTimeout,
		"--chat-timeout":              c.ChatTimeout,
		"--reflection-rule-max-ttl":   c.ReflectionRuleMaxTTL,
	} {
		if d <= 0 {
			return fmt.Errorf("invalid %s %s (must be > 0)", name, d)
		}
	}
	if c.ReflectionPromptTTL < 0 {
		return fmt.Errorf("invalid --reflection-prompt-ttl %s (must be >= 0)", c.ReflectionPromptTTL)
	}
	if c.ReflectionMaxMessages < 1 {
		return fmt.Errorf("invalid --reflection-max-messages %d (must be >= 1)", c.ReflectionMaxMessages)
	}
	if strings.TrimSpace(c.ReflectionPromptKey) == "" && strings.TrimSpace(c.ReflectionPromptQN) == "" {
		return fmt.Errorf("--reflection-prompt-key or --reflection-prompt-qn is required")
	}
	if c.UsageFlushInterval <= 0 {
		return fmt.Errorf("invalid --usage-flush-interval %s (must be > 0)", c.UsageFlushInterval)
	}
	if strings.TrimSpace(c.UsageTTL) == "" {
		return fmt.Errorf("invalid --usage-ttl (must be non-empty, for example 35d)")
	}
	if c.DailyCostLimit < 0 {
		return fmt.Errorf("invalid --daily-cost-limit %v (must be >= 0)", c.DailyCostLimit)
	}
	if _, _, err := usage.ParseLimits(c.ModelLimits); err != nil {
		return err
	}
	if _, err := usage.ParsePrices(c.ModelPrices); err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(c.ReflectionPredictions)) {
	case "xray", "none":
	default:
		return fmt.Errorf("invalid --reflection-predictions %q (want xray or none)", c.ReflectionPredictions)
	}
	if strings.TrimSpace(c.XRayServer) == "" {
		c.XRayServer = "xray"
	}
	seen := make(map[string]struct{}, len(c.MCPServers))
	for _, s := range c.MCPServers {
		if _, ok := seen[s.Name]; ok {
			return fmt.Errorf("duplicate --mcp-server name %q", s.Name)
		}
		seen[s.Name] = struct{}{}
	}
	allowSeen := make(map[string]struct{}, len(c.MCPAllowTools))
	for _, a := range c.MCPAllowTools {
		key := strings.ToLower(a.Server)
		known := false
		for _, s := range c.MCPServers {
			if strings.EqualFold(s.Name, a.Server) {
				known = true
				break
			}
		}
		if !known {
			return fmt.Errorf("--mcp-allow-tools server %q is not a configured --mcp-server", a.Server)
		}
		if _, dup := allowSeen[key]; dup {
			return fmt.Errorf("duplicate --mcp-allow-tools for server %q (list all tools in one flag)", a.Server)
		}
		allowSeen[key] = struct{}{}
	}
	return nil
}

// AllowToolsFor returns the --mcp-allow-tools patterns keyed by lower-cased
// server name. A server missing from the map exposes all its tools.
func (c Config) AllowToolsFor() map[string][]string {
	if len(c.MCPAllowTools) == 0 {
		return nil
	}
	out := make(map[string][]string, len(c.MCPAllowTools))
	for _, a := range c.MCPAllowTools {
		out[strings.ToLower(a.Server)] = append([]string(nil), a.Tools...)
	}
	return out
}

// ParseLogLevel accepts the levels advertised in --log-level help.
func ParseLogLevel(level string) error {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "trace", "debug", "info", "warn", "error":
		return nil
	default:
		return fmt.Errorf("invalid --log-level %q (want trace, debug, info, warn, or error)", level)
	}
}

// XRayConfigured reports whether --xray-server matches a configured --mcp-server.
func (c Config) XRayConfigured() bool {
	name := strings.TrimSpace(c.XRayServer)
	if name == "" {
		name = "xray"
	}
	for _, s := range c.MCPServers {
		if s.Name == name {
			return true
		}
	}
	return false
}
