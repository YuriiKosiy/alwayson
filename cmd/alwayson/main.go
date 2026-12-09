package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/triageagent-dev/alwayson/internal/analyzer"
	"github.com/triageagent-dev/alwayson/internal/appwatch"
	"github.com/triageagent-dev/alwayson/internal/chat"
	"github.com/triageagent-dev/alwayson/internal/config"
	"github.com/triageagent-dev/alwayson/internal/controller"
	"github.com/triageagent-dev/alwayson/internal/durable"
	"github.com/triageagent-dev/alwayson/internal/gemini"
	"github.com/triageagent-dev/alwayson/internal/issue"
	"github.com/triageagent-dev/alwayson/internal/kube"
	"github.com/triageagent-dev/alwayson/internal/llm"
	"github.com/triageagent-dev/alwayson/internal/logger"
	mcpclient "github.com/triageagent-dev/alwayson/internal/mcp/client"
	mcpserver "github.com/triageagent-dev/alwayson/internal/mcp/server"
	"github.com/triageagent-dev/alwayson/internal/observe"
	"github.com/triageagent-dev/alwayson/internal/prompt"
	"github.com/triageagent-dev/alwayson/internal/reflection"
	"github.com/triageagent-dev/alwayson/internal/rules"
	"github.com/triageagent-dev/alwayson/internal/ui"
	"github.com/triageagent-dev/alwayson/internal/usage"
	"github.com/triageagent-dev/alwayson/internal/version"
	"github.com/triageagent-dev/alwayson/internal/xray"
	"google.golang.org/genai"
	"k8s.io/client-go/dynamic"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "alwayson: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Default()
	fs := flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	cfg.AddFlags(fs)
	var durableOpts durable.Options
	durableOpts.AddFlags(fs)
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	log, err := logger.New(cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		return err
	}

	restCfg, cluster, err := kube.LoadRESTConfig(kube.Options{
		Kubeconfig: cfg.Kubeconfig,
		Context:    cfg.Context,
		Master:     cfg.Master,
		QPS:        float32(cfg.QPS),
		Burst:      cfg.Burst,
	})
	if err != nil {
		return err
	}

	ns := cfg.Namespace
	if ns == "" {
		ns = "all"
	}
	source := cluster.Kubeconfig
	if cluster.InCluster {
		source = "in-cluster"
	}
	log.Info().
		Str("context", cluster.Context).
		Str("server", cluster.Server).
		Str("kubeconfig", source).
		Str("namespace", ns).
		Dur("resync", cfg.Resync).
		Bool("skipInfo", cfg.SkipInfo).
		Bool("dedup", cfg.Dedup).
		Dur("dedupWindow", cfg.DedupWindow).
		Int("dedupMaxKeys", cfg.DedupMaxKeys).
		Bool("gemini", cfg.Gemini).
		Str("geminiAuth", cfg.GeminiAuth).
		Int("mcpServers", len(cfg.MCPServers)).
		Str("mcpListen", cfg.MCPListen).
		Str("version", version.Version).
		Float32("qps", restCfg.QPS).
		Int("burst", restCfg.Burst).
		Msg("connected to cluster")

	client, err := kube.NewClientset(restCfg)
	if err != nil {
		return err
	}

	var gem *gemini.Client
	if cfg.Gemini {
		gem, err = gemini.New(context.Background(), gemini.Config{
			Auth:          cfg.GeminiAuth,
			Project:       cfg.GeminiProject,
			Location:      cfg.GeminiLocation,
			DecisionModel: cfg.GeminiDecisionModel,
			FastModel:     cfg.GeminiFastModel,
			LiveModel:     cfg.GeminiLiveModel,
			Timeout:       cfg.GeminiTimeout,
		}, log)
		if err != nil {
			return err
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	durableOpts.Log = log
	durableOpts.Model = cfg.ReflectionModel
	if durableOpts.AgentModel != "" {
		durableOpts.Model = durableOpts.AgentModel
	}
	durableOpts.Tenant = cfg.Workspace
	if durableOpts.AgentQueue != "" {
		// A spot: an ADK agent on its own task queue, with its own MCP clients.
		allow := cfg.AllowToolsFor()
		messenger, err := durable.NewSpotMatrix(durableOpts)
		if err != nil {
			return err
		}
		return durable.RunSpot(ctx, durableOpts, durable.SpotConfig{
			Matrix:  messenger,
			Servers: cfg.MCPClientSpecs(), Allow: allow,
			AllowOwners: []string{"triageagent-dev"}, KubeContext: cluster.Context,
		})
	}

	var mcpMgr *mcpclient.Manager
	if len(cfg.MCPServers) > 0 {
		mcpMgr = mcpclient.Connect(ctx, cfg.MCPClientSpecs(), log)
		defer func() {
			if err := mcpMgr.Close(); err != nil {
				log.Warn().Err(err).Msg("mcp client close")
			}
		}()
	}

	workspace := cfg.Workspace
	if workspace == "" {
		workspace = cluster.Context
	}

	store := issue.NewStore()
	evbuf := observe.NewEventBuffer(cfg.EventsBuffer)
	svccache := observe.NewServiceCache()

	var warningHandler controller.WarningHandler
	var xr *xray.Client
	xrayName := cfg.XRayServer
	if xrayName == "" {
		xrayName = "xray"
	}
	xrayConfigured := cfg.XRayConfigured()
	xrayConnected := mcpMgr != nil && mcpMgr.HasServer(xrayName)
	decisionsOn := cfg.DecisionsSeverity && cfg.Gemini && gem != nil
	if decisionsOn {
		if err := gem.DecisionsAvailable(); err != nil {
			log.Warn().Err(err).Str("backend", gem.BackendName()).Str("model", gem.Models().Decision).
				Msg("decisions unavailable on " + gem.BackendName() + ", starting severity kept")
			decisionsOn = false
		}
	}
	pipelineOn := xrayConfigured && xrayConnected

	log.Info().
		Bool("pipeline", pipelineOn).
		Bool("xrayConfigured", xrayConfigured).
		Bool("xrayConnected", xrayConnected).
		Str("xrayServer", xrayName).
		Str("xrayMap", cfg.XRayMap).
		Str("xrayMemoryMap", cfg.XRayMemoryMap).
		Str("workspace", workspace).
		Bool("decisions.severity", decisionsOn).
		Bool("decisions.flag", cfg.DecisionsSeverity).
		Bool("gemini", cfg.Gemini).
		Float64("thresholdWarning", cfg.ThresholdWarning).
		Float64("thresholdCritical", cfg.ThresholdCritical).
		Dur("decisionTimeout", cfg.DecisionTimeout).
		Msg("event pipeline")

	reflectionOn := cfg.Reflection && pipelineOn && cfg.Gemini && gem != nil
	if cfg.Reflection && !reflectionOn {
		log.Info().Bool("pipeline", pipelineOn).Bool("gemini", cfg.Gemini).Msg("reflection needs --gemini and the x-ray pipeline; reflection off")
	}
	var ruleStore *rules.Store
	if reflectionOn && cfg.ReflectionRules {
		ruleStore = rules.NewStore(20, cfg.ReflectionRuleMaxTTL, nil)
	}
	health := reflection.NewHealthStore()

	var an *analyzer.Analyzer
	if pipelineOn {
		xr = xray.New(mcpMgr, xrayName, log).WithMap(cfg.XRayMap).WithMemoryMap(cfg.XRayMemoryMap)
		if err := xr.DiscoverTools(ctx); err != nil {
			log.Warn().Err(err).Str("server", xrayName).Msg("x-ray tool schema discovery failed; using documented argument names")
		}
		var decider analyzer.Decider
		if decisionsOn {
			decider = &analyzer.GeminiDecider{Client: gem}
		} else if cfg.DecisionsSeverity && !cfg.Gemini {
			log.Info().Msg("decisions.severity is on but --gemini is off; starting severity will be kept")
		}
		an = analyzer.New(analyzer.Options{
			Memory:            analyzer.Adapter{Client: xr},
			Store:             store,
			Decider:           decider,
			Workspace:         workspace,
			ThresholdWarning:  cfg.ThresholdWarning,
			ThresholdCritical: cfg.ThresholdCritical,
			DecisionsEnabled:  decisionsOn,
			DecisionTimeout:   cfg.DecisionTimeout,
			Events:            evbuf,
			Services:          svccache,
			Gate:              gateOrNil(ruleStore),
		}, log)
		an.Start(ctx)
		defer an.Stop()
		warningHandler = an
	} else if xrayConfigured && !xrayConnected {
		log.Warn().Str("server", xrayName).Msg("x-ray is configured but not connected; ingest disabled, logging only")
	}

	var finder observe.ServiceFinder
	if xr != nil {
		finder = xr
	}
	defaults, perModel, err := usage.ParseLimits(cfg.ModelLimits)
	if err != nil {
		return err
	}
	prices, err := usage.ParsePrices(cfg.ModelPrices)
	if err != nil {
		return err
	}
	var mem usage.Memory
	if xr != nil {
		mem = xr
	}
	usageConfig := usage.Config{
		Defaults:       defaults,
		PerModel:       perModel,
		Prices:         prices,
		DailyCostLimit: cfg.DailyCostLimit,
		Workspace:      workspace,
		TTL:            cfg.UsageTTL,
		FlushEvery:     cfg.UsageFlushInterval,
		Memory:         mem,
		Location:       time.Local,
		Log:            log,
	}
	if durableOpts.Address != "" {
		// No traces, no spend: also for the calls this process makes itself.
		usageConfig.Gate, usageConfig.Observe = durable.Spend(ctx, durableOpts)
	}
	tracker := usage.New(usageConfig)
	if err := tracker.Load(ctx); err != nil {
		log.Warn().Err(err).Str("component", "usage").Msg("could not load usage from x-ray memory; counting in process memory until the next successful flush")
	}
	tracker.Start(ctx)
	if gem != nil {
		gem.Tracker = tracker
	}

	sources := mcpserver.Sources{
		Issues:   store,
		Events:   evbuf,
		Services: &observe.Catalog{Cache: svccache, Finder: finder, Issues: store},
		Cache:    svccache,
		Location: time.Local,
		Usage:    tracker,
	}
	if reflectionOn {
		sources.Health = health
	}
	tools := mcpserver.NewGateway(mcpserver.NewInternal(sources, log), mcpMgr, mcpserver.GatewayOptions{
		AllowTools:  cfg.AllowToolsFor(),
		AllowOwners: []string{"triageagent-dev"},
		KubeContext: cluster.Context,
		Log:         log,
	})
	if reflectionOn {
		if err := startReflection(ctx, cfg, log, gem, xr, sources, store, evbuf, ruleStore, health, workspace, tools); err != nil {
			return err
		}
	}

	var engine atomic.Pointer[chat.Engine]
	var leader *durable.Leader
	if durableOpts.Address != "" {
		deps := durable.LeaderDeps{Issues: recentIssues(store)}
		if xr != nil {
			deps.Remember = xr.Remember
			deps.Recall = recallNotes(xr)
		}
		if check, err := durable.NewObjectChecker(restCfg); err != nil {
			log.Warn().Err(err).Msg("watches cannot check the cluster")
		} else {
			deps.Check = check
		}
		if durableOpts.AnthropicSecret != "" {
			keep, err := tokenKeeper(restCfg, durableOpts.AnthropicSecret)
			if err != nil {
				return fmt.Errorf("--anthropic-egress-secret: %w", err)
			}
			deps.KeepToken = keep
		}
		deps.Chat = roomChat(&engine)
		leader = durable.StartLeader(ctx, durableOpts, deps)
	}

	if cfg.MCPListen != "" {
		info := version.Current(cluster.Context, cluster.Server)
		srv := mcpserver.New(cfg.MCPListen, info, log, sources)
		if leader != nil {
			srv.AddRunner(leader.Tools(nil))
			tools = leader.Tools(tools) // chat and voice
		}
		runner := tools
		if runner == nil {
			runner = srv.Internal()
		}
		engine.Store(newEngine(ctx, cfg, log, gem, xr, runner))
		if cfg.UI {
			var room ui.Room
			if leader != nil && durableOpts.MatrixURL != "" {
				room = webRoom{leader}
			}
			srv.Handle("/", newUI(ctx, cfg, log, gem, engine.Load(), sources, store, workspace, tracker, runner, room))
		}
		if leader != nil {
			srv.Handle("/api/durable/", leader.Handler())
		}
		if err := srv.Start(ctx); err != nil {
			return fmt.Errorf("mcp listen %s: %w", cfg.MCPListen, err)
		}
	}

	if cfg.WatchApplications {
		dyn, err := dynamic.NewForConfig(restCfg)
		if err != nil {
			return fmt.Errorf("--watch-applications: %w", err)
		}
		appwatch.New(dyn, appwatch.Options{Namespace: cfg.Namespace, Resync: cfg.Resync, Events: evbuf, Issues: store}, log).Start(ctx)
	}

	ctrl := controller.New(client, controller.Options{
		Namespace:      cfg.Namespace,
		Resync:         cfg.Resync,
		SkipInfo:       cfg.SkipInfo,
		Dedup:          cfg.Dedup,
		DedupWindow:    cfg.DedupWindow,
		DedupMaxKeys:   cfg.DedupMaxKeys,
		Gemini:         gem,
		MCP:            mcpMgr,
		WarningHandler: warningHandler,
		Events:         evbuf,
	}, log)

	return ctrl.Run(ctx)
}

// newEngine is the chat of the web UI and of the team room, on --chat-model
// (needs --gemini), with its system prompt from x-ray memory.
func newEngine(ctx context.Context, cfg config.Config, log zerolog.Logger, gem *gemini.Client, xr *xray.Client, tools mcpserver.ToolRunner) *chat.Engine {
	engine := &chat.Engine{Model: cfg.ChatModel, Tools: tools, Log: log}
	if xr != nil {
		engine.Memory = xr
		loader := &prompt.Loader{Mem: xr, Key: cfg.ChatPromptKey, TTL: cfg.ReflectionPromptTTL, Log: log}
		engine.Prompt = loader
		if cfg.ChatPromptSeed != "" {
			seedChatPrompt(ctx, cfg, log, xr, loader)
		}
	}
	if cfg.Gemini && gem != nil {
		engine.LLM = llm.Gemini{Client: gem, Timeout: cfg.ChatTimeout, Log: log, Name: "chat"}
	}
	return engine
}

// newUI builds the web UI handler: JSON views over the in-process MCP tools,
// chat on the engine and voice on the Live model (both need --gemini).
func newUI(ctx context.Context, cfg config.Config, log zerolog.Logger, gem *gemini.Client, engine *chat.Engine,
	sources mcpserver.Sources, store *issue.Store, workspace string, tracker *usage.Tracker, tools mcpserver.ToolRunner, room ui.Room) http.Handler {
	opts := ui.Options{
		Tools:       tools,
		Services:    sources.Services,
		Catalog:     sources.Services,
		Events:      sources.Events,
		Issues:      store,
		Chat:        engine, // also the tools for the views; without --gemini chat reports disabled
		Room:        room,
		ChatModel:   cfg.ChatModel,
		ChatTimeout: 2 * cfg.ChatTimeout,
		VoiceModel:  firstNonEmpty(cfg.VoiceModel, cfg.GeminiLiveModel),
		Usage:       tracker,
		Workspace:   workspace,
		Version:     version.Version,
		Log:         log,
	}
	if cfg.Gemini && gem != nil {
		model := opts.VoiceModel
		opts.Live = func(ctx context.Context, lc *genai.LiveConnectConfig) (ui.LiveSession, error) {
			return gem.ConnectLiveModel(ctx, model, lc)
		}
	}
	log.Info().Str("component", "ui").Str("listen", cfg.MCPListen).Bool("chat", engine.LLM != nil).Str("chat_model", cfg.ChatModel).
		Bool("voice", opts.Live != nil).Str("voice_model", opts.VoiceModel).Str("prompt_key", cfg.ChatPromptKey).Msg("web UI enabled")
	return ui.Handler(opts)
}

func seedChatPrompt(ctx context.Context, cfg config.Config, log zerolog.Logger, xr *xray.Client, loader *prompt.Loader) {
	lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	b, err := os.ReadFile(cfg.ChatPromptSeed)
	if err != nil {
		log.Warn().Err(err).Str("component", "ui").Msg("--chat-prompt-seed: read failed")
		return
	}
	if err := prompt.Seed(lctx, xr, cfg.ChatPromptKey, string(b)); err != nil {
		log.Warn().Err(err).Str("component", "ui").Msg("seeding chat system prompt failed")
		return
	}
	log.Info().Str("component", "ui").Str("prompt_key", cfg.ChatPromptKey).Str("file", cfg.ChatPromptSeed).Str("memory_map", xr.MemoryMap()).Msg("synced chat system prompt into x-ray memory")
}

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}

// gateOrNil keeps the analyzer's Gate a true nil interface when rules are off.
func gateOrNil(s *rules.Store) analyzer.EventGate {
	if s == nil {
		return nil
	}
	return s
}

// startReflection wires the reflection loop: the system prompt from x-ray
// memory (optionally seeded once from a file), the in-process tools, the
// Gemini reflection model, predictions, and the announcer.
func startReflection(ctx context.Context, cfg config.Config, log zerolog.Logger, gem *gemini.Client, xr *xray.Client,
	sources mcpserver.Sources, store *issue.Store, evbuf *observe.EventBuffer, ruleStore *rules.Store, health *reflection.HealthStore, workspace string, tools mcpserver.ToolRunner) error {
	prompt := &reflection.PromptLoader{Mem: xr, Key: cfg.ReflectionPromptKey, QN: cfg.ReflectionPromptQN, TTL: cfg.ReflectionPromptTTL, Log: log}
	lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	_, perr := prompt.Load(lctx)
	if errors.Is(perr, reflection.ErrPromptMissing) && cfg.ReflectionPromptSeed != "" && cfg.ReflectionPromptQN == "" {
		b, err := os.ReadFile(cfg.ReflectionPromptSeed)
		if err != nil {
			cancel()
			return fmt.Errorf("--reflection-prompt-seed: %w", err)
		}
		if err := reflection.SeedPrompt(lctx, xr, cfg.ReflectionPromptKey, string(b)); err != nil {
			log.Warn().Err(err).Str("component", "reflection").Msg("seeding reflection system prompt failed")
		} else {
			log.Info().Str("component", "reflection").Str("prompt_key", cfg.ReflectionPromptKey).Str("file", cfg.ReflectionPromptSeed).Str("memory_map", xr.MemoryMap()).Msg("seeded reflection system prompt into x-ray memory")
			_, perr = prompt.Load(lctx)
		}
	}
	cancel()
	if perr != nil {
		log.Warn().Err(perr).Str("component", "reflection").Str("prompt", prompt.Source()).Str("memory_map", xr.MemoryMap()).
			Msg("reflection system prompt not loaded; passes fail until it exists in x-ray memory")
	}

	var preds reflection.PredictionSource = reflection.NoPredictions{}
	if strings.EqualFold(cfg.ReflectionPredictions, "xray") {
		preds = reflection.MemoryPredictions{Mem: xr}
	}
	mem := analyzer.Adapter{Client: xr}
	runner := reflection.New(reflection.Config{
		Model:            cfg.ReflectionModel,
		Interval:         cfg.ReflectionInterval,
		CheckInterval:    cfg.ReflectionCheckInterval,
		MinEarlyGap:      cfg.ReflectionMinEarlyGap,
		IssueDebounce:    cfg.ReflectionIssueDebounce,
		CriticalBypass:   cfg.ReflectionCriticalBypass,
		StaleAfter:       cfg.ReflectionStaleAfter,
		PassTimeout:      cfg.ReflectionTimeout,
		MaxMemoryWrites:  cfg.ReflectionMaxMemoryWrites,
		MaxMessages:      cfg.ReflectionMaxMessages,
		IssueActions:     cfg.ReflectionIssueActions,
		RulesEnabled:     cfg.ReflectionRules,
		DryRun:           cfg.ReflectionDryRun,
		DefaultWorkspace: workspace,
	}, reflection.Deps{
		LLM:         llm.Gemini{Client: gem, Timeout: cfg.ReflectionCallTimeout, Log: log, Name: "reflection"},
		Memory:      xr,
		Tools:       tools,
		Prompt:      prompt,
		Issues:      store,
		Events:      evbuf,
		Predictions: preds,
		Announcer:   analyzer.LogAnnouncer{Log: log, Memory: mem, Workspace: workspace},
		Rules:       ruleStore,
		Health:      health,
	}, log)
	rc := runner.Config()
	log.Info().
		Str("component", "reflection").
		Str("model", rc.Model).
		Str("backend", gem.BackendName()).
		Dur("interval", rc.Interval).
		Dur("checkInterval", rc.CheckInterval).
		Dur("minEarlyGap", rc.MinEarlyGap).
		Dur("issueDebounce", rc.IssueDebounce).
		Bool("criticalBypass", rc.CriticalBypass).
		Dur("staleAfter", rc.StaleAfter).
		Dur("passTimeout", rc.PassTimeout).
		Dur("callTimeout", cfg.ReflectionCallTimeout).
		Int("maxMemoryWrites", rc.MaxMemoryWrites).
		Bool("issueActions", rc.IssueActions).
		Bool("rules", rc.RulesEnabled).
		Bool("dryRun", rc.DryRun).
		Str("prompt", prompt.Source()).
		Str("predictions", cfg.ReflectionPredictions).
		Msg("reflection loop")
	store.OnChange(runner.NotifyIssueChange)
	runner.Start(ctx)
	return nil
}
