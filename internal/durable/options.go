package durable

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.temporal.io/sdk/client"
)

// APIKeyEnv holds the Temporal API key, when the address wants one. In a
// spot the value is a placeholder: the egress gateway puts the key in.
const APIKeyEnv = "TEMPORAL_API_KEY"

// Options are the flags of the durable loops.
type Options struct {
	Address    string
	TLS        bool
	KeyHeader  string
	AgentQueue string // set: run as a spot on this task queue

	TaskTemplate string // AX objects for one spot
	KubeToken    string // file with the token a spot reads the cluster with
	KubeCA       string // file with the cluster CA

	ReasoningInterval time.Duration
	ReflectionQuiet   time.Duration
	ReflectionMaxWait time.Duration
	ReflectionMinGap  time.Duration
	MaxSteps          int
	Model             string
	Escalate          bool
	WatchEvery        time.Duration
	WatchFor          time.Duration

	MatrixURL         string
	MatrixServerName  string
	MatrixTokenFile   string
	MatrixTokenHeader string
	MatrixOperator    string

	OTLPEndpoint    string
	OTLPTokenFile   string
	OTLPTokenHeader string
	Tenant          string // set by the caller: the workspace

	AgentModel         string
	AnthropicKeyFile   string
	AnthropicIssuer    string
	AnthropicRule      string
	AnthropicOrg       string
	AnthropicAccount   string
	AnthropicWorkspace string
	AnthropicSecret    string // namespace/name the egress gateway reads

	AXServer string
	MaxSpots int

	Log zerolog.Logger
}

// AddFlags registers the flags.
func (o *Options) AddFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Address, "temporal-address", "", "Temporal frontend host:port; set it to run reflection, reasoning and RCA as durable workflows")
	fs.BoolVar(&o.TLS, "temporal-tls", false, "use TLS to Temporal")
	fs.StringVar(&o.KeyHeader, "temporal-key-header", "authorization", "header carrying "+APIKeyEnv+" (authorization is sent as a Bearer token)")
	fs.StringVar(&o.AgentQueue, "temporal-agent-queue", "", "run as a spot: serve model and tool activities on this task queue and nothing else")
	fs.StringVar(&o.TaskTemplate, "agent-task-template", "", "file with the AX objects of one spot; __NAME__, __KUBE_TOKEN__ and __KUBE_CA_DATA__ are filled in")
	fs.StringVar(&o.KubeToken, "agent-kube-token", "", "file with the ServiceAccount token given to spots")
	fs.StringVar(&o.KubeCA, "agent-kube-ca", "", "file with the cluster CA given to spots")
	fs.DurationVar(&o.ReasoningInterval, "reasoning-interval", 30*time.Minute, "how often the routine reasoning pass runs; 0 turns it off")
	fs.DurationVar(&o.ReflectionQuiet, "observe-quiet", 45*time.Second, "reflect after this long without a new observation")
	fs.DurationVar(&o.ReflectionMaxWait, "observe-max-wait", 5*time.Minute, "reflect at the latest this long after the first observation")
	fs.DurationVar(&o.ReflectionMinGap, "observe-min-gap", 15*time.Minute, "shortest time between two reflection runs")
	fs.BoolVar(&o.Escalate, "observe-escalate", true, "let a reflection start an RCA for a problem that is still breaking something")
	fs.DurationVar(&o.WatchEvery, "watch-every", defaultWatchEvery, "time between two checks of a watch")
	fs.DurationVar(&o.WatchFor, "watch-for", defaultWatchFor, "longest a watch runs")
	fs.StringVar(&o.MatrixURL, "matrix-url", "", "Matrix server the leader is the application service of; set it to have a room per job")
	fs.StringVar(&o.MatrixServerName, "matrix-server-name", "", "the Matrix server name in user and room ids")
	fs.StringVar(&o.MatrixTokenFile, "matrix-token-file", "", "file with the application service's as_token")
	fs.StringVar(&o.MatrixTokenHeader, "matrix-token-header", "", "header that carries the token instead of Authorization (a spot: a gateway turns it into one)")
	fs.StringVar(&o.MatrixOperator, "matrix-operator", "operator", "user who is invited to every room and may write to jobs")
	fs.StringVar(&o.OTLPEndpoint, "otlp-endpoint", "", "ego's OTLP/HTTP base URL; without it no model is called")
	fs.StringVar(&o.OTLPTokenFile, "otlp-token-file", "", "file with ego's OTLP token")
	fs.StringVar(&o.OTLPTokenHeader, "otlp-token-header", "", "header that carries the token instead of Authorization (a spot: a gateway turns it into one)")
	fs.StringVar(&o.AgentModel, "agent-model", "", "model of the leader and spots (default: --reflection-model)")
	fs.StringVar(&o.AnthropicKeyFile, "anthropic-identity-key", "", "leader: P-256 private key (PEM) it signs identity tokens with, for Claude without an API key")
	fs.StringVar(&o.AnthropicIssuer, "anthropic-issuer", "", "issuer registered at Anthropic with that key's public half")
	fs.StringVar(&o.AnthropicRule, "anthropic-federation-rule", "", "Anthropic federation rule id")
	fs.StringVar(&o.AnthropicOrg, "anthropic-organization", "", "Anthropic organization id")
	fs.StringVar(&o.AnthropicAccount, "anthropic-service-account", "", "Anthropic service account id")
	fs.StringVar(&o.AnthropicWorkspace, "anthropic-workspace", "", "Anthropic workspace id")
	fs.StringVar(&o.AnthropicSecret, "anthropic-egress-secret", "", "namespace/name of the Secret the leader keeps the access token in, for the spots' egress")
	fs.StringVar(&o.AXServer, "ax-server", os.Getenv("AX_SERVER"), "ax-server's address, where the leader makes spots")
	fs.IntVar(&o.MaxSpots, "max-spots", 4, "spots working at once; more jobs wait; 0 is no limit")
	fs.IntVar(&o.MaxSteps, "agent-max-steps", defaultMaxSteps, "model calls one spot task may make")
}

// dial connects, and keeps trying until ctx ends: Temporal may start later.
func dial(ctx context.Context, o Options) (client.Client, error) {
	opts := client.Options{HostPort: o.Address, Logger: sdkLogger{o.Log.With().Str("component", "temporal").Logger()}}
	if o.TLS {
		opts.ConnectionOptions.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if key := os.Getenv(APIKeyEnv); key != "" {
		if !o.TLS {
			return nil, fmt.Errorf("%s is set: --temporal-tls is required", APIKeyEnv)
		}
		opts.HeadersProvider = keyHeader(o.KeyHeader, key)
	}
	for {
		c, err := client.DialContext(ctx, opts)
		if err == nil {
			return c, nil
		}
		o.Log.Warn().Err(err).Str("component", "durable").Str("temporal", o.Address).Msg("temporal not reachable; trying again")
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Second):
		}
	}
}

type headers map[string]string

// GetHeaders implements client.HeadersProvider.
func (h headers) GetHeaders(context.Context) (map[string]string, error) { return h, nil }

func keyHeader(name, key string) headers {
	if strings.EqualFold(name, "authorization") {
		key = "Bearer " + key
	}
	return headers{strings.ToLower(name): key}
}

// sdkLogger sends the Temporal SDK's log lines to zerolog.
type sdkLogger struct{ l zerolog.Logger }

func (s sdkLogger) Debug(msg string, kv ...any) { s.l.Debug().Fields(kv).Msg(msg) }
func (s sdkLogger) Info(msg string, kv ...any)  { s.l.Info().Fields(kv).Msg(msg) }
func (s sdkLogger) Warn(msg string, kv ...any)  { s.l.Warn().Fields(kv).Msg(msg) }
func (s sdkLogger) Error(msg string, kv ...any) { s.l.Error().Fields(kv).Msg(msg) }
