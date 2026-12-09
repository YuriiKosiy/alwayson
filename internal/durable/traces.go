// Traces go to ego, with the token counts of every model call. The rule is: no
// traces, no spend. alwayson starts no spot and calls no model unless ego is
// taking its traces.
package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/googleadk"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"

	"github.com/triageagent-dev/alwayson/internal/usage"
	"github.com/triageagent-dev/alwayson/internal/version"
)

// modelActivity is the activity every ADK model call goes through.
const modelActivity = "googleadk.InvokeModel"

// traces says whether ego is taking traces, asking at most every 20 seconds.
type traces struct {
	endpoint string
	headers  map[string]string

	mu   sync.Mutex
	at   time.Time
	last error
}

func newTraces(o Options) (*traces, error) {
	if o.OTLPEndpoint == "" {
		return nil, errors.New("--otlp-endpoint is not set")
	}
	token := os.Getenv("OTLP_TOKEN") // a spot: a placeholder the egress gateway replaces
	if o.OTLPTokenFile != "" {
		b, err := os.ReadFile(o.OTLPTokenFile)
		if err != nil {
			return nil, fmt.Errorf("--otlp-token-file: %w", err)
		}
		token = string(b)
	}
	token = strings.TrimSpace(token)
	headers := map[string]string{"Authorization": "Bearer " + token}
	if o.OTLPTokenHeader != "" {
		headers = map[string]string{o.OTLPTokenHeader: token}
	}
	return &traces{endpoint: strings.TrimRight(o.OTLPEndpoint, "/") + "/v1/traces", headers: headers}, nil
}

// up returns nil when ego accepts an empty push.
func (t *traces) up(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if time.Since(t.at) < 20*time.Second {
		return t.last
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader([]byte(`{"resourceSpans":[]}`)))
	if err == nil {
		req.Header.Set("Content-Type", "application/json")
		for k, v := range t.headers {
			req.Header.Set(k, v)
		}
		var resp *http.Response
		if resp, err = http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				err = fmt.Errorf("ego answered %d", resp.StatusCode)
			}
		}
	}
	t.at, t.last = time.Now(), err
	return err
}

// start exports this process's spans, ADK's among them, to ego. Spans made
// inside workflows are not sent again when a workflow replays.
func (t *traces) start(ctx context.Context, service, tenant, agent string, extra ...attribute.KeyValue) (func(), error) {
	exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(t.endpoint), otlptracehttp.WithHeaders(t.headers))
	if err != nil {
		return nil, err
	}
	attrs := []attribute.KeyValue{
		attribute.String("service.name", service),
		attribute.String("service.version", version.Version),
		attribute.String("ego.tenant", tenant),
	}
	attrs = append(attrs, extra...)
	// A spot is one agent: model calls that name none are its own. The leader
	// has several and names each call; ego would let this name override theirs.
	if agent != "" {
		attrs = append(attrs, attribute.String("gen_ai.agent.name", agent))
	}
	provider := googleadk.NewReplaySafeTracerProvider(
		// A spot is removed as soon as it has answered: send quickly.
		sdktrace.WithBatcher(exporter, sdktrace.WithBatchTimeout(500*time.Millisecond)),
		sdktrace.WithResource(resource.NewSchemaless(attrs...)),
	)
	otel.SetTracerProvider(provider)
	exporting.Store(true)
	return func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = provider.Shutdown(stop)
	}, nil
}

// exporting is set once this process sends its spans to ego.
var exporting atomic.Bool

// Spend applies "no traces, no spend" to the model calls this process makes
// outside Temporal: the gate refuses them while they could not be accounted for,
// and observe sends each one to ego.
func Spend(ctx context.Context, o Options) (gate func() error, observe func(usage.Event)) {
	t, err := newTraces(o)
	gate = func() error {
		if err != nil {
			return err
		}
		if !exporting.Load() {
			return errors.New("traces to ego have not started")
		}
		return t.up(ctx)
	}
	observe = func(e usage.Event) {
		at := e.At
		if at.IsZero() {
			at = time.Now()
		}
		_, span := otel.Tracer("alwayson/model").Start(ctx, "generate_content "+e.Model, trace.WithTimestamp(at.Add(-e.Latency)))
		span.SetAttributes(
			attribute.String("gen_ai.operation.name", "generate_content"),
			attribute.String("gen_ai.request.model", e.Model),
			attribute.String("gen_ai.agent.name", "leader_"+e.Component),
			attribute.Int64("gen_ai.usage.input_tokens", e.Input),
			attribute.Int64("gen_ai.usage.output_tokens", e.Output+e.Thinking),
		)
		if e.Err {
			span.SetStatus(codes.Error, "model call failed")
		}
		span.End(trace.WithTimestamp(at))
	}
	return gate, observe
}

// noTraces is the error of a call that was not made.
func noTraces(err error) error {
	return temporal.NewApplicationError("traces are not reaching ego, so nothing was spent: "+err.Error(), "NoTraces")
}

// spendGate refuses a model call that could not be accounted for.
type spendGate struct {
	interceptor.WorkerInterceptorBase
	t *traces
}

func (g *spendGate) InterceptActivity(_ context.Context, next interceptor.ActivityInboundInterceptor) interceptor.ActivityInboundInterceptor {
	return &gatedActivity{ActivityInboundInterceptorBase: interceptor.ActivityInboundInterceptorBase{Next: next}, t: g.t}
}

type gatedActivity struct {
	interceptor.ActivityInboundInterceptorBase
	t *traces
}

func (a *gatedActivity) ExecuteActivity(ctx context.Context, in *interceptor.ExecuteActivityInput) (any, error) {
	if activity.GetInfo(ctx).ActivityType.Name == modelActivity {
		if err := a.t.up(ctx); err != nil {
			return nil, noTraces(err)
		}
	}
	return a.Next.ExecuteActivity(ctx, in)
}
