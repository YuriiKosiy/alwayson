// Package usage tracks per-model and per-component Gemini usage, enforces
// caps, and persists daily (and hourly) buckets to x-ray memory so daily
// limits survive a restart. Minute windows stay in memory only.
package usage

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
)

const (
	ComponentDecision   = "decision"
	ComponentReflection = "reflection"
	ComponentChat       = "chat"
	ComponentVoice      = "voice"
	ComponentSummarize  = "summarize"
	ComponentClassify   = "classify"

	defaultFlush = time.Minute
	defaultTTL   = "35d"
	maxCapped    = 50
)

// ErrUsageCapped is the sentinel returned when a model cap would be exceeded.
var ErrUsageCapped = errors.New("usage capped")

// CapError describes which cap was hit and when it resets.
type CapError struct {
	Model     string    `json:"model"`
	Component string    `json:"component,omitempty"`
	Limit     string    `json:"limit"`  // rpm, tpm, rph, tph, rpd, tpd, vpd, cpd
	Window    string    `json:"window"` // minute, hour, day
	Reset     time.Time `json:"reset_at"`
	Used      int64     `json:"used"`
	Cap       int64     `json:"cap"`
}

func (e *CapError) Error() string {
	if e == nil {
		return ErrUsageCapped.Error()
	}
	return UserMessage(e)
}

func (e *CapError) Unwrap() error { return ErrUsageCapped }

// UserMessage is the chat/voice text: "model cap reached, resets at ...".
func UserMessage(err error) string {
	var capErr *CapError
	if errors.As(err, &capErr) && capErr != nil {
		return fmt.Sprintf("model cap reached, resets at %s", capErr.Reset.Format(time.RFC3339))
	}
	return "model cap reached"
}

// Counts is a usage totals slice.
type Counts struct {
	Requests  int64 `json:"requests"`
	Errors    int64 `json:"errors"`
	Input     int64 `json:"input_tokens"`
	Output    int64 `json:"output_tokens"`
	Thinking  int64 `json:"thinking_tokens"`
	Tokens    int64 `json:"tokens"`
	VoiceNs   int64 `json:"voice_ns"`
	LatencyNs int64 `json:"latency_ns"`
}

func (c *Counts) add(o Counts) {
	c.Requests += o.Requests
	c.Errors += o.Errors
	c.Input += o.Input
	c.Output += o.Output
	c.Thinking += o.Thinking
	c.Tokens += o.Tokens
	c.VoiceNs += o.VoiceNs
	c.LatencyNs += o.LatencyNs
}

func (c Counts) voiceMinutes() float64 { return float64(c.VoiceNs) / float64(time.Minute) }

func (c Counts) avgLatencyMS() int64 {
	if c.Requests <= 0 {
		return 0
	}
	return (c.LatencyNs / c.Requests) / int64(time.Millisecond)
}

// Event is one model turn or a voice-time increment.
type Event struct {
	At        time.Time
	Model     string
	Component string
	Input     int64
	Output    int64
	Thinking  int64
	Tokens    int64
	Voice     time.Duration
	Err       bool
	Latency   time.Duration
}

func (e Event) counts() Counts {
	tok := e.Tokens
	if tok <= 0 {
		tok = e.Input + e.Output + e.Thinking
	}
	req := int64(1)
	if e.Voice > 0 && e.Input == 0 && e.Output == 0 && e.Thinking == 0 && !e.Err && e.Latency == 0 {
		req = 0 // pure voice-time tick
	}
	errN := int64(0)
	if e.Err {
		errN = 1
	}
	return Counts{
		Requests:  req,
		Errors:    errN,
		Input:     e.Input,
		Output:    e.Output,
		Thinking:  e.Thinking,
		Tokens:    tok,
		VoiceNs:   e.Voice.Nanoseconds(),
		LatencyNs: e.Latency.Nanoseconds(),
	}
}

// Config configures a Tracker.
type Config struct {
	// Gate, when set, is asked before every call; its error refuses the call.
	Gate func() error
	// Observe, when set, is told of every recorded call.
	Observe func(Event)

	Defaults       Limit
	PerModel       map[string]Limit
	Prices         map[string]Price
	DailyCostLimit float64 // USD, 0 = unlimited; clearly an estimate
	Workspace      string
	TTL            string
	FlushEvery     time.Duration
	Memory         Memory
	Now            func() time.Time
	Location       *time.Location
	Log            zerolog.Logger
}

// Tracker is an in-memory usage counter with optional x-ray persistence.
type Tracker struct {
	mu       sync.Mutex
	cfg      Config
	started  time.Time
	defaults Limit
	perModel map[string]Limit
	prices   map[string]Price

	// days holds persisted daily buckets keyed by model\x00date.
	days   map[string]*dayBucket
	minute map[string]*minBucket // model -> current calendar minute
	totals map[string]Counts     // model, and model\x00component
	capped []CapEvent
	warned map[string]time.Time
	dirty  map[string]bool // day keys
}

type dayBucket struct {
	Model      string
	Date       string // YYYY-MM-DD in Location
	All        Counts
	Components map[string]Counts
	Hours      map[int]Counts // 0-23
}

type minBucket struct {
	Start  time.Time
	Counts Counts
}

// CapEvent is a recorded rejection.
type CapEvent struct {
	At        time.Time `json:"at"`
	Model     string    `json:"model"`
	Component string    `json:"component,omitempty"`
	Limit     string    `json:"limit"`
	Window    string    `json:"window"`
	ResetAt   time.Time `json:"reset_at"`
}

// New returns a tracker. Load must be called to restore today's buckets.
func New(cfg Config) *Tracker {
	// Empty Limits mean unlimited (0 = no cap). Callers that want the
	// conservative built-in defaults should pass DefaultLimit().
	if cfg.Prices == nil {
		cfg.Prices = DefaultPrices()
	}
	if cfg.TTL == "" {
		cfg.TTL = defaultTTL
	}
	if cfg.FlushEvery <= 0 {
		cfg.FlushEvery = defaultFlush
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now() }
	}
	if cfg.Location == nil {
		cfg.Location = time.Local
	}
	if cfg.Workspace == "" {
		cfg.Workspace = "global"
	}
	now := cfg.Now().In(cfg.Location)
	return &Tracker{
		cfg:      cfg,
		started:  now,
		defaults: cfg.Defaults,
		perModel: cfg.PerModel,
		prices:   cfg.Prices,
		days:     map[string]*dayBucket{},
		minute:   map[string]*minBucket{},
		totals:   map[string]Counts{},
		warned:   map[string]time.Time{},
		dirty:    map[string]bool{},
	}
}

func (t *Tracker) now() time.Time { return t.cfg.Now().In(t.cfg.Location) }

func (t *Tracker) limit(model string) Limit {
	return ResolveLimit(model, t.defaults, t.perModel)
}

func (t *Tracker) price(model string) Price {
	return ResolvePrice(model, t.prices)
}

// gate asks Config.Gate, outside the lock: it may reach over the network.
func (t *Tracker) gate() error {
	if t.cfg.Gate == nil {
		return nil
	}
	if err := t.cfg.Gate(); err != nil {
		return fmt.Errorf("%w: %v", ErrUsageCapped, err)
	}
	return nil
}

// Allow returns ErrUsageCapped if calling model for component would exceed a cap.
func (t *Tracker) Allow(model, component string) error {
	if t == nil {
		return nil
	}
	if err := t.gate(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.allowLocked(model, component, 0)
}

// AllowVoice checks daily voice minutes, including already-used time in the
// current session.
func (t *Tracker) AllowVoice(model string, already time.Duration) error {
	if t == nil {
		return nil
	}
	if err := t.gate(); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.allowLocked(model, ComponentVoice, already)
}

func (t *Tracker) allowLocked(model, component string, extraVoice time.Duration) error {
	now := t.now()
	lim := t.limit(model)
	day := t.ensureDay(model, now)
	hour := day.Hours[now.Hour()]
	min := t.ensureMinute(model, now)

	check := func(code, window string, used, cap int64, reset time.Time) error {
		if cap <= 0 || used < cap {
			return nil
		}
		err := &CapError{Model: model, Component: component, Limit: code, Window: window, Reset: reset, Used: used, Cap: cap}
		t.recordCapLocked(now, err)
		return err
	}

	minReset := min.Start.Add(time.Minute)
	hourStart := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, now.Location())
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	if err := check("rpm", "minute", min.Counts.Requests, int64(lim.RPM), minReset); err != nil {
		return err
	}
	if err := check("tpm", "minute", min.Counts.Tokens, lim.TPM, minReset); err != nil {
		return err
	}
	if err := check("rph", "hour", hour.Requests, int64(lim.RPH), hourStart.Add(time.Hour)); err != nil {
		return err
	}
	if err := check("tph", "hour", hour.Tokens, lim.TPH, hourStart.Add(time.Hour)); err != nil {
		return err
	}
	if err := check("rpd", "day", day.All.Requests, int64(lim.RPD), dayStart.Add(24*time.Hour)); err != nil {
		return err
	}
	if err := check("tpd", "day", day.All.Tokens, lim.TPD, dayStart.Add(24*time.Hour)); err != nil {
		return err
	}
	if component == ComponentVoice || extraVoice > 0 {
		usedMin := (float64(day.All.VoiceNs+extraVoice.Nanoseconds()) / float64(time.Minute))
		// represent as milli-minutes in Used/Cap for the error
		if err := check("vpd", "day", int64(usedMin*1000+0.5), int64(lim.VoiceMinPerDay*1000), dayStart.Add(24*time.Hour)); err != nil {
			return err
		}
	}
	if lim.CostPerDay > 0 {
		cost := t.dayCost(model, day)
		if cost >= lim.CostPerDay {
			return check("cpd", "day", int64(cost*10000), int64(lim.CostPerDay*10000), dayStart.Add(24*time.Hour))
		}
	}
	if t.cfg.DailyCostLimit > 0 {
		var all float64
		date := dateString(now)
		for _, b := range t.days {
			if b.Date == date {
				all += t.dayCost(b.Model, b)
			}
		}
		if all >= t.cfg.DailyCostLimit {
			return check("cpd", "day", int64(all*10000), int64(t.cfg.DailyCostLimit*10000), dayStart.Add(24*time.Hour))
		}
	}
	return nil
}

func (t *Tracker) dayCost(model string, day *dayBucket) float64 {
	if day == nil {
		return 0
	}
	return EstimateUSD(day.All.Input, day.All.Output, day.All.Thinking, day.All.voiceMinutes(), t.price(model))
}

func (t *Tracker) recordCapLocked(now time.Time, err *CapError) {
	t.capped = append(t.capped, CapEvent{At: now, Model: err.Model, Component: err.Component, Limit: err.Limit, Window: err.Window, ResetAt: err.Reset})
	if len(t.capped) > maxCapped {
		t.capped = t.capped[len(t.capped)-maxCapped:]
	}
	key := err.Model + "|" + err.Limit + "|" + err.Window + "|" + err.Reset.Format(time.RFC3339)
	if last, ok := t.warned[key]; ok && !last.IsZero() {
		return
	}
	t.warned[key] = now
	t.cfg.Log.Warn().
		Str("component", "usage").
		Str("model", err.Model).
		Str("limit", err.Limit).
		Str("window", err.Window).
		Time("resets_at", err.Reset).
		Int64("used", err.Used).
		Int64("cap", err.Cap).
		Msg("model cap reached")
}

// Record adds a completed (or failed) model turn to the counters.
func (t *Tracker) Record(e Event) {
	if t == nil {
		return
	}
	if t.cfg.Observe != nil {
		t.cfg.Observe(e)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if e.At.IsZero() {
		e.At = t.now()
	} else {
		e.At = e.At.In(t.cfg.Location)
	}
	if e.Model == "" {
		e.Model = "unknown"
	}
	if e.Component == "" {
		e.Component = "unknown"
	}
	c := e.counts()
	day := t.ensureDay(e.Model, e.At)
	day.All.add(c)
	comp := day.Components[e.Component]
	comp.add(c)
	day.Components[e.Component] = comp
	hc := day.Hours[e.At.Hour()]
	hc.add(c)
	day.Hours[e.At.Hour()] = hc
	t.dirty[dayKey(e.Model, day.Date)] = true

	min := t.ensureMinute(e.Model, e.At)
	min.Counts.add(c)

	tot := t.totals[e.Model]
	tot.add(c)
	t.totals[e.Model] = tot
	ck := e.Model + "\x00" + e.Component
	ct := t.totals[ck]
	ct.add(c)
	t.totals[ck] = ct
}

// RecordVoice adds voice session time for a model.
func (t *Tracker) RecordVoice(model, component string, d time.Duration) {
	if d <= 0 {
		return
	}
	t.Record(Event{Model: model, Component: firstNonEmpty(component, ComponentVoice), Voice: d})
}

func (t *Tracker) ensureDay(model string, now time.Time) *dayBucket {
	date := dateString(now)
	k := dayKey(model, date)
	b, ok := t.days[k]
	if ok {
		return b
	}
	b = &dayBucket{Model: model, Date: date, Components: map[string]Counts{}, Hours: map[int]Counts{}}
	t.days[k] = b
	return b
}

func (t *Tracker) ensureMinute(model string, now time.Time) *minBucket {
	start := now.Truncate(time.Minute)
	b, ok := t.minute[model]
	if !ok || !b.Start.Equal(start) {
		b = &minBucket{Start: start}
		t.minute[model] = b
	}
	return b
}

func dateString(t time.Time) string { return t.Format("2006-01-02") }

func dayKey(model, date string) string { return model + "\x00" + date }

func firstNonEmpty(ss ...string) string {
	for _, s := range ss {
		if s != "" {
			return s
		}
	}
	return ""
}

// Snapshot is the /api/usage and get_usage payload.
type Snapshot struct {
	StartedAt            time.Time   `json:"started_at"`
	Now                  time.Time   `json:"now"`
	Note                 string      `json:"note"`
	Workspace            string      `json:"workspace,omitempty"`
	DailyCostEstimateUSD float64     `json:"daily_cost_estimate_usd"`
	DailyCostLimitUSD    float64     `json:"daily_cost_limit_usd,omitempty"`
	Models               []ModelSnap `json:"models"`
	Capped               []CapEvent  `json:"capped"`
}

// ModelSnap is one model's current usage versus its caps.
type ModelSnap struct {
	Model                string                `json:"model"`
	CostEstimateUSDToday float64               `json:"cost_estimate_usd_today"`
	Windows              map[string]WindowSnap `json:"windows"`
	Components           []ComponentSnap       `json:"components"`
}

// WindowSnap is one time window.
type WindowSnap struct {
	Requests     int64            `json:"requests"`
	Errors       int64            `json:"errors"`
	Input        int64            `json:"input_tokens"`
	Output       int64            `json:"output_tokens"`
	Thinking     int64            `json:"thinking_tokens"`
	Tokens       int64            `json:"tokens"`
	VoiceSeconds float64          `json:"voice_seconds"`
	LatencyMSAvg int64            `json:"latency_ms_avg"`
	ResetAt      *time.Time       `json:"reset_at,omitempty"`
	Limits       map[string]int64 `json:"limits,omitempty"`
	Used         map[string]int64 `json:"used,omitempty"`
}

// ComponentSnap is usage for one component of a model (totals since start).
type ComponentSnap struct {
	Component    string  `json:"component"`
	Requests     int64   `json:"requests"`
	Errors       int64   `json:"errors"`
	Tokens       int64   `json:"tokens"`
	Input        int64   `json:"input_tokens"`
	Output       int64   `json:"output_tokens"`
	Thinking     int64   `json:"thinking_tokens"`
	VoiceSeconds float64 `json:"voice_seconds"`
}

// Snapshot returns current usage for the API.
func (t *Tracker) Snapshot() Snapshot {
	if t == nil {
		return Snapshot{Note: "usage tracking is not configured", Models: []ModelSnap{}, Capped: []CapEvent{}}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	models := map[string]bool{}
	for k := range t.totals {
		if !strings.Contains(k, "\x00") {
			models[k] = true
		}
	}
	for k := range t.days {
		model, _, _ := strings.Cut(k, "\x00")
		models[model] = true
	}
	for k := range t.perModel {
		models[k] = true
	}
	names := make([]string, 0, len(models))
	for n := range models {
		names = append(names, n)
	}
	sort.Strings(names)

	var costToday float64
	out := make([]ModelSnap, 0, len(names))
	date := dateString(now)
	for _, name := range names {
		lim := t.limit(name)
		day := t.days[dayKey(name, date)]
		if day == nil {
			day = &dayBucket{Components: map[string]Counts{}, Hours: map[int]Counts{}}
		}
		hour := day.Hours[now.Hour()]
		min := t.ensureMinute(name, now)
		cost := t.dayCost(name, day)
		costToday += cost
		minReset := min.Start.Add(time.Minute)
		hourReset := time.Date(now.Year(), now.Month(), now.Day(), now.Hour()+1, 0, 0, 0, now.Location())
		dayReset := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, now.Location())
		ms := ModelSnap{
			Model:                name,
			CostEstimateUSDToday: round4(cost),
			Windows: map[string]WindowSnap{
				"minute": windowSnap(min.Counts, &minReset, map[string]int64{"rpm": int64(lim.RPM), "tpm": lim.TPM}, map[string]int64{"rpm": min.Counts.Requests, "tpm": min.Counts.Tokens}),
				"hour":   windowSnap(hour, &hourReset, map[string]int64{"rph": int64(lim.RPH), "tph": lim.TPH}, map[string]int64{"rph": hour.Requests, "tph": hour.Tokens}),
				"day":    windowSnap(day.All, &dayReset, dayLimits(lim), dayUsed(day.All, lim)),
				"total":  windowSnap(t.totals[name], nil, nil, nil),
			},
		}
		var comps []string
		for c := range day.Components {
			comps = append(comps, c)
		}
		// also totals components if any
		for k := range t.totals {
			mod, comp, ok := strings.Cut(k, "\x00")
			if ok && mod == name {
				seen := false
				for _, c := range comps {
					if c == comp {
						seen = true
						break
					}
				}
				if !seen {
					comps = append(comps, comp)
				}
			}
		}
		sort.Strings(comps)
		for _, c := range comps {
			cc := t.totals[name+"\x00"+c]
			if cc.Requests == 0 && cc.Tokens == 0 && cc.VoiceNs == 0 && cc.Errors == 0 {
				cc = day.Components[c]
			}
			ms.Components = append(ms.Components, ComponentSnap{
				Component:    c,
				Requests:     cc.Requests,
				Errors:       cc.Errors,
				Tokens:       cc.Tokens,
				Input:        cc.Input,
				Output:       cc.Output,
				Thinking:     cc.Thinking,
				VoiceSeconds: float64(cc.VoiceNs) / float64(time.Second),
			})
		}
		out = append(out, ms)
	}
	capped := append([]CapEvent(nil), t.capped...)
	return Snapshot{
		StartedAt:            t.started,
		Now:                  now,
		Note:                 "Daily and hourly usage is stored in x-ray memory (type=usage) and survives restarts. Minute windows reset on restart. Costs are estimates, not billed amounts.",
		Workspace:            t.cfg.Workspace,
		DailyCostEstimateUSD: round4(costToday),
		DailyCostLimitUSD:    t.cfg.DailyCostLimit,
		Models:               out,
		Capped:               capped,
	}
}

func dayLimits(lim Limit) map[string]int64 {
	return map[string]int64{"rpd": int64(lim.RPD), "tpd": lim.TPD, "vpd_ms": int64(lim.VoiceMinPerDay * 60 * 1000)}
}

func dayUsed(c Counts, lim Limit) map[string]int64 {
	return map[string]int64{"rpd": c.Requests, "tpd": c.Tokens, "vpd_ms": c.VoiceNs / int64(time.Millisecond)}
}

func windowSnap(c Counts, reset *time.Time, limits, used map[string]int64) WindowSnap {
	return WindowSnap{
		Requests:     c.Requests,
		Errors:       c.Errors,
		Input:        c.Input,
		Output:       c.Output,
		Thinking:     c.Thinking,
		Tokens:       c.Tokens,
		VoiceSeconds: float64(c.VoiceNs) / float64(time.Second),
		LatencyMSAvg: c.avgLatencyMS(),
		ResetAt:      reset,
		Limits:       limits,
		Used:         used,
	}
}

func round4(f float64) float64 {
	return float64(int64(f*10000+0.5)) / 10000
}

// dayBucketJSON is the x-ray note body.
type dayBucketJSON struct {
	Model      string            `json:"model"`
	Date       string            `json:"date"`
	All        Counts            `json:"all"`
	Components map[string]Counts `json:"components"`
	Hours      map[string]Counts `json:"hours"`
}
