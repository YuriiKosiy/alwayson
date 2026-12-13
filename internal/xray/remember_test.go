package xray

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

func memoryHit(qn, typ, workspace, idKey, idVal, severity, message string) map[string]any {
	attrs := map[string]any{
		"type":      typ,
		"workspace": workspace,
		idKey:       idVal,
		"message":   message,
		"count":     "4",
		"reason":    "ImagePullBackOff",
		"about":     "ate-api-server",
	}
	if severity != "" {
		attrs["severity"] = severity
	}
	if typ == "issue" {
		attrs["status"] = "open"
		attrs["starting_severity"] = "warning"
	}
	return map[string]any{
		"qn":      qn,
		"kind":    "Memory",
		"title":   typ + " " + idVal,
		"preview": typ + " " + idKey + ":" + idVal + " workspace:" + workspace + " type:" + typ + " severity:" + severity + " message:" + message,
		"attrs":   attrs,
		"score":   1.0,
	}
}

func issueExtra() map[string]string {
	return map[string]string{
		"issue_id":          "iss-1",
		"workspace":         "panda",
		"severity":          "warning",
		"starting_severity": "warning",
		"reason":            "ImagePullBackOff",
		"message":           "Error: ErrImagePull",
		"count":             "4",
		"status":            "open",
	}
}

func memoryTools(results []any, remember any, forget any) map[string]any {
	tools := map[string]any{
		"search_graph": map[string]any{"results": results},
		"remember":     remember,
		"forget":       forget,
	}
	if remember == nil {
		tools["remember"] = map[string]any{"qn": "session//new"}
	}
	if forget == nil {
		tools["forget"] = map[string]any{"ok": true}
	}
	return tools
}

func TestRememberUnchangedSkipsSave(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		memoryHit("session//notes::old-1", "issue", "panda", "issue_id", "iss-1", "warning", "Error: ErrImagePull"),
	}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "Issue iss-1 for ate-api-server.", "issue iss-1", "issue", "ate-api-server", "30d", issueExtra()); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.callsNamed("remember")); n != 0 {
		t.Fatalf("unchanged must not remember, got %d: %+v", n, rec.calls)
	}
	if n := len(rec.callsNamed("forget")); n != 0 {
		t.Fatalf("unchanged must not forget, got %d", n)
	}
	searches := rec.callsNamed("search_graph")
	if len(searches) == 0 {
		t.Fatal("expected a lookup")
	}
	args := searches[0].Args
	if args["map"] != "session" || args["kind"] != "Memory" || args["attr"] != "issue_id=iss-1" {
		t.Fatalf("lookup args = %+v", args)
	}

	// Second call should hit the in-process cache and skip the lookup too.
	before := len(rec.calls)
	if err := c.Remember(context.Background(), "Issue iss-1 for ate-api-server.", "issue iss-1", "issue", "ate-api-server", "30d", issueExtra()); err != nil {
		t.Fatal(err)
	}
	if len(rec.calls) != before {
		t.Fatalf("cache should skip lookup, extra calls: %+v", rec.calls[before:])
	}
}

func TestRememberChangedSavesThenForgetsOld(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		memoryHit("session//notes::old-1", "issue", "panda", "issue_id", "iss-1", "info", "Error: ErrImagePull"),
	}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "Issue iss-1 for ate-api-server.", "issue iss-1", "issue", "ate-api-server", "30d", issueExtra()); err != nil {
		t.Fatal(err)
	}
	assertRememberThenForget(t, rec, []string{"session//notes::old-1"})
}

func TestRememberChangedForgetsAllDuplicates(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		memoryHit("session//notes::old-1", "issue", "panda", "issue_id", "iss-1", "info", "Error: ErrImagePull"),
		memoryHit("session//notes::old-2", "issue", "panda", "issue_id", "iss-1", "info", "Error: ErrImagePull"),
		memoryHit("session//notes::old-3", "issue", "panda", "issue_id", "iss-1", "warning", "Error: ErrImagePull"),
	}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "Issue iss-1 for ate-api-server.", "issue iss-1", "issue", "ate-api-server", "30d", issueExtra()); err != nil {
		t.Fatal(err)
	}
	assertRememberThenForget(t, rec, []string{"session//notes::old-1", "session//notes::old-2", "session//notes::old-3"})
}

func TestRememberFailsDoesNotForget(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		memoryHit("session//notes::old-1", "issue", "panda", "issue_id", "iss-1", "info", "Error: ErrImagePull"),
	}, errors.New("remember failed"), nil)}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "Issue iss-1 for ate-api-server.", "issue iss-1", "issue", "ate-api-server", "30d", issueExtra()); err == nil {
		t.Fatal("expected remember error")
	}
	if n := len(rec.callsNamed("remember")); n != 1 {
		t.Fatalf("remember calls = %d", n)
	}
	if n := len(rec.callsNamed("forget")); n != 0 {
		t.Fatalf("forget must not run after remember failure, got %d", n)
	}
}

func TestRememberIgnoresWorkspaceAndTypeMismatch(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		memoryHit("session//notes::other-ws", "issue", "other", "issue_id", "iss-1", "warning", "Error: ErrImagePull"),
		memoryHit("session//notes::other-type", "event", "panda", "issue_id", "iss-1", "warning", "Error: ErrImagePull"),
	}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "Issue iss-1 for ate-api-server.", "issue iss-1", "issue", "ate-api-server", "30d", issueExtra()); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.callsNamed("remember")); n != 1 {
		t.Fatalf("should save a new note, remember=%d calls=%+v", n, rec.calls)
	}
	if n := len(rec.callsNamed("forget")); n != 0 {
		t.Fatalf("must not forget mismatched notes, forget=%d", n)
	}
}

func TestRememberLookupErrorStillSaves(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: map[string]any{
		"search_graph": errors.New("session unavailable"),
		"remember":     map[string]any{"qn": "session//new"},
		"forget":       map[string]any{"ok": true},
	}}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "Issue iss-1 for ate-api-server.", "issue iss-1", "issue", "ate-api-server", "30d", issueExtra()); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.callsNamed("remember")); n != 1 {
		t.Fatalf("lookup failure should still save, remember=%d", n)
	}
	if n := len(rec.callsNamed("forget")); n != 0 {
		t.Fatalf("no old qn to forget, got %d", n)
	}
}

func TestRememberEventLookupUsesEventName(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		memoryHit("session//notes::evt-old", "event", "panda", "event_name", "ate-api-server-656b.18ed", "", "Error: ErrImagePull"),
	}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	extra := map[string]string{
		"event_name": "ate-api-server-656b.18ed",
		"workspace":  "panda",
		"reason":     "ImagePullBackOff",
		"message":    "Error: ErrImagePull",
		"count":      "4",
	}
	if err := c.Remember(context.Background(), "Warning ImagePullBackOff", "ImagePullBackOff", "event", "ate-api-server", "7d", extra); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.callsNamed("remember")); n != 0 {
		t.Fatalf("unchanged event must not remember: %+v", rec.calls)
	}
	args := rec.callsNamed("search_graph")[0].Args
	if args["map"] != "session" || args["kind"] != "Memory" || args["attr"] != "event_name=ate-api-server-656b.18ed" {
		t.Fatalf("event lookup args = %+v", args)
	}
}

func TestRememberPreviewAttrsWithoutField(t *testing.T) {
	hit := map[string]any{
		"qn":    "session//notes::old-1",
		"kind":  "Memory",
		"title": "issue iss-1",
		"preview": "note issue_id:iss-1 workspace:panda type:issue severity:warning starting_severity:warning count:4 " +
			"message:ErrImagePull status:open reason:ImagePullBackOff about:ate-api-server Issue body",
	}
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{hit}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	extra := issueExtra()
	extra["message"] = "ErrImagePull"
	if err := c.Remember(context.Background(), "Issue body", "issue iss-1", "issue", "ate-api-server", "30d", extra); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.callsNamed("remember")); n != 0 {
		t.Fatalf("preview tokens should be enough to detect unchanged, remember=%d calls=%+v", n, rec.calls)
	}
}

func TestCallRefusesForgetAndUpdateCodeGraph(t *testing.T) {
	c := New(&recordingCaller{fakeCaller: fakeCaller{tools: map[string]any{}}}, "xray", zerolog.Nop())
	if _, err := c.call(context.Background(), ToolForget, map[string]any{"qn": "x"}); err == nil {
		t.Fatal("bare call must refuse forget")
	}
	if _, err := c.call(context.Background(), ToolUpdateCodeGraph, map[string]any{"paths": []string{"a"}}); err == nil {
		t.Fatal("must refuse update_code_graph")
	}
}

func assertRememberThenForget(t *testing.T, rec *recordingCaller, oldQNs []string) {
	t.Helper()
	var tools []string
	var forgotten []string
	for _, c := range rec.calls {
		tools = append(tools, c.Tool)
		if c.Tool == "forget" {
			qn, _ := c.Args["qn"].(string)
			forgotten = append(forgotten, qn)
		}
	}
	// search_graph must come first, then remember, then one forget per old qn.
	si, ri := indexOf(tools, "search_graph"), indexOf(tools, "remember")
	if si < 0 || ri < 0 || ri < si {
		t.Fatalf("expected search then remember, got %v", tools)
	}
	fi := indexOf(tools, "forget")
	if fi < 0 || fi < ri {
		t.Fatalf("forget must run after remember, got %v", tools)
	}
	if len(forgotten) != len(oldQNs) {
		t.Fatalf("forgotten %v, want %v (calls %v)", forgotten, oldQNs, tools)
	}
	for i, qn := range oldQNs {
		if forgotten[i] != qn {
			t.Fatalf("forget order: got %v want %v", forgotten, oldQNs)
		}
		if _, ok := rec.callsNamed("forget")[i].Args["map"]; ok {
			t.Fatalf("forget must not send map: %+v", rec.callsNamed("forget")[i].Args)
		}
	}
}

func indexOf(ss []string, want string) int {
	for i, s := range ss {
		if s == want {
			return i
		}
	}
	return -1
}

// x-ray reads attrs as "key=value,key=value" and refuses the call when a piece
// between two commas has no "=" (parseAttrs in x-ray's remember tool).
func TestRememberSendsAValueWithACommaAsOnePair(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools(nil, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	extra := map[string]string{
		"event_name": "alwayson.18a1",
		"workspace":  "panda",
		"message":    `admission webhook denied the request: {"name":"alwayson-view","kind":"ClusterRole"}`,
	}
	if err := c.Remember(context.Background(), "Event.", "event alwayson.18a1", "event", "web, the frontend", "7d", extra); err != nil {
		t.Fatal(err)
	}
	calls := rec.callsNamed("remember")
	if len(calls) != 1 {
		t.Fatalf("remember calls = %d", len(calls))
	}
	attrs, _ := calls[0].Args["attrs"].(string)
	pairs := strings.Split(attrs, ",")
	for _, pair := range pairs {
		if k, _, ok := strings.Cut(pair, "="); !ok || strings.TrimSpace(k) == "" {
			t.Fatalf("x-ray would refuse the piece %q of attrs %q", pair, attrs)
		}
	}
	if want := len(extra) + 2; len(pairs) != want { // and type, about
		t.Fatalf("attrs hold %d pairs, want %d: %q", len(pairs), want, attrs)
	}
}
