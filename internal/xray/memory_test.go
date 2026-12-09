package xray

import (
	"context"
	"errors"
	"testing"

	"github.com/rs/zerolog"
)

func reflectionHit(qn, key, hash string) map[string]any {
	return map[string]any{
		"qn":   qn,
		"kind": "Memory",
		"attrs": map[string]any{
			"type": "reflection", "workspace": "panda", "memory_key": key,
			"memory_kind": "pattern", "verified": "false", "check_status": "none",
			"status": "active", "statement_hash": hash,
		},
		"preview": "statement",
	}
}

func reflectionExtra(hash string) map[string]string {
	return map[string]string{
		"workspace": "panda", "memory_key": "reflection:k1", "memory_kind": "pattern",
		"verified": "false", "check_status": "none", "status": "active", "statement_hash": hash,
	}
}

func TestRememberMemoryKeyUnchangedSkips(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		reflectionHit("session//notes::r1", "reflection:k1", "h1"),
	}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "statement", "reflection pattern k1", "reflection", "panda", "30d", reflectionExtra("h1")); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.callsNamed("remember")); n != 0 {
		t.Fatalf("unchanged reflection item must not be saved, got %d", n)
	}
	s := rec.callsNamed("search_graph")
	if len(s) == 0 || s[0].Args["attr"] != "memory_key=reflection:k1" || s[0].Args["map"] != "session" {
		t.Fatalf("lookup = %+v", s)
	}
}

func TestRememberMemoryKeyChangedSavesThenForgets(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: memoryTools([]any{
		reflectionHit("session//notes::r1", "reflection:k1", "h1"),
	}, nil, nil)}}
	c := New(rec, "xray", zerolog.Nop())
	if err := c.Remember(context.Background(), "new statement", "reflection pattern k1", "reflection", "panda", "30d", reflectionExtra("h2")); err != nil {
		t.Fatal(err)
	}
	assertRememberThenForget(t, rec, []string{"session//notes::r1"})
}

func TestSearchMemoryAndGetMemoryNote(t *testing.T) {
	rec := &recordingCaller{fakeCaller: fakeCaller{tools: map[string]any{
		"search_graph":   map[string]any{"results": []any{reflectionHit("session//notes::r1", "reflection:k1", "h1")}},
		"get_graph_node": map[string]any{"qn": "session//notes::p1", "kind": "Memory", "content": "full prompt text", "attrs": map[string]any{"type": "prompt"}},
	}}}
	c := New(rec, "xray", zerolog.Nop()).WithMemoryMap("mem")
	notes, err := c.SearchMemory(context.Background(), "", "type=reflection", 10)
	if err != nil || len(notes) != 1 || notes[0].Attrs["memory_key"] != "reflection:k1" {
		t.Fatalf("SearchMemory = %+v, %v", notes, err)
	}
	args := rec.callsNamed("search_graph")[0].Args
	if args["map"] != "mem" || args["kind"] != "Memory" || args["attr"] != "type=reflection" || args["query"] != "reflection" {
		t.Fatalf("search args = %+v", args)
	}
	n, err := c.GetMemoryNote(context.Background(), "session//notes::p1")
	if err != nil || n == nil || n.Text != "full prompt text" {
		t.Fatalf("GetMemoryNote = %+v, %v", n, err)
	}
	if got := rec.callsNamed("get_graph_node"); len(got) == 0 || got[len(got)-1].Args["map"] != nil {
		t.Fatalf("get_graph_node must not send map: %+v", got)
	}
	if len(rec.callsNamed("forget")) != 0 || len(rec.callsNamed("remember")) != 0 {
		t.Fatal("read paths must not write")
	}
}

func TestSearchMemoryBeforeTheFirstSaveIsEmpty(t *testing.T) {
	c := New(fakeCaller{tools: map[string]any{"search_graph": errors.New("tool error: no maps registered")}}, "xray", zerolog.Nop())
	notes, err := c.SearchMemory(context.Background(), "", "type=prompt", 10)
	if err != nil || len(notes) != 0 {
		t.Fatalf("SearchMemory = %+v, %v", notes, err)
	}
}
