package xray

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

// Canonical change fields compared before saving a note. Timestamps
// (last_seen, first_seen, at) and graph metadata (team, domain, tier,
// dependents) are stored when present but ignored for this comparison, so a
// later save of the same severity/count/message is treated as unchanged.
var changeFingerprintKeys = []string{
	"severity",
	"starting_severity",
	"count",
	"message",
	"status",
	"reason",
	"model",
	"change",
	"verdict",
	// Reflection notes (memory_key identity).
	"memory_kind",
	"verified",
	"check_status",
	"statement_hash",
	"summary_hash",
	"prompt_hash",
}

const defaultMemoryMap = "session"
const memorySearchLimit = 100

func (c *Client) memoryMapName() string {
	if c == nil {
		return defaultMemoryMap
	}
	if m := strings.TrimSpace(c.memoryMap); m != "" {
		return m
	}
	return defaultMemoryMap
}

// WithMemoryMap sets the search_graph map used to look up saved history
// (default session). recall does not send map. Service searches still use
// WithMap / --xray-map.
func (c *Client) WithMemoryMap(m string) *Client {
	if c == nil {
		return c
	}
	c.memoryMap = strings.TrimSpace(m)
	return c
}

// MemoryMap returns the configured history map, defaulting to session.
func (c *Client) MemoryMap() string {
	return c.memoryMapName()
}

// Remember writes a note to x-ray memory. Before saving it looks up existing
// notes in the memory map (search_graph, kind=Memory) by issue_id or
// event_name, then checks workspace and type.
//
// If a matching note's canonical fields are unchanged, the save is skipped.
// If they changed, the new note is remembered first; only after that succeeds
// are the old notes forgotten by qn. forget is used only on this path.
// If the lookup fails, the new note is still saved (a duplicate is better
// than lost data). A failed forget is logged and does not fail Remember.
func (c *Client) Remember(ctx context.Context, text, title, typ, about, ttl string, extra map[string]string) error {
	attrs := rememberAttrs(typ, about, extra)
	fp := changeFingerprint(text, attrs)
	key, attrFilter, ok := memoryIdentity(typ, attrs)
	if !ok {
		return c.rememberRaw(ctx, text, title, typ, about, ttl, extra)
	}

	if prev, hit := c.cachedFingerprint(key); hit && prev == fp {
		c.logMemoryUnchanged(typ, attrs, key, "cache")
		return nil
	}

	old, err := c.lookupMemoryNotes(ctx, typ, attrs, attrFilter, text, title)
	if err != nil {
		c.log.Warn().
			Err(err).
			Str("component", "xray").
			Str("type", typ).
			Str("attr", attrFilter).
			Str("workspace", attrs["workspace"]).
			Msg("memory lookup failed; saving anyway")
		err = c.rememberRaw(ctx, text, title, typ, about, ttl, extra)
		if err == nil {
			c.storeFingerprint(key, fp)
		}
		return err
	}

	unchanged := len(old) > 0
	for _, n := range old {
		if changeFingerprint(n.Text, n.Attrs) != fp {
			unchanged = false
			break
		}
	}
	if unchanged {
		c.storeFingerprint(key, fp)
		c.logMemoryUnchanged(typ, attrs, key, "lookup")
		return nil
	}

	if err := c.rememberRaw(ctx, text, title, typ, about, ttl, extra); err != nil {
		return err
	}
	c.storeFingerprint(key, fp)

	var qns []string
	for _, n := range old {
		if n.QN == "" {
			continue
		}
		qns = append(qns, n.QN)
		if ferr := c.forgetNote(ctx, n.QN); ferr != nil {
			c.log.Warn().
				Err(ferr).
				Str("component", "xray").
				Str("qn", n.QN).
				Str("type", typ).
				Msg("forget superseded memory note failed")
		}
	}
	if len(qns) > 0 {
		ev := c.log.Info().
			Str("component", "xray").
			Str("type", typ).
			Str("workspace", attrs["workspace"]).
			Strs("old_qn", qns)
		if attrs["issue_id"] != "" {
			ev = ev.Str("issue_id", attrs["issue_id"])
		}
		if attrs["event_name"] != "" {
			ev = ev.Str("event_name", attrs["event_name"])
		}
		ev.Msg("replaced memory notes")
	}
	return nil
}

func (c *Client) rememberRaw(ctx context.Context, text, title, typ, about, ttl string, extra map[string]string) error {
	attrs := []string{}
	for _, kv := range rememberAttrList(typ, about, extra) {
		attrs = append(attrs, kv)
	}
	args := map[string]any{"text": text}
	if title != "" {
		args["title"] = title
	}
	if len(attrs) > 0 {
		args["attrs"] = strings.Join(attrs, ",")
	}
	if ttl != "" {
		args["ttl"] = ttl
	}
	_, err := c.call(ctx, "remember", args)
	return err
}

func (c *Client) forgetNote(ctx context.Context, qn string) error {
	if strings.TrimSpace(qn) == "" {
		return fmt.Errorf("forget requires qn")
	}
	_, err := c.callTool(ctx, ToolForget, map[string]any{"qn": qn}, true)
	return err
}

func (c *Client) lookupMemoryNotes(ctx context.Context, typ string, attrs map[string]string, attrFilter, text, title string) ([]Note, error) {
	query := firstNonEmpty(attrs["issue_id"], attrs["event_name"], attrs["memory_key"], attrs["about"], title, typ)
	args := c.searchArgsOn(c.memoryMapName(), query, "Memory", attrFilter, memorySearchLimit)
	body, err := c.call(ctx, "search_graph", args)
	if err != nil {
		return nil, err
	}
	notes := notesFromHits(parseHits(body))
	var matched []Note
	for _, n := range notes {
		n = c.enrichMemoryNote(ctx, n)
		if memoryNoteMatches(n, typ, attrs) {
			matched = append(matched, n)
		}
	}
	return matched, nil
}

func (c *Client) enrichMemoryNote(ctx context.Context, n Note) Note {
	if n.QN == "" {
		return n
	}
	if memoryIdentityComplete(n.Attrs) && !isTruncated(n.Text) && n.Text != "" {
		return n
	}
	node, err := c.getNode(ctx, n.QN)
	if err != nil || node == nil {
		return n
	}
	if n.Attrs == nil {
		n.Attrs = map[string]string{}
	}
	for k, v := range node.Attrs {
		if strings.TrimSpace(n.Attrs[k]) == "" && strings.TrimSpace(v) != "" {
			n.Attrs[k] = v
		}
	}
	if strings.TrimSpace(n.Text) == "" || isTruncated(n.Text) {
		if c := strings.TrimSpace(node.Content); c != "" {
			n.Text = c
		}
	}
	return n
}

func memoryNoteMatches(n Note, typ string, attrs map[string]string) bool {
	a := n.Attrs
	if a == nil {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(a["type"]), strings.TrimSpace(typ)) {
		return false
	}
	if strings.TrimSpace(a["workspace"]) != strings.TrimSpace(attrs["workspace"]) {
		return false
	}
	if id := attrs["issue_id"]; id != "" {
		return strings.TrimSpace(a["issue_id"]) == id
	}
	if name := attrs["event_name"]; name != "" {
		return strings.TrimSpace(a["event_name"]) == name
	}
	if key := attrs["memory_key"]; key != "" {
		return strings.TrimSpace(a["memory_key"]) == key
	}
	return false
}

func memoryIdentityComplete(attrs map[string]string) bool {
	if attrs == nil {
		return false
	}
	if strings.TrimSpace(attrs["type"]) == "" || strings.TrimSpace(attrs["workspace"]) == "" {
		return false
	}
	return strings.TrimSpace(attrs["issue_id"]) != "" || strings.TrimSpace(attrs["event_name"]) != "" || strings.TrimSpace(attrs["memory_key"]) != ""
}

func memoryIdentity(typ string, attrs map[string]string) (cacheKey, attrFilter string, ok bool) {
	ws := strings.TrimSpace(attrs["workspace"])
	if typ == "" {
		typ = strings.TrimSpace(attrs["type"])
	}
	if id := strings.TrimSpace(attrs["issue_id"]); id != "" && typ != "event" {
		return typ + "|" + ws + "|issue_id|" + id, "issue_id=" + id, true
	}
	if name := strings.TrimSpace(attrs["event_name"]); name != "" {
		return typ + "|" + ws + "|event_name|" + name, "event_name=" + name, true
	}
	// Reflection memory items, health summaries, and the reflection system
	// prompt carry a stable memory_key instead of an issue or event id.
	if key := strings.TrimSpace(attrs["memory_key"]); key != "" {
		return typ + "|" + ws + "|memory_key|" + key, "memory_key=" + key, true
	}
	return "", "", false
}

func rememberAttrs(typ, about string, extra map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range extra {
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if k == "" || v == "" {
			continue
		}
		out[k] = v
	}
	if typ != "" {
		out["type"] = typ
	}
	if about != "" {
		out["about"] = about
	}
	// x-ray reads attrs as "key=value,key=value" and refuses a piece without
	// "=": a comma in a value (an event message that quotes JSON) cut the value
	// in two and the note was not saved.
	for k, v := range out {
		out[k] = strings.ReplaceAll(v, ",", ";")
	}
	return out
}

func rememberAttrList(typ, about string, extra map[string]string) []string {
	attrs := rememberAttrs(typ, about, extra)
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+attrs[k])
	}
	return out
}

func changeFingerprint(_ string, attrs map[string]string) string {
	// Text is ignored: search previews are often truncated or prefixed with
	// key:value tokens, which would make every lookup look like a change.
	// The message/content is compared via the message attr instead.
	var b strings.Builder
	for _, k := range changeFingerprintKeys {
		if attrs == nil {
			continue
		}
		if v := strings.TrimSpace(attrs[k]); v != "" {
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(v)
			b.WriteByte('\n')
		}
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}
func normalizeNoteText(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func isTruncated(s string) bool {
	s = strings.TrimSpace(s)
	return strings.HasSuffix(s, "…") || strings.HasSuffix(s, "...")
}

func (c *Client) cachedFingerprint(key string) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.savedFP == nil {
		return "", false
	}
	fp, ok := c.savedFP[key]
	return fp, ok
}

func (c *Client) storeFingerprint(key, fp string) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.savedFP == nil {
		c.savedFP = map[string]string{}
	}
	c.savedFP[key] = fp
}

func (c *Client) logMemoryUnchanged(typ string, attrs map[string]string, key, source string) {
	if c == nil {
		return
	}
	ev := c.log.Debug().
		Str("component", "xray").
		Str("type", typ).
		Str("workspace", attrs["workspace"]).
		Str("source", source)
	if attrs["issue_id"] != "" {
		ev = ev.Str("issue_id", attrs["issue_id"])
	}
	if attrs["event_name"] != "" {
		ev = ev.Str("event_name", attrs["event_name"])
	}
	ev.Msg("memory unchanged")
}

func notesFromHits(hits []Hit) []Note {
	var out []Note
	for _, h := range hits {
		if h.Kind != "" && !isMemoryKind(h.Kind) {
			continue
		}
		attrs := map[string]string{}
		for k, v := range parsePreviewAttrs(h.Preview) {
			attrs[k] = v
		}
		for k, v := range h.Attrs {
			if strings.TrimSpace(v) != "" {
				attrs[k] = v
			}
		}
		text := firstNonEmpty(h.Description, h.Preview)
		out = append(out, Note{
			QN:    h.QN,
			Title: h.Title,
			Text:  text,
			Attrs: attrs,
		})
	}
	return out
}

func isMemoryKind(kind string) bool {
	k := strings.ToLower(strings.TrimSpace(kind))
	return k == "memory" || k == "note" || k == "memorynote"
}
