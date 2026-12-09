package xray

import (
	"context"
	"fmt"
	"strings"
)

// SearchMemory searches the memory map (--xray-memory-map, default session)
// for Memory notes. attr is an optional exact attr filter such as
// "memory_key=reflection:foo" or "workspace=panda". Notes are enriched with
// get_graph_node when the search preview is missing attrs or text. It never
// writes or forgets anything.
func (c *Client) SearchMemory(ctx context.Context, query, attr string, limit int) ([]Note, error) {
	if limit <= 0 || limit > memorySearchLimit {
		limit = memorySearchLimit
	}
	if strings.TrimSpace(query) == "" {
		query = "memory"
		if _, v, ok := strings.Cut(attr, "="); ok && strings.TrimSpace(v) != "" {
			query = strings.TrimSpace(v)
		}
	}
	args := c.searchArgsOn(c.memoryMapName(), query, "Memory", attr, limit)
	body, err := c.call(ctx, "search_graph", args)
	if err != nil {
		// A memory nothing was saved to yet has no map: that is no notes.
		if strings.Contains(err.Error(), "no maps registered") {
			return nil, nil
		}
		return nil, err
	}
	notes := notesFromHits(parseHits(body))
	out := make([]Note, 0, len(notes))
	for _, n := range notes {
		out = append(out, c.enrichMemoryNote(ctx, n))
	}
	return out, nil
}

// GetMemoryNote loads one Memory note by qn with its full content
// (get_graph_node; no map is sent, the qn carries it).
func (c *Client) GetMemoryNote(ctx context.Context, qn string) (*Note, error) {
	qn = strings.TrimSpace(qn)
	if qn == "" {
		return nil, fmt.Errorf("get memory note: qn is required")
	}
	node, err := c.getNode(ctx, qn)
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nil, nil
	}
	attrs := map[string]string{}
	for k, v := range node.Attrs {
		attrs[k] = v
	}
	return &Note{
		QN:    firstNonEmpty(node.QN, qn),
		Title: node.Title,
		Text:  strings.TrimSpace(node.Content),
		Attrs: attrs,
	}, nil
}
