// Read-only JSON API. Query params map onto the MCP tool arguments, so the
// same filters work as in get_issues / get_events / get_services / get_health.
async function getJSON(path, params = {}) {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === undefined || v === null || v === '') continue;
    if (Array.isArray(v)) v.forEach((x) => q.append(k, x));
    else q.set(k, String(v));
  }
  const url = q.toString() ? `${path}?${q}` : path;
  const res = await fetch(url, { headers: { Accept: 'application/json' } });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error || `${res.status} ${res.statusText}`);
  return body;
}

export const api = {
  config: () => getJSON('/api/config'),
  issues: (p) => getJSON('/api/issues', p),
  events: (p) => getJSON('/api/events', p),
  services: (p) => getJSON('/api/services', p),
  health: (p) => getJSON('/api/health', p),
  graph: (p) => getJSON('/api/graph', p),
  usage: (p) => getJSON('/api/usage', p),
  chatHistory: () => getJSON('/api/chat/history'),
};

// streamChat POSTs the history and calls onEvent for each SSE event
// ({type: tool|text|done|error, ...}).
export async function streamChat(messages, onEvent, signal) {
  const res = await fetch('/api/chat', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
    body: JSON.stringify({ messages }),
    signal,
  });
  if (!res.ok || !res.body) {
    const body = await res.json().catch(() => ({}));
    throw new Error(body.error || `${res.status} ${res.statusText}`);
  }
  const reader = res.body.getReader();
  const dec = new TextDecoder();
  let buf = '';
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += dec.decode(value, { stream: true });
    let i;
    while ((i = buf.indexOf('\n\n')) >= 0) {
      const chunk = buf.slice(0, i);
      buf = buf.slice(i + 2);
      const data = chunk.split('\n').filter((l) => l.startsWith('data: ')).map((l) => l.slice(6)).join('\n');
      if (data) {
        try { onEvent(JSON.parse(data)); } catch { /* ignore a bad frame */ }
      }
    }
  }
}
