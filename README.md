# alwayson

alwayson is a Kubernetes Events controller that turns cluster Warnings into issues, remembers them in [x-ray](https://github.com/triageagent-dev/x-ray), and keeps a live view of the workspace.

It watches `events.k8s.io/v1` Events, matches them to services in an x-ray service map, opens issues, and asks Gemini (`gemini-decision-1` via the Decisions API) to confirm or adjust severity. A reflection loop reviews the workspace on a schedule and whenever issue status changes. The same process serves an MCP server and a read-only web UI: service graph, events, issues, usage, chat (Gemini 3 Flash), and voice (Gemini 3.8 Live). Per-model usage caps are enforced and persisted in x-ray memory.

Configuration is flags-only. Logs go through [zerolog](https://github.com/rs/zerolog).

## Durable loops (Temporal and ADK)

With `--temporal-address` alwayson is the **leader**: it sees events, reads what
x-ray remembers and what is already running, and decides with an ADK agent. The
work is done by **spots**, one AX Task per job, each running an ADK agent as a
Temporal workflow on its own task queue
([Temporal's ADK integration](https://docs.temporal.io/develop/go/integrations/google-adk)).
Every model and tool call is in that workflow's history: a spot that restarts
continues from its last finished call, with or without the leader. The spot
signals its progress; the leader wakes a spot that goes quiet.

| Loop | Started by | Done by | Patterns |
|---|---|---|---|
| Reflection | Warning events and issue changes | a spot reflects, the leader decides | Signal with Start, event accumulator, Continue-As-New |
| Reasoning | a Temporal Schedule (`--reasoning-interval`) | a spot | schedule, overlap skip |
| RCA | on demand (HTTP, chat, voice, MCP), or the leader's decision | a spot | child workflow on the spot's queue, early return (Update) |
| Watch (long-running) | an RCA with `watch` | a spot, suspended between checks | updatable timer, signals |

```
curl -X POST localhost:8090/api/durable/rca -H 'Content-Type: application/json' \
  -d '{"Subject":"pod x keeps restarting","Namespace":"default"}'
curl localhost:8090/api/durable/rca/<id>
curl -X POST localhost:8090/api/durable/reason -H 'Content-Type: application/json'
```

Everything is read-only, so no workflow has an approval step.

- **Upgrades.** A running job continues on the new code only if that code
  replays its history. `replay_test.go` checks this against recorded histories;
  a workflow change that fails it goes behind `workflow.GetVersion`.
- **Spots** are made through ax-server's gRPC API (`--ax-server`), at most
  `--max-spots` working at once.
- **Retries** are bounded for tool servers (an unreachable one is left out of the
  task) and for refused memory or chat calls. An activity that fails a third
  time is logged and, for the leader, said in the team room.
- **A watch** that the spot calls resolved is checked against the object's own
  status, when the job knows the object (`Kind/name`).
- The same question about the same thing joins the job that is already running.

With `--matrix-url` each investigation has a Matrix room, and there is a team
room for reflections and decisions. The leader is the application service: it
posts for itself and for the spots (which hold no Matrix credential), and passes
what the operator writes on to the running spot. In a watch, a message asks for
a check now and `stop` ends it; in the team room, a message starts an RCA.

## Requirements

- Go 1.27 or later
- A kubeconfig context that can reach the target cluster, or an in-cluster ServiceAccount
- For decisions, reflection, chat and voice: Gemini auth (`GEMINI_API_KEY` or application-default credentials)
- For ingest, memory and the service graph: a running [x-ray](https://github.com/triageagent-dev/x-ray) MCP server

## Build

```bash
make tidy
make build          # writes a trimmed, stripped bin/alwayson
make test
make vet
```

`make build` uses `-trimpath -ldflags="-s -w"` so the binary is about a third smaller, with no change in behaviour. To keep symbols: `make build LDFLAGS='-X github.com/triageagent-dev/alwayson/internal/version.Version=dev'`.

Run `./bin/alwayson`, not `cmd/alwayson/alwayson` (that path is a stale local binary and is not built by `make`).

## Quick start

Watch Events with Gemini decisions, x-ray memory, reflection, MCP and the UI:

```bash
./bin/alwayson \
  --gemini \
  --mcp-listen :8091 \
  --mcp-server=xray=http://127.0.0.1:8084 \
  --xray-map=trial-triage-services \
  --log-level debug
```

- UI: `http://localhost:8091/`
- MCP: `http://localhost:8091/mcp`
- Optional caps: `--model-limit 'gemini-3.8-flash=rpm:10,rpd:500'`

`--kubeconfig` defaults to `$KUBECONFIG` or `~/.kube/config`. `--context` defaults to the current context. SIGINT and SIGTERM stop the informer cleanly.

The reflection system prompt lives in the x-ray `session` map (`memory_key=prompt:reflection-system-prompt`). Seed it once with `--reflection-prompt-seed=docs/reflection-system-prompt.md` if it is missing. Chat and voice use `prompt:chat-system-prompt` the same way (`--chat-prompt-seed=docs/chat-system-prompt.md`).

Do not point this agent at a production cluster unless you explicitly mean to.

## Docs and skills

- [docs/always-on.html](docs/always-on.html) — how this agent was built, as a slide-style chat replay (open in a browser)
- [docs/flags.md](docs/flags.md) — complete flag reference
- [docs/ui-conventions.md](docs/ui-conventions.md) — plain ES-module UI rules
- [docs/reflection-system-prompt.md](docs/reflection-system-prompt.md) and [docs/chat-system-prompt.md](docs/chat-system-prompt.md) — seed prompts
- [skills/](skills/) — how this agent was built, step by step, from the original prompts

## Layout

```
cmd/alwayson/          entrypoint, flags, signal handling
internal/controller/   SharedInformerFactory + Event handlers, dedup
internal/analyzer/     ingest, decision loop, announcer, rule gate
internal/issue/        in-memory issue store and severity clamp
internal/reflection/   reflection loop, schedule, issue-change hook
internal/rules/        temporary event rules created by reflection
internal/xray/         x-ray MCP client (search, remember, recall)
internal/gemini/       Gemini client (Decisions API + GenerateContent)
internal/llm/          per-call timeouts and retries for reflection/chat
internal/mcp/          upstream MCP client and alwayson MCP server
internal/observe/      event buffer and service cache
internal/usage/        per-model usage caps, persisted to x-ray
internal/ui/           embedded web UI, chat, and voice proxy
internal/config/       flag definitions
docs/                  flags, prompts, UI conventions
skills/                step-by-step build guide
```

## Docker

```bash
make docker
docker run --rm -v "$HOME/.kube/config":/kube/config:ro alwayson \
  --kubeconfig=/kube/config --context=your-context
```
