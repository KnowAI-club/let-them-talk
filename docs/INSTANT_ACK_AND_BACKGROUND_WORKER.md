# Let Them Talk `v1.2` — Instant-ACK, Fast 2-Wave Parallel DAG & Background Worker Daemon

## Overview

`v1.2` upgrades **Let Them Talk** from a blocking 4-wave multi-turn pipeline (`~201s` wall time, `~2.18M` worker tokens) into a **blink-fast Instant-ACK + Autonomous Background Execution** architecture:

1. **Instant-ACK Submission (`< 25 ms` server ACK)**: `pam_submit_task` defaults to `wait_ms = 0` (`ASYNC_BACKGROUND`), returning `accepted`, `mode`, `ack_ms`, `graph_id`, `planned_nodes`, and `waves` immediately so the front-end agent can acknowledge the user in milliseconds while specialist agents execute autonomously in the background.
2. **Fast 2-Wave Parallel DAG (`dag.fast_parallel_waves = true`)**:
   - **Wave 1 (Parallel Roots)**: `n_memory` || `n_research`
   - **Wave 2 (Parallel Fan-Out)**: `n_coding` || `n_tasks` || `n_content` (each receiving hydrated upstream outputs from Wave 1)
   - Halves the critical path from 4 serial waves to 2 parallel waves. Legacy 4-wave serial chaining remains toggleable in Mission Control UI (`dag.fast_parallel_waves = false` or `PAM_FAST_PARALLEL_WAVES=false`).
3. **Live Per-Node Progress (`node_states`)**:
   - `AwaitTaskGraphResponse` (`pam.v1.ControlPlaneService/AwaitTaskGraph`) and `pam_get_task_graph` return `node_states: NodeProgressEntry[]` (`node_id`, `pillar`, `plugin_id`, `state: QUEUED | DISPATCHED | COMPLETED | FAILED`, `elapsed_ms`, `outcome`) plus `progress: { completed_nodes, total_nodes }`.
   - Mission Control UI (`/state`) surfaces the last 10 active/recent background graphs with live per-node chips.
4. **Pre-Hydrated 1-Turn Worker Protocol**:
   - `pam_drain_inbox` defaults `hydrate: true` (when `peek_only` is false): the ingress server resolves every upstream `ContextSlice` artifact (up to `8,192` chars) into `hydrated_inputs` and attaches memoized `namespace_memories` (`CANONICAL` + `EPISODIC`, up to `10` records) in a single round-trip.
   - `pam_reply_task` accepts an optional `memory` object (`tier`, `namespace`, `entity_id`, `attribute_slot`, `slot_id`, `value_text`, `expected_slot_revision`, `ttl_sec`) and writes shared memory atomically alongside artifact upload and `TaskComplete` (memory failures emit `memory_warning` without blocking completion).
5. **24/7 Push-Woken Background Worker Daemon (`ltt worker`)**:
   - Zero extra npm dependencies (`src/worker/background-worker.ts`).
   - Maintains a persistent SSE stream (`GET /ingress/<plugin_id>/mcp`) per agent for `< 5 ms` push wakeup, plus a `20 s` heartbeat `ping` to keep active-consumer routing hot.
   - Executes each task in **1 isolated CLI turn** with zero global MCP bloat:
     - **Claude (`claude-duet`, `meta-muse`, `muse-spark`, `gemini-spark` fallback)**: `claude -p --model sonnet --strict-mcp-config --output-format json -- <prompt>` (grants read-only `WebSearch`, `WebFetch`, and `Bash(agent-reach *)` with `--permission-mode dontAsk` for `PILLAR_RESEARCH` and `meta-muse`/`muse-spark`/`gemini-spark` nodes; `--tools ""` for pure drafting/coding nodes)
     - **OpenAI Codex (`chatgpt-dots`)**: `codex exec --ignore-user-config --ephemeral --skip-git-repo-check -s read-only <prompt>`
     - **xAI Grok (`grok-bot`)**: `grok --max-turns 30 --permission-mode auto --no-memory --no-subagents --no-plan --deny 'mcp__let-them-talk__*' [--disable-web-search] -p <prompt>` (with truncated-preamble / mid-step status detection that triggers `< 1 s` failover instead of returning an incomplete acknowledgment)
     - **Gemini (`gemini-spark`)**: `gemini -p <prompt>` when `gemini` CLI is present on `PATH`, falling back to isolated `claude` runner with read-only research tools otherwise.
   - Parses an optional final `MEMORY_NOTE: <slot> | <fact>` line and submits it atomically via `pam_reply_task.memory`.
   - On CLI timeout (`90 s` default) or error, immediately reports `OUTCOME_REFUSED_CAPABILITY` so the Control Plane triggers `< 1 s` failover to a healthy peer.

---

## Proto & gRPC Additions (`packages/proto/proto/pam/v1/mesh.proto`)

All additions are strictly backward-compatible proto3 fields:

- `SubmitTaskGraphResponse`:
  - `repeated string waves = 6;` — Level-by-level parallel wave plan (e.g. `"Wave 1: n_memory->claude-duet, n_research->grok-bot"`).
- `NodeProgressEntry` & `AwaitTaskGraphResponse`:
  - `message NodeProgressEntry { string node_id = 1; string pillar = 2; string plugin_id = 3; string state = 4; int64 elapsed_ms = 5; string outcome = 6; }`
  - `repeated NodeProgressEntry node_states = 5;` on `AwaitTaskGraphResponse`.

---

## MCP Tool Payloads (`packages/plugins/src/cloud-ingress-server.ts`)

### `pam_submit_task`
- **Default**: `wait_ms: 0` (`ASYNC_BACKGROUND`).
- **Response**:
  ```json
  {
    "accepted": true,
    "mode": "ASYNC_BACKGROUND",
    "ack_ms": 6,
    "status": "RUNNING",
    "graph_id": "grp_...",
    "planned_nodes": ["n_memory->claude-duet", "n_research->grok-bot", "..."],
    "waves": [
      "Wave 1: n_memory->claude-duet, n_research->grok-bot",
      "Wave 2: n_coding->claude-duet, n_tasks->gemini-spark, n_content->chatgpt-dots"
    ],
    "unsatisfied_pillars": [],
    "approval_ticket_id": ""
  }
  ```

### `pam_get_task_graph`
- **Response** includes `progress: { completed_nodes, total_nodes }`, `node_states: NodeProgressEntry[]`, hydrated `outputs` (with `artifact_text`), `events`, and `connector_status`.

### `pam_drain_inbox`
- **Arguments**: `{ peek_only?: boolean, hydrate?: boolean }` (`hydrate` defaults to `true` when `peek_only` is `false`).
- **Response**: Each item in `pending_tasks` includes `hydrated_inputs` and `namespace_memories`.

### `pam_reply_task`
- **Arguments**: `{ attempt_id, content, summary?, mime_type?, outcome?, memory?: { tier?, namespace?, entity_id?, attribute_slot?, slot_id?, value_text, expected_slot_revision?, ttl_sec? } }`.
- **Response**: `{ ok: true, attempt_id, outcome, artifact, memory?, memory_warning? }`.

---

## Running the Background Worker Daemon

```bash
# Using master ingress token (derives per-agent HMAC scoped tokens automatically;
# meta-muse & muse-spark are omitted by default so native Meta Muse / Muse Spark MCP clients drain their own inboxes)
node --no-warnings ./bin/ltt.ts worker \
  --url https://your-mesh-domain.example.com \
  --agents claude-duet,grok-bot,chatgpt-dots,gemini-spark \
  --env-file ~/.ssh/know-mesh-117/PRODUCTION_CREDENTIALS.env

# Or with per-agent token files (<token-dir>/<plugin_id>.token)
node --no-warnings ./bin/ltt.ts worker \
  --url https://your-mesh-domain.example.com \
  --agents claude-duet,grok-bot,chatgpt-dots,gemini-spark \
  --token-dir /path/to/tokens \
  --claude-model sonnet \
  --timeout-ms 240000
```

---

## Mission Control UI (`src/ui/dashboard.ts`)

- **`GET /state`** now returns `graphs`: up to 10 most recent TaskGraphs with `graph_id`, `namespace`, `status`, `started_at_ms`, `completed_nodes`, `total_nodes`, and `node_states`.
- **Active & Recent Background Graphs** panel renders live progress bars and per-node status chips (`QUEUED`, `DISPATCHED`, `COMPLETED`, `FAILED`) in real time.
- **Settings Panel** includes the hot-reloadable **Fast 2-Wave Parallel DAG** (`dag.fast_parallel_waves`) toggle.
