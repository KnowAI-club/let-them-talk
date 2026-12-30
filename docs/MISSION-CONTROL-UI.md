# Component: Mobile & Desktop Mission Control UI (`MissionControlDashboard`)

- **File:** `src/ui/dashboard.ts`
- **CLI Command:** `npm run chat` (`ltt up --with-worker`) for single-command local Chat UI + background worker, or `ltt up --ui-port 8080` for headless control plane + UI.
- **Options:** `{ host?, port?, adminToken?, ingressToken?, publicBaseUrl?, onSettingsChanged? }`
- **Authentication:** Operator endpoints require `PAM_ADMIN_TOKEN` (via `POST /login` `HttpOnly; SameSite=Strict` cookie `pam_admin`, or `Authorization: Bearer <PAM_ADMIN_TOKEN>` header). Public marketplace compliance and OAuth discovery endpoints dynamically infer the deployment origin via `resolvePublicBaseUrl(req, publicBaseUrl)` (no hardcoded domains).

---

## 1. Public Marketplace Compliance & OAuth Discovery Endpoints (Unauthenticated)

| Path | Method | Data Format | Description |
| :--- | :--- | :--- | :--- |
| `/privacy` | `GET` | `text/html` | Let Them Talk Connector Privacy Policy (self-hosted 24/7 user ownership, zero third-party telemetry, DLP secret redaction, DIFC taint isolation, local SQLite/CAS storage, scoped per-agent tokens). |
| `/terms` | `GET` | `text/html` | Let Them Talk Connector Terms of Service (MIT license, human-in-the-loop Ed25519 approval responsibility, operator security, third-party platform compliance). |
| `/.well-known/oauth-protected-resource` | `GET` | `application/json` | RFC 9728 OAuth Protected Resource Metadata delegated to `handleWellKnownAndOAuth()`. |
| `/.well-known/oauth-authorization-server` | `GET` | `application/json` | RFC 8414 OAuth 2.1 Authorization Server Metadata (PKCE S256 + DCR) delegated to `handleWellKnownAndOAuth()`. |
| `/.well-known/openid-configuration` | `GET` | `application/json` | OpenID Discovery mirror for clients expecting OIDC metadata. |

---

## 2. Authentication Endpoints

| Path | Method | Auth | Data Format | Description |
| :--- | :--- | :--- | :--- | :--- |
| `/` | `GET` | Public Login / Authed Console | `text/html` | Renders sign-in page if unauthenticated, or full Mission Control console if authenticated. |
| `/login` | `POST` | JSON `{ "token" }` | `application/json` | Timing-safe verification against `PAM_ADMIN_TOKEN`; sets `HttpOnly; SameSite=Strict` session cookie (`Secure` when `X-Forwarded-Proto: https`). |
| `/logout` | `POST` | None | `application/json` | Clears the `pam_admin` session cookie. |

---

## 3. Authenticated Operator Endpoints (`401` if unauthenticated)

| Path | Method | Payload / Response | Description |
| :--- | :--- | :--- | :--- |
| `/connectors` | `GET` | JSON `{ public_base_url, oauth, privacy_url, terms_url, connectors[] }` | Lists all 6 official plugins from `OFFICIAL_PLUGIN_CATALOG` with live online status, public MCP URL (`${publicBaseUrl}/ingress/<id>/mcp`), derived per-agent scoped Bearer token (`derivePluginIngressToken`), OAuth client ID, and ready-to-copy JSON config. |
| `/chat/threads` | `GET` | JSON `{ ok, threads[], active_thread_id, messages[], worker_active }` | Lists persistent SQLite chat threads and hydrates active thread messages (including live `node_states` and CAS markdown outputs). |
| `/chat/send` | `POST` | Body `{ thread_id?, message, target_agent?, pillars?, namespace? }` $\rightarrow$ `{ ok, thread_id, user_message, assistant_message }` | Dispatches a multi-turn chat message (carrying up to 6 prior turns via CAS `chat_history` slice) either through the smart specialist router (`auto`) or pinned to a specific agent (`meta-muse`, `grok-bot`, `claude-duet`, etc.). |
| `/chat/threads?thread_id=<id>` | `DELETE` | JSON `{ ok, deleted }` | Deletes a saved chat thread from SQLite. |
| `/dispatch` | `POST` | Body `{ prompt, pillars?, namespace? }` $\rightarrow$ `{ ok, graph_id, planned_nodes, approval_ticket_id? }` | Submits a live `CompoundPrompt` to `ControlPlaneServer` (over gRPC `SubmitTaskGraph`) and returns planned node assignments or an Ed25519 approval ticket if DIFC-gated. |
| `/conflicts/resolve` | `POST` | Body `{ winning_memory_id, losing_memory_id, note? }` $\rightarrow$ `{ ok, record }` | Calls `core.memory.resolveConflict(...)` to promote the winning `MemoryRecord` to `ACTIVE` and mark the losing record `SUPERSEDED`. |
| `/approve/:ticketId/yes\|no` | `POST` | JSON `{ ok, ticketId, approved }` | Calls `core.resumeApprovalFromAdmin(ticketId, approved, note)` (with graceful fallback to `signStepUpTicket` + `resolveTicket`) so paused task graphs resume immediately. |
| `/state` | `GET` | JSON `{ routes, memories, tickets, routing_protocol }` | Returns live routing rankings, active `routing_protocol`, 3-tier Shared Memory records, and pending Ed25519 approval tickets (including `taint_lineage`). |
| `/settings` | `GET` | JSON `{ ok, version, updated_at_ms, updated_by, settings }` | Returns the full SQLite-persisted `MeshRuntimeSettings` snapshot. |
| `/settings` | `PUT` | Body `{ settings, merge?, actor? }` $\rightarrow$ `{ ok, version, settings }` | Validates, persists to SQLite, and hot-reloads routing protocol, per-pillar priorities/SLAs, plugin toggles, memory/DIFC rules, and wake URLs without restarting. |
| `/settings/reset` | `POST` | JSON `{ ok, version, settings }` | Resets all runtime settings to defaults and hot-reloads immediately. |
| `/events` | `GET` | `text/event-stream` | Streams live `MeshAuditEvent` frames with `25s` `: keepalive` comments (`X-Accel-Buffering: no`). |

---

## 4. Built-In Views (Accessible Tab Switcher)

### Tab 1: Agent Chat (Default Landing View)
- **Persistent Multi-Turn Threads:** Stored in SQLite `chat_messages` across reloads; follow-up turns pass up to 6 prior turns as a CAS `chat_history` `ContextSlice` while keeping the current message isolated for connector trigger and DIFC mutation checks.
- **Smart Auto-Routing or Direct Specialist Pinning:** Leave **Talk To** on `Auto (Smart Specialist Router)` to let `BANDIT_UTILITY` allocate `CONTENT`/Instagram to Meta Muse, `RESEARCH` to Grok, `CODING`/`MEMORY` to Claude, and `TASKS` to Gemini — or pin any specialist directly.
- **Inline Ed25519 Step-Up Approvals:** External mutation requests (e.g., `read_write` Instagram publishing) render **Approve & Resume (Ed25519)** / **Reject** buttons directly inside the assistant chat bubble.
- **XSS-Safe Markdown & IME-Safe Composer:** Renders headings, lists, links, and code blocks via safe DOM nodes (`textContent`) with an auto-growing composer (`Enter` to send, `Shift+Enter` for newline).

### Tab 2: Operator Console Panels

1. **Live Task Graph Launcher** — Prompt textarea, multi-pillar checkboxes (`RESEARCH`, `CONTENT`, `MEMORY`, `TASKS`, `CODING`), namespace selector, and instant dispatch result banner.
2. **6-Agent Connector Setup & Copy-Paste Tokens** — Live online/standby status per agent with 1-click **Copy URL**, **Copy Token**, and **Copy JSON** buttons.
3. **Runtime Settings & Routing Protocol** — Live dropdown to switch between `BANDIT_UTILITY`, `STRICT_PRIORITY`, `LOWEST_LATENCY`, `ROUND_ROBIN`, and `STICKY_AFFINITY`; per-pillar priority lists & SLAs; plugin enable/disable checkboxes; router/memory/DIFC toggles; raw JSON editor; and `[Save & Hot-Reload]` / `[Reset Defaults]` buttons.
4. **Pending Ed25519 Step-Up Approvals** — Displays pending tickets with DIFC `taint_lineage` badges and 1-click **Approve (Ed25519)** / **Reject** buttons that immediately resume paused graphs.
5. **3-Tier Shared Memory & Conflict Resolution** — Displays `CANONICAL` and `EPISODIC` records with 1-click **Keep This** / **Keep Existing** buttons on `CONFLICTED` pairs.
6. **Capability Routes** — Real-time route rankings and active protocol badge per pillar across all connected agents.
7. **Live gRPC Event Stream** — Auto-scrolling SSE audit log with timestamps and category badges.
