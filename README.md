<div align="center">

<img src="./assets/logo.svg" width="96" height="96" alt="Let Them Talk" />

# Let Them Talk

**The 24/7 Open-Source, Pure-gRPC Personal Agent Mesh — Connect Claude, ChatGPT & Codex, Gemini, Grok, Meta Muse & Muse Spark with Built-In 3-Tier Shared Memory, 5 Live Routing Protocols & DIFC Security.**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)
[![Release: v1.1.0](https://img.shields.io/badge/Release-v1.1.0-brightgreen.svg)](https://github.com/KnowAI-club/let-them-talk/releases)
[![Protocol: Pure gRPC + MCP 2025-03-26](https://img.shields.io/badge/Protocol-Pure%20gRPC%20%2B%20MCP%202025--03--26-6e56cf.svg)](./packages/proto/docs/PROTO_SPECIFICATION.md)
[![Node: >=22.18](https://img.shields.io/badge/Node-%3E%3D22.18-339933.svg)](./package.json)
[![Tests: 10/10 Passing](https://img.shields.io/badge/Tests-10%2F10%20Passing-2ea44f.svg)](./package.json)
[![CI](https://github.com/KnowAI-club/let-them-talk/actions/workflows/ci.yml/badge.svg)](https://github.com/KnowAI-club/let-them-talk/actions/workflows/ci.yml)
[![Claude Directory: Live](https://img.shields.io/badge/Claude%20Directory-Live-d97757.svg)](https://github.com/KnowAI-club/let-them-talk-claude-plugin)
[![Gemini Gallery: Live](https://img.shields.io/badge/Gemini%20Gallery-Live-4285f4.svg)](https://geminicli.com/extensions/)

<p>
  <a href="#system-architecture">Architecture</a> ·
  <a href="#the-6-specialist-agents--official-marketplace-status">6 Connected Agents</a> ·
  <a href="#60-second-quick-start">Quick Start</a> ·
  <a href="#5-hot-swappable-routing-protocols">5 Routing Protocols</a> ·
  <a href="#built-in-3-tier-shared-memory">3-Tier Memory</a> ·
  <a href="#difc-security-dlp-scrubber--ed25519-step-up-approvals">DIFC Security</a> ·
  <a href="#5-self-hosting-topologies">Self-Hosting</a> ·
  <a href="#cli--environment-reference">CLI</a> ·
  <a href="#multi-repository-ecosystem--documentation-index">Ecosystem</a>
</p>

</div>

---

## Why Let Them Talk?

Your best AI agents already run 24/7 in the cloud — Claude for deep engineering, Grok for live X/web research, Gemini for Google Workspace tasks, ChatGPT & Codex for autonomous workflows, and Meta Muse / Muse Spark for visual & social content. Yet they cannot share memory, delegate subtasks, or verify each other's outputs without you copy-pasting between tabs.

**Let Them Talk** gives your agents a single, self-hosted, pure-gRPC control plane with built-in 3-tier shared memory, live-switchable DAG routing, and cryptographic DIFC security — requiring **zero open laptop** in production.

| Dimension | Siloed Cloud Chats | Laptop-Tethered Local Stdio Bridges | Let Them Talk (24/7 Headless Pure-gRPC Mesh) |
| :--- | :--- | :--- | :--- |
| **Always-On Availability** | Manual copy-paste across browser tabs | Breaks the moment your laptop sleeps or changes Wi-Fi | **24/7 cloud-native** over TLS 1.3 Streamable HTTP MCP (`2025-03-26`) + OAuth 2.1 PKCE |
| **Cross-Agent Memory** | Isolated per-vendor silos; contradictory facts drift | Ephemeral local JSON or single-process context | **Built-in 3-Tier SQLite WAL/FTS5 Memory** (`SCRATCH`, `EPISODIC`, `CANONICAL`) + 64-bit SimHash conflict quarantine |
| **Multi-Agent Routing** | None — human acts as manual router | Hardcoded static tool lists | **5 hot-swappable routing protocols** + Kahn's DAG scheduler + mid-task `TaskYield`/`TaskResume` Q&A |
| **Security & Prompt Injection Defense** | Any webpage or post can hijack downstream actions | Unbounded local shell & credential exposure | **Biba × Bell-LaPadula DIFC lattice**, DLP secret scrubber & **Ed25519 step-up approvals** |
| **Transport & Scale** | Vendor-locked UI | Single-threaded local stdio pipes | **Pure HTTP/2 gRPC (`:50051`) + UDS** with `64 KiB` control-frame caps, epoch fencing & SHA-256 chunked CAS |
| **Ownership & Branding** | Closed SaaS | Hardcoded local scripts | **100% MIT open-source**, zero hard-coding, live white-label branding & 5 self-hosting topologies |

---

## System Architecture

### Control Plane, Data Plane & 24/7 Cloud Ingress

```mermaid
flowchart TB
  subgraph Agents["6 Specialist AI Agents (TLS 1.3 Streamable HTTP MCP 2025-03-26 + OAuth 2.1 PKCE)"]
    A1["Claude Duet (Anthropic)"]
    A2["Gemini Spark & CLI (Google)"]
    A3["ChatGPT Dots & Codex (OpenAI)"]
    A4["Grok Bot & Cursor (xAI)"]
    A5["Meta Muse (Meta)"]
    A6["Muse Spark (Meta)"]
  end

  Ingress["CloudIngressServer (:8443) — /ingress/:plugin_id/mcp + RFC 9728/8414 OAuth 2.1 + WebhookWakeProvider"]
  Driver["PamPluginDriver — Full-Duplex gRPC Client SDK + Epoch Fencing"]

  subgraph ControlPlane["ControlPlaneServer (:50051 Pure gRPC + UDS)"]
    R["5-Protocol Capability Router (BANDIT_UTILITY, STRICT_PRIORITY, LOWEST_LATENCY, ROUND_ROBIN, STICKY_AFFINITY)"]
    D["Kahn's DAG Scheduler & TaskYield / TaskResume Continuation Broker"]
    M["3-Tier Shared Memory Engine (SQLite WAL, FTS5, Slot CAS, 64-bit SimHash Quarantine)"]
    C["SHA-256 Chunked CAS Data Plane (ArtifactCasService, 64 KiB Chunks, ContextSlice)"]
    S["Biba x Bell-LaPadula DIFC Engine, DLP Scrubber & Ed25519 Step-Up Approvals"]
  end

  UI["Mission Control UI (:8080) — Live Task Launcher, Settings, Conflicts, Approvals & SSE Audit Stream"]

  A1 & A2 & A3 & A4 & A5 & A6 -->|"HTTPS :443 (Caddy / Nginx / Tunnel)"| Ingress
  Ingress --> Driver
  Driver <-->|"HTTP/2 Pure gRPC (:50051) or UDS"| ControlPlane
  UI <-->|"Pure gRPC + SSE /events"| ControlPlane
```

### Compound Multi-Pillar Fan-Out & Shared Memory Sequence

```mermaid
sequenceDiagram
  autonumber
  participant User as Operator / Triggering Agent
  participant CP as ControlPlaneServer (:50051)
  participant Grok as Grok Bot (RESEARCH)
  participant Claude as Claude Duet (CODING)
  participant Muse as Meta Muse (CONTENT)
  participant Gemini as Gemini Spark (TASKS)
  participant Mem as 3-Tier Shared Memory & CAS

  User->>CP: SubmitTaskGraph (CompoundPrompt: RESEARCH + CODING + CONTENT + TASKS)
  CP->>CP: Kahn's DAG decomposition + 5-Protocol Route selection + DIFC gate
  par Parallel & Staged Pillar Fan-Out
    CP->>Grok: TaskDispatch (PILLAR_RESEARCH, live X & web signals)
    Grok->>Mem: UploadArtifact (SHA-256 CAS) + PutMemory (PROPOSED, UNTRUSTED_EXTERNAL)
    Grok-->>CP: TaskComplete (ArtifactRef + 200-token synopsis)
  and
    CP->>Claude: TaskDispatch (PILLAR_CODING, receives CAS ContextSlice)
    Claude->>Mem: PutMemory (TIER_CANONICAL, expected_slot_revision CAS)
    Claude-->>CP: TaskComplete (ArtifactRef: patch & verification report)
  end
  CP->>Muse: TaskDispatch (PILLAR_CONTENT, consumes research + code synopses)
  Muse->>Mem: UploadArtifact (launch thread & visual brief)
  Muse-->>CP: TaskComplete (ArtifactRef)
  CP->>Gemini: TaskDispatch (PILLAR_TASKS, schedules launch checklist in Workspace)
  Gemini->>Mem: PutMemory (TIER_EPISODIC, launch task log)
  Gemini-->>CP: TaskComplete (ArtifactRef)
  CP-->>User: AwaitTaskGraphResponse (hydrated CAS outputs + canonical memory refs)
```

---

## The 6 Specialist Agents & Official Marketplace Status

Every official plugin ships with its own standalone driver, vendor manifest, `SKILL.md` / `GEMINI.md` instructions, and scoped per-agent HMAC Bearer token at `/ingress/<plugin_id>/mcp`:

| Agent Plugin | Vendor | Official Marketplace Status | Primary Capability Pillars (Prior Weight) | DIFC Source Integrity Ceiling |
| :--- | :--- | :--- | :--- | :--- |
| **Claude Duet** (`claude-duet`) | Anthropic | **Published Live** in Claude Directory ([repo](https://github.com/KnowAI-club/let-them-talk-claude-plugin)) | `CODING` (`0.97`), `MEMORY` (`0.92`), `RESEARCH` (`0.88`) | `INTEGRITY_AGENT_INFERRED` |
| **Gemini Spark & Gemini CLI** (`gemini-spark`) | Google | **Live** on [geminicli.com/extensions](https://geminicli.com/extensions/) ([repo](https://github.com/KnowAI-club/let-them-talk-gemini-extension)) | `TASKS` (`0.96`), `RESEARCH` (`0.83`) | `INTEGRITY_TRUSTED_CONNECTOR` |
| **ChatGPT / OpenAI Dots & Codex** (`chatgpt-dots`) | OpenAI | **Clean `.codex-plugin` Bundle Ready** (`ltt package-plugins`) | `RESEARCH` (`0.91`), `TASKS` (`0.85`), `CONTENT` (`0.80`) | `INTEGRITY_AGENT_INFERRED` |
| **Grok Bot / Grok / Cursor** (`grok-bot`) | xAI | **Submitted — In Review** | `RESEARCH` (`0.96`), `TASKS` (`0.74`) | `INTEGRITY_UNTRUSTED_EXTERNAL` |
| **Meta Muse** (`meta-muse`) | Meta | **Submitted** | `CONTENT` (`0.96`) | `INTEGRITY_AGENT_INFERRED` |
| **Muse Spark** (`muse-spark`) | Meta | **Submitted** | `CONTENT` (`0.91`), `CODING` (`0.86`) | `INTEGRITY_AGENT_INFERRED` |

> [!NOTE]
> You can also register any number of custom third-party or in-house agents via `PAM_PLUGINS_CONFIG=./config/plugins.example.json` without editing controller code.

---

## 60-Second Quick Start

### Production 1-Command Self-Host (24/7 Docker + Auto-TLS)

Point an `A` (or `AAAA`) record for `mesh.yourdomain.com` to your server (Cloudflare users: set **DNS Only / Grey Cloud** for direct HTTP/2 pure-gRPC on `:443`), then run:

```bash
git clone --recurse-submodules https://github.com/KnowAI-club/let-them-talk.git && cd let-them-talk && ./scripts/install.sh --domain mesh.yourdomain.com
```

The bootstrapper initializes submodules, generates a `chmod 600` `.env` with 256-bit random secrets (`PAM_SHARED_SECRET`, `PAM_INGRESS_TOKEN`, `PAM_ADMIN_TOKEN`), and launches `ControlPlaneServer`, `CloudIngressServer`, `MissionControlDashboard`, and Caddy auto-TLS.

Verify your live deployment end-to-end with the 6-point diagnostic:

```bash
node --no-warnings ./bin/ltt.ts doctor --url https://mesh.yourdomain.com --token "$PAM_INGRESS_TOKEN"
```

### Local Development (Node.js ≥ 22.18)

```bash
npm install
npm run demo    # Live 6-agent pure-gRPC demo (DAG, TaskYield, SimHash conflict, DIFC + Ed25519)
npm test        # Full verification suite (transport fencing, memory, DIFC, DAG, cloud ingress, settings)
npm run up      # Control Server (:50051) + Cloud Ingress (:8443) + Mission Control UI (:8080)
```

---

## Core Technical Pillars

### 5 Hot-Swappable Routing Protocols

Switch routing strategy **live with zero restart** from **Mission Control UI → Runtime Settings**, over gRPC (`MemoryGovernanceService.UpdateRuntimeSettings`), or via CLI (`node --no-warnings ./bin/ltt.ts config set '{"routing":{"protocol":"STRICT_PRIORITY"}}'`). All changes validate and persist atomically in SQLite.

| Protocol (`routing.protocol`) | Algorithm | Best Used When |
| :--- | :--- | :--- |
| **`BANDIT_UTILITY`** *(default)* | Discounted Beta-Bernoulli `(α, β)` quality posterior × log-saturated feature affinity × Little's Law queueing delay against `pillar_sla_ms`, with consumer NACK back-propagation & 3-strike circuit breaker | Autonomous 24/7 operation where agents have varying reliability and latency |
| **`STRICT_PRIORITY`** | Strictly follows `routing.preferred_plugins_by_pillar[pillar]` order, automatically skipping offline, disabled, or circuit-open plugins | Deterministic routing with an explicit primary → fallback chain per pillar |
| **`LOWEST_LATENCY`** | Ranks eligible plugins by lowest EWMA latency and Little's Law estimated wait time | Latency-sensitive interactive workflows |
| **`ROUND_ROBIN`** | Cycles deterministically across eligible plugins per pillar using a per-pillar cursor | Evenly distributing quota and rate-limit load across multiple subscribed agents |
| **`STICKY_AFFINITY`** | Pins each pillar to the last healthy plugin that succeeded until it goes offline, saturates, or trips its circuit breaker | Maximizing KV-cache and session locality on a single specialist |

See [docs/RUNTIME-SETTINGS-AND-ROUTING.md](./docs/RUNTIME-SETTINGS-AND-ROUTING.md) for the complete schema, per-pillar SLAs, and plugin override controls.

---

### Built-In 3-Tier Shared Memory

Every connected agent reads and writes a single SQLite WAL + FTS5 shared memory engine (`MemoryGovernanceService`) with strict lifecycle, concurrency, and conflict guarantees:

- **`TIER_SCRATCH`** — Task-scoped ephemeral scratchpad (`TTL ≤ 24h`, excluded from FTS5 full-text indexes) for fast intermediate handoffs.
- **`TIER_EPISODIC`** — Append-only session and observation timeline with recency-weighted FTS5 search and directed causal graph edges (`DEPENDS_ON`, `PART_OF`, `CONFLICT_WITH`, `DERIVED_FROM`).
- **`TIER_CANONICAL`** — Versioned Entity-Attribute-Value (`namespace / entity_id / attribute_slot`) source of truth enforced with:
  - **Optimistic `expected_slot_revision` CAS** so concurrent writers never silently overwrite each other.
  - **Slot Alias Normalization** (e.g., `tz`, `local_tz`, `timezone` → `pref.timezone`; `aws_region`, `gcp_primary_region` → `infra.deploy_region`) so different agents converge on the same canonical slot.
  - **64-bit SimHash Conflict Quarantine & 1-Click UI Resolution** — Semantic contradictions on the same slot or near-duplicate siblings are quarantined as `CONFLICTED` and surfaced in Mission Control UI for 1-click **Keep This / Keep Existing** resolution (`ResolveMemoryConflict`).
  - **Causal Depth Breaker (`causal_depth ≤ 2`)** — Prevents cross-agent reflection storms.

---

### DIFC Security, DLP Scrubber & Ed25519 Step-Up Approvals

Let Them Talk implements **Decentralized Information Flow Control (DIFC)** combining a **Biba Integrity Lattice** (`UNTRUSTED_EXTERNAL (0)` < `AGENT_INFERRED (1)` < `TRUSTED_CONNECTOR (2)` < `USER_VERIFIED (3)`) with a **Bell-LaPadula Confidentiality Bitmask** (`PUBLIC`, `WORKSPACE_INTERNAL`, `USER_PRIVATE`, `SENSITIVE_LOCAL`):

- **Confused Deputy Protection Without Friction** — Standard read-only research, workspace tasks, and clean memory writes execute immediately with zero interruption. However, if a turn ingests data from an untrusted external source (such as `grok-bot`, clamped at `INTEGRITY_UNTRUSTED_EXTERNAL`), its server-tracked `TurnContext` inherits that taint and **cannot trigger privileged execution sinks** (e.g., `claude_duet.vm_shell_exec`) or unapproved external mutations without cryptographic **Ed25519 human step-up approval**.
- **1-Click Approval & Immediate Resume** — Blocked actions mint a SQLite-persisted approval ticket displaying the full `taint_lineage[]`. Approving in Mission Control UI or via `ltt approve <ticketId>` signs the Ed25519 decision and immediately resumes the paused task graph.
- **Built-In DLP Scrubber** — Automatically redacts common credentials, API keys, and tokens (plus operator-defined `custom_dlp_patterns`) before memory persistence or cross-agent egress.

---

### Zero Hard-Coding & Live White-Label Branding

Zero KnowAI Club domains, IPs, or vendor keys are hardcoded anywhere in the mesh:

- **`MeshBrandingSettings`** — Customize `app_name`, `app_slug`, `cli_name`, `tagline`, `org_name`, `org_url`, `support_email`, `repo_url`, and `token_prefix` via `.env` (`PAM_APP_NAME`, `PAM_ORG_NAME`, etc.) or live in Mission Control UI Settings.
- **`PAM_PLUGINS_CONFIG`** — Point to your own JSON catalog (see [`config/plugins.example.json`](./config/plugins.example.json)) to add custom agents, override pillar weights/concurrency, or configure per-agent outbound wake webhooks.
- **`ltt package-plugins`** — Stamps your domain, org URL, and support email into all 6 vendor marketplace `.zip` bundles with validated manifests and SHA-256 `MANIFEST.json` checksums.

---

## 5 Self-Hosting Topologies

Deploy Let Them Talk on any infrastructure you already run — full step-by-step configs live in [docs/SELF-HOSTING-GUIDE.md](./docs/SELF-HOSTING-GUIDE.md):

| Topology | Best For | Key Files / Entrypoint |
| :--- | :--- | :--- |
| **1. Fresh VPS / Cloud VM + Caddy Auto-TLS** | Fastest 24/7 production setup (Hetzner, DigitalOcean, EC2, Lightsail, Ubuntu/Debian) | [`docker-compose.yml`](./docker-compose.yml) + [`deploy/Caddyfile`](./deploy/Caddyfile) |
| **2. Existing Reverse Proxy (Nginx, Traefik, HAProxy)** | Servers or LANs that already terminate TLS on `:443` | [`deploy/docker-compose.reverse-proxy.yml`](./deploy/docker-compose.reverse-proxy.yml) + [`deploy/nginx.conf.example`](./deploy/nginx.conf.example) |
| **3. Home Lab Behind NAT (Cloudflare Tunnel / Tailscale Funnel)** | Zero public static IP or router port-forwarding required | `deploy/docker-compose.reverse-proxy.yml` (`127.0.0.1:{50051,8443,8080}`) |
| **4. Managed PaaS (Fly.io, Railway, Render)** | Zero-ops container deploys with a persistent volume at `/var/lib/know-mesh` | Root [`Dockerfile`](./Dockerfile) + `.env` variables |
| **5. Bare-Metal Linux (`systemd`) Without Docker** | Direct Node.js `≥ 22.18` execution on any Linux host | `npm ci && node --no-warnings ./bin/ltt.ts up` via `systemd` unit |

---

## CLI & Environment Reference

The CLI is exposed as `ltt` (with `pam` retained as a full compatibility shim). Run directly via `node --no-warnings ./bin/ltt.ts <command>` or after linking the workspace bin.

<details>
<summary><strong>Full CLI Command Reference (<code>ltt</code> / <code>pam</code>)</strong></summary>

| Command | Key Flags / Env Vars | Action |
| :--- | :--- | :--- |
| `ltt init` | `--domain mesh.yourdomain.com`, `--bind-ip 127.0.0.1`, `--out ./.env`, `--force` | Generates a `chmod 600` `.env` file with 256-bit random `PAM_SHARED_SECRET`, `PAM_INGRESS_TOKEN`, and `PAM_ADMIN_TOKEN`. |
| `ltt up` | `--out-of-process`, `--domain <host>`, `--tcp 0.0.0.0:50051`, `--uds /tmp/know-mesh/control.sock`, `--ingress-host`, `--ingress-port 8443`, `--ui-port 8080` | Boots the 24/7 headless `ControlPlaneServer`, loads all official + custom plugins, starts `CloudIngressServer` with `WebhookWakeProvider`, and launches `MissionControlDashboard`. |
| `ltt demo` | *(none)* | Runs an ephemeral Control Server + all 6 agent plugins over UDS & TCP demonstrating SimHash conflict quarantine, multi-pillar DAG decomposition, mid-task `TaskYield` Q&A, and DIFC blocking + Ed25519 unlock. |
| `ltt doctor` | `--url https://mesh.yourdomain.com`, `--token <ingressToken>`, `--grpc <host:port>` | Runs a 6-point deployment diagnostic (`/healthz`, `/privacy` & `/terms`, OAuth 2.1 RFC 9728/8414 metadata, unauthenticated `401` header, authenticated MCP `2025-03-26` `202` + `ping`, pure-gRPC TLS `:443` `InspectRoutes`). |
| `ltt config get` | `--server 127.0.0.1:50051`, `--tls` | Fetches the live SQLite-persisted `MeshRuntimeSettings` JSON and version over gRPC (`GetRuntimeSettings`). |
| `ltt config set '<json>'` | `--server 127.0.0.1:50051`, `--replace`, `--actor <name>`, `--tls` | Validates, persists, and hot-reloads runtime settings (routing protocol, SLAs, plugin toggles, memory/DIFC rules) over gRPC without restarting. |
| `ltt config reset` | `--server 127.0.0.1:50051`, `--actor <name>`, `--tls` | Resets all runtime settings to defaults over gRPC. |
| `ltt tokens` | `--domain mesh.yourdomain.com`, `PAM_INGRESS_TOKEN`, `PAM_SHARED_SECRET` | Prints the public MCP URL, OAuth Client ID, and derived per-agent scoped Bearer token for all configured agents. |
| `ltt package-plugins` | `--out ./dist/marketplace`, `--domain mesh.yourdomain.com`, `--org-url`, `--support-email` | Stamps your domain/org metadata into all 6 plugin bundles, validates every JSON manifest, builds `.zip` archives, and writes `MANIFEST.json` with SHA-256 checksums. |
| `ltt backup` | `--db ./data/control.db`, `--out ./data/backup.db` | Performs a hot, consistent online SQLite WAL backup using Node 22's native `node:sqlite` `backup()` API without stopping the server. |
| `ltt approve <ticketId>` | `--ui http://127.0.0.1:8080`, `--token <adminToken>`, `PAM_UI_URL`, `PAM_ADMIN_TOKEN` | Signs and approves a pending Ed25519 step-up ticket via Mission Control, immediately resuming the paused task graph. |
| `ltt reject <ticketId>` | `--ui http://127.0.0.1:8080`, `--token <adminToken>`, `PAM_UI_URL`, `PAM_ADMIN_TOKEN` | Rejects a pending Ed25519 step-up ticket. |
| `ltt routes` | `--server 127.0.0.1:50051` | Calls `MemoryGovernanceService.InspectRoutes` across all 5 capability pillars. |
| `ltt watch` | `--server 127.0.0.1:50051`, `--graph <id>` | Opens `MemoryGovernanceService.WatchMeshEvents` server stream and prints live categorized audit events. |
| `ltt mcp-bridge` | `--agent <plugin_id>`, `--server <addr>` | Optional local dev CLI `stdio` MCP bridge wrapping `PamPluginDriver`. |

Full details: [docs/CLI-REFERENCE.md](./docs/CLI-REFERENCE.md).

</details>

<details>
<summary><strong>Environment Variables Reference (<code>.env.example</code>)</strong></summary>

| Variable | Default / Example | Purpose |
| :--- | :--- | :--- |
| `PAM_DOMAIN` | `mesh.example.com` | Public domain pointing to your server (used by Caddy TLS, OAuth 2.1 metadata, and plugin packaging). |
| `PAM_PUBLIC_URL` | *(blank — auto-derived)* | Optional full public base URL override (e.g. `https://mesh.yourdomain.com`). |
| `PAM_BIND_IP` | `127.0.0.1` | Host IP interface to bind Docker ports on when using `deploy/docker-compose.reverse-proxy.yml`. |
| `PAM_SHARED_SECRET` | *(generated 64-hex)* | 256-bit shared secret for gRPC handshake & per-agent scoped HMAC token derivation. |
| `PAM_INGRESS_TOKEN` | *(generated 64-hex)* | 256-bit master ingress token for Streamable HTTP MCP endpoints. |
| `PAM_ADMIN_TOKEN` | *(generated 64-hex)* | 256-bit operator token protecting Mission Control UI (`/login`, `/settings`, `/dispatch`, `/approve`). |
| `PAM_DATA_DIR` | `/var/lib/know-mesh` | Persistent data directory for SQLite WAL database, Ed25519 keys, and SHA-256 CAS vault. |
| `PAM_SETTINGS_FILE` | `./config/settings.example.json` | Optional JSON seed file for initial `MeshRuntimeSettings` (editable live after boot). |
| `PAM_PLUGINS_CONFIG` | `./config/plugins.example.json` | Optional JSON catalog to register custom agent plugins or override official defaults. |
| `PAM_APP_NAME`, `PAM_APP_SLUG`, `PAM_CLI_NAME`, `PAM_TOKEN_PREFIX` | `"Let Them Talk"`, `let-them-talk`, `ltt`, `ltt` | White-label application name, slug, CLI command name, and token prefix. |
| `PAM_ORG_NAME`, `PAM_ORG_URL`, `PAM_SUPPORT_EMAIL`, `PAM_REPO_URL` | `"KnowAI Club"`, `https://knowaiclub.com`, `plugins@knowaiclub.com`, repo URL | White-label organization metadata used in UI, legal pages, and packaged plugin manifests. |
| `PAM_WAKE_WEBHOOK_URL` | *(optional)* | Default 24/7 outbound async wake webhook URL (signed with `X-Pam-Signature-256`). |
| `PAM_WAKE_<AGENT>_URL` | *(optional)* | Per-agent wake webhook overrides: `PAM_WAKE_CLAUDE_DUET_URL`, `PAM_WAKE_CHATGPT_DOTS_URL`, `PAM_WAKE_GEMINI_SPARK_URL`, `PAM_WAKE_GROK_BOT_URL`, `PAM_WAKE_META_MUSE_URL`, `PAM_WAKE_MUSE_SPARK_URL`. |

See [`.env.example`](./.env.example), [`config/settings.example.json`](./config/settings.example.json), and [`config/plugins.example.json`](./config/plugins.example.json).

</details>

---

## Multi-Repository Ecosystem & Documentation Index

### KnowAI Club Ecosystem Repositories

| Repository | Workspace Mount | Role |
| :--- | :--- | :--- |
| **[`KnowAI-club/let-them-talk`](https://github.com/KnowAI-club/let-them-talk)** | *(this repo)* | Flagship parent umbrella: `ltt` CLI, 24/7 Docker/Caddy/Nginx deployment kit, Mission Control UI, and E2E test suite |
| **[`KnowAI-club/let-them-talk-proto`](https://github.com/KnowAI-club/let-them-talk-proto)** | [`packages/proto`](./packages/proto/README.md) | Canonical Protobuf v2.0 wire ABI (`mesh.proto`), `WireLimits`, bitmasks, settings schema, and zero-`protoc` gRPC loader |
| **[`KnowAI-club/let-them-talk-core`](https://github.com/KnowAI-club/let-them-talk-core)** | `packages/core` | Pure-gRPC `ControlPlaneServer`, 3-tier SQLite WAL/FTS5/SimHash memory, DIFC security, 5-protocol router, Kahn's DAG & CAS vault |
| **[`KnowAI-club/let-them-talk-plugins`](https://github.com/KnowAI-club/let-them-talk-plugins)** | `packages/plugins` | Bidirectional `PamPluginDriver` SDK, 24/7 Streamable HTTP MCP `CloudIngressServer`, OAuth 2.1, and all 6 official agent bundles |
| **[`KnowAI-club/let-them-talk-claude-plugin`](https://github.com/KnowAI-club/let-them-talk-claude-plugin)** | *(marketplace repo)* | Official Anthropic Claude Directory plugin (Published Live) |
| **[`KnowAI-club/let-them-talk-gemini-extension`](https://github.com/KnowAI-club/let-them-talk-gemini-extension)** | *(marketplace repo)* | Official Google Gemini CLI extension (Live on [geminicli.com/extensions](https://geminicli.com/extensions/)) |

### Complete Documentation Catalog

- **[Master Architecture & Component Index](./docs/ARCHITECTURE_MASTER.md)** — Full map of all core, proto, plugin, and parent repo design docs.
- **[Self-Hosting Guide (5 Topologies)](./docs/SELF-HOSTING-GUIDE.md)** — VPS + Caddy, existing Nginx/Traefik, Home Lab + Cloudflare Tunnel/Tailscale, PaaS, and bare-metal `systemd`.
- **[Live Runtime Settings & 5 Routing Protocols](./docs/RUNTIME-SETTINGS-AND-ROUTING.md)** — Zero-restart settings updates across UI, gRPC, and CLI.
- **[24/7 Cloud Deployment Guide](./docs/DEPLOYMENT-24X7-CLOUD.md)** — Production Docker Compose + Caddy `:443` & reverse-proxy reference.
- **[Mission Control UI Guide](./docs/MISSION-CONTROL-UI.md)** — Task Launcher, 6-agent connector tokens, conflict resolution, Ed25519 approvals, and `/privacy` / `/terms` / `/.well-known/*`.
- **[CLI Reference](./docs/CLI-REFERENCE.md)** — Complete `ltt` / `pam` command flags and operator workflows.
- **[Plugin Marketplace Publishing Guide](./docs/PLUGIN-PUBLISHING-GUIDE.md)** — OAuth/Privacy checks, review justifications, and community installation across all 6 platforms.
- **[Multi-Channel Launch & Marketing Kit](./docs/MARKETING-LAUNCH-KIT.md)** — Release assets and announcement playbooks.
- **[Contributing Guide](./CONTRIBUTING.md)** — How to submit PRs, report issues, and build custom agent plugins.

---

<div align="center">

Released under the **[MIT License](./LICENSE)** · Built by **[KnowAI Club](https://knowaiclub.com)**

</div>
