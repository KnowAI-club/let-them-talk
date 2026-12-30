# Platform Connector Engine

Let Them Talk decouples **AI Agents** (`claude-duet`, `chatgpt-dots`, `gemini-spark`, `grok-bot`, `meta-muse`, `muse-spark`) from **External Platform Connectors** (`instagram`, `browser`, `x-twitter`, `reddit`, `youtube`, `github`, and arbitrary custom `mcp-stdio` / `mcp-http` servers).

Any connector can be enabled, disabled, bound to any subset of agents, switched between `read_only` and `read_write`, and reconfigured **live without restarting** via Mission Control UI, the `ltt connector` CLI, or `PUT /settings`.

---

## 1. Architecture Overview

1. **Declarative Registry (`settings.connectors`):** Stored in SQLite `mesh_settings` alongside routing, memory, and DIFC settings. Six built-in presets (`instagram`, `browser`, `x-twitter`, `reddit`, `youtube`, `github`) ship disabled by default.
2. **Encrypted Secret Vault (`connector_secrets`):** Write-only AES-256-GCM SQLite table derived from `PAM_SHARED_SECRET`. Connector configs reference secrets via `secret:<key>` or `env:<VAR>`. Raw inline secrets are rejected at validation time, plaintext never appears in `GET /settings`, `GET /platform-connectors`, or logs, and all stored vault secrets are automatically scrubbed by the DIFC DLP engine.
3. **Dynamic Capability & Pillar Synthesis:** When a connector is enabled and bound to an agent via `assigned_agents`, `BanditUtilityRouter` dynamically grants that agent the connector's `grant_features_mask` bit and `grant_pillars` (for example, binding `instagram` to `meta-muse` makes `meta-muse` immediately routable on `RESEARCH` and `CONTENT` with `INSTAGRAM_REELS`).
4. **Scoped Worker Delivery (`GET /ingress/<plugin_id>/connectors`):** Authenticated with each agent's per-plugin HMAC token (`ltt_<agent>_...`). An agent's background worker only receives connectors explicitly assigned to it—never another agent's credentials.
5. **Native Official MCP & Muse Code Execution:**
   - **Official Instagram MCP (`instagram-official`):** Materializes the built-in zero-dependency stdio MCP server (`src/connectors/instagram-official-mcp.ts`) with mode-gated tools (`read_only` vs `read_write`) and `Authorization: Bearer` headers.
   - **Muse Code CLI (`muse exec`):** When `muse` is installed on `PATH` (or via `PAM_MUSE_BIN`), `BackgroundMeshWorker` executes `meta-muse` and `muse-spark` natively through `muse exec --disable-approval` with an ephemeral `chmod 0700` `XDG_CONFIG_HOME/muse/settings.json` (`schema_version: 1`, `mcp_servers`) that preserves existing `~/.config/muse` auth files and cleans up on exit.
   - **MCP connectors (`mcp-stdio`, `mcp-http`):** Materialized into an ephemeral `chmod 0600` `/tmp/ltt-mcp-*.json` passed to `--mcp-config` with `--allowedTools mcp__<id>__*` (or into `muse/settings.json` for `muse exec`), and unlinked in `finally`.
6. **DIFC Step-Up Approvals:** Connectors in `read_write` mode with `mutations_require_ed25519: true` automatically synthesize a `connector.<id>.mutate` policy. Read prompts dispatch immediately; mutation prompts (publish, post, delete, comment, reply, send DM) pause for an Ed25519 Mission Control approval ticket.

---

## 2. CLI Reference (`ltt connector`)

```bash
# List all configured platform connectors and stored secret keys
node --no-warnings ./bin/ltt.ts connector list

# Store encrypted Meta Instagram credentials in the AES-256-GCM vault (write-only)
node --no-warnings ./bin/ltt.ts connector secret set IG_ACCESS_TOKEN --value "IGQVJ..."
node --no-warnings ./bin/ltt.ts connector secret set IG_USER_ID --value "17841400000000001"

# Enable Instagram and bind it to Meta Muse & Muse Spark (read-only)
node --no-warnings ./bin/ltt.ts connector bind instagram --enable --agents meta-muse,muse-spark --mode read_only

# Manually rotate/refresh a 60-day Instagram long-lived token in the vault
node --no-warnings ./bin/ltt.ts connector refresh-token instagram

# Hot-swap Instagram to another agent
node --no-warnings ./bin/ltt.ts connector bind instagram --agents gemini-spark

# Register any custom MCP server (stdio or HTTP)
node --no-warnings ./bin/ltt.ts connector add-mcp notion \
  --command npx \
  --args "-y,@modelcontextprotocol/server-notion" \
  --agents claude-duet,gemini-spark \
  --keywords "notion,wiki,docs"

# Run a live health check on a connector
node --no-warnings ./bin/ltt.ts connector test instagram
```

---

## 3. Mission Control UI & HTTP API

All endpoints require the `PAM_ADMIN_TOKEN` cookie or `Authorization: Bearer <PAM_ADMIN_TOKEN>` header:

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `GET` | `/platform-connectors` | List connectors, agent IDs, and secret key metadata (never plaintext) |
| `PUT` | `/platform-connectors` | Create or update `{ connector_id, patch }` and hot-reload router/DIFC |
| `DELETE` | `/platform-connectors?id=<id>` | Remove a custom connector |
| `POST` | `/platform-connectors/secrets` | Encrypt & store `{ secret_key, value }` (write-only) |
| `DELETE` | `/platform-connectors/secrets?key=<key>` | Delete a stored secret |
| `POST` | `/platform-connectors/test` | Run live health check `{ connector_id, target? }` |
| `POST` | `/platform-connectors/refresh-token` | Rotate 60-day Instagram token in the vault `{ connector_id?, force? }` |

---

## 4. Official Meta Instagram API MCP Setup (`instagram-official`)

Let Them Talk connects to Instagram **strictly via Meta's official APIs** (zero scraping or unofficial browser automation):

1. **Free Prerequisite (\$0):**
   - Switch your Instagram account to **Professional (Creator or Business)** in Instagram Settings.
   - Create a free **Meta Developer App** (Business type) at `developers.facebook.com`, add **Instagram → API setup with Instagram login**, add your account as an Instagram Tester, and click **Generate Token** (60-day Long-Lived Token, no Facebook Page required for your own account).
   - Store `IG_ACCESS_TOKEN` (and optional `IG_USER_ID`, defaults to `me`) in the encrypted vault via `ltt connector secret set`.
   - Tokens starting with `IG` automatically route to `https://graph.instagram.com/v21.0`; Facebook Login Graph tokens (`EAA...`) route to `https://graph.facebook.com/v21.0` (which also enables `ig_business_discovery` for other public Business/Creator handles).
2. **Exposed Official MCP Tools (`src/connectors/instagram-official-mcp.ts`):**
   - **Always available (`read_only` & `read_write`):** `ig_get_profile`, `ig_list_media`, `ig_get_media_insights`, `ig_list_comments`, `ig_business_discovery`.
   - **Only when `mode: "read_write"` (gated by DIFC Ed25519 step-up approval):** `ig_publish_media` (2-step container creation + publish for Images, Reels, and Stories), `ig_reply_comment`, `ig_send_dm` (within Meta's 24-hour customer messaging window).
3. **Automatic 60-Day Token Rotation:**
   - `ltt up` checks configured Instagram tokens on startup and every 12 hours; once a vault token is older than `config.token_refresh_after_days` (default `30` days), it calls Meta's official `refresh_access_token` endpoint and rotates the encrypted secret in SQLite automatically.
