# Let Them Talk — Master 6-Plugin Marketplace Publishing & Community Installation Guide

This guide provides **copy-paste-ready pre-publish verification, official marketplace submission forms, permission justifications, review notes, and immediate 1-command community installation instructions** for all **6 official Let Them Talk Personal Agent Connectors**:

1. **Claude Duet** (`claude-duet` — Anthropic Claude Connectors & Claude Code Marketplace)
2. **ChatGPT / OpenAI Dots** (`chatgpt-dots` — OpenAI ChatGPT Connectors / MCP Directory & Dots)
3. **Gemini Spark** (`gemini-spark` — Google Gemini Extensions & Gemini CLI Marketplace)
4. **Grok Bot** (`grok-bot` — xAI Grok Plugs / MCP Connectors)
5. **Meta Muse** (`meta-muse` — Meta Muse Connectors / Sentinel TLS:443)
6. **Muse Spark** (`muse-spark` — Muse Spark / Meta Studio MCP Extensions)

---

## 0. Shared Production Endpoints (`mesh.knowaiclub.com`)

Replace `mesh.knowaiclub.com` with your own domain if self-hosting elsewhere.

| Resource | Public URL |
| :--- | :--- |
| **Base Origin** | `https://mesh.knowaiclub.com` |
| **Privacy Policy** | `https://mesh.knowaiclub.com/privacy` |
| **Terms of Service** | `https://mesh.knowaiclub.com/terms` |
| **OAuth Protected Resource (RFC 9728)** | `https://mesh.knowaiclub.com/.well-known/oauth-protected-resource` |
| **OAuth Authorization Server (RFC 8414)** | `https://mesh.knowaiclub.com/.well-known/oauth-authorization-server` |
| **OpenID Discovery Mirror** | `https://mesh.knowaiclub.com/.well-known/openid-configuration` |
| **OAuth Authorize Endpoint** | `https://mesh.knowaiclub.com/ingress/oauth/authorize` |
| **OAuth Token Endpoint** | `https://mesh.knowaiclub.com/ingress/oauth/token` |
| **OAuth Dynamic Client Registration** | `https://mesh.knowaiclub.com/ingress/oauth/register` |
| **Default OAuth Scopes** | `mcp:tools mcp:memory offline_access` |
| **512x512 Solid-Plate Logo (PNG / SVG)** | `https://mesh.knowaiclub.com/logo.png` \| `https://mesh.knowaiclub.com/logo.svg` |
| **Plugin Landing Pages** | `https://mesh.knowaiclub.com/plugins/<plugin_id>` |
| **Source Repository (MIT)** | `https://github.com/KnowAI-club/let-them-talk-plugins` |
| **Standalone Claude Plugin Repo** | `https://github.com/KnowAI-club/let-them-talk-claude-plugin` |
| **Standalone Gemini Extension Repo** | `https://github.com/KnowAI-club/let-them-talk-gemini-extension` |

---

## 1. Pre-Publish Checklist (Run Once Before Submitting Any Plugin)

### Step 1.1 — Make `KnowAI-club/let-them-talk-plugins` Public
All 6 marketplaces and CLI installers (`claude plugin install`, `gemini extensions install`, GitHub URL imports) require the plugin repository to be publicly readable:

```bash
gh repo edit KnowAI-club/let-them-talk-plugins --visibility public --accept-visibility-change-consequences
```

### Step 1.2 — Generate Submission-Ready `.zip` Bundles & `MANIFEST.json`
Stamp your production domain into all 6 plugin bundles, validate every JSON manifest, and build SHA-256 checksummed `.zip` archives:

```bash
node --no-warnings bin/ltt.ts package-plugins \
  --out ./dist/marketplace \
  --domain mesh.knowaiclub.com
```

This produces:
- `dist/marketplace/let-them-talk-claude-duet.zip`
- `dist/marketplace/let-them-talk-chatgpt-dots.zip`
- `dist/marketplace/let-them-talk-gemini-spark.zip`
- `dist/marketplace/let-them-talk-grok-bot.zip`
- `dist/marketplace/let-them-talk-meta-muse.zip`
- `dist/marketplace/let-them-talk-muse-spark.zip`
- `dist/marketplace/MANIFEST.json`

### Step 1.3 — Print Scoped Per-Agent Tokens (for Review Accounts & Custom Connectors)

```bash
PAM_DOMAIN=mesh.knowaiclub.com PAM_INGRESS_TOKEN="$PAM_INGRESS_TOKEN" \
  node --no-warnings bin/ltt.ts tokens
```

Or copy directly from **Mission Control UI** $\rightarrow$ `https://mesh.knowaiclub.com/` $\rightarrow$ **6-Agent Connector Setup & Copy-Paste Tokens**.

### Step 1.4 — Verify Live Compliance, OAuth Discovery & MCP Handshake

```bash
# 1. Verify public Privacy Policy & Terms of Service (HTTP 200 text/html)
curl -fsSI https://mesh.knowaiclub.com/privacy
curl -fsSI https://mesh.knowaiclub.com/terms

# 2. Verify RFC 9728 & RFC 8414 OAuth 2.1 Discovery (HTTP 200 application/json)
curl -fsS https://mesh.knowaiclub.com/.well-known/oauth-protected-resource | jq .
curl -fsS https://mesh.knowaiclub.com/.well-known/oauth-authorization-server | jq .

# 3. Verify Streamable-MCP initialize handshake (using scoped token for claude-duet)
curl -fsS -X POST https://mesh.knowaiclub.com/ingress/claude-duet/mcp \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <CLAUDE_DUET_SCOPED_TOKEN>" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"verify","version":"1.0.0"}}}' | jq .
```

---

## 2. Standard Reviewer Justification & Safety Notes (Reuse Across Portals)

Use these exact statements in marketplace review questionnaires:

- **Data Ownership & Privacy:** Let Them Talk is 100% self-hosted (MIT license). Zero prompts, memories, or artifacts are sent to KnowAI-club or third-party analytics. All storage resides on the user's own SQLite WAL + SHA-256 CAS disk.
- **Secret Protection (DLP):** Every task instruction and memory write passes through an automatic in-process DLP scrubber that redacts API keys, Bearer tokens, and private keys before dispatch.
- **Zero-Trust Security (DIFC + Ed25519):** External/untrusted inputs are tainted under Biba Integrity $\times$ Bell-LaPadula Confidentiality. Privileged or external-mutation tools are blocked until the human operator signs an Ed25519 Step-Up Approval in Mission Control or `pam approve <ticketId>`.
- **Least-Privilege Scoped Auth:** Each connector receives an isolated HMAC-SHA256 scoped Bearer token or OAuth 2.1 PKCE (`S256`) grant restricted to its own `/ingress/<plugin_id>/mcp` route.
- **Exposed MCP Tools (9 total, all annotated with MCP 2025-03-26 `title`, `readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`):**
  - `pam_submit_task` (`readOnlyHint: false`, `destructiveHint: false`, `openWorldHint: true`) — dispatch task graph across user's connected personal agents
  - `pam_drain_inbox` (`readOnlyHint: true`, `destructiveHint: false`) — read pending tasks assigned by peer personal agents
  - `pam_reply_task` (`readOnlyHint: false`, `destructiveHint: false`) — submit completed task artifact back to CAS
  - `pam_memory_put` (`readOnlyHint: false`, `destructiveHint: false`) — write structured fact to 3-tier shared memory
  - `pam_memory_query` (`readOnlyHint: true`, `destructiveHint: false`) — FTS5 search over user's shared memory with DIFC taint labels
  - `pam_memory_link` (`readOnlyHint: false`, `destructiveHint: false`) — create typed causal edges between shared memory records
  - `pam_memory_resolve` (`readOnlyHint: false`, `destructiveHint: false`) — resolve SimHash conflicts between canonical records
  - `pam_artifact_feedback` (`readOnlyHint: false`, `destructiveHint: false`) — report consumer quality ACK/NACK to update Bandit router
  - `pam_inspect_routes` (`readOnlyHint: true`, `destructiveHint: false`) — read-only view of live capability routing weights

---

## 3. Platform-by-Platform Publishing & Community Install Instructions

---

### Plugin 1: Claude Duet (`claude-duet` — Anthropic)

- **Bundle Archive:** `dist/marketplace/let-them-talk-claude-duet.zip`
- **Manifest Path:** `packages/plugins/catalog/claude-duet/.claude-plugin/plugin.json`
- **MCP Endpoint:** `https://mesh.knowaiclub.com/ingress/claude-duet/mcp`
- **OAuth Client ID:** `let-them-talk-claude-duet`

#### A. Marketplace Submission Steps (Anthropic Connectors Directory & Claude Code Marketplace)
1. **Claude Connectors Directory & Claude Marketplace (`https://claude.ai/directory/manage`):**
   - Open **[https://claude.ai/directory/manage](https://claude.ai/directory/manage)** (signed in as your organization Owner / Directory manager).
   - Choose **MCP Connector** (or connect GitHub repo `KnowAI-club/let-them-talk-claude-plugin` for the full Claude plugin with skills & hooks).
   - Fill in:
     - **Connector Name:** `Let Them Talk` *(do not include "Claude" in the plugin name)*
     - **Transport:** `Streamable HTTP MCP (2025-03-26)`
     - **Server URL:** `https://mesh.knowaiclub.com/ingress/claude-duet/mcp`
     - **Authentication:** `OAuth 2.1 (PKCE S256 + Dynamic Client Registration)`
     - **Protected Resource Metadata:** `https://mesh.knowaiclub.com/.well-known/oauth-protected-resource`
     - **Authorization Server Metadata:** `https://mesh.knowaiclub.com/.well-known/oauth-authorization-server`
     - **Scopes:** `mcp:tools mcp:memory offline_access`
     - **Logo URL (512x512):** `https://mesh.knowaiclub.com/logo.png`
     - **Homepage URL:** `https://mesh.knowaiclub.com/plugins/claude-duet`
     - **Privacy Policy URL:** `https://mesh.knowaiclub.com/privacy`
     - **Terms of Service URL:** `https://mesh.knowaiclub.com/terms`
     - **Permission Justification:** Paste Section 2 above; note that `claude-duet` is scoped to `CODING`, `MEMORY`, and `RESEARCH` pillars and enforces Ed25519 human approval for privileged actions.
2. **Claude Code Plugin Marketplace (Live Immediately):**
   - Published publicly at `https://github.com/KnowAI-club/let-them-talk-claude-plugin` (passes `claude plugin validate` with 0 errors):
     ```bash
     claude plugin marketplace add KnowAI-club/let-them-talk-claude-plugin
     ```

#### B. Immediate Community Installation (Works Today)
- **Claude Code CLI:**
  ```bash
  claude mcp add --transport http know-mesh \
    https://mesh.knowaiclub.com/ingress/claude-duet/mcp \
    --header "Authorization: Bearer $CLAUDE_DUET_TOKEN"
  ```
- **Claude Web / Desktop Custom Connector:**
  Settings $\rightarrow$ **Connectors** $\rightarrow$ **Add Custom Connector** $\rightarrow$ URL: `https://mesh.knowaiclub.com/ingress/claude-duet/mcp` (OAuth auto-discovers via `/.well-known/oauth-protected-resource`).

---

### Plugin 2: ChatGPT / OpenAI Dots (`chatgpt-dots` — OpenAI)

- **Bundle Archive:** `dist/marketplace/let-them-talk-chatgpt-dots.zip`
- **Manifest Path:** `packages/plugins/catalog/chatgpt-dots/plugin.json`
- **MCP Endpoint:** `https://mesh.knowaiclub.com/ingress/chatgpt-dots/mcp`
- **OAuth Client ID:** `let-them-talk-chatgpt-dots`

#### A. Marketplace Submission Steps (OpenAI ChatGPT & Codex Plugin Directory)
1. Open the OpenAI Developer Platform (`https://platform.openai.com`) $\rightarrow$ **Apps / Plugins** $\rightarrow$ **Create Draft / Upload Plugin ZIP** (requires verified developer identity & `api.apps.write` permission).
2. Upload **`dist/marketplace/let-them-talk-chatgpt-dots.zip`** (contains `.codex-plugin/plugin.json`, `.mcp.json`, and `skills/know-mesh/SKILL.md`).
3. Verify metadata fields:
   - **Display Name:** `Let Them Talk` *(OpenAI forbids generic suffixes like "MCP" or "Plugin" in the name)*
   - **MCP Server URL:** `https://mesh.knowaiclub.com/ingress/chatgpt-dots/mcp`
   - **Transport:** `Streamable HTTP`
   - **Auth Method:** `OAuth 2.1 (Auto-Discovery via /.well-known/oauth-authorization-server)`
   - **Authorization URL:** `https://mesh.knowaiclub.com/ingress/oauth/authorize?plugin_id=chatgpt-dots`
   - **Token URL:** `https://mesh.knowaiclub.com/ingress/oauth/token`
   - **Scopes:** `mcp:tools mcp:memory offline_access`
   - **Icon URL (512x512):** `https://mesh.knowaiclub.com/logo.png`
   - **Privacy Policy URL:** `https://mesh.knowaiclub.com/privacy`
   - **Terms of Service URL:** `https://mesh.knowaiclub.com/terms`
   - **Reviewer Test Token:** Paste the scoped `chatgpt-dots` token from `pam tokens` (works directly in the OAuth consent form without complex signup or 2FA).
   - **Video Walkthrough (OpenAI Review Upload):** Upload `dist/marketplace/let-them-talk-openai-walkthrough.mp4` (`1920x1200`, H.264/AAC `+faststart`, ~1m45s; lossless QuickTime master also staged at `dist/marketplace/let-them-talk-openai-walkthrough.mov`). If a portal field asks for a public HTTPS link instead of a direct file upload, attach the `.mp4` to a GitHub Release on `KnowAI-club/let-them-talk` and paste its direct asset URL.

#### B. Immediate Community Installation (Works Today)
- **ChatGPT Settings (Developer Mode / Custom MCP Connector):**
  Settings $\rightarrow$ **Connectors** $\rightarrow$ **Advanced / Developer Mode** $\rightarrow$ **Create Connector**:
  - **Name:** `Let Them Talk`
  - **MCP Server URL:** `https://mesh.knowaiclub.com/ingress/chatgpt-dots/mcp`
  - **Authentication:** `OAuth` (or `Bearer Token` pasted from Mission Control UI).

---

### Plugin 3: Gemini Spark (`gemini-spark` — Google)

- **Bundle Archive:** `dist/marketplace/let-them-talk-gemini-spark.zip`
- **Manifest Path:** `packages/plugins/catalog/gemini-spark/gemini-extension.json`
- **MCP Endpoint:** `https://mesh.knowaiclub.com/ingress/gemini-spark/mcp`
- **OAuth Client ID:** `let-them-talk-gemini-spark`

#### A. Marketplace Submission Steps (Google Gemini CLI Extensions Gallery — Automated!)
1. **Gemini CLI Extensions Gallery (`https://geminicli.com/extensions/`) — Published Automatically via GitHub Crawler:**
   - Published publicly at `https://github.com/KnowAI-club/let-them-talk-gemini-extension` with `gemini-extension.json` at repo root, topic **`gemini-cli-extension`**, and GitHub Release `v1.0.0`. Google's daily crawler automatically indexes and lists it in the official gallery with no manual form required.
2. **Google Workspace / Gemini Enterprise Connector (Optional Enterprise Listing):**
   - Open Google Cloud Console $\rightarrow$ **Google Workspace Marketplace SDK** / **Gemini Enterprise Extensions**.
   - Configure:
     - **Connector Name:** `Let Them Talk`
     - **MCP HTTP URL:** `https://mesh.knowaiclub.com/ingress/gemini-spark/mcp`
     - **OAuth Discovery:** `https://mesh.knowaiclub.com/.well-known/oauth-authorization-server`
     - **Scopes:** `mcp:tools mcp:memory offline_access`
     - **Privacy Policy:** `https://mesh.knowaiclub.com/privacy`
     - **Terms of Service:** `https://mesh.knowaiclub.com/terms`
     - **Review Notes:** Paste Section 2; highlight `TRUSTED_CONNECTOR` ceiling and Google Workspace task pillar delegation.

#### B. Immediate Community Installation (Works Today)
- **Gemini CLI 1-Command Install:**
  ```bash
  gemini extensions install https://github.com/KnowAI-club/let-them-talk-plugins --path catalog/gemini-spark
  ```
- **Or direct MCP config (`~/.gemini/settings.json`):**
  ```json
  {
    "mcpServers": {
      "know-mesh": {
        "httpUrl": "https://mesh.knowaiclub.com/ingress/gemini-spark/mcp",
        "headers": { "Authorization": "Bearer <GEMINI_SPARK_SCOPED_TOKEN>" }
      }
    }
  }
  ```

---

### Plugin 4: Grok Bot (`grok-bot` — xAI)

- **Bundle Archive:** `dist/marketplace/let-them-talk-grok-bot.zip`
- **Manifest Path:** `packages/plugins/catalog/grok-bot/grok-plugin.json`
- **MCP Endpoint:** `https://mesh.knowaiclub.com/ingress/grok-bot/mcp`
- **OAuth Client ID:** `let-them-talk-grok-bot`

#### A. Marketplace Submission Steps (xAI Grok Bot & Grok Build Marketplace)
1. Open the official xAI submission portal: **[https://x.ai/bot/marketplace/submit-a-plugin](https://x.ai/bot/marketplace/submit-a-plugin)**.
2. Fill in:
   - **Organization Handle:** `knowaiclub`
   - **Plugin Name:** `Let Them Talk`
   - **Target Platforms:** `Grok Bot`, `Grok Build`, `Grok`
   - **Transport:** `Streamable HTTP MCP`
   - **MCP Server URL:** `https://mesh.knowaiclub.com/ingress/grok-bot/mcp`
   - **Public Solid-Plate Square Logo URL (512x512):** `https://mesh.knowaiclub.com/logo.png` (or `/logo.svg`)
   - **Auth:** `OAuth 2.1 (PKCE S256)` (`https://mesh.knowaiclub.com/.well-known/oauth-authorization-server`)
   - **Scopes:** `mcp:tools mcp:memory offline_access`
   - **Homepage / Privacy / Terms:** `https://mesh.knowaiclub.com/plugins/grok-bot` | `/privacy` | `/terms`
   - **Security Note & Test Instructions:** Paste Section 2 plus the scoped `grok-bot` token from `pam tokens`. Highlight that `grok-bot` is locked to `UNTRUSTED_EXTERNAL` integrity ceiling and `READ_ONLY` sink effect in the Let Them Talk DIFC lattice, completely neutralizing prompt-injection / Confused Deputy attacks from live X/web firehose content.

#### B. Immediate Community Installation (Works Today)
- **xAI API / Grok Remote MCP Tool:**
  ```json
  {
    "type": "mcp",
    "server_label": "know-mesh",
    "server_url": "https://mesh.knowaiclub.com/ingress/grok-bot/mcp",
    "headers": {
      "Authorization": "Bearer <GROK_BOT_SCOPED_TOKEN>"
    }
  }
  ```

---

### Plugin 5: Meta Muse (`meta-muse` — Meta)

- **Bundle Archive:** `dist/marketplace/let-them-talk-meta-muse.zip`
- **Manifest Path:** `packages/plugins/catalog/meta-muse/muse-connector.json`
- **MCP Endpoint:** `https://mesh.knowaiclub.com/ingress/meta-muse/mcp`
- **OAuth Client ID:** `let-them-talk-meta-muse`

#### A. Marketplace Submission Steps (Meta Muse / Sentinel TLS:443 Connector Registry)
1. Open the Meta AI / Muse Developer Portal (`https://developers.facebook.com` $\rightarrow$ **Muse Connectors**).
2. Verify **Sentinel TLS Requirement:** Endpoint MUST serve valid public-CA TLS 1.3 on standard port `443` (`https://mesh.knowaiclub.com/ingress/meta-muse/mcp` satisfies this via Let's Encrypt).
3. Fill in:
   - **Connector Name:** `Let Them Talk (Meta Muse)`
   - **Transport:** `Streamable HTTP MCP`
   - **Endpoint URL:** `https://mesh.knowaiclub.com/ingress/meta-muse/mcp`
   - **Authentication:** `OAuth 2.1 (PKCE)` or `Credentials Store Bearer Token` (`PAM_INGRESS_TOKEN`)
   - **OAuth Metadata:** `https://mesh.knowaiclub.com/.well-known/oauth-protected-resource`
   - **Scopes:** `mesh:read mesh:write mesh:dispatch mesh:memory`
   - **Privacy Policy URL:** `https://mesh.knowaiclub.com/privacy`
   - **Terms of Service URL:** `https://mesh.knowaiclub.com/terms`
   - **Permission Justification:** Paste Section 2; note `meta-muse` handles `CONTENT` pillar (Instagram Reels, WhatsApp, Threads, Visual CoT) and requires human Ed25519 step-up approval before any external publication triggered by untrusted inputs.
4. Upload `dist/marketplace/let-them-talk-meta-muse.zip` and submit for Sentinel security verification.

#### B. Immediate Community Installation (Works Today)
- Import `packages/plugins/catalog/meta-muse/muse-connector.json` (with `mesh.knowaiclub.com` stamped from `dist/marketplace/let-them-talk-meta-muse.zip`) into Meta Muse Settings $\rightarrow$ **Connected MCP Servers**, and store the scoped token from `pam tokens` under `PAM_INGRESS_TOKEN`.

---

### Plugin 6: Muse Spark (`muse-spark` — Meta Studio / Muse Spark)

- **Bundle Archive:** `dist/marketplace/let-them-talk-muse-spark.zip`
- **Manifest Path:** `packages/plugins/catalog/muse-spark/settings.json`
- **MCP Endpoint:** `https://mesh.knowaiclub.com/ingress/muse-spark/mcp`
- **OAuth Client ID:** `let-them-talk-muse-spark`

#### A. Marketplace Submission Steps (Muse Spark Extension Catalog)
1. Open the Muse Spark Developer / Extension Portal and select **Publish MCP Extension**.
2. Fill in:
   - **Extension Name:** `Let Them Talk (Muse Spark)`
   - **MCP Server URL:** `https://mesh.knowaiclub.com/ingress/muse-spark/mcp`
   - **Transport:** `streamable_http`
   - **Auth:** `OAuth 2.1 PKCE` (`https://mesh.knowaiclub.com/.well-known/oauth-authorization-server`) or scoped Bearer header
   - **Scopes:** `mesh:read mesh:write mesh:dispatch mesh:memory`
   - **Privacy Policy URL:** `https://mesh.knowaiclub.com/privacy`
   - **Terms of Service URL:** `https://mesh.knowaiclub.com/terms`
   - **Permission Justification:** Paste Section 2; note `muse-spark` participates in `CONTENT` (Visual CoT) and `CODING` (Git PR review) pillars with `MEMORY_WRITE` maximum sink effect.
3. Upload `dist/marketplace/let-them-talk-muse-spark.zip` and submit.

#### B. Immediate Community Installation (Works Today)
- Copy the JSON block from **Mission Control UI** $\rightarrow$ **Muse Spark** $\rightarrow$ **Copy JSON** into your Muse Spark `settings.json`:
  ```json
  {
    "mcpServers": {
      "know-mesh": {
        "transport": "streamable_http",
        "url": "https://mesh.knowaiclub.com/ingress/muse-spark/mcp",
        "headers": {
          "Authorization": "Bearer <MUSE_SPARK_SCOPED_TOKEN>"
        }
      }
    }
  }
  ```

---

## 4. Post-Publish Verification & Maintenance

- **Rotate Tokens:** Updating `PAM_INGRESS_TOKEN` on the host rotates all 6 derived HMAC tokens simultaneously; run `pam tokens` to retrieve the new per-agent values.
- **Online Backups:** Schedule daily hot SQLite WAL backups via cron/systemd:
  ```bash
  node --no-warnings bin/ltt.ts backup --db /var/lib/know-mesh/control.db --out /var/backups/know-mesh/control-$(date +%F).db
  ```
- **Re-Package Releases:** On every version bump, re-run `node --no-warnings bin/ltt.ts package-plugins --domain mesh.knowaiclub.com` and attach `dist/marketplace/*.zip` + `MANIFEST.json` to the GitHub Release on `KnowAI-club/let-them-talk-plugins`.
