import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { PlatformConnectorConfig } from '@let-them-talk/proto';
import {
  INSTAGRAM_READ_TOOLS,
  INSTAGRAM_WRITE_TOOLS,
  refreshInstagramAccessToken,
  resolveInstagramApiBaseUrl,
} from './instagram-official-mcp.ts';

const INSTAGRAM_MCP_SCRIPT_PATH = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  './instagram-official-mcp.ts',
);

export interface ResolvedConnector extends PlatformConnectorConfig {
  resolved_secrets?: Record<string, string>;
}

export interface ConnectorHydrationSlice {
  role: string;
  text: string;
  integrity: string;
}

export interface PreparedMcpConfig {
  mcpConfigPath?: string;
  allowedTools: string[];
  cleanup: () => void;
}

export interface PreparedMuseConfigHome {
  xdgConfigHome?: string;
  settingsPath?: string;
  cleanup: () => void;
}

export interface ConnectorHealthResult {
  ok: boolean;
  connector_id: string;
  driver: string;
  latency_ms: number;
  summary: string;
  output?: string;
}

export interface InstagramTokenRefreshOutcome {
  ok: boolean;
  results: Array<{
    connector_id: string;
    secret_key: string;
    status: 'refreshed' | 'skipped' | 'failed';
    detail: string;
  }>;
}

const IG_RESERVED_PATHS = new Set([
  'p',
  'reel',
  'reels',
  'stories',
  'explore',
  'accounts',
  'direct',
  'tv',
  'tags',
  'about',
  'developer',
  'legal',
]);

export function isInstagramOfficialDriver(driver: string): boolean {
  return driver === 'instagram-official' || driver === 'instagram-hybrid';
}

export function extractInstagramTarget(text: string): { handle?: string; postUrl?: string } {
  const raw = String(text || '');
  const postMatch = /https?:\/\/(?:www\.)?instagram\.com\/(reel|p)\/([A-Za-z0-9_-]+)/i.exec(raw);
  const postUrl = postMatch ? `https://www.instagram.com/${postMatch[1].toLowerCase()}/${postMatch[2]}/` : undefined;

  const urlHandleMatch = /https?:\/\/(?:www\.)?instagram\.com\/([A-Za-z0-9._]{1,30})(?:\/|\?|$)/i.exec(raw);
  if (urlHandleMatch && !IG_RESERVED_PATHS.has(urlHandleMatch[1].toLowerCase())) {
    return { handle: urlHandleMatch[1].replace(/\.$/, ''), postUrl };
  }

  const atMatch = /(?:^|[\s(])@([A-Za-z0-9._]{2,30})\b/.exec(raw);
  if (atMatch && !IG_RESERVED_PATHS.has(atMatch[1].toLowerCase())) {
    return { handle: atMatch[1].replace(/\.$/, ''), postUrl };
  }

  return { postUrl };
}

function hasBinary(bin: string): boolean {
  if (!bin) return false;
  if (bin.includes('/') && fs.existsSync(bin)) return true;
  const res = spawnSync('which', [bin], { stdio: 'ignore' });
  return res.status === 0;
}

function resolveInstagramCredentials(connector: ResolvedConnector): { accessToken: string; igUserId: string } {
  const accessToken = String(connector.resolved_secrets?.access_token || '').trim();
  const igUserId = String(
    connector.resolved_secrets?.ig_user_id || connector.resolved_secrets?.ig_business_id || '',
  ).trim();
  return { accessToken, igUserId };
}

function formatInstagramMediaLine(m: any): string {
  const kind =
    m.media_product_type === 'REELS' || m.media_type === 'VIDEO'
      ? 'Reel'
      : m.media_type === 'CAROUSEL_ALBUM'
        ? 'Carousel'
        : m.media_type || 'Post';
  const likes = typeof m.like_count === 'number' ? `${m.like_count} likes` : 'likes n/a';
  const comments = typeof m.comments_count === 'number' ? `${m.comments_count} comments` : 'comments n/a';
  const views = typeof m.plays === 'number' ? `, ${m.plays} plays` : typeof m.views === 'string' ? `, ${m.views} views` : '';
  const cap = String(m.caption || '').replace(/\s+/g, ' ').slice(0, 140);
  const topComments = Array.isArray(m.comments?.data)
    ? m.comments.data
        .slice(0, 3)
        .map((c: any) => `"${String(c.text || '').replace(/\s+/g, ' ').slice(0, 100)}" (${c.like_count ?? 0} likes)`)
        .join(' | ')
    : '';
  return `- **${kind}** (${m.timestamp || 'date n/a'}) — ${likes}, ${comments}${views}\n  - URL: ${m.permalink || m.url || 'n/a'}\n  - Caption: ${cap || '(none)'}${topComments ? `\n  - Visible comments: ${topComments}` : ''}`;
}

export async function runInstagramGraphApi(
  handle: string,
  connector: ResolvedConnector,
  fetchImpl: typeof fetch = fetch,
): Promise<{ ok: boolean; text: string; source: 'graph_api' }> {
  const { accessToken, igUserId } = resolveInstagramCredentials(connector);
  if (!accessToken || !igUserId) {
    return {
      ok: false,
      text: 'Official Meta Instagram credentials (IG_ACCESS_TOKEN / IG_USER_ID) not configured.',
      source: 'graph_api',
    };
  }

  const baseUrl = resolveInstagramApiBaseUrl(accessToken, connector.config?.api_base_url);
  const maxPosts = Math.min(Math.max(1, Number(connector.config?.max_posts) || 25), 50);
  const maxComments = Math.min(Math.max(1, Number(connector.config?.max_comments) || 12), 25);
  const fields = `business_discovery.username(${encodeURIComponent(handle)}){username,name,followers_count,media_count,biography,media.limit(${maxPosts}){id,caption,media_type,media_product_type,like_count,comments_count,permalink,timestamp,comments.limit(${maxComments}){text,username,like_count,timestamp}}}`;
  const url = `${baseUrl}/${encodeURIComponent(igUserId)}?fields=${encodeURIComponent(fields)}`;

  const res = await fetchImpl(url, {
    method: 'GET',
    headers: {
      accept: 'application/json',
      authorization: `Bearer ${accessToken}`,
    },
    signal: AbortSignal.timeout(connector.timeout_ms || 30_000),
  });
  const json: any = await res.json().catch(() => ({}));
  if (!res.ok || json.error) {
    const msg = json?.error?.message || `HTTP ${res.status}`;
    return { ok: false, text: `Instagram Graph API error for @${handle}: ${msg}`, source: 'graph_api' };
  }

  const bd = json.business_discovery;
  if (!bd) {
    return { ok: false, text: `No business_discovery payload returned for @${handle}.`, source: 'graph_api' };
  }

  const items: any[] = Array.isArray(bd.media?.data) ? bd.media.data : [];
  const reels = items.filter((m) => m.media_product_type === 'REELS' || m.media_type === 'VIDEO');
  const carousels = items.filter((m) => m.media_type === 'CAROUSEL_ALBUM');
  const byLikes = (a: any, b: any) => Number(b.like_count || 0) - Number(a.like_count || 0);
  const topReel = [...reels].sort(byLikes)[0];
  const topCarousel = [...carousels].sort(byLikes)[0];

  const lines: string[] = [
    `### Instagram Graph API Audit — @${bd.username || handle} (${bd.name || ''})`,
    `- Followers: **${bd.followers_count ?? 'n/a'}** | Total Media: **${bd.media_count ?? 'n/a'}** | Sampled: **${items.length}** posts (${reels.length} Reels, ${carousels.length} Carousels)`,
    bd.biography ? `- Bio: ${String(bd.biography).replace(/\s+/g, ' ').slice(0, 220)}` : '',
    '',
    '#### Most-Liked Reel (Sampled)',
    topReel ? formatInstagramMediaLine(topReel) : '- No Reels found in sampled media.',
    '',
    '#### Most-Liked Carousel (Sampled)',
    topCarousel ? formatInstagramMediaLine(topCarousel) : '- No Carousels found in sampled media.',
    '',
    '_Note: Meta business_discovery exposes public like/comment totals; Carousel views are private Insights unless querying an owned Business/Creator account._',
  ].filter(Boolean);

  return { ok: true, text: lines.join('\n'), source: 'graph_api' };
}

export async function runInstagramConnector(
  instruction: string,
  connector: ResolvedConnector,
  opts?: { fetchImpl?: typeof fetch; explicitHandle?: string },
): Promise<ConnectorHydrationSlice | null> {
  const target = opts?.explicitHandle ? { handle: opts.explicitHandle } : extractInstagramTarget(instruction);
  const handle = target.handle || '';
  if (!handle) return null;

  const { accessToken, igUserId } = resolveInstagramCredentials(connector);
  if (!accessToken || !igUserId) return null;

  const graphRes = await runInstagramGraphApi(handle, connector, opts?.fetchImpl ?? fetch);
  const text = graphRes.ok ? graphRes.text : `_Graph API note: ${graphRes.text}_`;
  return {
    role: `connector:${connector.connector_id}`,
    text,
    integrity: connector.difc?.source_integrity || 'INTEGRITY_UNTRUSTED_EXTERNAL',
  };
}

export async function executePreHydrationConnectors(
  connectors: ResolvedConnector[],
  instruction: string,
  opts?: { fetchImpl?: typeof fetch },
): Promise<ConnectorHydrationSlice[]> {
  const lower = String(instruction || '').toLowerCase();
  const out: ConnectorHydrationSlice[] = [];
  for (const conn of connectors) {
    if (!conn || !conn.enabled) continue;
    const keywords = Array.isArray(conn.trigger_keywords) ? conn.trigger_keywords : [];
    const triggered = keywords.length === 0 || keywords.some((kw) => kw && lower.includes(String(kw).toLowerCase()));
    if (!triggered) continue;

    if (isInstagramOfficialDriver(conn.driver)) {
      const slice = await runInstagramConnector(instruction, conn, opts);
      if (slice) out.push(slice);
    }
  }
  return out;
}

function buildOfficialInstagramMcpEnv(conn: ResolvedConnector): Record<string, string> | null {
  const { accessToken, igUserId } = resolveInstagramCredentials(conn);
  if (!accessToken) return null;
  const env: Record<string, string> = {
    IG_ACCESS_TOKEN: accessToken,
    IG_USER_ID: igUserId || 'me',
    IG_CONNECTOR_MODE: conn.mode === 'read_write' ? 'read_write' : 'read_only',
    IG_TIMEOUT_MS: String(conn.timeout_ms || 30_000),
  };
  if (conn.config?.api_base_url) {
    env.IG_API_BASE_URL = String(conn.config.api_base_url);
  }
  return env;
}

export function prepareAgentMcpConfig(
  connectors: ResolvedConnector[],
  attemptId: string,
): PreparedMcpConfig {
  const mcpServers: Record<string, Record<string, unknown>> = {};
  const allowedTools: string[] = [];

  for (const conn of connectors) {
    if (!conn || !conn.enabled) continue;
    if (isInstagramOfficialDriver(conn.driver)) {
      const env = buildOfficialInstagramMcpEnv(conn);
      if (!env) continue;
      mcpServers[conn.connector_id] = {
        command: process.execPath,
        args: ['--no-warnings', INSTAGRAM_MCP_SCRIPT_PATH],
        env,
      };
      for (const t of INSTAGRAM_READ_TOOLS) {
        allowedTools.push(`mcp__${conn.connector_id}__${t}`);
      }
      if (conn.mode === 'read_write') {
        for (const t of INSTAGRAM_WRITE_TOOLS) {
          allowedTools.push(`mcp__${conn.connector_id}__${t}`);
        }
      }
    } else if (conn.driver === 'mcp-stdio' && conn.config?.command) {
      const envObj: Record<string, string> = {};
      for (const [k, v] of Object.entries(conn.resolved_secrets || {})) {
        envObj[k] = v;
      }
      mcpServers[conn.connector_id] = {
        command: String(conn.config.command),
        args: Array.isArray(conn.config.args) ? conn.config.args.map(String) : [],
        ...(Object.keys(envObj).length > 0 ? { env: envObj } : {}),
      };
      if (Array.isArray(conn.config.allowed_tools) && conn.config.allowed_tools.length > 0) {
        for (const t of conn.config.allowed_tools) {
          allowedTools.push(`mcp__${conn.connector_id}__${String(t)}`);
        }
      } else {
        allowedTools.push(`mcp__${conn.connector_id}__*`);
      }
    } else if (conn.driver === 'mcp-http' && conn.config?.url) {
      const headers: Record<string, string> = {};
      const tok = conn.resolved_secrets?.bearer_token || conn.resolved_secrets?.access_token;
      if (tok) headers.Authorization = `Bearer ${tok}`;
      mcpServers[conn.connector_id] = {
        type: 'http',
        url: String(conn.config.url),
        ...(Object.keys(headers).length > 0 ? { headers } : {}),
      };
      if (Array.isArray(conn.config.allowed_tools) && conn.config.allowed_tools.length > 0) {
        for (const t of conn.config.allowed_tools) {
          allowedTools.push(`mcp__${conn.connector_id}__${String(t)}`);
        }
      } else {
        allowedTools.push(`mcp__${conn.connector_id}__*`);
      }
    }
  }

  if (Object.keys(mcpServers).length === 0) {
    return { allowedTools: [], cleanup: () => {} };
  }

  const safeId = String(attemptId || 'tmp').replace(/[^a-zA-Z0-9_-]+/g, '_');
  const mcpConfigPath = path.join(os.tmpdir(), `ltt-mcp-${safeId}-${Date.now()}.json`);
  fs.writeFileSync(mcpConfigPath, JSON.stringify({ mcpServers }, null, 2), { mode: 0o600 });
  fs.chmodSync(mcpConfigPath, 0o600);

  return {
    mcpConfigPath,
    allowedTools,
    cleanup: () => {
      try {
        fs.rmSync(mcpConfigPath, { force: true });
      } catch {
        // ignore
      }
    },
  };
}

/**
 * Materializes an ephemeral chmod-0700 XDG_CONFIG_HOME containing `muse/settings.json`
 * (`schema_version: 1`, `mcp_servers`) for isolated `muse exec` runs while preserving
 * any existing Meta auth files from `~/.config/muse`.
 */
export function prepareMuseConfigHome(
  connectors: ResolvedConnector[],
  attemptId: string,
): PreparedMuseConfigHome {
  const mcpServers: Record<string, Record<string, unknown>> = {};

  for (const conn of connectors) {
    if (!conn || !conn.enabled) continue;
    if (isInstagramOfficialDriver(conn.driver)) {
      const env = buildOfficialInstagramMcpEnv(conn);
      if (!env) continue;
      mcpServers[conn.connector_id] = {
        transport: 'stdio',
        command: process.execPath,
        args: ['--no-warnings', INSTAGRAM_MCP_SCRIPT_PATH],
        env,
        mode: 'optional',
      };
    } else if (conn.driver === 'mcp-stdio' && conn.config?.command) {
      const envObj: Record<string, string> = {};
      for (const [k, v] of Object.entries(conn.resolved_secrets || {})) {
        envObj[k] = v;
      }
      mcpServers[conn.connector_id] = {
        transport: 'stdio',
        command: String(conn.config.command),
        args: Array.isArray(conn.config.args) ? conn.config.args.map(String) : [],
        ...(Object.keys(envObj).length > 0 ? { env: envObj } : {}),
        mode: 'optional',
      };
    } else if (conn.driver === 'mcp-http' && conn.config?.url) {
      const headers: Record<string, string> = {};
      const tok = conn.resolved_secrets?.bearer_token || conn.resolved_secrets?.access_token;
      if (tok) headers.Authorization = `Bearer ${tok}`;
      mcpServers[conn.connector_id] = {
        transport: 'streamable_http',
        url: String(conn.config.url),
        ...(Object.keys(headers).length > 0 ? { headers } : {}),
        mode: 'optional',
      };
    }
  }

  if (Object.keys(mcpServers).length === 0) {
    return { cleanup: () => {} };
  }

  const safeId = String(attemptId || 'tmp').replace(/[^a-zA-Z0-9_-]+/g, '_');
  const xdgConfigHome = path.join(os.tmpdir(), `ltt-muse-xdg-${safeId}-${Date.now()}`);
  const museDir = path.join(xdgConfigHome, 'muse');
  fs.mkdirSync(museDir, { recursive: true, mode: 0o700 });
  fs.chmodSync(xdgConfigHome, 0o700);
  fs.chmodSync(museDir, 0o700);

  // Preserve any existing user Muse auth/session files without mutating ~/.config/muse
  const userBase = process.env.XDG_CONFIG_HOME || path.join(os.homedir(), '.config');
  const userMuseDir = path.join(userBase, 'muse');
  let baseSettings: Record<string, any> = {};
  if (fs.existsSync(userMuseDir)) {
    try {
      for (const entry of fs.readdirSync(userMuseDir)) {
        const src = path.join(userMuseDir, entry);
        if (entry === 'settings.json') {
          try {
            const parsed = JSON.parse(fs.readFileSync(src, 'utf8'));
            if (parsed && typeof parsed === 'object') baseSettings = parsed;
          } catch {
            // ignore unreadable user settings.json
          }
          continue;
        }
        try {
          fs.symlinkSync(src, path.join(museDir, entry));
        } catch {
          // ignore symlink conflicts
        }
      }
    } catch {
      // ignore unreadable user dir
    }
  }

  const mergedSettings = {
    ...baseSettings,
    schema_version: 1,
    mcp_servers: {
      ...(baseSettings.mcp_servers && typeof baseSettings.mcp_servers === 'object' ? baseSettings.mcp_servers : {}),
      ...mcpServers,
    },
  };
  const settingsPath = path.join(museDir, 'settings.json');
  fs.writeFileSync(settingsPath, JSON.stringify(mergedSettings, null, 2), { mode: 0o600 });
  fs.chmodSync(settingsPath, 0o600);

  return {
    xdgConfigHome,
    settingsPath,
    cleanup: () => {
      try {
        fs.rmSync(xdgConfigHome, { recursive: true, force: true });
      } catch {
        // ignore
      }
    },
  };
}

export async function maybeRefreshInstagramTokens(
  core: {
    settingsStore: { get: () => any };
    connectorVault: {
      getSecret: (key: string) => string | undefined;
      getSecretMeta?: (key: string) => { secret_key: string; updated_at_ms: number; updated_by: string } | undefined;
      listSecrets: () => Array<{ secret_key: string; updated_at_ms: number; updated_by: string }>;
      setSecret: (key: string, plaintext: string, actor?: string) => unknown;
      resolveSecretRef: (ref: string) => string | undefined;
    };
    emitAudit?: (category: string, pluginId: string, graphId: string, summary: string) => void;
  },
  opts?: { force?: boolean; connectorId?: string; fetchImpl?: typeof fetch; nowMs?: number },
): Promise<InstagramTokenRefreshOutcome> {
  const connectors = (core.settingsStore.get()?.connectors || {}) as Record<string, PlatformConnectorConfig>;
  const nowMs = opts?.nowMs ?? Date.now();
  const results: InstagramTokenRefreshOutcome['results'] = [];

  for (const conn of Object.values(connectors)) {
    if (!conn || !isInstagramOfficialDriver(conn.driver)) continue;
    if (opts?.connectorId) {
      if (conn.connector_id !== opts.connectorId) continue;
    } else if (!conn.enabled) {
      continue;
    }

    const tokenRef = String(conn.secrets?.access_token || '').trim();
    if (!tokenRef.startsWith('secret:')) {
      results.push({
        connector_id: conn.connector_id,
        secret_key: tokenRef || '(unset)',
        status: 'skipped',
        detail: 'access_token is not stored as a vault secret:<KEY> reference',
      });
      continue;
    }

    const secretKey = tokenRef.slice('secret:'.length).trim();
    const currentToken = core.connectorVault.getSecret(secretKey);
    const meta =
      core.connectorVault.getSecretMeta?.(secretKey) ??
      core.connectorVault.listSecrets().find((s) => s.secret_key === secretKey);

    if (!currentToken || !meta) {
      results.push({
        connector_id: conn.connector_id,
        secret_key: secretKey,
        status: 'skipped',
        detail: `Secret '${secretKey}' is not configured in vault`,
      });
      continue;
    }

    const ageMs = Math.max(0, nowMs - Number(meta.updated_at_ms || 0));
    const refreshAfterDays = Math.max(1, Number(conn.config?.token_refresh_after_days) || 30);
    const refreshAfterMs = refreshAfterDays * 86_400_000;

    if (!opts?.force && (ageMs < 86_400_000 || ageMs < refreshAfterMs)) {
      const ageDays = (ageMs / 86_400_000).toFixed(1);
      results.push({
        connector_id: conn.connector_id,
        secret_key: secretKey,
        status: 'skipped',
        detail: `Token age ${ageDays}d is below refresh threshold (${refreshAfterDays}d)`,
      });
      continue;
    }

    const appId = conn.secrets?.app_id ? core.connectorVault.resolveSecretRef(String(conn.secrets.app_id)) : undefined;
    const appSecret = conn.secrets?.app_secret
      ? core.connectorVault.resolveSecretRef(String(conn.secrets.app_secret))
      : undefined;

    const refreshed = await refreshInstagramAccessToken({
      accessToken: currentToken,
      apiBaseUrl: conn.config?.api_base_url ? String(conn.config.api_base_url) : undefined,
      appId,
      appSecret,
      fetchImpl: opts?.fetchImpl,
      timeoutMs: conn.timeout_ms || 20_000,
    });

    if (!refreshed.ok || !refreshed.access_token) {
      results.push({
        connector_id: conn.connector_id,
        secret_key: secretKey,
        status: 'failed',
        detail: refreshed.error || 'Meta token refresh failed',
      });
      continue;
    }

    core.connectorVault.setSecret(secretKey, refreshed.access_token, 'auto-refresh');
    core.emitAudit?.(
      'CONNECTOR',
      'system',
      '',
      `Refreshed 60-day Instagram token '${secretKey}' for connector '${conn.connector_id}'`,
    );
    results.push({
      connector_id: conn.connector_id,
      secret_key: secretKey,
      status: 'refreshed',
      detail: `Rotated '${secretKey}' in vault${refreshed.expires_in ? ` (expires_in=${refreshed.expires_in}s)` : ''}`,
    });
  }

  return {
    ok: results.every((r) => r.status !== 'failed'),
    results,
  };
}

export async function testConnectorHealth(
  connector: ResolvedConnector,
  opts?: { target?: string; fetchImpl?: typeof fetch },
): Promise<ConnectorHealthResult> {
  const started = Date.now();
  const fetchImpl = opts?.fetchImpl ?? fetch;

  try {
    if (isInstagramOfficialDriver(connector.driver)) {
      const { accessToken, igUserId } = resolveInstagramCredentials(connector);
      if (!accessToken) {
        return {
          ok: false,
          connector_id: connector.connector_id,
          driver: connector.driver,
          latency_ms: Date.now() - started,
          summary: 'Official Meta IG_ACCESS_TOKEN not configured in secret vault',
        };
      }

      if (opts?.target) {
        const res = await runInstagramConnector(opts.target, connector, {
          fetchImpl,
          explicitHandle: opts.target.replace(/^@/, ''),
        });
        return {
          ok: Boolean(res?.text && !res.text.startsWith('_Graph API note:')),
          connector_id: connector.connector_id,
          driver: connector.driver,
          latency_ms: Date.now() - started,
          summary: res
            ? `Official Meta Graph lookup for @${opts.target.replace(/^@/, '')}`
            : `No data returned for ${opts.target}`,
          output: res?.text,
        };
      }

      const base = resolveInstagramApiBaseUrl(accessToken, connector.config?.api_base_url);
      const targetId = encodeURIComponent(igUserId || 'me');
      const r = await fetchImpl(`${base}/${targetId}?fields=id,username,account_type,media_count`, {
        method: 'GET',
        headers: {
          accept: 'application/json',
          authorization: `Bearer ${accessToken}`,
        },
        signal: AbortSignal.timeout(connector.timeout_ms || 15_000),
      });
      const json: any = await r.json().catch(() => ({}));
      if (!r.ok || json?.error) {
        return {
          ok: false,
          connector_id: connector.connector_id,
          driver: connector.driver,
          latency_ms: Date.now() - started,
          summary: json?.error?.message || `Official Meta API HTTP ${r.status}`,
        };
      }
      const handle = json?.username ? `@${json.username}` : json?.id || targetId;
      const acctType = json?.account_type ? `, ${json.account_type}` : '';
      return {
        ok: true,
        connector_id: connector.connector_id,
        driver: connector.driver,
        latency_ms: Date.now() - started,
        summary: `Official Meta Instagram API connected (${handle}${acctType})`,
        output: JSON.stringify(json, null, 2),
      };
    }

    if (connector.driver === 'mcp-http') {
      const url = String(connector.config?.url || '').trim();
      if (!url) {
        return { ok: false, connector_id: connector.connector_id, driver: connector.driver, latency_ms: Date.now() - started, summary: 'Missing config.url' };
      }
      const headers: Record<string, string> = { 'content-type': 'application/json', accept: 'application/json, text/event-stream' };
      const tok = connector.resolved_secrets?.bearer_token || connector.resolved_secrets?.access_token;
      if (tok) headers.authorization = `Bearer ${tok}`;
      const r = await fetchImpl(url, {
        method: 'POST',
        headers,
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'ping' }),
        signal: AbortSignal.timeout(connector.timeout_ms || 10_000),
      });
      return {
        ok: r.ok || r.status === 202,
        connector_id: connector.connector_id,
        driver: connector.driver,
        latency_ms: Date.now() - started,
        summary: `MCP HTTP ping -> HTTP ${r.status}`,
      };
    }

    if (connector.driver === 'mcp-stdio') {
      const cmd = String(connector.config?.command || '').trim();
      const ok = Boolean(cmd && hasBinary(cmd));
      return {
        ok,
        connector_id: connector.connector_id,
        driver: connector.driver,
        latency_ms: Date.now() - started,
        summary: ok ? `Stdio MCP binary '${cmd}' found on PATH` : `Binary '${cmd || '(unset)'}' not found on PATH`,
      };
    }

    if (connector.driver === 'social-reach') {
      const ok = hasBinary('agent-reach');
      return {
        ok,
        connector_id: connector.connector_id,
        driver: connector.driver,
        latency_ms: Date.now() - started,
        summary: ok ? `agent-reach ready for channel '${connector.config?.channel || 'web'}'` : 'agent-reach binary not installed on PATH',
      };
    }

    return {
      ok: false,
      connector_id: connector.connector_id,
      driver: connector.driver,
      latency_ms: Date.now() - started,
      summary: `Unsupported driver '${connector.driver}'`,
    };
  } catch (err: any) {
    return {
      ok: false,
      connector_id: connector.connector_id,
      driver: connector.driver,
      latency_ms: Date.now() - started,
      summary: err?.message || 'Connector test failed',
    };
  }
}
