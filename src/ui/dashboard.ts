import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import zlib from 'node:zlib';
import grpc from '@grpc/grpc-js';
import type { ControlPlaneServer } from '@let-them-talk/core';
import { CapabilityPillar, MemoryTier, PillarMask, loadPamProto, resolveDefaultBranding } from '@let-them-talk/proto';
import type { MeshBrandingSettings } from '@let-them-talk/proto';
import * as pluginsPkg from '@let-them-talk/plugins';
import { OFFICIAL_PLUGIN_CATALOG, loadPluginCatalog } from '@let-them-talk/plugins';
import { maybeRefreshInstagramTokens, testConnectorHealth } from '../connectors/connector-runtime.ts';

export interface MissionControlOptions {
  host?: string;
  port?: number;
  adminToken?: string;
  ingressToken?: string;
  publicBaseUrl?: string;
  walkthroughDir?: string;
  onSettingsChanged?: (settings: any) => void;
}

const MAX_JSON_BODY_BYTES = 1024 * 1024;

function deriveScopedToken(masterToken: string, pluginId: string, tokenPrefix?: string): string {
  const fn = (pluginsPkg as any).derivePluginIngressToken;
  if (typeof fn === 'function') {
    return fn(masterToken, pluginId, tokenPrefix);
  }
  const pfx = (tokenPrefix || 'ltt').trim();
  return crypto.createHmac('sha256', masterToken).update(`${pfx}:ingress:${pluginId}`).digest('hex');
}

function escapeHtml(value: string): string {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function fallbackWellKnownResponse(
  pathname: string,
  res: http.ServerResponse,
  publicBaseUrl: string,
): boolean {
  const base = publicBaseUrl.replace(/\/+$/, '');
  const headers = {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'public, max-age=300',
    'access-control-allow-origin': '*',
  };

  if (pathname === '/.well-known/oauth-protected-resource') {
    res.writeHead(200, headers);
    res.end(
      JSON.stringify({
        resource: base,
        authorization_servers: [base],
        bearer_methods_supported: ['header'],
        scopes_supported: ['mesh:read', 'mesh:write', 'mesh:dispatch', 'mesh:memory'],
        resource_documentation: `${base}/privacy`,
      }),
    );
    return true;
  }

  if (
    pathname === '/.well-known/oauth-authorization-server' ||
    pathname === '/.well-known/openid-configuration'
  ) {
    res.writeHead(200, headers);
    res.end(
      JSON.stringify({
        issuer: base,
        authorization_endpoint: `${base}/oauth/authorize`,
        token_endpoint: `${base}/oauth/token`,
        registration_endpoint: `${base}/oauth/register`,
        response_types_supported: ['code'],
        grant_types_supported: ['authorization_code', 'refresh_token'],
        code_challenge_methods_supported: ['S256'],
        token_endpoint_auth_methods_supported: ['none', 'client_secret_post'],
        scopes_supported: ['mesh:read', 'mesh:write', 'mesh:dispatch', 'mesh:memory'],
        service_documentation: `${base}/privacy`,
      }),
    );
    return true;
  }

  return false;
}

function readJsonBody(req: http.IncomingMessage): Promise<any> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    req.on('data', (c) => {
      const buf = Buffer.isBuffer(c) ? c : Buffer.from(c);
      total += buf.length;
      if (total > MAX_JSON_BODY_BYTES) {
        reject(new Error('Request body too large'));
        req.destroy();
        return;
      }
      chunks.push(buf);
    });
    req.on('end', () => {
      try {
        const raw = Buffer.concat(chunks).toString('utf8').trim();
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        reject(new Error('Invalid JSON body'));
      }
    });
    req.on('error', reject);
  });
}

export class MissionControlDashboard {
  core: ControlPlaneServer;
  server: http.Server;
  port: number;
  host: string;
  adminToken: string;
  ingressToken: string;
  publicBaseUrl: string;
  walkthroughDir: string;
  cookieDigest: string;
  sseClients: Set<http.ServerResponse>;
  keepaliveTimer: NodeJS.Timeout | null;
  onSettingsChanged?: (settings: any) => void;

  constructor(core: ControlPlaneServer, opts: MissionControlOptions = {}) {
    this.core = core;
    this.host = opts.host ?? '127.0.0.1';
    this.port = opts.port ?? 8080;
    this.adminToken =
      opts.adminToken || process.env.PAM_ADMIN_TOKEN || process.env.PAM_SHARED_SECRET || process.env.PAM_DEFAULT_DEV_SECRET || 'ltt-dev-secret';
    this.ingressToken =
      opts.ingressToken || process.env.PAM_INGRESS_TOKEN || process.env.PAM_SHARED_SECRET || this.adminToken;
    this.publicBaseUrl = (opts.publicBaseUrl || '').trim().replace(/\/+$/, '');
    this.walkthroughDir = path.resolve(
      opts.walkthroughDir || process.env.PAM_WALKTHROUGH_DIR || path.join(process.env.PAM_DATA_DIR || './data', 'walkthrough'),
    );
    this.cookieDigest = crypto.createHash('sha256').update(`pam_ui:${this.adminToken}`).digest('hex');
    this.sseClients = new Set();
    this.keepaliveTimer = null;
    this.onSettingsChanged = opts.onSettingsChanged;
    this.initChatSchema();
    this.server = http.createServer((req, res) => {
      void this.route(req, res);
    });

    // Hook into ControlPlaneServer audit stream for real-time push
    const origEmit = this.core.emitAudit.bind(this.core);
    this.core.emitAudit = (category, pluginId, graphId, summary, meta) => {
      origEmit(category, pluginId, graphId, summary, meta);
      const evt = this.core.auditHistory[this.core.auditHistory.length - 1];
      const payload = `data: ${JSON.stringify(evt)}\n\n`;
      for (const client of this.sseClients) {
        try {
          client.write(payload);
        } catch {
          this.sseClients.delete(client);
        }
      }
    };
  }

  async start(): Promise<number> {
    this.keepaliveTimer = setInterval(() => {
      const ping = `: keepalive ${Date.now()}\n\n`;
      for (const c of this.sseClients) {
        try {
          c.write(ping);
        } catch {
          this.sseClients.delete(c);
        }
      }
    }, 25_000);
    this.keepaliveTimer.unref?.();

    return new Promise((resolve, reject) => {
      this.server.on('error', reject);
      this.server.listen(this.port, this.host, () => {
        const addr = this.server.address();
        this.port = typeof addr === 'object' && addr ? addr.port : this.port;
        resolve(this.port);
      });
    });
  }

  async stop(): Promise<void> {
    if (this.keepaliveTimer) {
      clearInterval(this.keepaliveTimer);
      this.keepaliveTimer = null;
    }
    for (const c of this.sseClients) {
      try {
        c.end();
      } catch {
        // ignore
      }
    }
    this.sseClients.clear();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  private safeEqual(a: string, b: string): boolean {
    const ba = Buffer.from(a);
    const bb = Buffer.from(b);
    return ba.length === bb.length && crypto.timingSafeEqual(ba, bb);
  }

  private isAuthenticated(req: http.IncomingMessage): boolean {
    const auth = req.headers.authorization || '';
    if (auth.startsWith('Bearer ') && this.safeEqual(auth.slice(7), this.adminToken)) {
      return true;
    }
    const cookieHeader = req.headers.cookie || '';
    for (const part of cookieHeader.split(';')) {
      const [k, v] = part.trim().split('=');
      if (k === 'pam_admin' && v && this.safeEqual(v, this.cookieDigest)) {
        return true;
      }
    }
    return false;
  }

  private initChatSchema(): void {
    this.core.db.exec(`
      CREATE TABLE IF NOT EXISTS chat_messages (
        message_id TEXT PRIMARY KEY,
        thread_id TEXT NOT NULL,
        thread_title TEXT NOT NULL,
        role TEXT NOT NULL,
        target_agent TEXT NOT NULL,
        pillars_csv TEXT NOT NULL,
        namespace TEXT NOT NULL,
        content TEXT NOT NULL,
        status TEXT NOT NULL,
        graph_id TEXT NOT NULL DEFAULT '',
        planned_nodes_json TEXT NOT NULL DEFAULT '[]',
        waves_json TEXT NOT NULL DEFAULT '[]',
        approval_ticket_id TEXT NOT NULL DEFAULT '',
        approval_reason TEXT NOT NULL DEFAULT '',
        outputs_json TEXT NOT NULL DEFAULT '[]',
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_chat_thread_ts ON chat_messages(thread_id, created_at_ms ASC);
    `);
  }

  private async submitGraphRequest(request: Record<string, any>): Promise<any> {
    const targetAddr = this.core.boundUdsPath
      ? `unix://${this.core.boundUdsPath}`
      : this.core.boundTcpPort
        ? `127.0.0.1:${this.core.boundTcpPort}`
        : '';

    if (targetAddr) {
      const pam = loadPamProto();
      const client = new pam.ControlPlaneService(targetAddr, grpc.credentials.createInsecure());
      try {
        return await new Promise((resolve, reject) => {
          client.SubmitTaskGraph(request, (err: any, resp: any) => (err ? reject(err) : resolve(resp)));
        });
      } finally {
        client.close();
      }
    }

    return await new Promise((resolve, reject) => {
      (this.core as any).handleSubmitTaskGraph({ request }, (err: any, resp: any) =>
        err ? reject(new Error(err.message || 'Dispatch failed')) : resolve(resp),
      );
    });
  }

  private async submitCompoundPrompt(
    prompt: string,
    pillars: string[],
    namespace: string,
    inputs: any[] = [],
  ): Promise<any> {
    const normalized = pillars.length > 0 ? pillars : ['RESEARCH'];
    let mask = 0;
    for (const raw of normalized) {
      const p = String(raw).toUpperCase().replace(/^PILLAR_/, '');
      if (p === 'RESEARCH') mask |= PillarMask.RESEARCH;
      if (p === 'CONTENT') mask |= PillarMask.CONTENT;
      if (p === 'MEMORY') mask |= PillarMask.MEMORY;
      if (p === 'TASKS') mask |= PillarMask.TASKS;
      if (p === 'CODING') mask |= PillarMask.CODING;
    }
    if (mask === 0) mask = PillarMask.RESEARCH;

    return this.submitGraphRequest({
      caller_plugin_id: 'mission-control-ui',
      caller_turn_id: `ui_${crypto.randomBytes(5).toString('hex')}`,
      compound: {
        pillars_mask: mask,
        prompt,
        namespace: namespace || 'global',
        ...(inputs.length > 0 ? { inputs } : {}),
      },
    });
  }

  private inferChatPillars(prompt: string): string[] {
    const text = String(prompt || '');
    const lower = text.toLowerCase();
    const out: string[] = [];
    const add = (p: string) => {
      if (!out.includes(p)) out.push(p);
    };

    if (/\b(memory|remember|recall|fact|decision|stored)\b/i.test(text)) add('MEMORY');
    if (/\b(research|trend|search|find|analyze|compare|latest|news|audit|stats|insights)\b/i.test(text)) {
      add('RESEARCH');
    }
    if (/\b(code|typescript|javascript|python|bug|fix|implement|refactor|function|pr|git)\b/i.test(text)) {
      add('CODING');
    }
    if (/\b(schedule|calendar|sheet|doc|todo|checklist|timeline|milestone)\b/i.test(text)) add('TASKS');
    if (/\b(instagram|reel|reels|carousel|story|caption|hook|thread|post|draft|copy|social|whatsapp|ig\s+@)\b/i.test(text)) {
      add('CONTENT');
    }

    const connectors = this.core.settingsStore.get().connectors || {};
    for (const conn of Object.values<any>(connectors)) {
      if (!conn || !conn.enabled || !Array.isArray(conn.assigned_agents) || conn.assigned_agents.length === 0) continue;
      const keywords: string[] = Array.isArray(conn.trigger_keywords) ? conn.trigger_keywords : [];
      if (!keywords.some((kw) => kw && lower.includes(String(kw).toLowerCase()))) continue;
      const grants = (Array.isArray(conn.grant_pillars) ? conn.grant_pillars : ['RESEARCH']).map((p: string) =>
        String(p).toUpperCase().replace(/^PILLAR_/, ''),
      );
      if (!grants.some((g) => out.includes(g))) {
        const wantsResearch = /\b(analyze|stats|insights|find|check|audit|search|list)\b/i.test(text);
        if (wantsResearch && grants.includes('RESEARCH')) add('RESEARCH');
        else if (grants.includes('CONTENT')) add('CONTENT');
        else if (grants[0]) add(grants[0]);
      }
    }

    return out.length > 0 ? out : ['RESEARCH'];
  }

  private async submitExplicitAgentGraph(
    prompt: string,
    targetAgent: string,
    requestedPillars: string[],
    namespace: string,
    inputs: any[] = [],
  ): Promise<any> {
    const catalog = loadPluginCatalog();
    const connectors = this.core.settingsStore.get().connectors || {};
    const profile = catalog[targetAgent];
    const supported = new Set<string>();
    for (const p of profile?.pillars || []) {
      supported.add(String(p.pillar).toUpperCase().replace(/^PILLAR_/, ''));
    }
    for (const conn of Object.values<any>(connectors)) {
      if (!conn || !conn.enabled) continue;
      const agents: string[] = Array.isArray(conn.assigned_agents) ? conn.assigned_agents : [];
      if (!agents.includes('*') && !agents.includes(targetAgent)) continue;
      for (const gp of conn.grant_pillars || ['RESEARCH']) {
        supported.add(String(gp).toUpperCase().replace(/^PILLAR_/, ''));
      }
    }

    const explicitList = requestedPillars
      .map((p) => String(p).toUpperCase().replace(/^PILLAR_/, ''))
      .filter((p) => p && p !== 'AUTO');

    let chosen: string[];
    if (explicitList.length > 0) {
      chosen = explicitList;
    } else {
      const inferred = this.inferChatPillars(prompt).filter((p) => supported.has(p));
      if (inferred.length > 0) {
        chosen = inferred;
      } else {
        const primary = Array.from(supported)[0] || 'RESEARCH';
        chosen = [primary];
      }
    }

    // Evaluate DIFC connector mutation gate strictly on current user prompt
    const promptLower = String(prompt || '').toLowerCase();
    const isMutationPrompt =
      /\b(publish|post\s+(?:this|a|the|to)|reply\s+to|comment\s+on|upload|schedule\s+(?:reel|post)|delete\s+(?:post|comment)|send\s+dm)\b/i.test(
        prompt || '',
      );
    let targetToolId = 'mesh.read_only';
    for (const conn of Object.values<any>(connectors)) {
      if (!conn || !conn.enabled) continue;
      const agents: string[] = Array.isArray(conn.assigned_agents) ? conn.assigned_agents : [];
      if (!agents.includes('*') && !agents.includes(targetAgent)) continue;
      const keywords: string[] = Array.isArray(conn.trigger_keywords) ? conn.trigger_keywords : [];
      if (!keywords.some((kw) => kw && promptLower.includes(String(kw).toLowerCase()))) continue;
      if (conn.mode === 'read_write' && conn.difc?.mutations_require_ed25519 !== false && isMutationPrompt) {
        targetToolId = `connector.${conn.connector_id}.mutate`;
        break;
      }
    }

    const specs: Record<string, { id: string; pillar: string; directive: string }> = {
      MEMORY: { id: 'n_memory', pillar: CapabilityPillar.MEMORY, directive: 'Recall verified facts & past decisions' },
      RESEARCH: { id: 'n_research', pillar: CapabilityPillar.RESEARCH, directive: 'Gather live trends, evidence & references' },
      CODING: { id: 'n_coding', pillar: CapabilityPillar.CODING, directive: 'Architect & implement verified code artifacts' },
      TASKS: { id: 'n_tasks', pillar: CapabilityPillar.TASKS, directive: 'Plan operational tasks & workspace actions' },
      CONTENT: { id: 'n_content', pillar: CapabilityPillar.CONTENT, directive: 'Draft social/creator content & Instagram actions' },
    };

    const nodes = chosen
      .filter((k) => Boolean(specs[k]))
      .map((k) => {
        const s = specs[k];
        return {
          node_id: s.id,
          pillar: s.pillar,
          explicit_plugin_id: targetAgent,
          instruction: `[${s.pillar}] ${s.directive} — User message: ${prompt}`,
          target_tool_id: targetToolId,
          static_inputs: inputs,
          fallbacks: [],
        };
      });

    const has = (id: string) => nodes.some((n) => n.node_id === id);
    const edges: Array<{ from_node: string; to_node: string; role: string }> = [];
    for (const target of ['n_coding', 'n_tasks', 'n_content'].filter(has)) {
      if (has('n_memory')) edges.push({ from_node: 'n_memory', to_node: target, role: 'prior_memory' });
      if (has('n_research')) edges.push({ from_node: 'n_research', to_node: target, role: 'research_evidence' });
    }

    return this.submitGraphRequest({
      caller_plugin_id: 'mission-control-ui',
      caller_turn_id: `ui_${crypto.randomBytes(5).toString('hex')}`,
      graph: {
        graph_id: `grp_${crypto.randomBytes(6).toString('hex')}`,
        namespace: namespace || 'global',
        nodes,
        edges,
      },
    });
  }

  private hydrateChatMessageRow(row: any): any {
    const parseJson = (raw: string, fallback: any) => {
      try {
        return JSON.parse(raw || '');
      } catch {
        return fallback;
      }
    };

    const plannedNodes = parseJson(row.planned_nodes_json, []);
    const waves = parseJson(row.waves_json, []);
    let outputs = parseJson(row.outputs_json, []);
    let status = String(row.status || 'COMPLETED');
    let content = String(row.content || '');
    let approvalTicketId = String(row.approval_ticket_id || '');
    let nodeStates: any[] = [];

    if (row.role === 'assistant' && row.graph_id && (status === 'RUNNING' || status === 'AWAITING_APPROVAL')) {
      const st = this.core.graphs.get(row.graph_id);
      if (st) {
        nodeStates = this.core.buildNodeStates(st);
        const hydrated: Array<{ node_id: string; pillar: string; plugin_id: string; outcome: string; text: string }> = [];
        for (const node of st.graph.nodes) {
          const out = st.nodeOutputs.get(node.node_id);
          if (!out) continue;
          let text = '';
          if (out.artifact?.sha256_hex) {
            try {
              text = this.core.cas.get(out.artifact.sha256_hex).toString('utf8');
            } catch {
              text = '';
            }
          }
          if (!text && out.artifact?.inline_small) {
            text = Buffer.isBuffer(out.artifact.inline_small)
              ? out.artifact.inline_small.toString('utf8')
              : String(out.artifact.inline_small);
          }
          if (!text) {
            text = String(out.artifact?.synopsis || out.detail || '').trim();
          }
          hydrated.push({
            node_id: node.node_id,
            pillar: String(node.pillar),
            plugin_id: out.plugin_id || st.nodeToPlugin.get(node.node_id) || node.explicit_plugin_id || '',
            outcome: String(out.outcome),
            text,
          });
        }
        outputs = hydrated;

        if (st.status === 'COMPLETED' || st.status === 'FAILED') {
          status = st.status;
          approvalTicketId = '';
          if (hydrated.length === 1) {
            content = hydrated[0].text || (st.status === 'FAILED' ? 'Task failed without output.' : '(empty output)');
          } else if (hydrated.length > 1) {
            const wave2 = hydrated.filter((o) => o.node_id !== 'n_memory' && o.node_id !== 'n_research');
            const primary = wave2.length > 0 ? wave2 : hydrated;
            content = primary
              .map((o) => (primary.length > 1 ? `### ${o.plugin_id} (${o.pillar.replace(/^PILLAR_/, '')})\n\n${o.text}` : o.text))
              .join('\n\n---\n\n');
          } else {
            content = st.status === 'FAILED' ? 'Task graph failed to produce an output.' : '(completed)';
          }
          const now = Date.now();
          this.core.db
            .prepare(
              `UPDATE chat_messages
               SET status = ?, content = ?, outputs_json = ?, approval_ticket_id = '', updated_at_ms = ?
               WHERE message_id = ?`,
            )
            .run(status, content, JSON.stringify(outputs), now, row.message_id);
        }
      }
    }

    return {
      message_id: row.message_id,
      thread_id: row.thread_id,
      thread_title: row.thread_title,
      role: row.role,
      target_agent: row.target_agent,
      pillars: String(row.pillars_csv || '').split(',').filter(Boolean),
      namespace: row.namespace,
      content,
      status,
      graph_id: row.graph_id,
      planned_nodes: plannedNodes,
      waves,
      approval_ticket_id: approvalTicketId,
      approval_reason: row.approval_reason || '',
      outputs,
      node_states: nodeStates,
      created_at_ms: Number(row.created_at_ms),
      updated_at_ms: Number(row.updated_at_ms),
    };
  }

  private resolveApproval(ticketId: string, approved: boolean): { ok: boolean; ticketId: string; approved: boolean } {
    const note = approved ? 'Approved via Mission Control UI' : 'Rejected via Mission Control UI';
    const syncChatAfterApproval = () => {
      const now = Date.now();
      if (approved) {
        this.core.db
          .prepare(
            `UPDATE chat_messages SET status = 'RUNNING', approval_ticket_id = '', updated_at_ms = ? WHERE approval_ticket_id = ?`,
          )
          .run(now, ticketId);
      } else {
        this.core.db
          .prepare(
            `UPDATE chat_messages SET status = 'REJECTED', content = 'Action rejected by operator (Ed25519 step-up denied).', approval_ticket_id = '', updated_at_ms = ? WHERE approval_ticket_id = ?`,
          )
          .run(now, ticketId);
      }
    };
    if (typeof (this.core as any).resumeApprovalFromAdmin === 'function') {
      (this.core as any).resumeApprovalFromAdmin(ticketId, approved, note);
      syncChatAfterApproval();
      return { ok: true, ticketId, approved };
    }

    const sig = this.core.security.signStepUpTicket(ticketId, approved);
    const ticket = this.core.security.resolveTicket(ticketId, approved, sig);
    const pending = this.core.pendingApprovalGraphs.get(ticketId);
    this.core.pendingApprovalGraphs.delete(ticketId);

    this.core.emitAudit(
      'APPROVAL',
      'mission-control-ui',
      ticket.graph_id,
      `Step-Up Ticket ${ticket.ticket_id} ${ticket.approved ? 'APPROVED (Ed25519 verified)' : 'REJECTED'}: ${note}`,
    );

    if (ticket.approved && pending && typeof (this.core as any).startGraphExecution === 'function') {
      (this.core as any).startGraphExecution(
        pending.graph,
        pending.req?.caller_plugin_id || 'mission-control-ui',
        ticket.turn_id,
      );
    }

    return { ok: true, ticketId, approved };
  }

  private resolveMemoryConflict(winningId: string, losingId: string, note: string): any {
    const actor = 'mission-control-ui';
    if (typeof (this.core.memory as any).resolveConflict === 'function') {
      const record = (this.core.memory as any).resolveConflict(winningId, losingId, actor, note);
      this.core.emitAudit(
        'MEMORY',
        actor,
        '',
        `Resolved conflict: promoted ${winningId}, superseded ${losingId}${note ? ` (${note})` : ''}`,
      );
      return record;
    }

    // Graceful fallback when running against an older core build without resolveConflict()
    const now = Date.now();
    this.core.db
      .prepare(`UPDATE memory_records SET status = 'ACTIVE', updated_at_ms = ? WHERE memory_id = ?`)
      .run(now, winningId);
    this.core.db
      .prepare(
        `UPDATE memory_records SET status = 'SUPERSEDED', superseded_by_id = ?, updated_at_ms = ? WHERE memory_id = ?`,
      )
      .run(winningId, now, losingId);
    const promoted = this.core.db
      .prepare(`SELECT * FROM memory_records WHERE memory_id = ?`)
      .get(winningId);
    this.core.emitAudit(
      'MEMORY',
      actor,
      '',
      `Resolved conflict: promoted ${winningId}, superseded ${losingId}${note ? ` (${note})` : ''}`,
    );
    return promoted || { memory_id: winningId, status: 'ACTIVE', superseded: losingId };
  }

  private getOrigin(req: http.IncomingMessage): string {
    const resolver = (pluginsPkg as any).resolvePublicBaseUrl;
    if (typeof resolver === 'function') {
      return resolver(req, this.publicBaseUrl);
    }
    if (this.publicBaseUrl) return this.publicBaseUrl;
    if (process.env.PAM_PUBLIC_URL) return process.env.PAM_PUBLIC_URL.replace(/\/+$/, '');
    if (process.env.PAM_DOMAIN) return `https://${process.env.PAM_DOMAIN}`;
    const proto = String(req.headers['x-forwarded-proto'] || 'http').split(',')[0].trim();
    const host = String(req.headers['x-forwarded-host'] || req.headers.host || 'localhost:8080').split(',')[0].trim();
    return `${proto}://${host}`.replace(/\/+$/, '');
  }

  private getBranding(): MeshBrandingSettings {
    return this.core.settingsStore?.get()?.branding ?? resolveDefaultBranding();
  }

  private buildConnectorsPayload(origin: string): Record<string, unknown> {
    const b = this.getBranding();
    const catalog = typeof loadPluginCatalog === 'function' ? loadPluginCatalog() : OFFICIAL_PLUGIN_CATALOG;
    const pluginIds = Object.keys(catalog);
    const connectors = pluginIds.map((id) => {
      const profile = catalog[id];
      const mcpUrl = `${origin}/ingress/${id}/mcp`;
      const scopedToken = deriveScopedToken(this.ingressToken, id, b.token_prefix);
      return {
        plugin_id: id,
        display_name: profile.displayName,
        vendor: profile.vendor,
        online: this.core.activeStreams.has(id),
        mcp_url: mcpUrl,
        scoped_token: scopedToken,
        oauth_client_id: `${b.app_slug}-${id}`,
        pillars: profile.pillars.map((p) => String(p.pillar)),
        allowed_namespaces: profile.allowedNamespaces,
        config_json: {
          mcpServers: {
            [b.app_slug]: {
              transport: 'streamable_http',
              url: mcpUrl,
              headers: {
                Authorization: `Bearer ${scopedToken}`,
              },
            },
          },
        },
      };
    });

    return {
      app_name: b.app_name,
      app_slug: b.app_slug,
      public_base_url: origin,
      privacy_url: `${origin}/privacy`,
      terms_url: `${origin}/terms`,
      oauth: {
        protected_resource_metadata: `${origin}/.well-known/oauth-protected-resource`,
        authorization_server_metadata: `${origin}/.well-known/oauth-authorization-server`,
        openid_configuration: `${origin}/.well-known/openid-configuration`,
        authorization_endpoint: `${origin}/ingress/oauth/authorize`,
        token_endpoint: `${origin}/ingress/oauth/token`,
        registration_endpoint: `${origin}/ingress/oauth/register`,
      },
      connectors,
    };
  }

  private async route(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const url = (req.url || '/').split('?')[0];
    const origin = this.getOrigin(req);
    const brand = this.getBranding();

    // 1. Unauthenticated Public Marketplace Compliance & OAuth Discovery Endpoints
    if (url === '/privacy' && (req.method === 'GET' || req.method === 'HEAD')) {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'public, max-age=300' });
      res.end(req.method === 'HEAD' ? undefined : renderPrivacyHtml(origin, brand));
      return;
    }

    if (url === '/terms' && (req.method === 'GET' || req.method === 'HEAD')) {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'public, max-age=300' });
      res.end(req.method === 'HEAD' ? undefined : renderTermsHtml(origin, brand));
      return;
    }

    if (url === '/logo.svg' && (req.method === 'GET' || req.method === 'HEAD')) {
      res.writeHead(200, {
        'content-type': 'image/svg+xml; charset=utf-8',
        'cache-control': 'public, max-age=86400',
        'access-control-allow-origin': '*',
      });
      res.end(req.method === 'HEAD' ? undefined : renderBrandLogoSvg(brand));
      return;
    }

    if (url === '/logo.png' && (req.method === 'GET' || req.method === 'HEAD')) {
      const png = getBrandLogoPng512();
      res.writeHead(200, {
        'content-type': 'image/png',
        'content-length': String(png.length),
        'cache-control': 'public, max-age=86400',
        'access-control-allow-origin': '*',
      });
      res.end(req.method === 'HEAD' ? undefined : png);
      return;
    }

    const pluginPageMatch = /^\/plugins\/([a-z0-9-]+)$/.exec(url);
    if (pluginPageMatch && (req.method === 'GET' || req.method === 'HEAD')) {
      const catalog = typeof loadPluginCatalog === 'function' ? loadPluginCatalog() : OFFICIAL_PLUGIN_CATALOG;
      const profile = catalog[pluginPageMatch[1]];
      if (profile) {
        res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'public, max-age=300' });
        res.end(req.method === 'HEAD' ? undefined : renderPluginLandingHtml(origin, profile, brand));
        return;
      }
    }

    const walkthroughMatch = /^\/walkthrough\/([a-zA-Z0-9_-]{8,80})(\.mp4)?$/.exec(url);
    if (walkthroughMatch && (req.method === 'GET' || req.method === 'HEAD')) {
      const slug = walkthroughMatch[1];
      const wantsMp4 = Boolean(walkthroughMatch[2]);
      const mp4Path = path.join(this.walkthroughDir, `${slug}.mp4`);
      if (!fs.existsSync(mp4Path)) {
        res.writeHead(404, { 'content-type': 'application/json', 'x-robots-tag': 'noindex, nofollow' });
        res.end(req.method === 'HEAD' ? undefined : JSON.stringify({ error: 'Walkthrough not found' }));
        return;
      }
      if (wantsMp4) {
        const stat = fs.statSync(mp4Path);
        const total = stat.size;
        const rangeHeader = typeof req.headers.range === 'string' ? req.headers.range : '';
        const rangeMatch = /^bytes=(\d*)-(\d*)$/.exec(rangeHeader.trim());
        if (rangeMatch && total > 0) {
          const start = rangeMatch[1] ? Number(rangeMatch[1]) : 0;
          const end = rangeMatch[2] ? Math.min(Number(rangeMatch[2]), total - 1) : total - 1;
          if (!Number.isFinite(start) || !Number.isFinite(end) || start < 0 || start > end || start >= total) {
            res.writeHead(416, { 'content-range': `bytes */${total}`, 'x-robots-tag': 'noindex, nofollow' });
            res.end();
            return;
          }
          res.writeHead(206, {
            'content-type': 'video/mp4',
            'content-length': String(end - start + 1),
            'content-range': `bytes ${start}-${end}/${total}`,
            'accept-ranges': 'bytes',
            'cache-control': 'public, max-age=86400',
            'x-robots-tag': 'noindex, nofollow',
          });
          if (req.method === 'HEAD') {
            res.end();
            return;
          }
          const stream = fs.createReadStream(mp4Path, { start, end });
          req.on('close', () => stream.destroy());
          stream.on('error', () => {
            if (!res.writableEnded) res.end();
          });
          stream.pipe(res);
          return;
        }
        res.writeHead(200, {
          'content-type': 'video/mp4',
          'content-length': String(total),
          'accept-ranges': 'bytes',
          'cache-control': 'public, max-age=86400',
          'x-robots-tag': 'noindex, nofollow',
        });
        if (req.method === 'HEAD') {
          res.end();
          return;
        }
        const stream = fs.createReadStream(mp4Path);
        req.on('close', () => stream.destroy());
        stream.on('error', () => {
          if (!res.writableEnded) res.end();
        });
        stream.pipe(res);
        return;
      }
      res.writeHead(200, {
        'content-type': 'text/html; charset=utf-8',
        'cache-control': 'no-store',
        'x-robots-tag': 'noindex, nofollow',
      });
      res.end(req.method === 'HEAD' ? undefined : renderWalkthroughHtml(origin, slug, brand));
      return;
    }

    if (
      url === '/.well-known/openai-apps-challenge' ||
      url === '/.well-known/oauth-protected-resource' ||
      url === '/.well-known/oauth-authorization-server' ||
      url === '/.well-known/openid-configuration' ||
      url.startsWith('/oauth/')
    ) {
      const oauthHandler = (pluginsPkg as any).handleWellKnownAndOAuth;
      if (typeof oauthHandler === 'function') {
        const handled = await oauthHandler(req, res, {
          publicBaseUrl: origin,
          masterToken: this.ingressToken,
          pluginIds: Object.keys(OFFICIAL_PLUGIN_CATALOG),
          appName: brand.app_name,
          appSlug: brand.app_slug,
          tokenPrefix: brand.token_prefix,
        });
        if (handled) return;
      }
      if (fallbackWellKnownResponse(url, res, origin)) {
        return;
      }
    }

    // 2. Authentication Endpoints
    if (url === '/login' && req.method === 'POST') {
      try {
        const body = await readJsonBody(req);
        if (typeof body.token === 'string' && this.safeEqual(body.token, this.adminToken)) {
          const isHttps = req.headers['x-forwarded-proto'] === 'https';
          const secureAttr = isHttps ? '; Secure' : '';
          res.writeHead(200, {
            'content-type': 'application/json',
            'set-cookie': `pam_admin=${this.cookieDigest}; HttpOnly; SameSite=Strict; Path=/${secureAttr}`,
          });
          res.end(JSON.stringify({ ok: true }));
        } else {
          res.writeHead(401, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'Invalid admin token' }));
        }
      } catch {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'Invalid JSON' }));
      }
      return;
    }

    if (url === '/logout' && req.method === 'POST') {
      res.writeHead(200, {
        'content-type': 'application/json',
        'set-cookie': 'pam_admin=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0',
      });
      res.end(JSON.stringify({ ok: true }));
      return;
    }

    const authed = this.isAuthenticated(req);

    if (url === '/' && !authed) {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' });
      res.end(renderLoginHtml(brand));
      return;
    }

    if (!authed) {
      res.writeHead(401, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: 'Unauthorized' }));
      return;
    }

    // 3. Authenticated Operator Endpoints
    if (url === '/events') {
      res.writeHead(200, {
        'content-type': 'text/event-stream',
        'cache-control': 'no-cache',
        'x-accel-buffering': 'no',
        connection: 'keep-alive',
      });
      res.write(`: connected\n\n`);
      for (const evt of this.core.auditHistory.slice(-40)) {
        res.write(`data: ${JSON.stringify(evt)}\n\n`);
      }
      this.sseClients.add(res);
      req.on('close', () => this.sseClients.delete(res));
      return;
    }

    if (url === '/logs' && req.method === 'GET') {
      const parsed = new URL(req.url || '/logs', origin);
      const graphId = (parsed.searchParams.get('graph_id') || '').trim();
      const pluginId = (parsed.searchParams.get('plugin_id') || '').trim();
      const category = (parsed.searchParams.get('category') || '').trim().toUpperCase();
      const limit = Math.min(Math.max(1, Number(parsed.searchParams.get('limit')) || 100), 500);
      let logs = this.core.auditHistory;
      if (graphId) logs = logs.filter((e) => e.graph_id === graphId);
      if (pluginId) logs = logs.filter((e) => e.plugin_id === pluginId);
      if (category) logs = logs.filter((e) => String(e.category || '').toUpperCase() === category);
      const sliced = logs.slice(-limit);
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ ok: true, count: sliced.length, logs: sliced }));
      return;
    }

    if (url === '/state') {
      const pillars = [
        CapabilityPillar.RESEARCH,
        CapabilityPillar.CONTENT,
        CapabilityPillar.MEMORY,
        CapabilityPillar.TASKS,
        CapabilityPillar.CODING,
      ];
      const routes: Record<string, any[]> = {};
      for (const p of pillars) {
        routes[p] = this.core.router.rankCandidates({ pillar: p, allowOffline: true });
      }
      const memories = this.core.memory.queryMemory({
        namespace: '*',
        tiers: [MemoryTier.CANONICAL, MemoryTier.EPISODIC],
        includeSuperseded: true,
        limit: 30,
      });
      const tickets = [...this.core.security.tickets.values()].filter((t) => !t.resolved);
      const routing_protocol = this.core.settingsStore.get().routing.protocol;
      const graphs = Array.from(this.core.graphs.values())
        .slice(-10)
        .reverse()
        .map((st) => {
          const nodeStates = this.core.buildNodeStates(st);
          const completedNodes = nodeStates.filter((n) => n.state === 'COMPLETED' || n.state === 'FAILED').length;
          return {
            graph_id: st.graph.graph_id,
            namespace: st.graph.namespace || 'global',
            status: st.status,
            started_at_ms: st.started_at_ms,
            completed_nodes: completedNodes,
            total_nodes: nodeStates.length,
            node_states: nodeStates,
          };
        });

      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ routes, memories, tickets, routing_protocol, graphs }));
      return;
    }

    if (url === '/settings' && req.method === 'GET') {
      const snap = this.core.settingsStore.getSnapshot();
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ ok: true, version: snap.revision, ...snap }));
      return;
    }

    if (url === '/settings' && req.method === 'PUT') {
      try {
        const body = await readJsonBody(req);
        const patch = body && typeof body.settings === 'object' && body.settings !== null ? body.settings : body;
        const merge = body?.merge !== false;
        const actor = typeof body?.actor === 'string' && body.actor.trim() ? body.actor.trim() : 'mission-control-ui';
        const snap = this.core.settingsStore.update(patch, actor, merge);
        this.onSettingsChanged?.(snap.settings);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify({ ok: true, version: snap.revision, ...snap }));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Invalid settings payload' }));
      }
      return;
    }

    if (url === '/settings/reset' && req.method === 'POST') {
      const snap = this.core.settingsStore.reset('mission-control-ui');
      this.onSettingsChanged?.(snap.settings);
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ ok: true, version: snap.revision, ...snap }));
      return;
    }

    if (url === '/connectors' && req.method === 'GET') {
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify(this.buildConnectorsPayload(origin)));
      return;
    }

    if (url === '/platform-connectors' && req.method === 'GET') {
      const settings = this.core.settingsStore.get();
      const agents = Object.keys(loadPluginCatalog());
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(
        JSON.stringify({
          ok: true,
          connectors: settings.connectors || {},
          secrets: this.core.connectorVault.listSecrets(),
          agents,
        }),
      );
      return;
    }

    if (url === '/platform-connectors' && req.method === 'PUT') {
      try {
        const body = await readJsonBody(req);
        const connectorId = typeof body?.connector_id === 'string' ? body.connector_id.trim() : '';
        const patch = body?.patch && typeof body.patch === 'object' ? body.patch : body;
        if (!connectorId) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'connector_id is required' }));
          return;
        }
        const existing = (this.core.settingsStore.get().connectors || {})[connectorId] || {};
        const merged = {
          ...existing,
          ...patch,
          connector_id: connectorId,
        };
        const snap = this.core.settingsStore.update(
          { connectors: { [connectorId]: merged } } as any,
          typeof body?.actor === 'string' && body.actor.trim() ? body.actor.trim() : 'mission-control-ui',
          true,
        );
        this.onSettingsChanged?.(snap.settings);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(
          JSON.stringify({
            ok: true,
            version: snap.revision,
            connector: snap.settings.connectors?.[connectorId] || null,
          }),
        );
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Invalid connector configuration' }));
      }
      return;
    }

    if (url === '/platform-connectors' && req.method === 'DELETE') {
      try {
        const parsed = new URL(req.url || '/', 'http://127.0.0.1');
        const connectorId = (parsed.searchParams.get('id') || '').trim();
        if (!connectorId) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'Query parameter ?id=<connector_id> is required' }));
          return;
        }
        const snap = this.core.settingsStore.update(
          { connectors: { [connectorId]: null } } as any,
          'mission-control-ui',
          true,
        );
        this.onSettingsChanged?.(snap.settings);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify({ ok: true, version: snap.revision, deleted: connectorId }));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Failed to delete connector' }));
      }
      return;
    }

    if (url === '/platform-connectors/secrets' && req.method === 'POST') {
      try {
        const body = await readJsonBody(req);
        const secretKey = typeof body?.secret_key === 'string' ? body.secret_key.trim() : '';
        const value = typeof body?.value === 'string' ? body.value : '';
        if (!secretKey || !value) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'secret_key and non-empty value are required' }));
          return;
        }
        const actor = typeof body?.actor === 'string' && body.actor.trim() ? body.actor.trim() : 'mission-control-ui';
        const meta = this.core.connectorVault.setSecret(secretKey, value, actor);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify({ ok: true, secret: meta, secrets: this.core.connectorVault.listSecrets() }));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Failed to store secret' }));
      }
      return;
    }

    if (url === '/platform-connectors/secrets' && req.method === 'DELETE') {
      try {
        const parsed = new URL(req.url || '/', 'http://127.0.0.1');
        const secretKey = (parsed.searchParams.get('key') || '').trim();
        if (!secretKey) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'Query parameter ?key=<secret_key> is required' }));
          return;
        }
        const deleted = this.core.connectorVault.deleteSecret(secretKey);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify({ ok: true, deleted, secrets: this.core.connectorVault.listSecrets() }));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Failed to delete secret' }));
      }
      return;
    }

    if (url === '/platform-connectors/test' && req.method === 'POST') {
      try {
        const body = await readJsonBody(req);
        const connectorId = typeof body?.connector_id === 'string' ? body.connector_id.trim() : '';
        const target = typeof body?.target === 'string' ? body.target.trim() : undefined;
        const conn = (this.core.settingsStore.get().connectors || {})[connectorId];
        if (!conn) {
          res.writeHead(404, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: `Unknown connector: ${connectorId}` }));
          return;
        }
        const resolvedSecrets: Record<string, string> = {};
        for (const [k, ref] of Object.entries(conn.secrets || {})) {
          const val = this.core.connectorVault.resolveSecretRef(String(ref || ''));
          if (val) resolvedSecrets[k] = val;
        }
        const result = await testConnectorHealth({ ...conn, resolved_secrets: resolvedSecrets }, { target });
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify(result));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Connector health check failed' }));
      }
      return;
    }

    if (url === '/platform-connectors/refresh-token' && req.method === 'POST') {
      try {
        const body = await readJsonBody(req);
        const connectorId = typeof body?.connector_id === 'string' ? body.connector_id.trim() || undefined : undefined;
        const force = body?.force !== false;
        const result = await maybeRefreshInstagramTokens(this.core, { connectorId, force });
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify(result));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Instagram token refresh failed' }));
      }
      return;
    }

    if (url === '/chat/threads' && req.method === 'GET') {
      const parsed = new URL(req.url || '/chat/threads', origin);
      const reqThreadId = (parsed.searchParams.get('thread_id') || '').trim();
      const threads = this.core.db
        .prepare(
          `SELECT thread_id,
                  MAX(thread_title) AS title,
                  MAX(target_agent) AS last_agent,
                  MAX(namespace) AS namespace,
                  COUNT(*) AS message_count,
                  MAX(updated_at_ms) AS updated_at_ms
           FROM chat_messages
           GROUP BY thread_id
           ORDER BY updated_at_ms DESC
           LIMIT 40`,
        )
        .all() as any[];

      const activeThreadId = reqThreadId || (threads[0]?.thread_id ? String(threads[0].thread_id) : '');
      const rawMessages = activeThreadId
        ? (this.core.db
            .prepare(`SELECT * FROM chat_messages WHERE thread_id = ? ORDER BY created_at_ms ASC LIMIT 100`)
            .all(activeThreadId) as any[])
        : [];
      const messages = rawMessages.map((r) => this.hydrateChatMessageRow(r));
      const now = Date.now();
      const workerActive = Array.from(this.core.router.plugins.values()).some(
        (p) => (p.last_consumer_activity_ms ?? 0) > now - 60_000,
      );
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(
        JSON.stringify({
          ok: true,
          threads,
          active_thread_id: activeThreadId,
          messages,
          worker_active: workerActive,
        }),
      );
      return;
    }

    if (url === '/chat/threads' && req.method === 'DELETE') {
      const parsed = new URL(req.url || '/chat/threads', origin);
      const threadId = (parsed.searchParams.get('thread_id') || '').trim();
      if (!threadId) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'Query parameter ?thread_id=<id> is required' }));
        return;
      }
      this.core.db.prepare('DELETE FROM chat_messages WHERE thread_id = ?').run(threadId);
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      res.end(JSON.stringify({ ok: true, deleted: threadId }));
      return;
    }

    if (url === '/chat/send' && req.method === 'POST') {
      try {
        const body = await readJsonBody(req);
        const message = typeof body?.message === 'string' ? body.message.trim() : '';
        if (!message) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'message is required' }));
          return;
        }
        const reqThreadId = typeof body?.thread_id === 'string' ? body.thread_id.trim() : '';
        const threadId =
          reqThreadId && reqThreadId !== 'new' ? reqThreadId : `thr_${crypto.randomBytes(5).toString('hex')}`;
        const existingTitleRow = this.core.db
          .prepare('SELECT thread_title FROM chat_messages WHERE thread_id = ? ORDER BY created_at_ms ASC LIMIT 1')
          .get(threadId) as { thread_title: string } | undefined;
        const threadTitle =
          existingTitleRow?.thread_title || message.replace(/\s+/g, ' ').slice(0, 52) || 'New Conversation';

        const targetAgent =
          typeof body?.target_agent === 'string' && body.target_agent.trim() ? body.target_agent.trim() : 'auto';
        const namespace =
          typeof body?.namespace === 'string' && body.namespace.trim() ? body.namespace.trim() : 'global';
        const rawPillars = Array.isArray(body?.pillars) ? body.pillars.map(String) : ['AUTO'];
        const effectivePillars =
          rawPillars.length > 0 && !rawPillars.includes('AUTO') ? rawPillars : this.inferChatPillars(message);

        // Gather up to last 6 turns in this thread as a CAS ContextSlice (keeps current prompt clean)
        const priorRows = this.core.db
          .prepare(
            `SELECT role, target_agent, content FROM chat_messages
             WHERE thread_id = ? AND (role = 'user' OR status = 'COMPLETED')
             ORDER BY created_at_ms DESC LIMIT 6`,
          )
          .all(threadId) as Array<{ role: string; target_agent: string; content: string }>;
        const historyInputs: any[] = [];
        if (priorRows.length > 0) {
          const transcript = priorRows
            .reverse()
            .map((r) => `${r.role === 'user' ? 'User' : `Assistant (${r.target_agent})`}: ${String(r.content || '').slice(0, 900)}`)
            .join('\n\n')
            .slice(0, 4_000);
          const histRef = this.core.cas.put({
            data: Buffer.from(transcript, 'utf8'),
            mimeType: 'text/markdown',
            synopsis: 'Prior conversation turns in this chat thread',
          });
          historyInputs.push({ artifact: histRef, role: 'chat_history', selector: '' });
        }

        const now = Date.now();
        const userMsgId = `msg_${crypto.randomBytes(6).toString('hex')}`;
        this.core.db
          .prepare(
            `INSERT INTO chat_messages(
              message_id, thread_id, thread_title, role, target_agent, pillars_csv, namespace,
              content, status, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, 'user', ?, ?, ?, ?, 'COMPLETED', ?, ?)`,
          )
          .run(userMsgId, threadId, threadTitle, targetAgent, effectivePillars.join(','), namespace, message, now, now);

        const resp =
          targetAgent === 'auto'
            ? await this.submitCompoundPrompt(message, effectivePillars, namespace, historyInputs)
            : await this.submitExplicitAgentGraph(message, targetAgent, rawPillars, namespace, historyInputs);

        const approvalTicketId = String(resp?.approval_ticket_id || '');
        const approvalReason = String(resp?.approval_reason || '');
        const unsatisfied = Array.isArray(resp?.unsatisfied_pillars) ? resp.unsatisfied_pillars : [];
        let status = 'RUNNING';
        let initialContent = '';
        if (approvalTicketId) {
          status = 'AWAITING_APPROVAL';
          initialContent = approvalReason || 'Paused for Ed25519 step-up approval.';
        } else if (unsatisfied.length > 0) {
          status = 'FAILED';
          initialContent = `No eligible online agent available for: ${unsatisfied.join(', ')}.`;
        }

        const assistantMsgId = `msg_${crypto.randomBytes(6).toString('hex')}`;
        const ts2 = Date.now() + 1;
        this.core.db
          .prepare(
            `INSERT INTO chat_messages(
              message_id, thread_id, thread_title, role, target_agent, pillars_csv, namespace,
              content, status, graph_id, planned_nodes_json, waves_json,
              approval_ticket_id, approval_reason, outputs_json, created_at_ms, updated_at_ms
            ) VALUES (?, ?, ?, 'assistant', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', ?, ?)`,
          )
          .run(
            assistantMsgId,
            threadId,
            threadTitle,
            targetAgent,
            effectivePillars.join(','),
            namespace,
            initialContent,
            status,
            String(resp?.graph_id || ''),
            JSON.stringify(resp?.planned_nodes || []),
            JSON.stringify(resp?.waves || []),
            approvalTicketId,
            approvalReason,
            ts2,
            ts2,
          );

        const userRow = this.core.db.prepare('SELECT * FROM chat_messages WHERE message_id = ?').get(userMsgId);
        const asstRow = this.core.db.prepare('SELECT * FROM chat_messages WHERE message_id = ?').get(assistantMsgId);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(
          JSON.stringify({
            ok: true,
            thread_id: threadId,
            user_message: this.hydrateChatMessageRow(userRow),
            assistant_message: this.hydrateChatMessageRow(asstRow),
          }),
        );
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Chat dispatch failed' }));
      }
      return;
    }

    if (url === '/dispatch' && req.method === 'POST') {
      try {
        const body = await readJsonBody(req);
        const prompt = typeof body.prompt === 'string' ? body.prompt.trim() : '';
        if (!prompt) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'prompt is required' }));
          return;
        }
        const pillars = Array.isArray(body.pillars) ? body.pillars.map(String) : ['RESEARCH'];
        const namespace = typeof body.namespace === 'string' && body.namespace.trim() ? body.namespace.trim() : 'global';
        const resp = await this.submitCompoundPrompt(prompt, pillars, namespace);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(
          JSON.stringify({
            ok: true,
            graph_id: resp.graph_id || '',
            planned_nodes: resp.planned_nodes || [],
            waves: resp.waves || [],
            unsatisfied_pillars: resp.unsatisfied_pillars || [],
            approval_ticket_id: resp.approval_ticket_id || '',
            approval_reason: resp.approval_reason || '',
          }),
        );
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Dispatch failed' }));
      }
      return;
    }

    if (url === '/conflicts/resolve' && req.method === 'POST') {
      try {
        const body = await readJsonBody(req);
        const winningId = typeof body.winning_memory_id === 'string' ? body.winning_memory_id.trim() : '';
        const losingId = typeof body.losing_memory_id === 'string' ? body.losing_memory_id.trim() : '';
        const note = typeof body.note === 'string' ? body.note.trim() : '';
        if (!winningId || !losingId) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'winning_memory_id and losing_memory_id are required' }));
          return;
        }
        const record = this.resolveMemoryConflict(winningId, losingId, note);
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
        res.end(JSON.stringify({ ok: true, record }));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Conflict resolution failed' }));
      }
      return;
    }

    const approveMatch = /^\/approve\/([a-zA-Z0-9_-]+)\/(yes|no)$/.exec(url);
    if (approveMatch && req.method === 'POST') {
      const [, ticketId, decision] = approveMatch;
      try {
        const approved = decision === 'yes';
        const result = this.resolveApproval(ticketId, approved);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(result));
      } catch (err: any) {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: err?.message || 'Approval failed' }));
      }
      return;
    }

    res.writeHead(200, {
      'content-type': 'text/html; charset=utf-8',
      'cache-control': 'no-store',
      'x-content-type-options': 'nosniff',
      'x-frame-options': 'DENY',
      'referrer-policy': 'strict-origin-when-cross-origin',
    });
    res.end(renderDashboardHtml(brand));
  }
}

function renderBrandLogoSvg(brand: MeshBrandingSettings): string {
  return `<svg xmlns="http://www.w3.org/2000/svg" width="512" height="512" viewBox="0 0 512 512" role="img" aria-label="${escapeHtml(brand.app_name)} Logo">
  <rect width="512" height="512" fill="#0B1020" />
  <rect x="28" y="28" width="456" height="456" rx="88" fill="#111827" stroke="#38BDF8" stroke-width="14" />
  <g stroke="#38BDF8" stroke-width="10" stroke-linecap="round" opacity="0.85">
    <line x1="256" y1="126" x2="368" y2="191" />
    <line x1="368" y1="191" x2="368" y2="321" />
    <line x1="368" y1="321" x2="256" y2="386" />
    <line x1="256" y1="386" x2="144" y2="321" />
    <line x1="144" y1="321" x2="144" y2="191" />
    <line x1="144" y1="191" x2="256" y2="126" />
    <line x1="256" y1="126" x2="256" y2="386" opacity="0.45" />
    <line x1="144" y1="191" x2="368" y2="321" opacity="0.45" />
    <line x1="368" y1="191" x2="144" y2="321" opacity="0.45" />
  </g>
  <circle cx="256" cy="256" r="38" fill="#38BDF8" />
  <circle cx="256" cy="126" r="24" fill="#F8FAFC" stroke="#38BDF8" stroke-width="8" />
  <circle cx="368" cy="191" r="24" fill="#F8FAFC" stroke="#38BDF8" stroke-width="8" />
  <circle cx="368" cy="321" r="24" fill="#F8FAFC" stroke="#38BDF8" stroke-width="8" />
  <circle cx="256" cy="386" r="24" fill="#F8FAFC" stroke="#38BDF8" stroke-width="8" />
  <circle cx="144" cy="321" r="24" fill="#F8FAFC" stroke="#38BDF8" stroke-width="8" />
  <circle cx="144" cy="191" r="24" fill="#F8FAFC" stroke="#38BDF8" stroke-width="8" />
</svg>`;
}

let cachedBrandPng512: Buffer | null = null;

function pngChunk(type: string, data: Buffer): Buffer {
  const typeBuf = Buffer.from(type, 'ascii');
  const lenBuf = Buffer.alloc(4);
  lenBuf.writeUInt32BE(data.length, 0);
  const crcBuf = Buffer.alloc(4);
  crcBuf.writeUInt32BE(zlib.crc32(Buffer.concat([typeBuf, data])) >>> 0, 0);
  return Buffer.concat([lenBuf, typeBuf, data, crcBuf]);
}

function getBrandLogoPng512(): Buffer {
  if (cachedBrandPng512) return cachedBrandPng512;
  const size = 512;
  const raw = Buffer.alloc((size * 3 + 1) * size);
  const nodes = [
    [256, 126],
    [368, 191],
    [368, 321],
    [256, 386],
    [144, 321],
    [144, 191],
  ];

  const distSeg = (px: number, py: number, x1: number, y1: number, x2: number, y2: number): number => {
    const dx = x2 - x1;
    const dy = y2 - y1;
    const t = Math.max(0, Math.min(1, ((px - x1) * dx + (py - y1) * dy) / (dx * dx + dy * dy)));
    return Math.hypot(px - (x1 + t * dx), py - (y1 + t * dy));
  };

  for (let y = 0; y < size; y++) {
    const rowStart = y * (size * 3 + 1);
    raw[rowStart] = 0; // filter None
    for (let x = 0; x < size; x++) {
      // Solid #0B1020 navy plate
      let r = 11;
      let g = 16;
      let b = 32;

      // Outer accent frame
      const inBox = x >= 28 && x <= 484 && y >= 28 && y <= 484;
      const inInner = x >= 42 && x <= 470 && y >= 42 && y <= 470;
      if (inBox && !inInner) {
        r = 56;
        g = 189;
        b = 248;
      } else if (inInner) {
        r = 17;
        g = 24;
        b = 39;
      }

      // Hex ring edges + spokes
      for (let i = 0; i < nodes.length; i++) {
        const [x1, y1] = nodes[i];
        const [x2, y2] = nodes[(i + 1) % nodes.length];
        if (distSeg(x, y, x1, y1, x2, y2) <= 5 || distSeg(x, y, x1, y1, 256, 256) <= 3.5) {
          r = 56;
          g = 189;
          b = 248;
        }
      }

      // Center hub
      if (Math.hypot(x - 256, y - 256) <= 38) {
        r = 56;
        g = 189;
        b = 248;
      }

      // 6 outer agent nodes
      for (const [nx, ny] of nodes) {
        const d = Math.hypot(x - nx, y - ny);
        if (d <= 20) {
          r = 248;
          g = 250;
          b = 252;
        } else if (d <= 28) {
          r = 56;
          g = 189;
          b = 248;
        }
      }

      const idx = rowStart + 1 + x * 3;
      raw[idx] = r;
      raw[idx + 1] = g;
      raw[idx + 2] = b;
    }
  }

  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(size, 0);
  ihdr.writeUInt32BE(size, 4);
  ihdr[8] = 8; // bit depth
  ihdr[9] = 2; // RGB
  ihdr[10] = 0;
  ihdr[11] = 0;
  ihdr[12] = 0;

  const sig = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]);
  cachedBrandPng512 = Buffer.concat([
    sig,
    pngChunk('IHDR', ihdr),
    pngChunk('IDAT', zlib.deflateSync(raw, { level: 6 })),
    pngChunk('IEND', Buffer.alloc(0)),
  ]);
  return cachedBrandPng512;
}

function renderWalkthroughHtml(publicBaseUrl: string, slug: string, brand: MeshBrandingSettings): string {
  const app = escapeHtml(brand.app_name);
  const mp4Url = `${publicBaseUrl}/walkthrough/${slug}.mp4`;
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<meta name="robots" content="noindex,nofollow" />
<title>${app} — Reviewer Video Walkthrough</title>
<style>
  body { font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: #090e1a; color: #e2e8f0; margin: 0; padding: 28px 16px; line-height: 1.6; }
  .wrap { max-width: 980px; margin: 0 auto; background: #111827; border: 1px solid #1f2937; border-radius: 14px; padding: 24px; }
  h1 { color: #38bdf8; margin: 0 0 6px; font-size: 22px; }
  p { color: #94a3b8; font-size: 13px; margin: 0 0 16px; }
  video { width: 100%; max-height: 75vh; border-radius: 10px; background: #000; border: 1px solid #1f2937; }
  .links { margin-top: 14px; display: flex; gap: 16px; flex-wrap: wrap; font-size: 13px; }
  a { color: #38bdf8; text-decoration: none; }
  a:hover { text-decoration: underline; }
</style>
</head>
<body>
  <main class="wrap">
    <h1>${app} — Reviewer Video Walkthrough</h1>
    <p>Unlisted walkthrough demonstrating OAuth 2.1 connection, shared 3-tier memory, and cross-agent task execution.</p>
    <video controls playsinline preload="metadata" src="${escapeHtml(mp4Url)}"></video>
    <div class="links">
      <a href="${escapeHtml(mp4Url)}" target="_blank" rel="noopener">Direct MP4 Stream</a>
      <a href="${escapeHtml(publicBaseUrl)}/privacy" target="_blank" rel="noopener">Privacy Policy</a>
      <a href="${escapeHtml(publicBaseUrl)}/terms" target="_blank" rel="noopener">Terms of Service</a>
    </div>
  </main>
</body>
</html>`;
}

function renderPluginLandingHtml(publicBaseUrl: string, profile: any, brand: MeshBrandingSettings): string {
  const mcpUrl = `${publicBaseUrl}/ingress/${profile.pluginId}/mcp`;
  const pillars = (profile.pillars || []).map((p: any) => String(p.pillar).replace(/^PILLAR_/, '')).join(', ');
  const app = escapeHtml(brand.app_name);
  const repo = escapeHtml(brand.repo_url);
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>${app} Connector — ${escapeHtml(profile.displayName)}</title>
<style>
  body { font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: #090e1a; color: #e2e8f0; margin: 0; padding: 32px 16px; line-height: 1.65; }
  .wrap { max-width: 780px; margin: 0 auto; background: #111827; border: 1px solid #1f2937; border-radius: 14px; padding: 32px; }
  .head { display: flex; align-items: center; gap: 16px; margin-bottom: 18px; }
  .head img { width: 56px; height: 56px; border-radius: 12px; }
  h1 { color: #38bdf8; margin: 0; font-size: 24px; }
  h2 { color: #f8fafc; font-size: 16px; margin-top: 22px; border-bottom: 1px solid #1f2937; padding-bottom: 6px; }
  p, li { color: #cbd5e1; font-size: 14px; }
  code { background: #0f172a; padding: 2px 6px; border-radius: 4px; color: #7dd3fc; font-size: 13px; }
  a { color: #38bdf8; }
</style>
</head>
<body>
  <main class="wrap">
    <div class="head">
      <img src="/logo.svg" alt="${app} Logo" />
      <div>
        <h1>${app} for ${escapeHtml(profile.displayName)}</h1>
        <div style="color:#94a3b8;font-size:13px">${escapeHtml(profile.vendor)} &bull; Pillars: ${escapeHtml(pillars || 'MULTI-PILLAR')} &bull; Streamable HTTP MCP (2025-03-26)</div>
      </div>
    </div>
    <p>This connector links <strong>${escapeHtml(profile.displayName)}</strong> over HTTPS (Streamable HTTP MCP <code>2025-03-26</code> and OAuth 2.1 PKCE) to the ${app} Control Server at <code>${escapeHtml(publicBaseUrl)}</code> (operated by ${escapeHtml(brand.org_name)}; users may also self-host their own private instance from the MIT open-source repository). Calling write or delegation tools (<code>pam_submit_task</code>, <code>pam_reply_task</code>, <code>pam_memory_put</code>) immediately transmits and stores task prompts, output artifacts, and shared memory records on <code>${escapeHtml(publicBaseUrl)}</code> so connected peer agents can access them.</p>
    <h2>Third-Party AI Models &amp; Who Writes Answers</h2>
    <p>When you delegate a task via <code>pam_submit_task</code>, your request is immediately sent to <code>${escapeHtml(publicBaseUrl)}</code> and routed to a connected external AI model—operated by <strong>OpenAI (ChatGPT and Codex)</strong>, <strong>Google (Gemini)</strong>, <strong>xAI (Grok)</strong>, <strong>Meta (Meta AI, Muse, and Muse Spark)</strong>, or <strong>Anthropic (Claude)</strong>—and that external AI model writes the answer returned to you.</p>
    <h2>Endpoints</h2>
    <ul>
      <li><strong>Streamable MCP URL:</strong> <code>${escapeHtml(mcpUrl)}</code></li>
      <li><strong>OAuth Protected Resource (RFC 9728):</strong> <a href="${escapeHtml(publicBaseUrl)}/.well-known/oauth-protected-resource">${escapeHtml(publicBaseUrl)}/.well-known/oauth-protected-resource</a></li>
      <li><strong>OAuth Authorization Server (RFC 8414):</strong> <a href="${escapeHtml(publicBaseUrl)}/.well-known/oauth-authorization-server">${escapeHtml(publicBaseUrl)}/.well-known/oauth-authorization-server</a></li>
      <li><strong>Brand Icons:</strong> <a href="${escapeHtml(publicBaseUrl)}/logo.png">512x512 PNG</a> &bull; <a href="${escapeHtml(publicBaseUrl)}/logo.svg">SVG</a></li>
    </ul>
    <h2>Compliance &amp; Open Source</h2>
    <ul>
      <li><a href="${escapeHtml(publicBaseUrl)}/privacy">Privacy Policy</a> &bull; <a href="${escapeHtml(publicBaseUrl)}/terms">Terms of Service</a></li>
      <li>MIT Open-Source Repository: <a href="${repo}">${repo}</a></li>
    </ul>
  </main>
</body>
</html>`;
}

function renderPrivacyHtml(publicBaseUrl: string, brand: MeshBrandingSettings): string {
  const app = escapeHtml(brand.app_name);
  const org = escapeHtml(brand.org_name);
  const cli = escapeHtml(brand.cli_name);
  const repo = escapeHtml(brand.repo_url);
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Privacy Policy — ${app} Personal Agent Connectors</title>
<style>
  body { font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: #090e1a; color: #e2e8f0; margin: 0; padding: 32px 16px; line-height: 1.65; }
  .wrap { max-width: 780px; margin: 0 auto; background: #111827; border: 1px solid #1f2937; border-radius: 14px; padding: 32px; }
  h1 { color: #38bdf8; margin-top: 0; font-size: 26px; }
  h2 { color: #f8fafc; font-size: 17px; margin-top: 24px; border-bottom: 1px solid #1f2937; padding-bottom: 6px; }
  p, li { color: #cbd5e1; font-size: 14px; }
  code { background: #0f172a; padding: 2px 6px; border-radius: 4px; color: #7dd3fc; font-size: 13px; }
  .meta { color: #94a3b8; font-size: 13px; margin-bottom: 20px; }
  a { color: #38bdf8; }
</style>
</head>
<body>
  <main class="wrap">
    <h1>${app} Connector Privacy Policy</h1>
    <div class="meta">Applies to all official ${app} MCP Connectors (Claude Duet, ChatGPT Dots, Gemini Spark, Grok Bot, Meta Muse, Muse Spark) hosted at <code>${escapeHtml(publicBaseUrl)}</code>.</div>

    <h2>1. Where Data Is Transmitted &amp; Stored</h2>
    <p>When connected to <code>${escapeHtml(publicBaseUrl)}</code> (operated by ${org}), tool calls from your AI client transmit task prompts, task replies, routing feedback, and shared memory entries over TLS 1.3 to <code>${escapeHtml(publicBaseUrl)}</code>, where they are stored in SQLite and a Content-Addressed Store (CAS) so your connected peer agents can read and fulfill them. ${org} does not sell your data. If you prefer private self-hosting, ${app} is open-source (MIT) and can be deployed on your own server by pointing your connector URL to your own domain.</p>

    <h2>2. No Advertising or Analytics Trackers</h2>
    <p>${app} connectors emit no advertising beacons or third-party analytics trackers. Tool traffic flows over TLS 1.3 between your authorized AI client and <code>${escapeHtml(publicBaseUrl)}</code>, and—when you delegate a task—to the peer AI model connectors configured on that server.</p>

    <h2>3. Automatic DLP Secret Redaction</h2>
    <p>Before task instructions or memory entries are dispatched or persisted, the ${app} Control Server runs an in-process Data Loss Prevention (DLP) scrubber to detect and redact common API keys, Bearer tokens, and private keys.</p>

    <h2>4. Cross-Model Delegation Disclosure</h2>
    <p>When you delegate a task via <code>pam_submit_task</code>, your prompt is immediately dispatched through <code>${escapeHtml(publicBaseUrl)}</code> to a connected external AI model service—specifically <strong>OpenAI (ChatGPT / Codex)</strong>, <strong>Google (Gemini)</strong>, <strong>xAI (Grok)</strong>, <strong>Meta (Meta AI / Muse &amp; Muse Spark)</strong>, or <strong>Anthropic (Claude)</strong>—and the selected external AI model writes the returned response.</p>

    <h2>5. Immediate Tool Execution &amp; Optional Server Approval Policies</h2>
    <p>Standard tool calls (such as <code>pam_submit_task</code>, <code>pam_reply_task</code>, <code>pam_memory_put</code>, <code>pam_memory_link</code>, <code>pam_memory_resolve</code>, and <code>pam_artifact_feedback</code>) execute and store data immediately when invoked, and <code>pam_drain_inbox</code> fetches and clears queued tasks from this agent's inbox. Server-side Ed25519 admin approval only pauses tasks when untrusted-labeled external data targets a server-configured high-privilege execution route.</p>

    <h2>6. SQLite &amp; CAS Storage, Retention, and Deletion</h2>
    <p>Shared memory is stored in SQLite (WAL + FTS5) and larger artifacts in a SHA-256 Content-Addressed Store (CAS) on the server hosting <code>${escapeHtml(publicBaseUrl)}</code>. Scratch-tier (<code>TIER_SCRATCH</code>) records expire automatically after their configured TTL (default 1 hour); episodic and canonical memory records, task audit logs, and CAS artifacts are retained until overwritten or deleted by the workspace operator (or within 30 days of a verified deletion request). Operators may back up (<code>${cli} backup</code>), inspect, or permanently delete stored records at any time.</p>

    <h2>7. Scoped Per-Agent Authentication</h2>
    <p>Each connected AI platform uses an isolated HMAC-derived scoped Bearer token or OAuth 2.1 PKCE credential bound to its specific <code>/ingress/&lt;plugin_id&gt;/mcp</code> endpoint.</p>

    <h2>8. Contact &amp; Source Code</h2>
    <p>Source code is publicly auditable under the MIT License at <a href="${repo}">${repo}</a>. See also our <a href="/terms">Terms of Service</a>.</p>
  </main>
</body>
</html>`;
}

function renderTermsHtml(publicBaseUrl: string, brand: MeshBrandingSettings): string {
  const app = escapeHtml(brand.app_name);
  const org = escapeHtml(brand.org_name);
  const cli = escapeHtml(brand.cli_name);
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Terms of Service — ${app} Personal Agent Connectors</title>
<style>
  body { font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: #090e1a; color: #e2e8f0; margin: 0; padding: 32px 16px; line-height: 1.65; }
  .wrap { max-width: 780px; margin: 0 auto; background: #111827; border: 1px solid #1f2937; border-radius: 14px; padding: 32px; }
  h1 { color: #38bdf8; margin-top: 0; font-size: 26px; }
  h2 { color: #f8fafc; font-size: 17px; margin-top: 24px; border-bottom: 1px solid #1f2937; padding-bottom: 6px; }
  p, li { color: #cbd5e1; font-size: 14px; }
  code { background: #0f172a; padding: 2px 6px; border-radius: 4px; color: #7dd3fc; font-size: 13px; }
  .meta { color: #94a3b8; font-size: 13px; margin-bottom: 20px; }
  a { color: #38bdf8; }
</style>
</head>
<body>
  <main class="wrap">
    <h1>${app} Connector Terms of Service</h1>
    <div class="meta">Applies to the ${app} control plane and official MCP connectors served at <code>${escapeHtml(publicBaseUrl)}</code> (operated by ${org}).</div>

    <h2>1. MIT Open-Source License</h2>
    <p>${app} and its official connector bundles are distributed under the MIT License. The software is provided "as is", without warranty of any kind, express or implied, including merchantability, fitness for a particular purpose, or non-infringement.</p>

    <h2>2. Immediate Tool Execution &amp; Operator Responsibility</h2>
    <p>${app} coordinates AI agents across research, content, memory, tasks, and coding pillars via <code>${escapeHtml(publicBaseUrl)}</code>. Standard tool calls (such as submitting tasks, replying to tasks, and writing shared memory) execute and store data immediately on <code>${escapeHtml(publicBaseUrl)}</code> without an extra server-side confirmation step; server-configured high-privilege execution routes can hold untrusted-tainted tasks for operator review via Mission Control or the CLI (<code>${cli} approve</code>). You are responsible for reviewing and auditing actions executed by your connected agents.</p>

    <h2>3. Credentials &amp; Optional Self-Hosting</h2>
    <p>You are responsible for safeguarding your OAuth sessions and scoped agent tokens. If you self-host your own ${app} instance, you are also responsible for securing your server, TLS certificates, <code>PAM_ADMIN_TOKEN</code>, and <code>PAM_INGRESS_TOKEN</code>.</p>

    <h2>4. Third-Party AI Platform Compliance</h2>
    <p>When connecting ${app} to third-party platforms (Anthropic Claude, OpenAI ChatGPT, Google Gemini, xAI Grok, Meta Muse, and Muse Spark), you agree to abide by each platform's respective terms of service, rate limits, and acceptable use policies.</p>

    <h2>5. Limitation of Liability</h2>
    <p>In no event shall the ${app} authors or ${org} contributors be liable for any claim, damages, or other liability arising from the use of this software, the hosted server at <code>${escapeHtml(publicBaseUrl)}</code>, or actions taken by connected AI agents. See also our <a href="/privacy">Privacy Policy</a>.</p>
  </main>
</body>
</html>`;
}

function renderLoginHtml(brand: MeshBrandingSettings): string {
  const app = escapeHtml(brand.app_name);
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>${app} Mission Control — Sign In</title>
<style>
  body { font-family: ui-sans-serif, system-ui, sans-serif; background: #090e1a; color: #e2e8f0; display: flex; align-items: center; justify-content: center; min-height: 100vh; margin: 0; padding: 16px; }
  .box { width: 100%; max-width: 400px; background: #111827; border: 1px solid #1f2937; border-radius: 14px; padding: 28px; box-shadow: 0 20px 50px rgba(0,0,0,0.45); }
  h1 { margin: 0 0 8px; font-size: 21px; color: #38bdf8; }
  p { color: #94a3b8; font-size: 13px; margin: 0 0 18px; line-height: 1.5; }
  input { width: 100%; box-sizing: border-box; padding: 11px 12px; border-radius: 8px; border: 1px solid #334155; background: #090e1a; color: #f8fafc; font-size: 14px; margin-bottom: 12px; }
  button { width: 100%; padding: 11px; border: none; border-radius: 8px; background: #38bdf8; color: #082f49; font-weight: 700; cursor: pointer; font-size: 14px; }
  #err { color: #f87171; font-size: 12px; margin-top: 10px; min-height: 16px; }
  .links { margin-top: 16px; padding-top: 12px; border-top: 1px solid #1f2937; display: flex; gap: 14px; font-size: 12px; }
  .links a { color: #64748b; text-decoration: none; }
  .links a:hover { color: #38bdf8; }
</style>
</head>
<body>
  <div class="box">
    <h1>${app} Mission Control</h1>
    <p>${escapeHtml(brand.tagline)} Enter your <code>PAM_ADMIN_TOKEN</code> to dispatch task graphs, manage connector tokens, configure routing protocols &amp; branding, and sign Ed25519 step-up approvals.</p>
    <input id="tok" type="password" placeholder="Admin token" autofocus />
    <button onclick="login()">Sign In</button>
    <div id="err"></div>
    <div class="links">
      <a href="/privacy">Privacy Policy</a>
      <a href="/terms">Terms of Service</a>
      <a href="/.well-known/oauth-protected-resource">OAuth Metadata</a>
    </div>
  </div>
<script>
async function login() {
  const token = document.getElementById('tok').value.trim();
  const r = await fetch('/login', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ token }) });
  if (r.ok) location.reload();
  else document.getElementById('err').textContent = 'Invalid admin token';
}
document.getElementById('tok').addEventListener('keydown', (e) => { if (e.key === 'Enter') login(); });
</script>
</body>
</html>`;
}

function renderDashboardHtml(brand: MeshBrandingSettings): string {
  const app = escapeHtml(brand.app_name);
  const tag = escapeHtml(brand.tagline);
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>${app} — 24/7 Mission Control</title>
<style>
  :root { --bg: #090e1a; --card: #111827; --border: #1f2937; --accent: #38bdf8; --ok: #10b981; --warn: #f59e0b; --err: #ef4444; --muted: #94a3b8; }
  * { box-sizing: border-box; }
  body { font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background: var(--bg); color: #e2e8f0; margin: 0; padding: 20px; }
  .top { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; flex-wrap: wrap; margin-bottom: 18px; }
  h1 { margin: 0 0 4px; font-size: 22px; color: var(--accent); letter-spacing: -0.01em; }
  .sub { color: var(--muted); font-size: 13px; }
  .top-actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .top-actions a { color: #94a3b8; font-size: 12px; text-decoration: none; padding: 6px 10px; border: 1px solid var(--border); border-radius: 6px; }
  .top-actions a:hover { color: var(--accent); border-color: var(--accent); }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 16px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 16px; }
  .card.wide { grid-column: 1 / -1; }
  .card h2 { margin: 0 0 12px; font-size: 15px; color: #f8fafc; display: flex; justify-content: space-between; align-items: center; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; background: #1e3a8a; color: #93c5fd; margin-right: 6px; }
  .badge.warn { background: #7c2d12; color: #fdba74; }
  .badge.ok { background: #064e3b; color: #6ee7b7; }
  .badge.muted { background: #1f2937; color: #94a3b8; }
  .log { max-height: 360px; overflow-y: auto; font-family: ui-monospace, SFMono-Regular, monospace; font-size: 12px; line-height: 1.55; }
  .row { border-bottom: 1px solid var(--border); padding: 8px 0; }
  .row:last-child { border-bottom: none; }
  button { border: none; border-radius: 6px; padding: 6px 12px; cursor: pointer; font-weight: 600; font-size: 12px; }
  button.primary { background: var(--accent); color: #082f49; }
  button.yes { background: var(--ok); color: #052e16; margin-right: 6px; }
  button.no { background: var(--err); color: #fff; }
  button.sec { background: #1e293b; color: #cbd5e1; margin-right: 6px; }
  button.sec:hover { background: #334155; }
  .launcher { display: grid; gap: 10px; }
  textarea, input[type="text"], input[type="number"], select { width: 100%; background: #090e1a; color: #f8fafc; border: 1px solid #334155; border-radius: 8px; padding: 8px 10px; font-size: 13px; font-family: inherit; }
  .settings-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin-bottom: 12px; }
  .field label { display: block; font-size: 11px; color: var(--muted); margin-bottom: 4px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.03em; }
  .check-row { display: flex; flex-wrap: wrap; gap: 10px; margin: 8px 0 12px; }
  .check-row label { display: inline-flex; align-items: center; gap: 6px; font-size: 12px; background: #0f172a; border: 1px solid #1f2937; padding: 5px 10px; border-radius: 8px; cursor: pointer; }
  .settings-actions { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; margin-top: 10px; }
  .settings-msg { font-size: 12px; color: #93c5fd; font-family: ui-monospace, monospace; }
  .pillars { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }
  .pillars label { display: inline-flex; align-items: center; gap: 5px; font-size: 12px; background: #0f172a; border: 1px solid #1f2937; padding: 5px 10px; border-radius: 999px; cursor: pointer; }
  .dispatch-bar { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
  .dispatch-bar input[type="text"] { width: 180px; }
  .dispatch-out { font-family: ui-monospace, monospace; font-size: 12px; padding: 8px 10px; border-radius: 8px; background: #0f172a; border: 1px solid #1f2937; display: none; }
  .conn-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(290px, 1fr)); gap: 12px; }
  .conn { background: #0b1220; border: 1px solid #1f2937; border-radius: 10px; padding: 12px; }
  .conn-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
  .conn-url { font-family: ui-monospace, monospace; font-size: 11px; color: #94a3b8; word-break: break-all; margin: 6px 0; }
  .conn-actions { display: flex; gap: 6px; flex-wrap: wrap; margin-top: 8px; }
  .taint { margin-top: 4px; font-size: 11px; color: #fdba74; }
  .sr-only { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; border: 0; }
  .view-tabs { display: flex; gap: 4px; border-bottom: 1px solid var(--border); margin-bottom: 16px; overflow-x: auto; }
  .view-tab { position: relative; background: transparent; color: var(--muted); border-radius: 6px 6px 0 0; padding: 10px 16px; font-size: 13px; flex: none; }
  .view-tab:hover { color: #f8fafc; }
  .view-tab[aria-selected="true"] { color: var(--accent); }
  .view-tab[aria-selected="true"]::after { content: ""; position: absolute; inset: auto 0 0; border-block-end: 3px solid var(--accent); }
  .chat-shell { display: grid; grid-template-columns: 260px minmax(0, 1fr); gap: 16px; min-height: calc(100vh - 170px); }
  @media (max-width: 760px) { .chat-shell { grid-template-columns: 1fr; } }
  .chat-sidebar { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 12px; display: flex; flex-direction: column; gap: 10px; max-height: calc(100vh - 170px); }
  .chat-threads { overflow-y: auto; display: flex; flex-direction: column; gap: 6px; flex: 1; }
  .thread-item { display: flex; align-items: center; justify-content: space-between; gap: 6px; padding: 8px 10px; border-radius: 8px; background: #0b1220; border: 1px solid var(--border); cursor: pointer; text-align: left; color: #e2e8f0; width: 100%; }
  .thread-item.active { border-color: var(--accent); background: #0f1d35; }
  .thread-title { font-size: 12px; font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; flex: 1; }
  .thread-del { background: transparent; color: var(--muted); padding: 2px 6px; font-size: 12px; flex: none; }
  .thread-del:hover { color: var(--err); }
  .chat-main { background: var(--card); border: 1px solid var(--border); border-radius: 12px; display: flex; flex-direction: column; max-height: calc(100vh - 170px); min-height: 520px; overflow: hidden; }
  .chat-toolbar { display: flex; gap: 10px; align-items: flex-end; flex-wrap: wrap; padding: 12px 16px; border-bottom: 1px solid var(--border); background: #0b1220; }
  .chat-toolbar .field { min-width: 150px; flex: 1; }
  .chat-log { flex: 1; overflow-y: auto; padding: 16px; display: flex; flex-direction: column; gap: 14px; }
  .chat-empty { margin: auto; max-width: 560px; text-align: center; color: var(--muted); padding: 20px; }
  .chat-empty h3 { color: #f8fafc; margin: 0 0 8px; font-size: 17px; }
  .starter-list { display: flex; flex-wrap: wrap; gap: 8px; justify-content: center; margin-top: 14px; }
  .starter-btn { background: #0b1220; color: #cbd5e1; border: 1px solid #334155; padding: 8px 12px; border-radius: 10px; font-size: 12px; text-align: left; }
  .starter-btn:hover { border-color: var(--accent); color: #f8fafc; }
  .msg { max-width: 88%; display: flex; flex-direction: column; gap: 6px; }
  .msg.user { align-self: flex-end; }
  .msg.assistant { align-self: flex-start; width: min(88%, 780px); }
  .msg-bubble { padding: 12px 14px; border-radius: 12px; font-size: 13.5px; line-height: 1.55; border: 1px solid var(--border); }
  .msg.user .msg-bubble { background: #0c2b44; border-color: #1d4e78; color: #f0f9ff; white-space: pre-wrap; }
  .msg.assistant .msg-bubble { background: #0b1220; color: #e2e8f0; }
  .msg-meta { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; font-size: 11px; color: var(--muted); }
  .msg-body p { margin: 0 0 8px; }
  .msg-body p:last-child { margin-bottom: 0; }
  .msg-body h3, .msg-body h4 { margin: 10px 0 6px; color: #f8fafc; font-size: 14px; }
  .msg-body ul, .msg-body ol { margin: 6px 0 8px 18px; padding: 0; }
  .msg-body li { margin-bottom: 4px; }
  .msg-body pre { background: #050912; border: 1px solid #1f2937; border-radius: 8px; padding: 10px; overflow-x: auto; font-size: 12px; margin: 8px 0; }
  .msg-body code { font-family: ui-monospace, SFMono-Regular, monospace; font-size: 12px; background: #1e293b; padding: 1px 5px; border-radius: 4px; }
  .msg-body pre code { background: transparent; padding: 0; }
  .msg-body a { color: var(--accent); text-decoration: underline; }
  .msg-approval { margin-top: 10px; padding: 10px; border-radius: 8px; background: #2a1808; border: 1px solid #92400e; }
  .msg-approval p { margin: 0 0 8px; font-size: 12px; color: #fde68a; }
  .msg-upstream { margin-top: 10px; border-top: 1px solid var(--border); padding-top: 8px; font-size: 12px; }
  .msg-upstream summary { cursor: pointer; color: var(--accent); font-weight: 600; }
  .chat-composer { display: flex; gap: 10px; align-items: flex-end; padding: 12px 16px; border-top: 1px solid var(--border); background: #0b1220; }
  #chat-input { field-sizing: content; width: 100%; height: auto; min-block-size: 2.5lh; max-block-size: 9lh; resize: none; }
</style>
</head>
<body>
  <div class="top">
    <div>
      <h1 id="brand-title">${app} — 24/7 Pure-gRPC Personal Agent Mission Control</h1>
      <div id="brand-sub" class="sub">${tag} &bull; Agent Chat • Live DAG Launcher • Scoped MCP Connectors • 5 Routing Protocols • 3-Tier Shared Memory • Ed25519 Approvals</div>
    </div>
    <div class="top-actions">
      <a href="/privacy" target="_blank">Privacy</a>
      <a href="/terms" target="_blank">Terms</a>
      <a href="/.well-known/oauth-protected-resource" target="_blank">OAuth Metadata</a>
      <button class="sec" onclick="logout()">Sign Out</button>
    </div>
  </div>

  <div class="view-tabs" role="tablist" aria-label="Mission Control Views">
    <button type="button" class="view-tab" role="tab" id="tab-chat" aria-selected="true">Agent Chat</button>
    <button type="button" class="view-tab" role="tab" id="tab-ops" aria-selected="false">Operator Console</button>
  </div>

  <section role="tabpanel" id="panel-chat" aria-labelledby="tab-chat">
    <div class="chat-shell">
      <aside class="chat-sidebar">
        <button type="button" class="primary" id="new-chat-btn" style="width:100%">+ New Chat</button>
        <div id="chat-threads" class="chat-threads"></div>
      </aside>
      <div class="chat-main">
        <div class="chat-toolbar">
          <div class="field">
            <label for="chat-agent">Talk To</label>
            <select id="chat-agent">
              <option value="auto">Auto (Smart Specialist Router)</option>
              <option value="meta-muse">Meta Muse (Instagram &amp; Content)</option>
              <option value="muse-spark">Muse Spark (Visual CoT &amp; Creative Code)</option>
              <option value="grok-bot">Grok Bot (Live X &amp; Web Research)</option>
              <option value="claude-duet">Claude Duet (Coding &amp; Memory)</option>
              <option value="chatgpt-dots">ChatGPT Dots (Research &amp; Synthesis)</option>
              <option value="gemini-spark">Gemini Spark (Tasks &amp; Workspace)</option>
            </select>
          </div>
          <div class="field">
            <label for="chat-pillar">Task Pillars</label>
            <select id="chat-pillar">
              <option value="AUTO">Auto-Detect Pillar</option>
              <option value="CONTENT">CONTENT (Instagram / Social)</option>
              <option value="RESEARCH">RESEARCH (Search / Analysis)</option>
              <option value="RESEARCH,CONTENT">RESEARCH &rarr; CONTENT (Grok &rarr; Muse)</option>
              <option value="CODING">CODING (Architecture / Code)</option>
              <option value="TASKS">TASKS (Schedule / Ops)</option>
              <option value="MEMORY">MEMORY (Recall Shared Facts)</option>
            </select>
          </div>
          <div class="field" style="max-width:170px">
            <label for="chat-ns">Namespace</label>
            <input id="chat-ns" type="text" value="global" placeholder="global" />
          </div>
          <div style="padding-bottom:6px">
            <span id="chat-worker-badge" class="badge muted">Checking workers...</span>
          </div>
        </div>
        <div id="chat-log" class="chat-log" role="log" aria-live="polite"></div>
        <form id="chat-form" class="chat-composer">
          <label for="chat-input" class="sr-only">Message the agent mesh</label>
          <textarea id="chat-input" rows="2" placeholder="Message Meta Muse, Grok, Claude, or let the Smart Router allocate... (Enter to send, Shift+Enter for new line)"></textarea>
          <button type="submit" class="primary" id="chat-send-btn">Send</button>
        </form>
      </div>
    </div>
  </section>

  <section role="tabpanel" id="panel-ops" aria-labelledby="tab-ops" hidden="until-found">
  <div class="grid">
    <div class="card wide">
      <h2>Live Task Graph Launcher <span class="badge">CompoundPrompt &rarr; DAG</span></h2>
      <div class="launcher">
        <textarea id="prompt" rows="2" placeholder="Describe a multi-agent task (e.g., Research latest AI agent protocols, draft a summary thread, and file follow-up tasks)..."></textarea>
        <div class="dispatch-bar">
          <div class="pillars">
            <label><input type="checkbox" class="pil" value="RESEARCH" checked /> RESEARCH</label>
            <label><input type="checkbox" class="pil" value="CONTENT" /> CONTENT</label>
            <label><input type="checkbox" class="pil" value="MEMORY" /> MEMORY</label>
            <label><input type="checkbox" class="pil" value="TASKS" /> TASKS</label>
            <label><input type="checkbox" class="pil" value="CODING" /> CODING</label>
          </div>
          <input id="ns" type="text" value="global" placeholder="namespace" />
          <button class="primary" onclick="dispatchTask()">Run Task Graph</button>
        </div>
        <div id="dispatch-out" class="dispatch-out"></div>
      </div>
    </div>

    <div class="card wide">
      <h2>Active &amp; Recent Background Graphs <span id="graphs-count" class="badge muted">0</span></h2>
      <div id="graphs" class="log"></div>
    </div>

    <div class="card wide">
      <h2>6-Agent Connector Setup &amp; Copy-Paste Tokens <span id="conn-count" class="badge muted">Loading...</span></h2>
      <div id="connectors" class="conn-grid"></div>
    </div>

    <div class="card wide">
      <h2>Platform Connectors (Instagram, Browser, Social &amp; Custom MCP) <span id="pconn-count" class="badge muted">Loading...</span></h2>
      <div id="pconn-list" class="conn-grid" style="margin-bottom:14px"></div>
      <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:12px;margin-top:10px">
        <div class="conn">
          <div class="conn-head"><strong>Encrypted Secret Vault (AES-256-GCM)</strong><span id="pconn-sec-count" class="badge muted">0 keys</span></div>
          <div id="pconn-sec-list" style="font-size:11px;color:#94a3b8;margin-bottom:8px"></div>
          <div style="display:flex;gap:6px;flex-wrap:wrap">
            <input id="psec-key" type="text" placeholder="secret_key (e.g. instagram_graph_token)" style="flex:1;min-width:140px" />
            <input id="psec-val" type="password" placeholder="Secret value (write-only)" style="flex:1;min-width:140px" />
            <button class="primary" onclick="saveConnectorSecret()">Store Secret</button>
          </div>
          <div id="psec-msg" class="settings-msg" style="margin-top:6px"></div>
        </div>
        <div class="conn">
          <div class="conn-head"><strong>+ Add Custom MCP Connector</strong><span class="badge">mcp-stdio / mcp-http</span></div>
          <div style="display:grid;gap:6px">
            <div style="display:flex;gap:6px">
              <input id="pmcp-id" type="text" placeholder="id (e.g. notion)" style="flex:1" />
              <select id="pmcp-driver" style="width:130px"><option value="mcp-stdio">mcp-stdio</option><option value="mcp-http">mcp-http</option></select>
            </div>
            <input id="pmcp-cmd" type="text" placeholder="Command or URL (e.g. npx -y @modelcontextprotocol/server-notion)" />
            <input id="pmcp-kw" type="text" placeholder="Trigger keywords (comma-separated, e.g. notion,wiki)" />
            <div style="display:flex;gap:6px;align-items:center">
              <button class="primary" onclick="addCustomMcpConnector()">Add MCP Connector</button>
              <span id="pmcp-msg" class="settings-msg"></span>
            </div>
          </div>
        </div>
      </div>
    </div>

    <div class="card wide">
      <h2>Runtime Settings, Branding &amp; Routing Protocol <span id="cfg-ver" class="badge">Loading...</span></h2>
      <div class="settings-grid">
        <div class="field">
          <label for="cfg-appname">App Name (Zero-Hardcoded Brand)</label>
          <input id="cfg-appname" type="text" placeholder="Let Them Talk" />
        </div>
        <div class="field">
          <label for="cfg-appslug">App Slug (MCP &amp; OAuth Client Prefix)</label>
          <input id="cfg-appslug" type="text" placeholder="let-them-talk" />
        </div>
        <div class="field">
          <label for="cfg-tagline">Tagline</label>
          <input id="cfg-tagline" type="text" placeholder="Your AI agents already work 24/7. Let them talk." />
        </div>
        <div class="field">
          <label for="cfg-orgname">Organization Name</label>
          <input id="cfg-orgname" type="text" placeholder="KnowAI Club" />
        </div>
        <div class="field">
          <label for="cfg-repourl">Repository URL</label>
          <input id="cfg-repourl" type="text" placeholder="https://github.com/KnowAI-club/let-them-talk" />
        </div>
      </div>
      <div class="settings-grid">
        <div class="field">
          <label for="cfg-proto">Routing Protocol (Hot-Swappable)</label>
          <select id="cfg-proto">
            <option value="BANDIT_UTILITY">BANDIT_UTILITY (Beta-Bernoulli + Little's Law)</option>
            <option value="STRICT_PRIORITY">STRICT_PRIORITY (Ordered Preference List)</option>
            <option value="LOWEST_LATENCY">LOWEST_LATENCY (Fastest EWMA)</option>
            <option value="ROUND_ROBIN">ROUND_ROBIN (Deterministic Cycling)</option>
            <option value="STICKY_AFFINITY">STICKY_AFFINITY (Sticky Until Unhealthy)</option>
          </select>
        </div>
        <div class="field">
          <label for="cfg-gamma">Bandit Forgetting Gamma (0.5 - 1.0)</label>
          <input id="cfg-gamma" type="number" step="0.01" min="0.5" max="1" />
        </div>
        <div class="field">
          <label for="cfg-cb">Circuit Breaker Failure Threshold</label>
          <input id="cfg-cb" type="number" step="1" min="1" max="50" />
        </div>
        <div class="field">
          <label for="cfg-simhash">SimHash Conflict Threshold (bits)</label>
          <input id="cfg-simhash" type="number" step="1" min="0" max="64" />
        </div>
        <div class="field">
          <label for="cfg-maxnodes">Max DAG Nodes</label>
          <input id="cfg-maxnodes" type="number" step="1" min="1" max="100" />
        </div>
      </div>

      <div class="check-row">
        <label><input type="checkbox" id="cfg-offline" /> Allow Offline WAL Queueing (24/7 Cloud)</label>
        <label><input type="checkbox" id="cfg-dlp" /> Enable Automatic DLP Secret Redaction</label>
        <label><input type="checkbox" id="cfg-fastwaves" /> Fast 2-Wave Parallel DAG (Instant-ACK)</label>
      </div>

      <div class="settings-grid" id="cfg-priorities"></div>

      <div style="font-size:11px;color:#94a3b8;font-weight:600;text-transform:uppercase;margin-bottom:4px">Enabled Plugins (Uncheck to Drain/Disable Live)</div>
      <div class="check-row" id="cfg-plugins"></div>

      <details style="margin-top:8px">
        <summary style="cursor:pointer;font-size:12px;color:#38bdf8;margin-bottom:8px">Advanced Raw JSON (Tool Policies, Slot Aliases, Plugin Overrides, Transport Timers)</summary>
        <textarea id="cfg-raw" rows="10" style="font-family:ui-monospace,monospace;font-size:12px"></textarea>
      </details>

      <div class="settings-actions">
        <button class="primary" onclick="saveSettings(false)">Save &amp; Hot-Reload</button>
        <button class="sec" onclick="saveSettings(true)">Apply Raw JSON</button>
        <button class="sec" onclick="resetSettings()">Reset Defaults</button>
        <span id="cfg-msg" class="settings-msg"></span>
      </div>
    </div>

    <div class="card">
      <h2>Pending Ed25519 Step-Up Approvals</h2>
      <div id="tickets" class="log"></div>
    </div>

    <div class="card">
      <h2>3-Tier Shared Memory &amp; Conflict Resolution</h2>
      <div id="memories" class="log"></div>
    </div>

    <div class="card">
      <h2>Capability Routes <span id="active-proto" class="badge">BANDIT_UTILITY</span></h2>
      <div id="routes" class="log"></div>
    </div>

    <div class="card">
      <h2>Live gRPC Event Stream</h2>
      <div id="events" class="log"></div>
    </div>
  </div>
  </section>

<script>
function esc(s) {
  return String(s == null ? '' : s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

async function copyText(text, btn) {
  try {
    await navigator.clipboard.writeText(text);
    const orig = btn.textContent;
    btn.textContent = 'Copied!';
    setTimeout(() => { btn.textContent = orig; }, 1200);
  } catch {
    prompt('Copy value:', text);
  }
}

let connectorCache = {};

async function loadConnectors() {
  const r = await fetch('/connectors');
  if (r.status === 401) { location.reload(); return; }
  const data = await r.json();
  const list = data.connectors || [];
  const onlineCount = list.filter(c => c.online).length;
  const countEl = document.getElementById('conn-count');
  countEl.className = 'badge ' + (onlineCount > 0 ? 'ok' : 'warn');
  countEl.textContent = onlineCount + ' / ' + list.length + ' online';

  connectorCache = {};
  document.getElementById('connectors').innerHTML = list.map(c => {
    connectorCache[c.plugin_id] = c;
    const masked = c.scoped_token.slice(0, 8) + '••••••••' + c.scoped_token.slice(-6);
    return '<div class="conn">' +
      '<div class="conn-head"><b>' + esc(c.display_name) + '</b><span class="badge ' + (c.online ? 'ok' : 'warn') + '">' + (c.online ? 'ONLINE' : 'STANDBY') + '</span></div>' +
      '<div style="font-size:11px;color:#94a3b8">' + esc(c.vendor) + ' &bull; <code>' + esc(c.plugin_id) + '</code> &bull; Client: <code>' + esc(c.oauth_client_id) + '</code></div>' +
      '<div class="conn-url">' + esc(c.mcp_url) + '</div>' +
      '<div style="font-size:11px;color:#64748b">Token: <code>' + esc(masked) + '</code></div>' +
      '<div class="conn-actions">' +
        '<button class="sec" onclick="copyConn(\\'' + esc(c.plugin_id) + '\\',\\'url\\',this)">Copy URL</button>' +
        '<button class="sec" onclick="copyConn(\\'' + esc(c.plugin_id) + '\\',\\'token\\',this)">Copy Token</button>' +
        '<button class="sec" onclick="copyConn(\\'' + esc(c.plugin_id) + '\\',\\'json\\',this)">Copy JSON</button>' +
      '</div></div>';
  }).join('');
}

function copyConn(id, kind, btn) {
  const c = connectorCache[id];
  if (!c) return;
  if (kind === 'url') copyText(c.mcp_url, btn);
  else if (kind === 'token') copyText(c.scoped_token, btn);
  else if (kind === 'json') copyText(JSON.stringify(c.config_json, null, 2), btn);
}

async function dispatchTask() {
  const promptVal = document.getElementById('prompt').value.trim();
  const pillars = [...document.querySelectorAll('.pil:checked')].map(el => el.value);
  const namespace = document.getElementById('ns').value.trim() || 'global';
  const out = document.getElementById('dispatch-out');
  if (!promptVal) {
    out.style.display = 'block';
    out.textContent = 'Please enter a prompt first.';
    return;
  }
  out.style.display = 'block';
  out.textContent = 'Dispatching task graph...';
  const r = await fetch('/dispatch', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ prompt: promptVal, pillars, namespace }),
  });
  const d = await r.json();
  if (!r.ok || !d.ok) {
    out.textContent = 'Error: ' + (d.error || 'Dispatch failed');
  } else if (d.approval_ticket_id) {
    out.textContent = 'Paused for Ed25519 Approval: ticket=' + d.approval_ticket_id + ' (' + d.approval_reason + ')';
  } else {
    const waveTxt = Array.isArray(d.waves) && d.waves.length > 0 ? ' | ' + d.waves.join(' -> ') : '';
    out.textContent = 'Dispatched graph ' + d.graph_id + ' -> ' + (d.planned_nodes || []).join(', ') + waveTxt;
  }
  refresh();
}

async function resolveConflict(winningId, losingId) {
  await fetch('/conflicts/resolve', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ winning_memory_id: winningId, losing_memory_id: losingId, note: 'Resolved via Mission Control UI' }),
  });
  refresh();
}

const evEl = document.getElementById('events');
const es = new EventSource('/events');
es.onmessage = (e) => {
  const d = JSON.parse(e.data);
  const div = document.createElement('div');
  div.className = 'row';
  const ts = d.ts_ms ? new Date(d.ts_ms).toLocaleTimeString() : '';
  div.innerHTML = '<span class="badge muted">' + esc(ts) + '</span><span class="badge">' + esc(d.category) + '</span><b>' + esc(d.plugin_id) + '</b>: ' + esc(d.summary);
  evEl.prepend(div);
  while (evEl.children.length > 80) evEl.removeChild(evEl.lastChild);
  if (d.category === 'DAG' || d.category === 'APPROVAL') {
    if (typeof loadChatState === 'function') loadChatState(activeChatThreadId, true);
  }
};

async function refresh() {
  const r = await fetch('/state');
  if (r.status === 401) { location.reload(); return; }
  const s = await r.json();

  if (s.routing_protocol) {
    document.getElementById('active-proto').textContent = s.routing_protocol;
  }

  const graphList = s.graphs || [];
  const gCountEl = document.getElementById('graphs-count');
  if (gCountEl) {
    const runningCount = graphList.filter(g => g.status === 'RUNNING').length;
    gCountEl.className = 'badge ' + (runningCount > 0 ? 'warn' : (graphList.length > 0 ? 'ok' : 'muted'));
    gCountEl.textContent = runningCount > 0 ? runningCount + ' running / ' + graphList.length : String(graphList.length);
  }
  const graphsEl = document.getElementById('graphs');
  if (graphsEl) {
    graphsEl.innerHTML = graphList.map(g => {
      const stCls = g.status === 'COMPLETED' ? 'ok' : (g.status === 'FAILED' ? 'warn' : '');
      const chips = (g.node_states || []).map(n => {
        const c = n.state === 'COMPLETED' ? 'ok' : (n.state === 'FAILED' ? 'warn' : (n.state === 'DISPATCHED' ? '' : 'muted'));
        const ms = n.elapsed_ms ? ' ' + Math.round(n.elapsed_ms / 100) / 10 + 's' : '';
        return '<span class="badge ' + c + '">' + esc(n.node_id) + '&rarr;' + esc(n.plugin_id || '?') + ' [' + esc(n.state) + ms + ']</span>';
      }).join('');
      return '<div class="row"><b>' + esc(g.graph_id) + '</b> <span class="badge ' + stCls + '">' + esc(g.status) + ' ' + esc(g.completed_nodes) + '/' + esc(g.total_nodes) + '</span> <span class="badge muted">' + esc(g.namespace) + '</span><div style="margin-top:6px">' + chips + '</div></div>';
    }).join('') || 'No background task graphs yet.';
  }

  document.getElementById('routes').innerHTML = Object.entries(s.routes || {}).map(([p, list]) =>
    '<div class="row"><b>' + esc(p) + '</b><br>' + list.map(c =>
      '<span class="badge ' + (c.online ? 'ok' : 'warn') + '">' + esc(c.plugin_id) + ' (' + esc(c.utility_score) + ')</span>'
    ).join('') + '</div>'
  ).join('');

  const mems = s.memories || [];
  const bySlot = {};
  for (const m of mems) {
    const slotKey = (m.canonical?.namespace || 'global') + '::' + m.slot_id;
    if (!bySlot[slotKey]) bySlot[slotKey] = [];
    bySlot[slotKey].push(m);
  }

  document.getElementById('memories').innerHTML = mems.map(m => {
    const ns = m.canonical?.namespace || 'global';
    const slotKey = ns + '::' + m.slot_id;
    let resolveHtml = '';
    if (m.status === 'CONFLICTED') {
      const peers = (bySlot[slotKey] || []).filter(p => p.memory_id !== m.memory_id && p.status !== 'SUPERSEDED');
      if (peers.length > 0) {
        const peer = peers[0];
        resolveHtml = '<div style="margin-top:6px">' +
          '<button class="yes" onclick="resolveConflict(\\'' + esc(m.memory_id) + '\\',\\'' + esc(peer.memory_id) + '\\')">Keep This</button>' +
          '<button class="sec" onclick="resolveConflict(\\'' + esc(peer.memory_id) + '\\',\\'' + esc(m.memory_id) + '\\')">Keep Existing (' + esc(peer.memory_id.slice(0, 8)) + ')</button>' +
          '</div>';
      }
    }
    const badgeCls = m.status === 'CONFLICTED' ? 'warn' : (m.status === 'SUPERSEDED' ? 'muted' : 'ok');
    const nsBadge = ns !== 'global' ? '<span class="badge muted">' + esc(ns) + '</span> ' : '';
    return '<div class="row"><span class="badge">' + esc(m.tier) + '</span><span class="badge ' + badgeCls + '">' + esc(m.status) + '</span> ' + nsBadge + '<b>' + esc(m.slot_id) + '</b> = ' + esc(m.value_text) + resolveHtml + '</div>';
  }).join('') || 'No memories yet.';

  document.getElementById('tickets').innerHTML = (s.tickets || []).map(t => {
    const lineage = Array.isArray(t.taint_lineage) && t.taint_lineage.length > 0
      ? '<div class="taint">Taint lineage: ' + t.taint_lineage.map(x => '<span class="badge warn">' + esc(x) + '</span>').join('') + '</div>'
      : '';
    return '<div class="row"><b>' + esc(t.ticket_id) + '</b> <span class="badge">' + esc(t.tool_id) + '</span><br>' + esc(t.reason) + lineage + '<div style="margin-top:8px">' +
      '<button class="yes" onclick="decide(\\'' + esc(t.ticket_id) + '\\',\\'yes\\')">Approve (Ed25519)</button>' +
      '<button class="no" onclick="decide(\\'' + esc(t.ticket_id) + '\\',\\'no\\')">Reject</button></div></div>';
  }).join('') || 'No pending approvals.';
}

let loadedSettings = null;
const PILLARS_ORDER = ['PILLAR_RESEARCH', 'PILLAR_CONTENT', 'PILLAR_MEMORY', 'PILLAR_TASKS', 'PILLAR_CODING'];

async function loadSettings() {
  const r = await fetch('/settings');
  if (r.status === 401) { location.reload(); return; }
  const data = await r.json();
  if (!data.ok || !data.settings) return;
  loadedSettings = data.settings;
  const s = data.settings;
  if (s.branding) {
    document.getElementById('cfg-appname').value = s.branding.app_name || '';
    document.getElementById('cfg-appslug').value = s.branding.app_slug || '';
    document.getElementById('cfg-tagline').value = s.branding.tagline || '';
    document.getElementById('cfg-orgname').value = s.branding.org_name || '';
    document.getElementById('cfg-repourl').value = s.branding.repo_url || '';
    document.getElementById('brand-title').textContent = (s.branding.app_name || 'Let Them Talk') + ' — 24/7 Pure-gRPC Personal Agent Mission Control';
    document.title = (s.branding.app_name || 'Let Them Talk') + ' — 24/7 Mission Control';
  }
  document.getElementById('cfg-ver').textContent = 'v' + data.version + ' • ' + s.routing.protocol;
  document.getElementById('cfg-proto').value = s.routing.protocol;
  document.getElementById('cfg-gamma').value = s.routing.forgetting_gamma;
  document.getElementById('cfg-cb').value = s.routing.circuit_breaker_failure_threshold;
  document.getElementById('cfg-simhash').value = s.memory.simhash_hamming_threshold;
  document.getElementById('cfg-maxnodes').value = s.dag.max_dag_nodes;
  document.getElementById('cfg-offline').checked = Boolean(s.routing.allow_offline_wal_queueing);
  document.getElementById('cfg-dlp').checked = Boolean(s.security.dlp_enabled);
  document.getElementById('cfg-fastwaves').checked = s.dag.fast_parallel_waves !== false;

  document.getElementById('cfg-priorities').innerHTML = PILLARS_ORDER.map(p => {
    const list = (s.routing.preferred_plugins_by_pillar && s.routing.preferred_plugins_by_pillar[p]) || [];
    const sla = (s.routing.pillar_sla_ms && s.routing.pillar_sla_ms[p]) || 20000;
    return '<div class="field">' +
      '<label>' + esc(p.replace('PILLAR_', '')) + ' Priority (comma-separated) &amp; SLA ms</label>' +
      '<input type="text" data-pref-pillar="' + esc(p) + '" value="' + esc(list.join(', ')) + '" style="margin-bottom:4px" />' +
      '<input type="number" data-sla-pillar="' + esc(p) + '" value="' + esc(sla) + '" min="500" step="500" />' +
      '</div>';
  }).join('');

  const disabled = new Set(s.routing.disabled_plugins || []);
  const pluginIds = Object.keys(connectorCache).length > 0
    ? Object.keys(connectorCache)
    : ['claude-duet', 'chatgpt-dots', 'gemini-spark', 'grok-bot', 'meta-muse', 'muse-spark'];
  document.getElementById('cfg-plugins').innerHTML = pluginIds.map(id =>
    '<label><input type="checkbox" class="cfg-plug" value="' + esc(id) + '"' + (disabled.has(id) ? '' : ' checked') + ' /> ' + esc(id) + '</label>'
  ).join('');

  document.getElementById('cfg-raw').value = JSON.stringify(s, null, 2);
}

async function saveSettings(useRaw) {
  const msg = document.getElementById('cfg-msg');
  msg.textContent = 'Saving...';
  try {
    let payload;
    if (useRaw) {
      payload = { settings: JSON.parse(document.getElementById('cfg-raw').value), merge: false };
    } else {
      const preferred_plugins_by_pillar = {};
      for (const el of document.querySelectorAll('[data-pref-pillar]')) {
        const p = el.getAttribute('data-pref-pillar');
        preferred_plugins_by_pillar[p] = el.value.split(',').map(x => x.trim()).filter(Boolean);
      }
      const pillar_sla_ms = {};
      for (const el of document.querySelectorAll('[data-sla-pillar]')) {
        const p = el.getAttribute('data-sla-pillar');
        const v = Number(el.value);
        if (Number.isFinite(v) && v > 0) pillar_sla_ms[p] = v;
      }
      const disabled_plugins = [...document.querySelectorAll('.cfg-plug')]
        .filter(el => !el.checked)
        .map(el => el.value);

      payload = {
        merge: true,
        settings: {
          branding: {
            app_name: document.getElementById('cfg-appname').value.trim(),
            app_slug: document.getElementById('cfg-appslug').value.trim(),
            tagline: document.getElementById('cfg-tagline').value.trim(),
            org_name: document.getElementById('cfg-orgname').value.trim(),
            repo_url: document.getElementById('cfg-repourl').value.trim(),
          },
          routing: {
            protocol: document.getElementById('cfg-proto').value,
            forgetting_gamma: Number(document.getElementById('cfg-gamma').value),
            circuit_breaker_failure_threshold: Number(document.getElementById('cfg-cb').value),
            allow_offline_wal_queueing: document.getElementById('cfg-offline').checked,
            preferred_plugins_by_pillar,
            pillar_sla_ms,
            disabled_plugins,
          },
          dag: {
            max_dag_nodes: Number(document.getElementById('cfg-maxnodes').value),
            fast_parallel_waves: document.getElementById('cfg-fastwaves').checked,
          },
          memory: {
            simhash_hamming_threshold: Number(document.getElementById('cfg-simhash').value),
          },
          security: {
            dlp_enabled: document.getElementById('cfg-dlp').checked,
          },
        },
      };
    }

    const r = await fetch('/settings', {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const d = await r.json();
    if (!r.ok || !d.ok) {
      msg.textContent = 'Error: ' + (d.error || 'Failed to save');
      return;
    }
    msg.textContent = 'Hot-reloaded v' + d.version + ' (' + d.settings.routing.protocol + ')';
    await loadSettings();
    await refresh();
  } catch (err) {
    msg.textContent = 'Invalid JSON or request error: ' + err.message;
  }
}

async function resetSettings() {
  const msg = document.getElementById('cfg-msg');
  msg.textContent = 'Resetting...';
  const r = await fetch('/settings/reset', { method: 'POST' });
  const d = await r.json();
  if (r.ok && d.ok) {
    msg.textContent = 'Reset to defaults (v' + d.version + ')';
    await loadSettings();
    await refresh();
  } else {
    msg.textContent = 'Reset failed';
  }
}

async function decide(id, ans) { await fetch('/approve/' + id + '/' + ans, { method: 'POST' }); refresh(); }
async function logout() { await fetch('/logout', { method: 'POST' }); location.reload(); }

let __pconnAgents = [];

async function loadPlatformConnectors() {
  const res = await fetch('/platform-connectors');
  if (!res.ok) return;
  const data = await res.json();
  __pconnAgents = data.agents || [];
  const list = Object.values(data.connectors || {});
  const enabledCount = list.filter(c => c.enabled).length;
  document.getElementById('pconn-count').textContent = enabledCount + ' / ' + list.length + ' enabled';

  document.getElementById('pconn-list').innerHTML = list.map(c => {
    const id = esc(c.connector_id);
    const assigned = new Set(c.assigned_agents || []);
    const agentBoxes = __pconnAgents.map(a =>
      '<label style="display:inline-flex;align-items:center;gap:4px;font-size:11px;margin-right:6px"><input type="checkbox" class="pc-agent-' + id + '" value="' + esc(a) + '" ' + (assigned.has(a) ? 'checked' : '') + ' />' + esc(a) + '</label>'
    ).join('');
    return '<div class="conn">' +
      '<div class="conn-head"><strong>' + esc(c.display_name || c.connector_id) + '</strong>' +
      '<span class="badge ' + (c.enabled ? 'ok' : 'muted') + '">' + esc(c.driver) + '</span></div>' +
      '<div style="display:flex;gap:8px;align-items:center;margin:6px 0">' +
        '<label style="font-size:12px"><input type="checkbox" id="pc-en-' + id + '" ' + (c.enabled ? 'checked' : '') + ' /> Enabled</label>' +
        '<select id="pc-mode-' + id + '" style="width:120px;padding:4px 6px;font-size:11px">' +
          '<option value="read_only"' + (c.mode === 'read_only' ? ' selected' : '') + '>read_only</option>' +
          '<option value="read_write"' + (c.mode === 'read_write' ? ' selected' : '') + '>read_write</option>' +
        '</select>' +
      '</div>' +
      '<div style="margin:6px 0;line-height:1.7">' + agentBoxes + '</div>' +
      '<div class="conn-actions">' +
        '<button class="primary" onclick="savePlatformConnector(\\'' + id + '\\')">Save</button>' +
        '<button class="sec" onclick="testPlatformConnector(\\'' + id + '\\')">Test Health</button>' +
      '</div>' +
      '<div id="pc-msg-' + id + '" class="settings-msg" style="margin-top:6px"></div>' +
    '</div>';
  }).join('');

  const secrets = data.secrets || [];
  document.getElementById('pconn-sec-count').textContent = secrets.length + ' keys';
  document.getElementById('pconn-sec-list').innerHTML = secrets.length
    ? secrets.map(s => '<span class="badge muted">' + esc(s.secret_key) + '</span>').join(' ')
    : 'No encrypted secrets stored yet. Reference stored keys as <code>secret:&lt;key&gt;</code>.';
}

async function savePlatformConnector(id) {
  const msg = document.getElementById('pc-msg-' + id);
  msg.textContent = 'Saving...';
  const enabled = document.getElementById('pc-en-' + id).checked;
  const mode = document.getElementById('pc-mode-' + id).value;
  const assigned_agents = [...document.querySelectorAll('.pc-agent-' + id)]
    .filter(el => el.checked)
    .map(el => el.value);
  const r = await fetch('/platform-connectors', {
    method: 'PUT',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ connector_id: id, patch: { enabled, mode, assigned_agents } }),
  });
  const d = await r.json();
  msg.textContent = (r.ok && d.ok) ? ('Saved v' + d.version) : ('Error: ' + (d.error || 'failed'));
  if (r.ok && d.ok) { await loadPlatformConnectors(); await refresh(); }
}

async function testPlatformConnector(id) {
  const msg = document.getElementById('pc-msg-' + id);
  msg.textContent = 'Testing...';
  const r = await fetch('/platform-connectors/test', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ connector_id: id }),
  });
  const d = await r.json();
  msg.textContent = (d.ok ? 'OK: ' : 'ERR: ') + (d.detail || d.error || JSON.stringify(d));
}

async function saveConnectorSecret() {
  const key = document.getElementById('psec-key').value.trim();
  const val = document.getElementById('psec-val').value;
  const msg = document.getElementById('psec-msg');
  if (!key || !val) { msg.textContent = 'Key and value required'; return; }
  msg.textContent = 'Encrypting...';
  const r = await fetch('/platform-connectors/secrets', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ secret_key: key, value: val }),
  });
  const d = await r.json();
  if (r.ok && d.ok) {
    document.getElementById('psec-val').value = '';
    msg.textContent = 'Encrypted secret:' + key + ' (write-only)';
    await loadPlatformConnectors();
  } else {
    msg.textContent = 'Error: ' + (d.error || 'failed');
  }
}

async function addCustomMcpConnector() {
  const id = document.getElementById('pmcp-id').value.trim();
  const driver = document.getElementById('pmcp-driver').value;
  const cmdRaw = document.getElementById('pmcp-cmd').value.trim();
  const kwRaw = document.getElementById('pmcp-kw').value.trim();
  const msg = document.getElementById('pmcp-msg');
  if (!id || !cmdRaw) { msg.textContent = 'ID and command/URL required'; return; }
  const parts = cmdRaw.split(/\\s+/).filter(Boolean);
  const config = driver === 'mcp-http'
    ? { url: cmdRaw }
    : { command: parts[0], args: parts.slice(1) };
  const trigger_keywords = kwRaw ? kwRaw.split(',').map(s => s.trim()).filter(Boolean) : [id];
  const r = await fetch('/platform-connectors', {
    method: 'PUT',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      connector_id: id,
      patch: {
        display_name: id,
        driver,
        enabled: true,
        mode: 'read_only',
        assigned_agents: [],
        grant_pillars: ['RESEARCH'],
        trigger_keywords,
        config,
      },
    }),
  });
  const d = await r.json();
  if (r.ok && d.ok) {
    document.getElementById('pmcp-id').value = '';
    document.getElementById('pmcp-cmd').value = '';
    document.getElementById('pmcp-kw').value = '';
    msg.textContent = 'Added ' + id;
    await loadPlatformConnectors();
  } else {
    msg.textContent = 'Error: ' + (d.error || 'failed');
  }
}

// --- Tabbed View Switcher (Accessible ARIA Tabs + Find-in-Page Sync) ---
const viewTabs = [document.getElementById('tab-chat'), document.getElementById('tab-ops')];
const viewPanels = [document.getElementById('panel-chat'), document.getElementById('panel-ops')];

function selectViewTab(idx, moveFocus) {
  viewTabs.forEach((tab, i) => {
    const active = i === idx;
    tab.setAttribute('aria-selected', active ? 'true' : 'false');
    tab.tabIndex = active ? 0 : -1;
    const panel = viewPanels[i];
    if (active) {
      panel.removeAttribute('hidden');
    } else {
      panel.setAttribute('hidden', 'until-found');
    }
  });
  if (moveFocus && viewTabs[idx]) viewTabs[idx].focus();
}

viewTabs.forEach((tab, idx) => {
  tab.addEventListener('click', () => selectViewTab(idx, false));
  tab.addEventListener('keydown', (e) => {
    if (e.key === 'ArrowRight') { e.preventDefault(); selectViewTab((idx + 1) % viewTabs.length, true); }
    else if (e.key === 'ArrowLeft') { e.preventDefault(); selectViewTab((idx - 1 + viewTabs.length) % viewTabs.length, true); }
  });
});
viewPanels.forEach((panel, idx) => {
  panel.addEventListener('beforematch', () => selectViewTab(idx, false));
});

// --- Safe DOM Markdown Renderer (zero untrusted innerHTML) ---
function appendInlineSafe(parent, line) {
  const tokenRe = /(\`[^\`]+\`|\\*\\*[^*]+\\*\\*|https?:\\/\\/[^\\s<>)]+)/g;
  let last = 0;
  let m;
  while ((m = tokenRe.exec(line)) !== null) {
    if (m.index > last) parent.appendChild(document.createTextNode(line.slice(last, m.index)));
    const tok = m[0];
    if (tok.startsWith('\`') && tok.endsWith('\`')) {
      const code = document.createElement('code');
      code.textContent = tok.slice(1, -1);
      parent.appendChild(code);
    } else if (tok.startsWith('**') && tok.endsWith('**')) {
      const strong = document.createElement('strong');
      strong.textContent = tok.slice(2, -2);
      parent.appendChild(strong);
    } else if (tok.startsWith('http://') || tok.startsWith('https://')) {
      const a = document.createElement('a');
      a.href = tok;
      a.target = '_blank';
      a.rel = 'noopener noreferrer';
      a.textContent = tok;
      parent.appendChild(a);
    }
    last = m.index + tok.length;
  }
  if (last < line.length) parent.appendChild(document.createTextNode(line.slice(last)));
}

function renderSafeMarkdown(container, rawText) {
  const text = String(rawText || '');
  const lines = text.split('\\n');
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    if (line.trim().startsWith('\`\`\`')) {
      const codeLines = [];
      i += 1;
      while (i < lines.length && !lines[i].trim().startsWith('\`\`\`')) {
        codeLines.push(lines[i]);
        i += 1;
      }
      const pre = document.createElement('pre');
      const code = document.createElement('code');
      code.textContent = codeLines.join('\\n');
      pre.appendChild(code);
      container.appendChild(pre);
      i += 1;
      continue;
    }
    if (/^#{1,4}\\s+/.test(line)) {
      const h = document.createElement(line.startsWith('###') ? 'h4' : 'h3');
      appendInlineSafe(h, line.replace(/^#{1,4}\\s+/, ''));
      container.appendChild(h);
      i += 1;
      continue;
    }
    if (/^\\s*[-*]\\s+/.test(line)) {
      const ul = document.createElement('ul');
      while (i < lines.length && /^\\s*[-*]\\s+/.test(lines[i])) {
        const li = document.createElement('li');
        appendInlineSafe(li, lines[i].replace(/^\\s*[-*]\\s+/, ''));
        ul.appendChild(li);
        i += 1;
      }
      container.appendChild(ul);
      continue;
    }
    if (/^\\s*\\d+\\.\\s+/.test(line)) {
      const ol = document.createElement('ol');
      while (i < lines.length && /^\\s*\\d+\\.\\s+/.test(lines[i])) {
        const li = document.createElement('li');
        appendInlineSafe(li, lines[i].replace(/^\\s*\\d+\\.\\s+/, ''));
        ol.appendChild(li);
        i += 1;
      }
      container.appendChild(ol);
      continue;
    }
    if (!line.trim()) {
      i += 1;
      continue;
    }
    const p = document.createElement('p');
    appendInlineSafe(p, line);
    container.appendChild(p);
    i += 1;
  }
}

// --- Conversational Agent Mesh Chat State & Actions ---
let activeChatThreadId = '';
let chatThreadsCache = [];
let chatMessagesCache = [];
let chatPollTimer = null;
let lastCompositionEndAt = null;

function renderChatThreads() {
  const el = document.getElementById('chat-threads');
  el.textContent = '';
  if (!chatThreadsCache.length) {
    const empty = document.createElement('div');
    empty.style.cssText = 'font-size:12px;color:#94a3b8;padding:8px';
    empty.textContent = 'No conversations yet. Start chatting on the right.';
    el.appendChild(empty);
    return;
  }
  for (const t of chatThreadsCache) {
    const row = document.createElement('div');
    row.className = 'thread-item' + (t.thread_id === activeChatThreadId ? ' active' : '');
    const titleBtn = document.createElement('div');
    titleBtn.className = 'thread-title';
    titleBtn.textContent = t.title || t.thread_id;
    titleBtn.title = t.title || t.thread_id;
    row.addEventListener('click', () => {
      activeChatThreadId = t.thread_id;
      loadChatState(activeChatThreadId, false);
    });
    const delBtn = document.createElement('button');
    delBtn.type = 'button';
    delBtn.className = 'thread-del';
    delBtn.setAttribute('aria-label', 'Delete conversation');
    delBtn.textContent = '×';
    delBtn.addEventListener('click', async (ev) => {
      ev.stopPropagation();
      await fetch('/chat/threads?thread_id=' + encodeURIComponent(t.thread_id), { method: 'DELETE' });
      if (activeChatThreadId === t.thread_id) activeChatThreadId = '';
      await loadChatState(activeChatThreadId, false);
    });
    row.appendChild(titleBtn);
    row.appendChild(delBtn);
    el.appendChild(row);
  }
}

function renderChatMessages(preserveScroll) {
  const log = document.getElementById('chat-log');
  const nearBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 90;
  log.textContent = '';

  if (!chatMessagesCache.length) {
    const box = document.createElement('div');
    box.className = 'chat-empty';
    const h3 = document.createElement('h3');
    h3.textContent = 'Talk directly with your Agent Mesh';
    const p = document.createElement('p');
    p.textContent = 'Auto mode routes Instagram & Content to Meta Muse, Live Research to Grok, Coding & Memory to Claude, and Tasks to Gemini — or pin any specialist above.';
    const list = document.createElement('div');
    list.className = 'starter-list';
    const starters = [
      { label: 'Instagram profile & Reels (Meta Muse)', agent: 'meta-muse', pillar: 'CONTENT', text: 'Check our Instagram profile and summarize our recent Reels performance.' },
      { label: '2-Wave: Research trends (Grok) → Reel script (Muse)', agent: 'auto', pillar: 'RESEARCH,CONTENT', text: 'Research trending AI workflow Reels topics and draft a high-retention Instagram Reel script.' },
      { label: 'Recall shared project memory (Claude)', agent: 'auto', pillar: 'MEMORY', text: 'Recall our canonical facts and recent decisions from global shared memory.' },
    ];
    for (const s of starters) {
      const b = document.createElement('button');
      b.type = 'button';
      b.className = 'starter-btn';
      b.textContent = s.label;
      b.addEventListener('click', () => {
        document.getElementById('chat-agent').value = s.agent;
        document.getElementById('chat-pillar').value = s.pillar;
        const inp = document.getElementById('chat-input');
        inp.value = s.text;
        inp.focus();
      });
      list.appendChild(b);
    }
    box.appendChild(h3);
    box.appendChild(p);
    box.appendChild(list);
    log.appendChild(box);
    return;
  }

  for (const m of chatMessagesCache) {
    const wrap = document.createElement('div');
    wrap.className = 'msg ' + (m.role === 'user' ? 'user' : 'assistant');

    const meta = document.createElement('div');
    meta.className = 'msg-meta';
    const who = document.createElement('strong');
    who.textContent = m.role === 'user' ? 'You' : (m.target_agent === 'auto' ? 'Agent Mesh' : m.target_agent);
    meta.appendChild(who);
    if (m.role === 'assistant') {
      const statusBadge = document.createElement('span');
      statusBadge.className = 'badge ' + (m.status === 'COMPLETED' ? 'ok' : (m.status === 'FAILED' || m.status === 'REJECTED' || m.status === 'AWAITING_APPROVAL' ? 'warn' : ''));
      statusBadge.textContent = m.status;
      meta.appendChild(statusBadge);
      const chipsSource = (Array.isArray(m.node_states) && m.node_states.length > 0)
        ? m.node_states.map(n => n.node_id + '→' + (n.plugin_id || '?') + ' [' + n.state + (n.elapsed_ms ? ' ' + (Math.round(n.elapsed_ms / 100) / 10) + 's' : '') + ']')
        : (Array.isArray(m.planned_nodes) ? m.planned_nodes : []);
      for (const chipText of chipsSource) {
        const chip = document.createElement('span');
        chip.className = 'badge muted';
        chip.textContent = chipText;
        meta.appendChild(chip);
      }
    }
    const ts = document.createElement('span');
    ts.textContent = m.created_at_ms ? new Date(m.created_at_ms).toLocaleTimeString() : '';
    meta.appendChild(ts);
    wrap.appendChild(meta);

    const bubble = document.createElement('div');
    bubble.className = 'msg-bubble';
    if (m.role === 'user') {
      bubble.textContent = m.content;
    } else {
      const bodyEl = document.createElement('div');
      bodyEl.className = 'msg-body';
      if (m.content) {
        renderSafeMarkdown(bodyEl, m.content);
      } else if (m.status === 'RUNNING') {
        const p = document.createElement('p');
        p.style.color = '#94a3b8';
        p.textContent = 'Working across assigned specialist agent(s)...';
        bodyEl.appendChild(p);
      }
      bubble.appendChild(bodyEl);

      if (m.status === 'AWAITING_APPROVAL' && m.approval_ticket_id) {
        const appr = document.createElement('div');
        appr.className = 'msg-approval';
        const apP = document.createElement('p');
        apP.textContent = 'Ed25519 Step-Up Approval Required (' + m.approval_ticket_id + '): ' + (m.approval_reason || 'External mutation gated by DIFC.');
        const yesBtn = document.createElement('button');
        yesBtn.type = 'button';
        yesBtn.className = 'yes';
        yesBtn.textContent = 'Approve & Resume (Ed25519)';
        yesBtn.addEventListener('click', async () => {
          yesBtn.disabled = true;
          await fetch('/approve/' + encodeURIComponent(m.approval_ticket_id) + '/yes', { method: 'POST' });
          await loadChatState(activeChatThreadId, true);
          refresh();
        });
        const noBtn = document.createElement('button');
        noBtn.type = 'button';
        noBtn.className = 'no';
        noBtn.textContent = 'Reject';
        noBtn.addEventListener('click', async () => {
          noBtn.disabled = true;
          await fetch('/approve/' + encodeURIComponent(m.approval_ticket_id) + '/no', { method: 'POST' });
          await loadChatState(activeChatThreadId, true);
          refresh();
        });
        appr.appendChild(apP);
        appr.appendChild(yesBtn);
        appr.appendChild(noBtn);
        bubble.appendChild(appr);
      }

      if (Array.isArray(m.outputs) && m.outputs.length > 1) {
        const details = document.createElement('details');
        details.className = 'msg-upstream';
        const summary = document.createElement('summary');
        summary.textContent = 'View all ' + m.outputs.length + ' specialist node outputs';
        details.appendChild(summary);
        for (const o of m.outputs) {
          const sec = document.createElement('div');
          sec.style.cssText = 'margin-top:8px;padding:8px;background:#090e1a;border:1px solid #1f2937;border-radius:8px';
          const lbl = document.createElement('div');
          lbl.style.cssText = 'font-size:11px;color:#38bdf8;font-weight:600;margin-bottom:4px';
          lbl.textContent = o.node_id + ' (' + o.plugin_id + ' · ' + String(o.pillar || '').replace(/^PILLAR_/, '') + ')';
          const txt = document.createElement('div');
          txt.className = 'msg-body';
          renderSafeMarkdown(txt, o.text || '(empty)');
          sec.appendChild(lbl);
          sec.appendChild(txt);
          details.appendChild(sec);
        }
        bubble.appendChild(details);
      }
    }
    wrap.appendChild(bubble);
    log.appendChild(wrap);
  }

  if (!preserveScroll || nearBottom) {
    log.scrollTop = log.scrollHeight;
  }
}

function scheduleChatPoll() {
  if (chatPollTimer) { clearTimeout(chatPollTimer); chatPollTimer = null; }
  const hasRunning = chatMessagesCache.some(m => m.status === 'RUNNING');
  if (hasRunning && activeChatThreadId) {
    chatPollTimer = setTimeout(() => loadChatState(activeChatThreadId, true), 900);
  }
}

async function loadChatState(threadId, preserveScroll) {
  const qs = threadId ? ('?thread_id=' + encodeURIComponent(threadId)) : '';
  const r = await fetch('/chat/threads' + qs);
  if (r.status === 401) { location.reload(); return; }
  const d = await r.json();
  if (!d.ok) return;
  chatThreadsCache = d.threads || [];
  if (threadId !== 'new') {
    activeChatThreadId = d.active_thread_id || '';
  }
  chatMessagesCache = threadId === 'new' ? [] : (d.messages || []);
  const wb = document.getElementById('chat-worker-badge');
  if (wb) {
    wb.className = 'badge ' + (d.worker_active ? 'ok' : 'warn');
    wb.textContent = d.worker_active ? 'Worker Active' : 'No Worker Heartbeat (run npm run chat)';
  }
  renderChatThreads();
  renderChatMessages(Boolean(preserveScroll));
  scheduleChatPoll();
}

document.getElementById('new-chat-btn').addEventListener('click', () => {
  activeChatThreadId = 'new';
  chatMessagesCache = [];
  renderChatThreads();
  renderChatMessages(false);
  document.getElementById('chat-input').focus();
});

const chatForm = document.getElementById('chat-form');
const chatInput = document.getElementById('chat-input');
chatInput.addEventListener('compositionend', (event) => {
  lastCompositionEndAt = event.timeStamp;
});
chatInput.addEventListener('keydown', (event) => {
  if (event.key === 'Enter' && !event.shiftKey) {
    event.preventDefault();
    if (event.isComposing || event.keyCode === 229) return;
    if (lastCompositionEndAt !== null && Math.abs(event.timeStamp - lastCompositionEndAt) < 50) return;
    chatForm.requestSubmit();
  }
});

chatForm.addEventListener('submit', async (event) => {
  event.preventDefault();
  const text = chatInput.value.trim();
  if (!text) return;
  const sendBtn = document.getElementById('chat-send-btn');
  sendBtn.disabled = true;
  const target_agent = document.getElementById('chat-agent').value;
  const pillarVal = document.getElementById('chat-pillar').value;
  const pillars = pillarVal === 'AUTO' ? ['AUTO'] : pillarVal.split(',');
  const namespace = document.getElementById('chat-ns').value.trim() || 'global';
  try {
    const r = await fetch('/chat/send', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        thread_id: activeChatThreadId || 'new',
        message: text,
        target_agent,
        pillars,
        namespace,
      }),
    });
    const d = await r.json();
    if (r.ok && d.ok) {
      chatInput.value = '';
      activeChatThreadId = d.thread_id;
      await loadChatState(activeChatThreadId, false);
      refresh();
    } else {
      alert(d.error || 'Failed to send message');
    }
  } finally {
    sendBtn.disabled = false;
    chatInput.focus();
  }
});

loadChatState('', false);
loadConnectors().then(() => loadSettings()).then(() => loadPlatformConnectors());
refresh();
setInterval(refresh, 2500);
setInterval(loadConnectors, 10000);
</script>
</body>
</html>`;
}
