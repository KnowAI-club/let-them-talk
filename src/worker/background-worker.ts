import { spawn, spawnSync } from 'node:child_process';
import {
  executePreHydrationConnectors,
  prepareAgentMcpConfig,
  prepareMuseConfigHome,
} from '../connectors/connector-runtime.ts';
import type {
  PreparedMcpConfig,
  PreparedMuseConfigHome,
  ResolvedConnector,
} from '../connectors/connector-runtime.ts';

export interface BackgroundWorkerOptions {
  baseUrl: string;
  tokensByPlugin: Record<string, string>;
  agents: string[];
  cliTimeoutMs?: number;
  claudeModel?: string;
  heartbeatMs?: number;
  log?: (msg: string) => void;
}

export interface WorkerExecutionMetrics {
  plugin_id: string;
  node_id: string;
  attempt_id: string;
  graph_id: string;
  pillar: string;
  runner: string;
  elapsed_ms: number;
  input_tokens?: number;
  output_tokens?: number;
  cache_creation_tokens?: number;
  cache_read_tokens?: number;
  outcome: string;
}

interface CliRunResult {
  text: string;
  runner: string;
  input_tokens?: number;
  output_tokens?: number;
  cache_creation_tokens?: number;
  cache_read_tokens?: number;
}

function hasBinaryOnPath(bin: string): boolean {
  const res = spawnSync('which', [bin], { stdio: 'ignore' });
  return res.status === 0;
}

function runSubprocess(
  command: string,
  args: string[],
  timeoutMs: number,
  extraEnv?: Record<string, string>,
): Promise<{ stdout: string; stderr: string; code: number | null }> {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      stdio: ['ignore', 'pipe', 'pipe'],
      env: extraEnv ? { ...process.env, ...extraEnv } : { ...process.env },
    });
    const outChunks: Buffer[] = [];
    const errChunks: Buffer[] = [];
    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill('SIGTERM');
      } catch {
        // ignore
      }
      setTimeout(() => {
        try {
          child.kill('SIGKILL');
        } catch {
          // ignore
        }
      }, 3_000).unref?.();
    }, timeoutMs);
    timer.unref?.();

    child.stdout.on('data', (c) => outChunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
    child.stderr.on('data', (c) => errChunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
    child.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      const stdout = Buffer.concat(outChunks).toString('utf8');
      const stderr = Buffer.concat(errChunks).toString('utf8');
      if (timedOut) {
        reject(new Error(`${command} timed out after ${timeoutMs}ms`));
      } else {
        resolve({ stdout, stderr, code });
      }
    });
  });
}

function buildOneTurnPrompt(task: any, hasAssignedMcpTools = false): string {
  const sections: string[] = [
    `You are executing a single autonomous specialist node in a multi-agent mesh.`,
    `Node: ${task.node_id || 'unknown'} | Pillar: ${task.pillar || 'PILLAR_RESEARCH'} | Namespace: ${task.namespace || 'global'}`,
    ``,
    `## Task Instruction`,
    String(task.instruction || '').trim(),
  ];

  const hydratedInputs = Array.isArray(task.hydrated_inputs) ? task.hydrated_inputs : [];
  if (hydratedInputs.length > 0) {
    sections.push('', '## Upstream Peer Outputs');
    for (const inp of hydratedInputs) {
      const role = inp.role || 'upstream';
      const body = String(inp.text || inp.synopsis || '').trim().slice(0, 4096);
      if (body) {
        sections.push(`### [${role}]`, body);
      }
    }
  }

  const memories = Array.isArray(task.namespace_memories) ? task.namespace_memories : [];
  if (memories.length > 0) {
    sections.push('', '## Shared Namespace Memory');
    for (const m of memories.slice(0, 8)) {
      const slot = m.canonical?.attribute_slot || m.slot_id || m.tier || 'note';
      const val = String(m.value_text || '').trim().slice(0, 400);
      if (val) sections.push(`- [${slot}] (${m.status || 'ACTIVE'}): ${val}`);
    }
  }

  sections.push(
    '',
    '## Output Format',
    '- Return ONLY the concise, directly usable markdown deliverable for your pillar (no preamble, no meta-commentary).',
    '- NEVER output a plan or "I will search..." preamble alone — execute any needed search/fetch first and return ONLY the final complete markdown deliverable.',
    ...(hasAssignedMcpTools
      ? [
          '- Use your assigned official MCP connector tools directly (e.g., `ig_get_profile`, `ig_list_media`, `ig_get_media_insights`, `ig_list_comments`, `ig_business_discovery`, and when permitted in `read_write` mode `ig_publish_media`, `ig_reply_comment`, `ig_send_dm`) rather than scraping.',
        ]
      : []),
    ...(String(task.pillar || '').includes('RESEARCH')
      ? [
          '- When research tools are available, use WebSearch, WebFetch, or assigned official MCP connectors to verify live data; clearly note any fields unavailable via official APIs.',
        ]
      : []),
    '- Keep the response crisp, high-signal, and grounded in the context above.',
    '- Optionally, if you establish a durable canonical fact for this namespace, end with ONE final line in the exact format:',
    '  MEMORY_NOTE: <attribute_slot> | <single-sentence canonical fact <= 280 chars>',
  );
  return sections.join('\n');
}

function isTruncatedPreambleOnly(text: string): boolean {
  const trimmed = text.trim();
  if (!trimmed) return true;
  if (trimmed.length >= 260) return false;
  if (/\n\n|^\s*([-*#]|```|\|)/m.test(trimmed)) return false;
  return /^(I'll|I will|Let me|I am going to|Sure,\s*I)\b/i.test(trimmed);
}

function stripLeadingPreamble(text: string): string {
  const trimmed = text.trim();
  const idx = trimmed.indexOf('\n\n');
  if (idx <= 0 || idx > 220) return trimmed;
  const firstPara = trimmed.slice(0, idx).trim();
  const rest = trimmed.slice(idx + 2).trim();
  if (rest.length >= 120 && /^(I'll|I will|Let me|I am going to|Sure,\s*I)\b/i.test(firstPara)) {
    return rest;
  }
  return trimmed;
}

function extractMemoryNote(rawText: string, namespace: string, nodeId: string): {
  content: string;
  memory?: Record<string, unknown>;
} {
  const lines = rawText.trim().split('\n');
  let memLineIdx = -1;
  for (let i = lines.length - 1; i >= Math.max(0, lines.length - 4); i--) {
    if (/^\s*MEMORY_NOTE\s*:/i.test(lines[i])) {
      memLineIdx = i;
      break;
    }
  }
  if (memLineIdx < 0) {
    return { content: rawText.trim() };
  }
  const rawNote = lines[memLineIdx].replace(/^\s*MEMORY_NOTE\s*:\s*/i, '').trim();
  const content = lines.filter((_, idx) => idx !== memLineIdx).join('\n').trim();
  const pipeIdx = rawNote.indexOf('|');
  const slot =
    pipeIdx > 0
      ? rawNote.slice(0, pipeIdx).trim().replace(/[^a-zA-Z0-9._-]+/g, '_').slice(0, 64)
      : `node.${nodeId || 'note'}`;
  const valueText = (pipeIdx > 0 ? rawNote.slice(pipeIdx + 1) : rawNote).trim().slice(0, 450);
  if (!valueText) return { content: content || rawText.trim() };

  return {
    content: content || valueText,
    memory: {
      tier: 'CANONICAL',
      namespace: namespace || 'global',
      entity_id: namespace || 'mesh',
      attribute_slot: slot || `node.${nodeId || 'note'}`,
      value_text: valueText,
    },
  };
}

/**
 * 24/7 Autonomous Push-Woken Background Mesh Worker (`ltt worker`).
 * Listens on each agent's SSE ingress stream (<5ms wake), drains pre-hydrated tasks,
 * executes isolated 1-turn CLI runners (zero MCP bloat), and replies atomically with inline memory.
 */
export class BackgroundMeshWorker {
  private opts: Required<Pick<BackgroundWorkerOptions, 'baseUrl' | 'cliTimeoutMs' | 'claudeModel' | 'heartbeatMs'>> &
    BackgroundWorkerOptions;
  private running = false;
  private controllers = new Map<string, AbortController>();
  private timers = new Map<string, NodeJS.Timeout>();
  private draining = new Map<string, Promise<void>>();
  private connectorCache = new Map<string, { fetchedAt: number; connectors: ResolvedConnector[] }>();
  private hasGeminiCli: boolean;
  private hasMuseCli: boolean;
  metrics: WorkerExecutionMetrics[] = [];

  constructor(opts: BackgroundWorkerOptions) {
    this.opts = {
      ...opts,
      baseUrl: opts.baseUrl.replace(/\/+$/, ''),
      cliTimeoutMs: opts.cliTimeoutMs ?? 90_000,
      claudeModel: opts.claudeModel || process.env.PAM_CLAUDE_MODEL || 'sonnet',
      heartbeatMs: opts.heartbeatMs ?? 20_000,
    };
    this.hasGeminiCli = hasBinaryOnPath('gemini');
    this.hasMuseCli = hasBinaryOnPath('muse');
  }

  private log(msg: string): void {
    const line = `[ltt-worker ${new Date().toISOString()}] ${msg}`;
    if (this.opts.log) this.opts.log(line);
    else console.log(line);
  }

  async start(): Promise<void> {
    if (this.running) return;
    this.running = true;
    this.log(`Starting background worker for [${this.opts.agents.join(', ')}] -> ${this.opts.baseUrl}`);
    for (const pluginId of this.opts.agents) {
      if (!this.opts.tokensByPlugin[pluginId]) {
        this.log(`WARN: skipping '${pluginId}' — no bearer token configured`);
        continue;
      }
      this.startAgentLoop(pluginId);
    }
  }

  async stop(): Promise<void> {
    this.running = false;
    for (const timer of this.timers.values()) clearInterval(timer);
    this.timers.clear();
    for (const ac of this.controllers.values()) ac.abort();
    this.controllers.clear();
    await Promise.allSettled(Array.from(this.draining.values()));
    this.log('Background worker stopped.');
  }

  private async mcpCall(pluginId: string, method: string, params?: Record<string, unknown>): Promise<any> {
    const url = `${this.opts.baseUrl}/ingress/${pluginId}/mcp`;
    const token = this.opts.tokensByPlugin[pluginId];
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
        authorization: `Bearer ${token}`,
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: Math.floor(Math.random() * 1_000_000),
        method,
        ...(params ? { params } : {}),
      }),
      signal: AbortSignal.timeout(30_000),
    });
    if (!res.ok) {
      const txt = await res.text().catch(() => '');
      throw new Error(`MCP ${method} HTTP ${res.status}: ${txt.slice(0, 200)}`);
    }
    const json: any = await res.json();
    if (json.error) throw new Error(json.error.message || JSON.stringify(json.error));
    return json.result;
  }

  private async callTool(pluginId: string, name: string, args: Record<string, unknown>): Promise<any> {
    const result = await this.mcpCall(pluginId, 'tools/call', { name, arguments: args });
    const text = result?.content?.[0]?.text || '{}';
    if (result?.isError) throw new Error(text);
    return JSON.parse(text);
  }

  private startAgentLoop(pluginId: string): void {
    // 1. Initial ping + catch-up drain so agent is marked active immediately
    void this.mcpCall(pluginId, 'ping')
      .then(() => this.triggerDrain(pluginId))
      .catch((err) => this.log(`[${pluginId}] initial ping failed: ${err.message}`));

    // 2. Periodic heartbeat ping to keep active-consumer routing weight warm
    const hb = setInterval(() => {
      if (!this.running) return;
      void this.mcpCall(pluginId, 'ping').catch(() => {
        // ignore transient ping errors
      });
    }, this.opts.heartbeatMs);
    hb.unref?.();
    this.timers.set(pluginId, hb);

    // 3. Persistent SSE push listener for <5ms wakeup
    void this.listenSse(pluginId);
  }

  private async listenSse(pluginId: string): Promise<void> {
    let backoffMs = 1_000;
    while (this.running) {
      const ac = new AbortController();
      this.controllers.set(pluginId, ac);
      try {
        const url = `${this.opts.baseUrl}/ingress/${pluginId}/mcp`;
        const token = this.opts.tokensByPlugin[pluginId];
        const res = await fetch(url, {
          method: 'GET',
          headers: {
            accept: 'text/event-stream',
            authorization: `Bearer ${token}`,
          },
          signal: ac.signal,
        });
        if (!res.ok || !res.body) {
          throw new Error(`SSE HTTP ${res.status}`);
        }
        backoffMs = 1_000;
        this.log(`[${pluginId}] SSE connected (push-wake ready)`);
        // Catch up any task queued before SSE opened
        void this.triggerDrain(pluginId);

        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buf = '';
        while (this.running) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const frames = buf.split('\n\n');
          buf = frames.pop() ?? '';
          for (const frame of frames) {
            if (frame.includes('notifications/mesh.task_dispatched') || frame.includes('attempt_id')) {
              void this.triggerDrain(pluginId);
            }
          }
        }
      } catch (err: any) {
        if (!this.running) break;
        this.log(`[${pluginId}] SSE disconnected (${err?.message || 'closed'}); reconnecting in ${backoffMs}ms`);
      }
      if (!this.running) break;
      await new Promise((r) => setTimeout(r, backoffMs + Math.floor(Math.random() * 500)));
      backoffMs = Math.min(backoffMs * 2, 10_000);
    }
  }

  private triggerDrain(pluginId: string): Promise<void> {
    const existing = this.draining.get(pluginId);
    if (existing) return existing;
    const p = this.drainAndExecute(pluginId).finally(() => {
      this.draining.delete(pluginId);
    });
    this.draining.set(pluginId, p);
    return p;
  }

  private async drainAndExecute(pluginId: string): Promise<void> {
    try {
      const drained = await this.callTool(pluginId, 'pam_drain_inbox', { hydrate: true });
      const tasks: any[] = Array.isArray(drained?.pending_tasks) ? drained.pending_tasks : [];
      if (tasks.length === 0) return;
      this.log(`[${pluginId}] drained ${tasks.length} pre-hydrated task(s)`);
      await Promise.all(tasks.map((task) => this.executeTask(pluginId, task)));
    } catch (err: any) {
      this.log(`[${pluginId}] drain error: ${err?.message || err}`);
    }
  }

  private async fetchAssignedConnectors(pluginId: string): Promise<ResolvedConnector[]> {
    const now = Date.now();
    const cached = this.connectorCache.get(pluginId);
    if (cached && now - cached.fetchedAt < 10_000) return cached.connectors;
    const token = this.opts.tokensByPlugin[pluginId];
    if (!token) return [];
    try {
      const res = await fetch(`${this.opts.baseUrl}/ingress/${pluginId}/connectors`, {
        method: 'GET',
        headers: { accept: 'application/json', authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(5_000),
      });
      if (!res.ok) return cached?.connectors ?? [];
      const json: any = await res.json();
      const connectors: ResolvedConnector[] = Array.isArray(json?.connectors) ? json.connectors : [];
      this.connectorCache.set(pluginId, { fetchedAt: now, connectors });
      return connectors;
    } catch {
      return cached?.connectors ?? [];
    }
  }

  private async runIsolatedCli(
    pluginId: string,
    pillar: string,
    prompt: string,
    preparedMcp?: PreparedMcpConfig,
    preparedMuse?: PreparedMuseConfigHome,
  ): Promise<CliRunResult> {
    const timeoutMs = this.opts.cliTimeoutMs;

    const museBin = (process.env.PAM_MUSE_BIN || '').trim() || (this.hasMuseCli ? 'muse' : '');
    if ((pluginId === 'meta-muse' || pluginId === 'muse-spark') && museBin) {
      const extraEnv = preparedMuse?.xdgConfigHome ? { XDG_CONFIG_HOME: preparedMuse.xdgConfigHome } : undefined;
      const { stdout, stderr, code } = await runSubprocess(
        museBin,
        ['exec', '--disable-approval', prompt],
        timeoutMs,
        extraEnv,
      );
      if (code !== 0 && !stdout.trim()) {
        throw new Error(`muse exited ${code}: ${stderr.slice(0, 300)}`);
      }
      return { text: stdout.trim(), runner: 'muse' };
    }

    if (pluginId === 'grok-bot') {
      const args = ['--max-turns', '10', '--no-memory', '--no-subagents', '--no-plan'];
      if (pillar !== 'PILLAR_RESEARCH') args.push('--disable-web-search');
      args.push('-p', prompt);
      const { stdout, stderr, code } = await runSubprocess('grok', args, timeoutMs);
      if (code !== 0 && !stdout.trim()) {
        throw new Error(`grok exited ${code}: ${stderr.slice(0, 300)}`);
      }
      return { text: stdout.trim(), runner: 'grok' };
    }

    if (pluginId === 'chatgpt-dots') {
      const args = [
        'exec',
        '--ignore-user-config',
        '--ephemeral',
        '--skip-git-repo-check',
        '-s',
        'read-only',
        prompt,
      ];
      const { stdout, stderr, code } = await runSubprocess('codex', args, timeoutMs);
      if (code !== 0 && !stdout.trim()) {
        throw new Error(`codex exited ${code}: ${stderr.slice(0, 300)}`);
      }
      return { text: stdout.trim(), runner: 'codex' };
    }

    if (pluginId === 'gemini-spark' && this.hasGeminiCli) {
      const { stdout, stderr, code } = await runSubprocess('gemini', ['-p', prompt], timeoutMs);
      if (code !== 0 && !stdout.trim()) {
        throw new Error(`gemini exited ${code}: ${stderr.slice(0, 300)}`);
      }
      return { text: stdout.trim(), runner: 'gemini' };
    }

    // Default fast isolated runner: Claude CLI with zero extra MCP servers; grant read-only web/agent-reach tools + assigned connectors
    const enableResearchTools =
      pillar === 'PILLAR_RESEARCH' ||
      pluginId === 'meta-muse' ||
      pluginId === 'muse-spark' ||
      pluginId === 'gemini-spark';
    const extraAllowed = preparedMcp?.allowedTools ?? [];
    const args = [
      '-p',
      '--model',
      this.opts.claudeModel,
      '--strict-mcp-config',
      ...(preparedMcp?.mcpConfigPath ? ['--mcp-config', preparedMcp.mcpConfigPath] : []),
      ...(enableResearchTools || extraAllowed.length > 0
        ? [
            '--tools',
            enableResearchTools ? 'WebSearch,WebFetch,Bash' : '',
            '--allowedTools',
            ...(enableResearchTools ? ['WebSearch', 'WebFetch', 'Bash(agent-reach *)'] : []),
            ...extraAllowed,
            '--permission-mode',
            'dontAsk',
          ]
        : ['--tools', '']),
      '--output-format',
      'json',
      '--',
      prompt,
    ];
    const { stdout, stderr, code } = await runSubprocess('claude', args, timeoutMs);
    if (code !== 0 && !stdout.trim()) {
      throw new Error(`claude exited ${code}: ${stderr.slice(0, 300)}`);
    }
    try {
      const parsed = JSON.parse(stdout);
      const text = typeof parsed.result === 'string' ? parsed.result.trim() : stdout.trim();
      const usage = parsed.usage || {};
      return {
        text,
        runner: `claude:${this.opts.claudeModel}`,
        input_tokens: Number(usage.input_tokens || 0) || undefined,
        output_tokens: Number(usage.output_tokens || 0) || undefined,
        cache_creation_tokens: Number(usage.cache_creation_input_tokens || 0) || undefined,
        cache_read_tokens: Number(usage.cache_read_input_tokens || 0) || undefined,
      };
    } catch {
      return { text: stdout.trim(), runner: `claude:${this.opts.claudeModel}` };
    }
  }

  private async executeTask(pluginId: string, task: any): Promise<void> {
    const started = Date.now();
    const attemptId = String(task.attempt_id || '');
    const nodeId = String(task.node_id || '');
    const graphId = String(task.graph_id || '');
    const pillar = String(task.pillar || 'PILLAR_RESEARCH');

    const assignedConnectors = await this.fetchAssignedConnectors(pluginId);
    const preHydratedSlices = await executePreHydrationConnectors(
      assignedConnectors,
      String(task.instruction || ''),
    ).catch(() => []);
    if (preHydratedSlices.length > 0) {
      const existingInputs = Array.isArray(task.hydrated_inputs) ? task.hydrated_inputs : [];
      task = {
        ...task,
        hydrated_inputs: [...existingInputs, ...preHydratedSlices],
      };
    }

    const preparedMcp = prepareAgentMcpConfig(assignedConnectors, attemptId);
    const preparedMuse =
      pluginId === 'meta-muse' || pluginId === 'muse-spark'
        ? prepareMuseConfigHome(assignedConnectors, attemptId)
        : undefined;
    const prompt = buildOneTurnPrompt(task, preparedMcp.allowedTools.length > 0 || Boolean(preparedMuse?.xdgConfigHome));

    try {
      const res = await this.runIsolatedCli(pluginId, pillar, prompt, preparedMcp, preparedMuse);
      if (!res.text) throw new Error(`${res.runner} returned empty output`);
      if (isTruncatedPreambleOnly(res.text)) {
        throw new Error(`${res.runner} returned truncated preamble without final deliverable`);
      }
      const cleanedText = stripLeadingPreamble(res.text);
      const { content, memory } = extractMemoryNote(cleanedText, task.namespace || 'global', nodeId);
      const summary = `${nodeId} (${pluginId}) via ${res.runner} in ${Date.now() - started}ms`;
      await this.callTool(pluginId, 'pam_reply_task', {
        attempt_id: attemptId,
        summary,
        content,
        outcome: 'OUTCOME_SUCCEEDED',
        ...(memory ? { memory } : {}),
      });
      const elapsedMs = Date.now() - started;
      const metric: WorkerExecutionMetrics = {
        plugin_id: pluginId,
        node_id: nodeId,
        attempt_id: attemptId,
        graph_id: graphId,
        pillar,
        runner: res.runner,
        elapsed_ms: elapsedMs,
        input_tokens: res.input_tokens,
        output_tokens: res.output_tokens,
        cache_creation_tokens: res.cache_creation_tokens,
        cache_read_tokens: res.cache_read_tokens,
        outcome: 'OUTCOME_SUCCEEDED',
      };
      this.metrics.push(metric);
      this.log(
        `[${pluginId}] COMPLETED ${nodeId} (${graphId}) via ${res.runner} in ${elapsedMs}ms (${content.length} chars${memory ? ', +memory' : ''})`,
      );
    } catch (err: any) {
      const elapsedMs = Date.now() - started;
      const msg = String(err?.message || err || 'CLI runner failed');
      this.log(`[${pluginId}] FAILED ${nodeId} (${graphId}) after ${elapsedMs}ms: ${msg} -> reporting REFUSED_CAPABILITY for fast failover`);
      try {
        await this.callTool(pluginId, 'pam_reply_task', {
          attempt_id: attemptId,
          summary: `Worker CLI failure on ${pluginId}: ${msg.slice(0, 120)}`,
          content: msg,
          outcome: 'OUTCOME_REFUSED_CAPABILITY',
        });
      } catch (replyErr: any) {
        this.log(`[${pluginId}] failed to report refusal for ${attemptId}: ${replyErr?.message || replyErr}`);
      }
      this.metrics.push({
        plugin_id: pluginId,
        node_id: nodeId,
        attempt_id: attemptId,
        graph_id: graphId,
        pillar,
        runner: 'error',
        elapsed_ms: elapsedMs,
        outcome: 'OUTCOME_REFUSED_CAPABILITY',
      });
    } finally {
      preparedMcp.cleanup();
      preparedMuse?.cleanup();
    }
  }
}
