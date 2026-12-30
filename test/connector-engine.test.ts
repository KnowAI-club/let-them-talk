import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import vm from 'node:vm';
import { DatabaseSync } from 'node:sqlite';
import { ControlPlaneServer } from '@let-them-talk/core';
import { CapabilityPillar, FeatureFlags } from '@let-them-talk/proto';
import {
  CloudIngressServer,
  createOfficialPluginDriver,
  derivePluginIngressToken,
} from '@let-them-talk/plugins';
import { MissionControlDashboard } from '../src/ui/dashboard.ts';
import {
  extractInstagramTarget,
  maybeRefreshInstagramTokens,
  prepareAgentMcpConfig,
  runInstagramConnector,
  testConnectorHealth,
} from '../src/connectors/connector-runtime.ts';
import { BackgroundMeshWorker } from '../src/worker/background-worker.ts';

function tmpDir(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

test('Connector binding & router feature-mask hot-swap (meta-muse -> gemini-spark)', async () => {
  const dir = tmpDir('ltt-conn-route-');
  const core = new ControlPlaneServer({
    dbPath: path.join(dir, 'control.db'),
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'test-secret',
    tcpAddress: '127.0.0.1:0',
  });
  await core.start();

  const dMuse = createOfficialPluginDriver('meta-muse', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  const dGemini = createOfficialPluginDriver('gemini-spark', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  const dGrok = createOfficialPluginDriver('grok-bot', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  await Promise.all([dMuse.connect(), dGemini.connect(), dGrok.connect()]);

  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'admin-tok',
    ingressToken: 'ing-tok',
  });
  const uiPort = await ui.start();

  try {
    // 1. Before enabling instagram, meta-muse is NOT registered on RESEARCH
    const beforeRank = core.router.rankCandidates({ pillar: CapabilityPillar.RESEARCH });
    assert.ok(!beforeRank.some((r) => r.plugin_id === 'meta-muse'));

    // 2. Enable instagram connector and bind exclusively to meta-muse
    const bindMuseRes = await fetch(`http://127.0.0.1:${uiPort}/platform-connectors`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        connector_id: 'instagram',
        patch: { enabled: true, assigned_agents: ['meta-muse'], mode: 'read_only' },
      }),
    });
    assert.equal(bindMuseRes.status, 200);
    const bindMuseJson: any = await bindMuseRes.json();
    assert.equal(bindMuseJson.ok, true);

    // 3. Router should now dynamically synthesize RESEARCH + INSTAGRAM_REELS for meta-muse
    const museRank = core.router.rankCandidates({
      pillar: CapabilityPillar.RESEARCH,
      reqFeatures: FeatureFlags.INSTAGRAM_REELS,
    });
    assert.equal(museRank.length, 1);
    assert.equal(museRank[0].plugin_id, 'meta-muse');

    // 4. Dispatch an Instagram CompoundPrompt via Mission Control -> must route to meta-muse
    const d1Res = await fetch(`http://127.0.0.1:${uiPort}/dispatch`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        prompt: 'Analyze @samplecreator on Instagram and find their top Reel and carousel.',
        pillars: ['RESEARCH'],
        namespace: 'global',
      }),
    });
    assert.equal(d1Res.status, 200);
    const d1Json: any = await d1Res.json();
    assert.equal(d1Json.ok, true);
    assert.ok(d1Json.planned_nodes.length >= 1);
    assert.ok(String(d1Json.planned_nodes[0]).includes('meta-muse'), `Expected meta-muse in ${d1Json.planned_nodes[0]}`);

    // 5. Hot-swap instagram connector binding to gemini-spark
    const bindGeminiRes = await fetch(`http://127.0.0.1:${uiPort}/platform-connectors`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        connector_id: 'instagram',
        patch: { enabled: true, assigned_agents: ['gemini-spark'], mode: 'read_only' },
      }),
    });
    assert.equal(bindGeminiRes.status, 200);

    const d2Res = await fetch(`http://127.0.0.1:${uiPort}/dispatch`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        prompt: 'Analyze @samplecreator on Instagram and find their most liked carousel.',
        pillars: ['RESEARCH'],
        namespace: 'global',
      }),
    });
    assert.equal(d2Res.status, 200);
    const d2Json: any = await d2Res.json();
    assert.equal(d2Json.ok, true);
    assert.ok(String(d2Json.planned_nodes[0]).includes('gemini-spark'), `Expected gemini-spark in ${d2Json.planned_nodes[0]}`);
  } finally {
    await ui.stop();
    await Promise.all([dMuse.disconnect(), dGemini.disconnect(), dGrok.disconnect()]);
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Encrypted AES-256-GCM Secret Vault, scoped ingress isolation, inline-secret rejection & DLP scrubbing', async () => {
  const dir = tmpDir('ltt-conn-vault-');
  const dbPath = path.join(dir, 'control.db');
  const core = new ControlPlaneServer({
    dbPath,
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'vault-master-secret',
    tcpAddress: '127.0.0.1:0',
  });
  await core.start();

  const dGemini = createOfficialPluginDriver('gemini-spark', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'vault-master-secret',
  });
  const dGrok = createOfficialPluginDriver('grok-bot', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'vault-master-secret',
  });
  await Promise.all([dGemini.connect(), dGrok.connect()]);

  const ingress = new CloudIngressServer({
    host: '127.0.0.1',
    port: 0,
    bearerToken: 'ingress-master',
    drivers: new Map([
      ['gemini-spark', dGemini],
      ['grok-bot', dGrok],
    ]),
    getAgentConnectors: (pluginId) => core.getResolvedConnectorsForAgent(pluginId),
  });
  const ingressPort = await ingress.start();

  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'admin-tok',
    ingressToken: 'ingress-master',
  });
  const uiPort = await ui.start();

  const rawSecretValue = 'EAAG_SUPER_SECRET_IG_TOKEN_9876543210';

  try {
    // 1. Store encrypted secret via UI endpoint
    const secRes = await fetch(`http://127.0.0.1:${uiPort}/platform-connectors/secrets`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({ secret_key: 'instagram_graph_token', value: rawSecretValue }),
    });
    assert.equal(secRes.status, 200);
    const secJson: any = await secRes.json();
    assert.equal(secJson.ok, true);
    assert.ok(!JSON.stringify(secJson).includes(rawSecretValue));

    // 2. Verify raw SQLite ciphertext does NOT contain plaintext
    const inspectDb = new DatabaseSync(dbPath);
    const rows = inspectDb.prepare('SELECT secret_key, cipher_b64 FROM connector_secrets').all() as any[];
    inspectDb.close();
    assert.equal(rows.length, 1);
    assert.equal(rows[0].secret_key, 'instagram_graph_token');
    assert.ok(!String(rows[0].cipher_b64).includes(rawSecretValue));

    // 3. Reject raw inline secret inside PUT /settings
    const badSettingsRes = await fetch(`http://127.0.0.1:${uiPort}/settings`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        merge: true,
        settings: {
          connectors: {
            instagram: {
              enabled: true,
              assigned_agents: ['gemini-spark'],
              secrets: { access_token: 'EAAG_RAW_INLINE_TOKEN_SHOULD_FAIL' },
            },
          },
        },
      }),
    });
    assert.equal(badSettingsRes.status, 400);

    // 4. Bind instagram (referencing secret:instagram_graph_token) ONLY to gemini-spark
    const okBindRes = await fetch(`http://127.0.0.1:${uiPort}/platform-connectors`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        connector_id: 'instagram',
        patch: {
          enabled: true,
          assigned_agents: ['gemini-spark'],
          secrets: { access_token: 'secret:instagram_graph_token' },
        },
      }),
    });
    assert.equal(okBindRes.status, 200);

    // 5. GET /settings and GET /platform-connectors MUST NOT leak plaintext
    const getSettingsText = await (
      await fetch(`http://127.0.0.1:${uiPort}/settings`, {
        headers: { authorization: 'Bearer admin-tok' },
      })
    ).text();
    assert.ok(!getSettingsText.includes(rawSecretValue));

    const getPconnText = await (
      await fetch(`http://127.0.0.1:${uiPort}/platform-connectors`, {
        headers: { authorization: 'Bearer admin-tok' },
      })
    ).text();
    assert.ok(!getPconnText.includes(rawSecretValue));

    // 6. Scoped GET /ingress/<plugin_id>/connectors isolation
    const geminiToken = derivePluginIngressToken('ingress-master', 'gemini-spark', 'ltt');
    const grokToken = derivePluginIngressToken('ingress-master', 'grok-bot', 'ltt');

    const geminiConnRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/gemini-spark/connectors`, {
      headers: { authorization: `Bearer ${geminiToken}` },
    });
    assert.equal(geminiConnRes.status, 200);
    const geminiConnJson: any = await geminiConnRes.json();
    assert.equal(geminiConnJson.connectors.length, 1);
    assert.equal(geminiConnJson.connectors[0].connector_id, 'instagram');
    assert.equal(geminiConnJson.connectors[0].resolved_secrets.access_token, rawSecretValue);

    // Unassigned grok-bot gets empty connector list
    const grokConnRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/grok-bot/connectors`, {
      headers: { authorization: `Bearer ${grokToken}` },
    });
    assert.equal(grokConnRes.status, 200);
    const grokConnJson: any = await grokConnRes.json();
    assert.equal(grokConnJson.connectors.length, 0);

    // Cross-agent token MUST be rejected with 401
    const crossRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/gemini-spark/connectors`, {
      headers: { authorization: `Bearer ${grokToken}` },
    });
    assert.equal(crossRes.status, 401);

    // 7. Automatic DLP scrubbing redacts stored vault secret literals
    const scrubbed = core.security.scrub(`Leaked token: ${rawSecretValue} in output`);
    assert.ok(scrubbed.redactedCount >= 1);
    assert.ok(!scrubbed.cleanText.includes(rawSecretValue));
  } finally {
    await ui.stop();
    await ingress.stop();
    await Promise.all([dGemini.disconnect(), dGrok.disconnect()]);
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('DIFC Step-Up Approval pauses read_write connector mutations while allowing reads immediately', async () => {
  const dir = tmpDir('ltt-conn-difc-');
  const core = new ControlPlaneServer({
    dbPath: path.join(dir, 'control.db'),
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'test-secret',
    tcpAddress: '127.0.0.1:0',
  });
  await core.start();

  const dMuse = createOfficialPluginDriver('meta-muse', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  await dMuse.connect();

  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'admin-tok',
    ingressToken: 'ing-tok',
  });
  const uiPort = await ui.start();

  try {
    // Enable instagram in read_write mode with Ed25519 approval required
    const bindRes = await fetch(`http://127.0.0.1:${uiPort}/platform-connectors`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        connector_id: 'instagram',
        patch: {
          enabled: true,
          mode: 'read_write',
          mutations_require_ed25519: true,
          assigned_agents: ['meta-muse'],
        },
      }),
    });
    assert.equal(bindRes.status, 200);

    // Read prompt -> dispatches immediately without approval ticket
    const readRes = await fetch(`http://127.0.0.1:${uiPort}/dispatch`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        prompt: 'Find the top Reel on Instagram for @samplecreator',
        pillars: ['RESEARCH'],
        namespace: 'global',
      }),
    });
    const readJson: any = await readRes.json();
    assert.equal(readJson.ok, true);
    assert.equal(readJson.approval_ticket_id, '');

    // Mutation prompt -> paused for Ed25519 step-up approval
    const writeRes = await fetch(`http://127.0.0.1:${uiPort}/dispatch`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        prompt: 'Publish this Reel to Instagram now',
        pillars: ['RESEARCH'],
        namespace: 'global',
      }),
    });
    const writeJson: any = await writeRes.json();
    assert.equal(writeJson.ok, true);
    assert.ok(writeJson.approval_ticket_id.length > 0, 'Expected Ed25519 approval_ticket_id for read_write mutation');
  } finally {
    await ui.stop();
    await dMuse.disconnect();
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Instagram official connector (local mock Graph API + Bearer auth + health check) & ephemeral chmod-600 MCP config cleanup', async () => {
  // Verify target extraction
  assert.deepEqual(extractInstagramTarget('Check https://www.instagram.com/zeeeljain/ reels'), {
    handle: 'zeeeljain',
    postUrl: undefined,
  });
  assert.deepEqual(extractInstagramTarget('Find top carousel for @demo_creator on Instagram'), {
    handle: 'demo_creator',
    postUrl: undefined,
  });

  // Start ephemeral local mock Graph API server asserting Authorization: Bearer header
  const seenAuthHeaders: string[] = [];
  const server = http.createServer((req, res) => {
    seenAuthHeaders.push(String(req.headers.authorization || ''));
    res.writeHead(200, { 'content-type': 'application/json' });
    if ((req.url || '').includes('account_type')) {
      res.end(
        JSON.stringify({
          id: '17841400000000001',
          username: 'knowai_official',
          account_type: 'BUSINESS',
          media_count: 18,
        }),
      );
      return;
    }
    res.end(
      JSON.stringify({
        business_discovery: {
          username: 'demo_creator',
          name: 'Demo Creator',
          followers_count: 125000,
          media_count: 42,
          media: {
            data: [
              {
                id: 'm1',
                media_type: 'VIDEO',
                media_product_type: 'REELS',
                caption: 'Top AI Reel',
                like_count: 8400,
                comments_count: 210,
                permalink: 'https://www.instagram.com/reel/ABC123/',
                comments: { data: [{ username: 'fan1', text: 'Best breakdown yet!', like_count: 45 }] },
              },
              {
                id: 'm2',
                media_type: 'CAROUSEL_ALBUM',
                media_product_type: 'FEED',
                caption: 'Top Carousel Guide',
                like_count: 5200,
                comments_count: 95,
                permalink: 'https://www.instagram.com/p/XYZ789/',
                comments: { data: [{ username: 'fan2', text: 'Saved this carousel!', like_count: 19 }] },
              },
            ],
          },
        },
      }),
    );
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address() as any;

  try {
    const conn: any = {
      connector_id: 'instagram',
      display_name: 'Instagram (Official Meta API MCP)',
      driver: 'instagram-official',
      enabled: true,
      mode: 'read_only',
      assigned_agents: ['meta-muse'],
      grant_pillars: ['RESEARCH', 'CONTENT'],
      grant_features_mask: FeatureFlags.INSTAGRAM_REELS,
      trigger_keywords: ['instagram'],
      mutations_require_ed25519: true,
      config: {
        api_base_url: `http://127.0.0.1:${addr.port}`,
      },
      secrets: {
        access_token: 'secret:IG_ACCESS_TOKEN',
        ig_user_id: 'secret:IG_USER_ID',
      },
      resolved_secrets: {
        access_token: 'IG_MOCK_OFFICIAL_TOKEN',
        ig_user_id: '17841400000000001',
      },
    };

    const health = await testConnectorHealth(conn);
    assert.equal(health.ok, true);
    assert.ok(health.summary.includes('@knowai_official'));

    const slice = await runInstagramConnector(
      'Find the most liked carousel and reel on @demo_creator Instagram',
      conn,
    );

    assert.ok(slice);
    assert.equal(slice.role, 'connector:instagram');
    assert.ok(slice.text.includes('@demo_creator'));
    assert.ok(slice.text.includes('8400 likes'));
    assert.ok(slice.text.includes('5200 likes'));
    assert.ok(slice.text.includes('Best breakdown yet!'));
    assert.ok(seenAuthHeaders.every((h) => h === 'Bearer IG_MOCK_OFFICIAL_TOKEN'));

    // Verify instagram-official materializes stdio MCP config with read-only allowedTools
    const igMcp = prepareAgentMcpConfig([conn], 'attempt-ig');
    assert.ok(igMcp.mcpConfigPath);
    assert.ok(igMcp.allowedTools.includes('mcp__instagram__ig_get_profile'));
    assert.ok(!igMcp.allowedTools.includes('mcp__instagram__ig_publish_media'));
    igMcp.cleanup();

    // Test ephemeral MCP config writer (0600 permissions + cleanup)
    const prepared = prepareAgentMcpConfig(
      [
        {
          connector_id: 'custom-notion',
          display_name: 'Notion',
          driver: 'mcp-stdio',
          enabled: true,
          mode: 'read_only',
          assigned_agents: ['claude-duet'],
          grant_pillars: ['RESEARCH'],
          grant_features_mask: 0,
          trigger_keywords: ['notion'],
          mutations_require_ed25519: true,
          config: { command: 'npx', args: ['-y', '@modelcontextprotocol/server-notion'] },
          resolved_secrets: { NOTION_TOKEN: 'secret-val' },
        },
      ],
      'attempt-1',
    );

    assert.ok(prepared.mcpConfigPath);
    assert.ok(fs.existsSync(prepared.mcpConfigPath));
    const mode = fs.statSync(prepared.mcpConfigPath).mode & 0o777;
    assert.equal(mode, 0o600);
    assert.deepEqual(prepared.allowedTools, ['mcp__custom-notion__*']);
    const parsed = JSON.parse(fs.readFileSync(prepared.mcpConfigPath, 'utf8'));
    assert.equal(parsed.mcpServers['custom-notion'].env.NOTION_TOKEN, 'secret-val');

    prepared.cleanup();
    assert.equal(fs.existsSync(prepared.mcpConfigPath), false);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test('Official Instagram MCP stdio server enforces read_only vs read_write tool boundaries', async () => {
  const requests: Array<{ method: string; url: string; auth: string; body?: any }> = [];
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
    req.on('end', () => {
      const rawBody = Buffer.concat(chunks).toString('utf8');
      let parsedBody: any;
      try {
        parsedBody = rawBody ? JSON.parse(rawBody) : undefined;
      } catch {
        parsedBody = rawBody;
      }
      requests.push({
        method: req.method || 'GET',
        url: req.url || '',
        auth: String(req.headers.authorization || ''),
        body: parsedBody,
      });

      res.writeHead(200, { 'content-type': 'application/json' });
      const u = req.url || '';
      if (req.method === 'POST' && u.endsWith('/media')) {
        res.end(JSON.stringify({ id: 'creation_999' }));
      } else if (req.method === 'GET' && u.includes('/creation_999')) {
        res.end(JSON.stringify({ id: 'creation_999', status_code: 'FINISHED' }));
      } else if (req.method === 'POST' && u.endsWith('/media_publish')) {
        res.end(JSON.stringify({ id: 'media_published_123' }));
      } else if (req.method === 'POST' && u.includes('/replies')) {
        res.end(JSON.stringify({ id: 'reply_555' }));
      } else if (req.method === 'POST' && u.endsWith('/messages')) {
        res.end(JSON.stringify({ recipient_id: 'igsid_42', message_id: 'mid_777' }));
      } else if (u.includes('/media?')) {
        res.end(JSON.stringify({ data: [{ id: 'm1', caption: 'Hello Reel', media_type: 'VIDEO', like_count: 100 }] }));
      } else if (u.includes('/insights?')) {
        res.end(JSON.stringify({ data: [{ name: 'views', values: [{ value: 1200 }] }] }));
      } else if (u.includes('/comments?')) {
        res.end(JSON.stringify({ data: [{ id: 'c1', text: 'Great post!', username: 'alice' }] }));
      } else {
        res.end(JSON.stringify({ id: '17841400000000001', username: 'muse_creator', account_type: 'CREATOR' }));
      }
    });
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address() as any;
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  async function runMcpSession(mode: 'read_only' | 'read_write', calls: any[]): Promise<any[]> {
    const child = spawn(process.execPath, ['--no-warnings', path.resolve('src/connectors/instagram-official-mcp.ts')], {
      stdio: ['pipe', 'pipe', 'pipe'],
      env: {
        ...process.env,
        IG_ACCESS_TOKEN: 'IG_STDIO_TEST_TOKEN',
        IG_USER_ID: '17841400000000001',
        IG_CONNECTOR_MODE: mode,
        IG_API_BASE_URL: baseUrl,
        IG_POLL_INTERVAL_MS: '0',
      },
    });
    const rl = readline.createInterface({ input: child.stdout });
    const responses: any[] = [];
    const nextResponse = () =>
      new Promise<any>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('MCP stdio timeout')), 5_000);
        rl.once('line', (line) => {
          clearTimeout(timer);
          resolve(JSON.parse(line));
        });
      });

    try {
      for (const req of calls) {
        child.stdin.write(JSON.stringify(req) + '\n');
        if (req.id !== undefined) {
          responses.push(await nextResponse());
        }
      }
      return responses;
    } finally {
      rl.close();
      child.kill('SIGTERM');
    }
  }

  try {
    // 1. read_only mode: only 5 read tools listed, write tool call rejected
    const roRes = await runMcpSession('read_only', [
      { jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2025-03-26' } },
      { jsonrpc: '2.0', method: 'notifications/initialized' },
      { jsonrpc: '2.0', id: 2, method: 'tools/list' },
      { jsonrpc: '2.0', id: 3, method: 'tools/call', params: { name: 'ig_get_profile', arguments: {} } },
      {
        jsonrpc: '2.0',
        id: 4,
        method: 'tools/call',
        params: { name: 'ig_publish_media', arguments: { image_url: 'https://example.com/a.jpg' } },
      },
    ]);
    assert.equal(roRes[0].result.serverInfo.name, 'let-them-talk-instagram-official');
    const roToolNames = roRes[1].result.tools.map((t: any) => t.name);
    assert.equal(roToolNames.length, 5);
    assert.ok(!roToolNames.includes('ig_publish_media'));
    assert.ok(roRes[2].result.content[0].text.includes('muse_creator'));
    assert.equal(roRes[3].result.isError, true);
    assert.ok(roRes[3].result.content[0].text.includes('read_write'));

    // 2. read_write mode: all 8 tools listed, 2-step Reel publish + comment reply + DM succeed
    const rwRes = await runMcpSession('read_write', [
      { jsonrpc: '2.0', id: 1, method: 'tools/list' },
      {
        jsonrpc: '2.0',
        id: 2,
        method: 'tools/call',
        params: {
          name: 'ig_publish_media',
          arguments: { media_type: 'REELS', video_url: 'https://example.com/reel.mp4', caption: 'Launch Reel' },
        },
      },
      {
        jsonrpc: '2.0',
        id: 3,
        method: 'tools/call',
        params: { name: 'ig_reply_comment', arguments: { comment_id: 'c1', message: 'Thanks!' } },
      },
      {
        jsonrpc: '2.0',
        id: 4,
        method: 'tools/call',
        params: { name: 'ig_send_dm', arguments: { recipient_id: 'igsid_42', text: 'Hello from Muse!' } },
      },
    ]);
    assert.equal(rwRes[0].result.tools.length, 8);
    assert.ok(rwRes[1].result.content[0].text.includes('media_published_123'));
    assert.ok(rwRes[2].result.content[0].text.includes('reply_555'));
    assert.ok(rwRes[3].result.content[0].text.includes('mid_777'));
    assert.ok(requests.every((r) => r.auth === 'Bearer IG_STDIO_TEST_TOKEN'));
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

test('Automatic 60-day Instagram token refresh rotates vault secret & updates DLP redaction', async () => {
  const dir = tmpDir('ltt-ig-refresh-');
  const dbPath = path.join(dir, 'control.db');
  const core = new ControlPlaneServer({
    dbPath,
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'refresh-master-secret',
    tcpAddress: '127.0.0.1:0',
  });
  await core.start();

  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'admin-tok',
    ingressToken: 'ing-tok',
  });
  const uiPort = await ui.start();

  let refreshCount = 0;
  const mockMeta = http.createServer((req, res) => {
    refreshCount += 1;
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(
      JSON.stringify({
        access_token: `IG_ROTATED_TOKEN_V${refreshCount}_SECRET_99999`,
        token_type: 'bearer',
        expires_in: 5_184_000,
      }),
    );
  });
  await new Promise<void>((resolve) => mockMeta.listen(0, '127.0.0.1', resolve));
  const mockPort = (mockMeta.address() as any).port;

  try {
    core.connectorVault.setSecret('IG_ACCESS_TOKEN', 'IG_INITIAL_TOKEN_SECRET_11111', 'admin');
    core.settingsStore.update(
      {
        connectors: {
          instagram: {
            enabled: true,
            config: { api_base_url: `http://127.0.0.1:${mockPort}`, token_refresh_after_days: 30 },
          },
        },
      },
      'test',
      true,
    );

    // 1. Fresh token (<30d) is skipped during automatic check
    const skipRes = await maybeRefreshInstagramTokens(core);
    assert.equal(skipRes.ok, true);
    assert.equal(skipRes.results[0].status, 'skipped');

    // 2. Backdate secret by 31 days -> automatic refresh rotates it
    const thirtyOneDaysAgo = Date.now() - 31 * 86_400_000;
    core.db.prepare('UPDATE connector_secrets SET updated_at_ms = ? WHERE secret_key = ?').run(
      thirtyOneDaysAgo,
      'IG_ACCESS_TOKEN',
    );
    const autoRes = await maybeRefreshInstagramTokens(core);
    assert.equal(autoRes.ok, true);
    assert.equal(autoRes.results[0].status, 'refreshed');
    assert.equal(core.connectorVault.getSecret('IG_ACCESS_TOKEN'), 'IG_ROTATED_TOKEN_V1_SECRET_99999');

    // 3. Explicit POST /platform-connectors/refresh-token forces rotation and DLP scrubs new token
    const httpRes = await fetch(`http://127.0.0.1:${uiPort}/platform-connectors/refresh-token`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({ connector_id: 'instagram', force: true }),
    });
    assert.equal(httpRes.status, 200);
    const httpJson: any = await httpRes.json();
    assert.equal(httpJson.ok, true);
    assert.equal(httpJson.results[0].status, 'refreshed');

    const latest = core.connectorVault.getSecret('IG_ACCESS_TOKEN');
    assert.equal(latest, 'IG_ROTATED_TOKEN_V2_SECRET_99999');
    const scrubbed = core.security.scrub(`Leaked: ${latest}`);
    assert.ok(!scrubbed.cleanText.includes(latest!));
  } finally {
    await new Promise<void>((resolve) => mockMeta.close(() => resolve()));
    await ui.stop();
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('BackgroundMeshWorker runs meta-muse natively via Muse Code CLI (muse exec) with isolated settings.json', async () => {
  const dir = tmpDir('ltt-muse-cli-');
  const markerPath = path.join(dir, 'muse-observed.json');
  const mockMuseBin = path.join(dir, 'mock-muse.mjs');
  fs.writeFileSync(
    mockMuseBin,
    `#!${process.execPath}
import fs from 'node:fs';
import path from 'node:path';
const xdg = process.env.XDG_CONFIG_HOME || '';
const settingsPath = path.join(xdg, 'muse', 'settings.json');
const settings = settingsPath && fs.existsSync(settingsPath) ? JSON.parse(fs.readFileSync(settingsPath, 'utf8')) : null;
fs.writeFileSync(${JSON.stringify(markerPath)}, JSON.stringify({ argv: process.argv.slice(2), xdg, settings }));
console.log('# Instagram Summary from Muse\\n- Connected official Instagram MCP successfully.');
`,
    { mode: 0o755 },
  );
  fs.chmodSync(mockMuseBin, 0o755);

  let ingress: CloudIngressServer | null = null;
  const core = new ControlPlaneServer({
    dbPath: path.join(dir, 'control.db'),
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'muse-worker-secret',
    tcpAddress: '127.0.0.1:0',
    onWakePlugin: (pluginId, seqNo, dispatch) => {
      ingress?.pushWakeNotification(pluginId, {
        seq_no: seqNo,
        attempt_id: dispatch.attempt_id,
        instruction: dispatch.instruction,
      });
    },
  });
  await core.start();

  const dMuse = createOfficialPluginDriver('meta-muse', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'muse-worker-secret',
  });
  await dMuse.connect();

  core.connectorVault.setSecret('IG_ACCESS_TOKEN', 'IG_MUSE_RUNNER_SECRET_TOKEN', 'test');
  core.connectorVault.setSecret('IG_USER_ID', '17841400000000099', 'test');
  core.settingsStore.update(
    {
      connectors: {
        instagram: {
          enabled: true,
          assigned_agents: ['meta-muse'],
          mode: 'read_only',
        },
      },
    },
    'test',
    true,
  );

  ingress = new CloudIngressServer({
    host: '127.0.0.1',
    port: 0,
    bearerToken: 'ingress-master',
    drivers: new Map([['meta-muse', dMuse]]),
    getAgentConnectors: (pluginId) => core.getResolvedConnectorsForAgent(pluginId),
  });
  const ingressPort = await ingress.start();

  const prevMuseBin = process.env.PAM_MUSE_BIN;
  process.env.PAM_MUSE_BIN = mockMuseBin;

  const museToken = derivePluginIngressToken('ingress-master', 'meta-muse', 'ltt');
  const worker = new BackgroundMeshWorker({
    baseUrl: `http://127.0.0.1:${ingressPort}`,
    tokensByPlugin: { 'meta-muse': museToken },
    agents: ['meta-muse'],
    cliTimeoutMs: 15_000,
    log: () => {},
  });

  try {
    await worker.start();
    await new Promise((r) => setTimeout(r, 200));

    // Submit a task targeted directly to meta-muse
    const submitRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/meta-muse/mcp`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        accept: 'application/json',
        authorization: `Bearer ${museToken}`,
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        method: 'tools/call',
        params: {
          name: 'pam_submit_task',
          arguments: {
            prompt: 'Check our Instagram profile insights via official MCP.',
            pillars: ['CONTENT'],
            target_plugin_id: 'meta-muse',
          },
        },
      }),
    });
    assert.equal(submitRes.status, 200);

    // Wait up to 8s for BackgroundMeshWorker to execute mock muse binary
    const deadline = Date.now() + 8_000;
    while (worker.metrics.length === 0 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 100));
    }

    assert.equal(worker.metrics.length, 1);
    assert.equal(worker.metrics[0].runner, 'muse');
    assert.equal(worker.metrics[0].outcome, 'OUTCOME_SUCCEEDED');

    const observed = JSON.parse(fs.readFileSync(markerPath, 'utf8'));
    assert.equal(observed.argv[0], 'exec');
    assert.equal(observed.argv[1], '--disable-approval');
    assert.equal(observed.settings.schema_version, 1);
    assert.equal(observed.settings.mcp_servers.instagram.transport, 'stdio');
    assert.equal(observed.settings.mcp_servers.instagram.env.IG_ACCESS_TOKEN, 'IG_MUSE_RUNNER_SECRET_TOKEN');
    assert.equal(observed.settings.mcp_servers.instagram.env.IG_USER_ID, '17841400000000099');

    // Temporary XDG_CONFIG_HOME must be cleaned up after execution
    assert.equal(fs.existsSync(observed.xdg), false);
  } finally {
    if (prevMuseBin === undefined) delete process.env.PAM_MUSE_BIN;
    else process.env.PAM_MUSE_BIN = prevMuseBin;
    await worker.stop();
    await ingress.stop();
    await dMuse.disconnect();
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Mission Control built-in Chat UI: accessible tabs, multi-turn CAS history, auto-routing & inline Ed25519 approval', async () => {
  const dir = tmpDir('ltt-chat-ui-');
  const core = new ControlPlaneServer({
    dbPath: path.join(dir, 'control.db'),
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'chat-ui-secret',
    tcpAddress: '127.0.0.1:0',
  });
  await core.start();

  const dMuse = createOfficialPluginDriver('meta-muse', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'chat-ui-secret',
  });
  const dGrok = createOfficialPluginDriver('grok-bot', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'chat-ui-secret',
  });

  const seenHistories: string[] = [];
  dMuse.onTask(async (ctx) => {
    for (const inp of ctx.dispatch.inputs || []) {
      if (inp.role === 'chat_history' && inp.artifact) {
        const buf = await ctx.getArtifact(inp.artifact);
        seenHistories.push(buf.toString('utf8'));
      }
    }
    const text = `**Meta Muse Reply:** Handled "${ctx.dispatch.instruction.slice(0, 80)}"`;
    const output = await ctx.putArtifact(text, 'text/markdown', 'Meta Muse chat reply');
    return { outcome: 'OUTCOME_SUCCEEDED', output, detail: 'ok' };
  });
  dGrok.onTask(async (ctx) => {
    const output = await ctx.putArtifact('Grok research summary', 'text/markdown', 'Grok reply');
    return { outcome: 'OUTCOME_SUCCEEDED', output, detail: 'ok' };
  });

  await Promise.all([dMuse.connect(), dGrok.connect()]);

  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'admin-tok',
    ingressToken: 'ing-tok',
  });
  const uiPort = await ui.start();
  const authHeaders = { 'content-type': 'application/json', authorization: 'Bearer admin-tok' };

  try {
    // 1. Verify authenticated GET / serves accessible Chat + Operator Console tabs & security headers
    const htmlRes = await fetch(`http://127.0.0.1:${uiPort}/`, {
      headers: { authorization: 'Bearer admin-tok' },
    });
    assert.equal(htmlRes.status, 200);
    assert.equal(htmlRes.headers.get('x-content-type-options'), 'nosniff');
    assert.equal(htmlRes.headers.get('x-frame-options'), 'DENY');
    const html = await htmlRes.text();
    assert.ok(html.includes('role="tablist"'));
    assert.ok(html.includes('id="tab-chat"'));
    assert.ok(html.includes('id="chat-form"'));
    assert.ok(!html.includes("savePlatformConnector('')"));
    const scriptMatches = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)];
    assert.ok(scriptMatches.length >= 1, 'Expected inline <script> in Mission Control HTML');
    for (const sm of scriptMatches) {
      new vm.Script(sm[1]);
    }

    // 2. Turn 1: auto-routing an Instagram Reel prompt -> routes CONTENT to meta-muse
    const t1Res = await fetch(`http://127.0.0.1:${uiPort}/chat/send`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        message: 'Draft an Instagram Reel hook for our v1.2 launch',
        target_agent: 'auto',
        pillars: ['AUTO'],
        namespace: 'global',
      }),
    });
    assert.equal(t1Res.status, 200);
    const t1Json: any = await t1Res.json();
    assert.equal(t1Json.ok, true);
    const threadId = t1Json.thread_id;
    assert.ok(threadId.startsWith('thr_'));
    assert.ok(t1Json.assistant_message.planned_nodes.some((n: string) => n.includes('meta-muse')));

    // Poll until Turn 1 completes
    let t1Final: any = null;
    const deadline1 = Date.now() + 5_000;
    while (Date.now() < deadline1) {
      const thRes = await fetch(`http://127.0.0.1:${uiPort}/chat/threads?thread_id=${encodeURIComponent(threadId)}`, {
        headers: authHeaders,
      });
      const thJson: any = await thRes.json();
      const last = thJson.messages[thJson.messages.length - 1];
      if (last?.status === 'COMPLETED') {
        t1Final = last;
        break;
      }
      await new Promise((r) => setTimeout(r, 80));
    }
    assert.ok(t1Final, 'Expected Turn 1 chat message to reach COMPLETED');
    assert.ok(t1Final.content.includes('**Meta Muse Reply:**'));

    // 3. Turn 2 in same thread pinned to meta-muse -> receives Turn 1 via CAS chat_history slice
    const t2Res = await fetch(`http://127.0.0.1:${uiPort}/chat/send`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        thread_id: threadId,
        message: 'Shorten that hook to one punchy line',
        target_agent: 'meta-muse',
        pillars: ['AUTO'],
        namespace: 'global',
      }),
    });
    assert.equal(t2Res.status, 200);

    const deadline2 = Date.now() + 5_000;
    while (seenHistories.length === 0 && Date.now() < deadline2) {
      await new Promise((r) => setTimeout(r, 80));
    }
    assert.ok(seenHistories.length >= 1, 'Expected meta-muse to receive prior chat_history CAS slice');
    assert.ok(seenHistories[0].includes('Draft an Instagram Reel hook for our v1.2 launch'));
    assert.ok(seenHistories[0].includes('Meta Muse Reply'));

    // 4. Inline DIFC Ed25519 approval inside Chat for read_write Instagram mutation
    core.settingsStore.update(
      {
        connectors: {
          instagram: {
            enabled: true,
            mode: 'read_write',
            assigned_agents: ['meta-muse'],
            difc: { mutations_require_ed25519: true },
          },
        },
      },
      'test',
      true,
    );

    const t3Res = await fetch(`http://127.0.0.1:${uiPort}/chat/send`, {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        thread_id: threadId,
        message: 'Publish this Reel to Instagram now',
        target_agent: 'auto',
        pillars: ['CONTENT'],
        namespace: 'global',
      }),
    });
    const t3Json: any = await t3Res.json();
    assert.equal(t3Json.ok, true);
    assert.equal(t3Json.assistant_message.status, 'AWAITING_APPROVAL');
    const ticketId = t3Json.assistant_message.approval_ticket_id;
    assert.ok(ticketId.length > 0);

    // Approve via Mission Control endpoint -> graph resumes and chat message completes
    const apprRes = await fetch(`http://127.0.0.1:${uiPort}/approve/${encodeURIComponent(ticketId)}/yes`, {
      method: 'POST',
      headers: authHeaders,
    });
    assert.equal(apprRes.status, 200);

    let t3Final: any = null;
    const deadline3 = Date.now() + 5_000;
    while (Date.now() < deadline3) {
      const thRes = await fetch(`http://127.0.0.1:${uiPort}/chat/threads?thread_id=${encodeURIComponent(threadId)}`, {
        headers: authHeaders,
      });
      const thJson: any = await thRes.json();
      const last = thJson.messages[thJson.messages.length - 1];
      if (last?.status === 'COMPLETED') {
        t3Final = last;
        break;
      }
      await new Promise((r) => setTimeout(r, 80));
    }
    assert.ok(t3Final, 'Expected approved chat mutation to complete');
    assert.ok(t3Final.content.includes('Meta Muse Reply'));

    // 5. Delete thread cleanly
    const delRes = await fetch(`http://127.0.0.1:${uiPort}/chat/threads?thread_id=${encodeURIComponent(threadId)}`, {
      method: 'DELETE',
      headers: authHeaders,
    });
    assert.equal(delRes.status, 200);
    const afterDel: any = await (
      await fetch(`http://127.0.0.1:${uiPort}/chat/threads`, { headers: authHeaders })
    ).json();
    assert.equal(afterDel.threads.length, 0);
  } finally {
    await ui.stop();
    await Promise.all([dMuse.disconnect(), dGrok.disconnect()]);
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
