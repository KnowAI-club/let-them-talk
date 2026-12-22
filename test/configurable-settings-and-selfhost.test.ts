import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import grpc from '@grpc/grpc-js';
import { ControlPlaneServer } from '@let-them-talk/core';
import {
  CapabilityPillar,
  ConfidentialityMask,
  EffectClass,
  IntegrityLevel,
  MemoryTier,
  RoutingProtocol,
  loadPamProto,
} from '@let-them-talk/proto';
import {
  CloudIngressServer,
  createOfficialPluginDriver,
  derivePluginIngressToken,
  loadPluginCatalog,
  verifyPluginOrMasterToken,
} from '@let-them-talk/plugins';
import { MissionControlDashboard } from '../src/ui/dashboard.ts';

function tmpDir(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

test('Dynamic origin inference: zero hardcoded knowaiclub.com leakage on custom host', async () => {
  const dir = tmpDir('km-origin-');
  const prevDomain = process.env.PAM_DOMAIN;
  const prevUrl = process.env.PAM_PUBLIC_URL;
  delete process.env.PAM_DOMAIN;
  delete process.env.PAM_PUBLIC_URL;

  const core = new ControlPlaneServer({
    dbPath: path.join(dir, 'control.db'),
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'test-secret',
    tcpAddress: '127.0.0.1:0',
  });
  await core.start();

  const d1 = createOfficialPluginDriver('claude-duet', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  await d1.connect();

  const ingress = new CloudIngressServer({
    host: '127.0.0.1',
    port: 0,
    bearerToken: 'test-ingress-token',
    drivers: new Map([['claude-duet', d1]]),
  });
  const ingressPort = await ingress.start();

  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'test-admin-token',
    ingressToken: 'test-ingress-token',
  });
  const uiPort = await ui.start();

  try {
    const customHeaders = {
      'x-forwarded-proto': 'https',
      'x-forwarded-host': 'mesh.selfhosted.org',
    };

    const metaRes = await fetch(`http://127.0.0.1:${ingressPort}/.well-known/oauth-protected-resource`, {
      headers: customHeaders,
    });
    assert.equal(metaRes.status, 200);
    const metaJson: any = await metaRes.json();
    assert.equal(metaJson.resource, 'https://mesh.selfhosted.org');
    assert.ok(!JSON.stringify(metaJson).includes('knowaiclub.com'));

    const privacyRes = await fetch(`http://127.0.0.1:${uiPort}/privacy`, { headers: customHeaders });
    const privacyHtml = await privacyRes.text();
    assert.ok(privacyHtml.includes('https://mesh.selfhosted.org'));
    assert.ok(!privacyHtml.includes('mesh.knowaiclub.com'));

    const connRes = await fetch(`http://127.0.0.1:${uiPort}/connectors`, {
      headers: { ...customHeaders, authorization: 'Bearer test-admin-token' },
    });
    const connJson: any = await connRes.json();
    assert.equal(connJson.public_base_url, 'https://mesh.selfhosted.org');
    assert.equal(connJson.oauth.token_endpoint, 'https://mesh.selfhosted.org/ingress/oauth/token');
    assert.ok(!JSON.stringify(connJson).includes('mesh.knowaiclub.com'));

    // Live zero-hardcoding white-label rebrand via UI PUT /settings
    const rebrandRes = await fetch(`http://127.0.0.1:${uiPort}/settings`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer test-admin-token' },
      body: JSON.stringify({
        merge: true,
        settings: {
          branding: {
            app_name: 'Custom WhiteLabel Mesh',
            app_slug: 'custom-whitelabel',
            token_prefix: 'cwl',
          },
        },
      }),
    });
    assert.equal(rebrandRes.status, 200);
    const rebrandedPrivacy = await (await fetch(`http://127.0.0.1:${uiPort}/privacy`, { headers: customHeaders })).text();
    assert.ok(rebrandedPrivacy.includes('Custom WhiteLabel Mesh'));
    assert.ok(!rebrandedPrivacy.includes('Let Them Talk'));

    // Verify new dynamic prefix AND legacy km_ prefix both authenticate cleanly
    const cwlTok = derivePluginIngressToken('test-ingress-token', 'claude-duet', 'cwl');
    const kmTok = derivePluginIngressToken('test-ingress-token', 'claude-duet', 'km');
    assert.ok(cwlTok.startsWith('cwl_claudeduet_'));
    assert.equal(verifyPluginOrMasterToken(cwlTok, 'test-ingress-token', 'claude-duet', 'cwl'), true);
    assert.equal(verifyPluginOrMasterToken(kmTok, 'test-ingress-token', 'claude-duet', 'cwl'), true);
  } finally {
    await ui.stop();
    await ingress.stop();
    await d1.disconnect();
    await core.stop();
    if (prevDomain !== undefined) process.env.PAM_DOMAIN = prevDomain;
    if (prevUrl !== undefined) process.env.PAM_PUBLIC_URL = prevUrl;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Live Routing Protocol hot-swap (STRICT_PRIORITY, ROUND_ROBIN, LOWEST_LATENCY, disabled_plugins) via UI & gRPC', async () => {
  const dir = tmpDir('km-routing-');
  const core = new ControlPlaneServer({
    dbPath: path.join(dir, 'control.db'),
    casDir: path.join(dir, 'cas'),
    sharedSecret: 'test-secret',
    tcpAddress: '127.0.0.1:0',
  });
  await core.start();

  const dGrok = createOfficialPluginDriver('grok-bot', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  const dChat = createOfficialPluginDriver('chatgpt-dots', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  const dClaude = createOfficialPluginDriver('claude-duet', {
    serverAddress: `127.0.0.1:${core.boundTcpPort}`,
    authToken: 'test-secret',
  });
  await Promise.all([dGrok.connect(), dChat.connect(), dClaude.connect()]);

  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'admin-tok',
  });
  const uiPort = await ui.start();

  const pam = loadPamProto();
  const grpcClient = new pam.MemoryGovernanceService(
    `127.0.0.1:${core.boundTcpPort}`,
    grpc.credentials.createInsecure(),
  );

  try {
    // 1. Switch to STRICT_PRIORITY via UI PUT /settings pinning chatgpt-dots first for RESEARCH
    const putRes = await fetch(`http://127.0.0.1:${uiPort}/settings`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        merge: true,
        settings: {
          routing: {
            protocol: RoutingProtocol.STRICT_PRIORITY,
            preferred_plugins_by_pillar: {
              PILLAR_RESEARCH: ['chatgpt-dots', 'claude-duet', 'grok-bot'],
            },
          },
        },
      }),
    });
    assert.equal(putRes.status, 200);
    const putJson: any = await putRes.json();
    assert.equal(putJson.ok, true);
    assert.equal(putJson.settings.routing.protocol, RoutingProtocol.STRICT_PRIORITY);

    const picked1 = core.router.selectBest({ pillar: CapabilityPillar.RESEARCH });
    assert.equal(picked1?.plugin_id, 'chatgpt-dots');

    // 2. Disable chatgpt-dots live -> next priority (claude-duet) takes over immediately
    await fetch(`http://127.0.0.1:${uiPort}/settings`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json', authorization: 'Bearer admin-tok' },
      body: JSON.stringify({
        merge: true,
        settings: { routing: { disabled_plugins: ['chatgpt-dots'] } },
      }),
    });
    const picked2 = core.router.selectBest({ pillar: CapabilityPillar.RESEARCH });
    assert.equal(picked2?.plugin_id, 'claude-duet');

    // 3. Switch to ROUND_ROBIN via gRPC UpdateRuntimeSettings and re-enable all plugins
    const grpcUpd: any = await new Promise((resolve, reject) =>
      grpcClient.UpdateRuntimeSettings(
        {
          settings_json: JSON.stringify({
            routing: { protocol: RoutingProtocol.ROUND_ROBIN, disabled_plugins: [] },
          }),
          actor: 'test-grpc',
          merge: true,
        },
        (e: any, r: any) => (e ? reject(e) : resolve(r)),
      ),
    );
    assert.equal(JSON.parse(grpcUpd.settings_json).routing.protocol, RoutingProtocol.ROUND_ROBIN);

    const rr1 = core.router.selectBest({ pillar: CapabilityPillar.RESEARCH })?.plugin_id;
    const rr2 = core.router.selectBest({ pillar: CapabilityPillar.RESEARCH })?.plugin_id;
    const rr3 = core.router.selectBest({ pillar: CapabilityPillar.RESEARCH })?.plugin_id;
    assert.equal(new Set([rr1, rr2, rr3]).size, 3, 'ROUND_ROBIN should cycle across all 3 RESEARCH plugins');

    // 4. Switch to LOWEST_LATENCY and feed latency telemetry
    core.router.recordOutcome('claude-duet', CapabilityPillar.RESEARCH, 'OUTCOME_SUCCEEDED', 50);
    core.router.recordOutcome('grok-bot', CapabilityPillar.RESEARCH, 'OUTCOME_SUCCEEDED', 9_000);
    core.router.recordOutcome('chatgpt-dots', CapabilityPillar.RESEARCH, 'OUTCOME_SUCCEEDED', 8_000);
    core.settingsStore.update({ routing: { protocol: RoutingProtocol.LOWEST_LATENCY } }, 'test', true);
    const fastest = core.router.selectBest({ pillar: CapabilityPillar.RESEARCH });
    assert.equal(fastest?.plugin_id, 'claude-duet');
  } finally {
    grpcClient.close();
    await ui.stop();
    await Promise.all([dGrok.disconnect(), dChat.disconnect(), dClaude.disconnect()]);
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('SQLite RuntimeSettings persistence across restart (custom slot_aliases & tool_policies)', async () => {
  const dir = tmpDir('km-persist-');
  const dbPath = path.join(dir, 'control.db');
  const casDir = path.join(dir, 'cas');

  const core1 = new ControlPlaneServer({ dbPath, casDir, tcpAddress: '127.0.0.1:0' });
  await core1.start();
  core1.settingsStore.update(
    {
      routing: { protocol: RoutingProtocol.STICKY_AFFINITY },
      memory: {
        slot_aliases: { custom_city: 'profile.city' },
      },
      security: {
        tool_policies: [
          ...core1.settingsStore.get().security.tool_policies,
          {
            tool_id: 'custom.crm_sync',
            effect_class: EffectClass.READ_ONLY,
            min_required_integrity: IntegrityLevel.UNTRUSTED_EXTERNAL,
            allowed_egress_conf_mask: ConfidentialityMask.PUBLIC | ConfidentialityMask.WORKSPACE_INTERNAL,
            allow_step_up: false,
          },
        ],
      },
    },
    'persist-test',
    true,
  );
  await core1.stop();

  // Boot fresh server against same SQLite DB
  const core2 = new ControlPlaneServer({ dbPath, casDir, tcpAddress: '127.0.0.1:0' });
  await core2.start();
  try {
    assert.equal(core2.settingsStore.get().routing.protocol, RoutingProtocol.STICKY_AFFINITY);
    assert.ok(core2.security.toolPolicies.has('custom.crm_sync'));

    const put = core2.memory.putMemory({
      pluginId: 'claude-duet',
      turnId: 't1',
      tier: MemoryTier.CANONICAL,
      canonical: { namespace: 'global', entity_id: 'user:1', attribute_slot: 'custom_city' },
      valueText: 'Bengaluru',
      effectiveIntegrity: IntegrityLevel.USER_VERIFIED,
      effectiveConfMask: 0,
      causalDepth: 0,
      isBackgroundTrigger: false,
      parentMemoryIds: [],
    });
    assert.equal(put.record.canonical?.attribute_slot, 'profile.city');
  } finally {
    await core2.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('CLI pam init, pam package-plugins (--domain), and custom PAM_PLUGINS_CONFIG catalog', () => {
  const dir = tmpDir('km-cli-');
  const envOut = path.join(dir, '.env');
  const pkgOut = path.join(dir, 'bundles');
  const pluginsCfg = path.join(dir, 'plugins.json');

  try {
    execFileSync(
      process.execPath,
      ['--no-warnings', './bin/pam.ts', 'init', '--domain', 'mesh.selfhosted.org', '--out', envOut],
      { cwd: process.cwd(), stdio: 'pipe' },
    );
    const envTxt = fs.readFileSync(envOut, 'utf8');
    assert.ok(envTxt.includes('PAM_DOMAIN=mesh.selfhosted.org'));
    assert.ok(envTxt.includes('PAM_ADMIN_TOKEN='));

    execFileSync(
      process.execPath,
      [
        '--no-warnings',
        './bin/pam.ts',
        'package-plugins',
        '--domain',
        'mesh.selfhosted.org',
        '--out',
        pkgOut,
      ],
      { cwd: process.cwd(), stdio: 'pipe' },
    );
    const manifest = JSON.parse(fs.readFileSync(path.join(pkgOut, 'MANIFEST.json'), 'utf8'));
    assert.equal(manifest.domain, 'mesh.selfhosted.org');
    assert.equal(manifest.bundles.length, 6);
    assert.ok(!JSON.stringify(manifest).includes('knowaiclub.com'));

    fs.writeFileSync(
      pluginsCfg,
      JSON.stringify({
        plugins: [
          {
            pluginId: 'custom-researcher',
            displayName: 'Custom Researcher',
            vendor: 'SelfHosted',
            pillars: [{ pillar: 'PILLAR_RESEARCH', supported_features_mask: 0, prior_weight: 0.9 }],
          },
        ],
      }),
    );
    const loaded = loadPluginCatalog(pluginsCfg);
    assert.ok(loaded['custom-researcher']);
    assert.equal(loaded['custom-researcher'].displayName, 'Custom Researcher');
    assert.ok(loaded['claude-duet']);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Self-hosted /walkthrough/:slug HTML5 player and HTTP 206 byte-range MP4 streaming', async () => {
  const dir = tmpDir('km-walkthrough-');
  const slug = 'demo-review-20261222';
  const payload = Buffer.from('0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ');
  fs.writeFileSync(path.join(dir, `${slug}.mp4`), payload);

  const core = new ControlPlaneServer({ dbPath: ':memory:', casDir: path.join(dir, 'cas'), tcpAddress: '127.0.0.1:0' });
  await core.start();
  const ui = new MissionControlDashboard(core, {
    host: '127.0.0.1',
    port: 0,
    adminToken: 'wt-admin',
    walkthroughDir: dir,
  });
  const port = await ui.start();

  try {
    const htmlRes = await fetch(`http://127.0.0.1:${port}/walkthrough/${slug}`);
    assert.equal(htmlRes.status, 200);
    assert.equal(htmlRes.headers.get('x-robots-tag'), 'noindex, nofollow');
    const html = await htmlRes.text();
    assert.ok(html.includes(`<video `) && html.includes(`/walkthrough/${slug}.mp4`));

    const fullRes = await fetch(`http://127.0.0.1:${port}/walkthrough/${slug}.mp4`);
    assert.equal(fullRes.status, 200);
    assert.equal(fullRes.headers.get('content-type'), 'video/mp4');
    assert.equal(fullRes.headers.get('accept-ranges'), 'bytes');
    assert.deepEqual(Buffer.from(await fullRes.arrayBuffer()), payload);

    const rangeRes = await fetch(`http://127.0.0.1:${port}/walkthrough/${slug}.mp4`, {
      headers: { range: 'bytes=0-15' },
    });
    assert.equal(rangeRes.status, 206);
    assert.equal(rangeRes.headers.get('content-range'), `bytes 0-15/${payload.length}`);
    assert.equal(Buffer.from(await rangeRes.arrayBuffer()).toString('utf8'), '0123456789abcdef');

    const missingRes = await fetch(`http://127.0.0.1:${port}/walkthrough/does-not-exist-1234.mp4`);
    assert.equal(missingRes.status, 404);
  } finally {
    await ui.stop();
    await core.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
