#!/usr/bin/env node --no-warnings
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { DatabaseSync, backup } from 'node:sqlite';
import grpc from '@grpc/grpc-js';
import { ControlPlaneServer } from '@let-them-talk/core';
import { CapabilityPillar, loadPamProto, resolveDefaultBranding } from '@let-them-talk/proto';
import * as pluginsPkg from '@let-them-talk/plugins';
import {
  CloudIngressServer,
  OFFICIAL_PLUGIN_CATALOG,
  PluginProcessSupervisor,
  attachStdioMcpBridge,
  createOfficialPluginDriver,
  createPluginDriver,
  loadPluginCatalog,
} from '@let-them-talk/plugins';
import type { OfficialPluginId, PamPluginDriver, WakeProvider } from '@let-them-talk/plugins';
import { MissionControlDashboard } from '../src/ui/dashboard.ts';
import { runSixAgentDemo } from '../src/demo/run-demo.ts';
import { BackgroundMeshWorker } from '../src/worker/background-worker.ts';
import { maybeRefreshInstagramTokens } from '../src/connectors/connector-runtime.ts';

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const DEFAULT_BRAND = resolveDefaultBranding();

function getArg(flag: string, fallback = ''): string {
  const idx = process.argv.indexOf(flag);
  if (idx >= 0 && idx + 1 < process.argv.length) return process.argv[idx + 1];
  return fallback;
}

function hasFlag(flag: string): boolean {
  return process.argv.includes(flag);
}

function deriveScopedToken(masterToken: string, pluginId: string, tokenPrefix = DEFAULT_BRAND.token_prefix): string {
  const fn = (pluginsPkg as any).derivePluginIngressToken;
  if (typeof fn === 'function') {
    return fn(masterToken, pluginId, tokenPrefix);
  }
  return crypto.createHmac('sha256', masterToken).update(`${DEFAULT_BRAND.app_slug}:ingress:${pluginId}`).digest('hex');
}

function walkFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...walkFiles(full));
    } else if (entry.isFile()) {
      out.push(full);
    }
  }
  return out;
}

function createBundleArchive(stageDir: string, outDir: string, archiveBase: string): { filename: string; fullPath: string } {
  const zipName = `${archiveBase}.zip`;
  const zipPath = path.resolve(outDir, zipName);
  if (fs.existsSync(zipPath)) fs.rmSync(zipPath, { force: true });

  try {
    execFileSync('zip', ['-rq', zipPath, '.'], { cwd: stageDir, stdio: 'pipe' });
    return { filename: zipName, fullPath: zipPath };
  } catch {
    const tgzName = `${archiveBase}.tar.gz`;
    const tgzPath = path.resolve(outDir, tgzName);
    if (fs.existsSync(tgzPath)) fs.rmSync(tgzPath, { force: true });
    execFileSync('tar', ['-czf', tgzPath, '-C', stageDir, '.'], { stdio: 'pipe' });
    return { filename: tgzName, fullPath: tgzPath };
  }
}

const cmd = process.argv[2] || 'help';

if (cmd === 'demo') {
  await runSixAgentDemo();
} else if (cmd === 'up') {
  const dataDir = process.env.PAM_DATA_DIR || path.resolve('./data');
  const tcpAddr = getArg('--tcp', process.env.PAM_TCP_ADDR || '0.0.0.0:50051');
  const udsPath = getArg('--uds', `/tmp/${DEFAULT_BRAND.app_slug}/control.sock`);
  const ingressHost = getArg('--ingress-host', process.env.PAM_INGRESS_HOST || '0.0.0.0');
  const ingressPort = Number(getArg('--ingress-port', process.env.PAM_INGRESS_PORT || '8443'));
  const uiPort = Number(getArg('--ui-port', process.env.PAM_UI_PORT || '8080'));
  const sharedSecret = process.env.PAM_SHARED_SECRET || process.env.PAM_DEFAULT_DEV_SECRET || 'ltt-dev-secret';
  const ingressToken = process.env.PAM_INGRESS_TOKEN || sharedSecret;
  const adminToken = process.env.PAM_ADMIN_TOKEN || sharedSecret;
  const domain = getArg('--domain', process.env.PAM_DOMAIN || '');
  const publicBaseUrl = process.env.PAM_PUBLIC_URL || (domain ? `https://${domain}` : '');
  const outOfProcess = hasFlag('--out-of-process');

  const drivers = new Map<string, PamPluginDriver>();
  let supervisor: PluginProcessSupervisor | null = null;
  let ingress: CloudIngressServer | null = null;

  const core = new ControlPlaneServer({
    dbPath: path.join(dataDir, 'control.db'),
    casDir: path.join(dataDir, 'cas'),
    settingsFilePath: process.env.PAM_SETTINGS_FILE || undefined,
    sharedSecret,
    tcpAddress: tcpAddr,
    udsPath,
    onWakePlugin: (pluginId, seqNo, dispatch) => {
      ingress?.pushWakeNotification(pluginId, {
        seq_no: seqNo,
        attempt_id: dispatch.attempt_id,
        instruction: dispatch.instruction,
      });
    },
  });

  const bound = await core.start();

  const catalog = loadPluginCatalog();
  const pluginIds = Object.keys(catalog);

  if (outOfProcess) {
    supervisor = new PluginProcessSupervisor();
    for (const id of pluginIds) {
      const driverScript = path.join(REPO_ROOT, 'packages', 'plugins', 'catalog', id, 'driver.ts');
      if (!fs.existsSync(driverScript)) continue;
      supervisor.register({
        pluginId: id,
        scriptPath: driverScript,
        args: ['--server', `unix://${bound.udsPath}`],
        env: {
          PAM_SHARED_SECRET: sharedSecret,
          PAM_PLUGIN_ID: id,
          PAM_SERVER_ADDR: `unix://${bound.udsPath}`,
        },
      });
    }
    supervisor.startAll();
  } else {
    // Connect all catalog plugin drivers locally over UDS into ControlPlaneServer
    for (const id of pluginIds) {
      const d = createPluginDriver(catalog[id], {
        serverAddress: `unix://${bound.udsPath}`,
        authToken: sharedSecret,
        supportsLocalCas: true,
      });
      await d.connect();
      drivers.set(id, d);
    }
  }

  const WebhookWakeCtor = (pluginsPkg as any).WebhookWakeProvider;
  const wakeProvider: WakeProvider | undefined =
    typeof WebhookWakeCtor === 'function' ? new WebhookWakeCtor() : undefined;

  const syncWakeUrlsFromSettings = (settings: any) => {
    if (!wakeProvider || typeof (wakeProvider as any).setPluginWakeUrls !== 'function') return;
    const overrides = settings?.routing?.plugin_overrides || {};
    const urls: Record<string, string> = {};
    for (const [pid, ov] of Object.entries<any>(overrides)) {
      if (ov && typeof ov.wake_url === 'string' && ov.wake_url.trim()) {
        urls[pid] = ov.wake_url.trim();
      }
    }
    (wakeProvider as any).setPluginWakeUrls(urls);
  };
  syncWakeUrlsFromSettings(core.settingsStore.get());
  core.settingsStore.onChange((snap) => syncWakeUrlsFromSettings(snap.settings));

  const ingressOpts: any = {
    host: ingressHost,
    port: ingressPort,
    bearerToken: ingressToken,
    publicBaseUrl,
    getBranding: () => core.settingsStore.get().branding,
    drivers,
    wakeProvider,
    onConsumerActivity: (pluginId: string, tsMs: number) => core.router.markConsumerActive(pluginId, tsMs),
    getAgentConnectors: (pluginId: string) => core.getResolvedConnectorsForAgent(pluginId),
  };
  ingress = new CloudIngressServer(ingressOpts);
  const boundIngress = await ingress.start();

  const ui = new MissionControlDashboard(core, {
    host: ingressHost,
    port: uiPort,
    adminToken,
    ingressToken,
    publicBaseUrl,
    onSettingsChanged: syncWakeUrlsFromSettings,
  });
  const boundUi = await ui.start();

  const withWorker = hasFlag('--with-worker') || process.env.PAM_WITH_WORKER === '1';
  let embeddedWorker: BackgroundMeshWorker | null = null;
  if (withWorker) {
    const tokensByPlugin: Record<string, string> = {};
    for (const id of pluginIds) {
      tokensByPlugin[id] = deriveScopedToken(ingressToken, id);
    }
    embeddedWorker = new BackgroundMeshWorker({
      baseUrl: `http://127.0.0.1:${boundIngress}`,
      tokensByPlugin,
      agents: pluginIds,
      cliTimeoutMs: Number(getArg('--timeout-ms', '90000')) || 90_000,
      claudeModel: getArg('--claude-model', process.env.PAM_CLAUDE_MODEL || 'sonnet'),
    });
    await embeddedWorker.start();
  }

  void maybeRefreshInstagramTokens(core).catch(() => {});
  const igRefreshTimer = setInterval(() => {
    void maybeRefreshInstagramTokens(core).catch(() => {});
  }, 12 * 3600_000);
  igRefreshTimer.unref?.();

  const brand = core.settingsStore.get().branding;
  console.log(`${brand.app_name} — 24/7 Headless Control Plane RUNNING`);
  console.log(`  - Pure-gRPC TCP Spine : ${tcpAddr} (port ${bound.tcpPort})`);
  console.log(`  - Pure-gRPC UDS Spine : unix://${bound.udsPath}`);
  console.log(`  - Plugin Mode         : ${outOfProcess ? 'out-of-process (PluginProcessSupervisor)' : 'in-process (6 UDS drivers)'}`);
  console.log(`  - 24/7 Cloud Ingress  : http://${ingressHost}:${boundIngress}/ingress/<plugin_id>/mcp`);
  console.log(`  - Mission Control UI  : http://${ingressHost}:${boundUi}/`);
  if (withWorker) {
    console.log(`  - Background Worker   : running in-process (--with-worker)`);
  }
  console.log(`  - Public Base URL     : ${publicBaseUrl || '(auto-inferred per request Host/X-Forwarded-Host)'}`);

  const shutdown = async () => {
    clearInterval(igRefreshTimer);
    if (embeddedWorker) await embeddedWorker.stop();
    await ui.stop();
    await ingress?.stop();
    if (supervisor) await supervisor.stopAll();
    for (const d of drivers.values()) await d.disconnect();
    await core.stop();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
} else if (cmd === 'init') {
  const envFile = path.resolve(getArg('--out', './.env'));
  const domain = getArg('--domain', process.env.PAM_DOMAIN || 'mesh.example.com');
  const bindIp = getArg('--bind-ip', process.env.PAM_BIND_IP || '127.0.0.1');
  const force = hasFlag('--force');

  if (fs.existsSync(envFile) && !force) {
    console.error(`Refusing to overwrite existing ${envFile}. Pass --force to regenerate secrets.`);
    process.exit(1);
  }

  const sharedSecret = crypto.randomBytes(32).toString('hex');
  const ingressToken = crypto.randomBytes(32).toString('hex');
  const adminToken = crypto.randomBytes(32).toString('hex');

  const content = [
    `# Generated by \`${DEFAULT_BRAND.cli_name} init\` — keep chmod 600 and never commit to Git`,
    `PAM_APP_NAME="${DEFAULT_BRAND.app_name}"`,
    `PAM_APP_SLUG=${DEFAULT_BRAND.app_slug}`,
    `PAM_CLI_NAME=${DEFAULT_BRAND.cli_name}`,
    `PAM_TOKEN_PREFIX=${DEFAULT_BRAND.token_prefix}`,
    `PAM_DOMAIN=${domain}`,
    'PAM_PUBLIC_URL=',
    `PAM_BIND_IP=${bindIp}`,
    `PAM_SHARED_SECRET=${sharedSecret}`,
    `PAM_INGRESS_TOKEN=${ingressToken}`,
    `PAM_ADMIN_TOKEN=${adminToken}`,
    `PAM_DATA_DIR=/var/lib/${DEFAULT_BRAND.app_slug}`,
    '',
  ].join('\n');

  fs.mkdirSync(path.dirname(envFile), { recursive: true });
  fs.writeFileSync(envFile, content, { mode: 0o600 });
  fs.chmodSync(envFile, 0o600);

  console.log(`Initialized ${envFile} (chmod 600) for domain: ${domain}`);
  console.log('Next steps:');
  console.log('  - Standalone VPS (auto Let\'s Encrypt via Caddy) : docker compose up -d --build');
  console.log('  - Behind existing Nginx / Traefik proxy         : docker compose --env-file .env -f deploy/docker-compose.reverse-proxy.yml up -d --build');
  console.log(`  - Verify live deployment                        : node --no-warnings ./bin/ltt.ts doctor --url https://${domain}`);
} else if (cmd === 'doctor') {
  const targetUrl = getArg(
    '--url',
    process.env.PAM_PUBLIC_URL || (process.env.PAM_DOMAIN ? `https://${process.env.PAM_DOMAIN}` : 'http://127.0.0.1:8080'),
  ).replace(/\/+$/, '');
  const ingressToken = getArg('--token', process.env.PAM_INGRESS_TOKEN || process.env.PAM_SHARED_SECRET || '');
  const parsed = new URL(targetUrl);
  let failures = 0;

  const report = (ok: boolean, label: string, detail: string) => {
    console.log(`  [${ok ? 'PASS' : 'FAIL'}] ${label}: ${detail}`);
    if (!ok) failures++;
  };

  console.log(`${DEFAULT_BRAND.app_name} Self-Host Doctor — Target: ${targetUrl}\n`);

  // 1. /healthz
  try {
    const r = await fetch(`${targetUrl}/healthz`, { signal: AbortSignal.timeout(10_000) });
    const j: any = await r.json().catch(() => ({}));
    report(r.ok && j.ok === true, '1. Readiness /healthz', `HTTP ${r.status} ${JSON.stringify(j)}`);
  } catch (err: any) {
    report(false, '1. Readiness /healthz', err.message);
  }

  // 2. /privacy & /terms
  try {
    const [p, t] = await Promise.all([
      fetch(`${targetUrl}/privacy`, { signal: AbortSignal.timeout(10_000) }),
      fetch(`${targetUrl}/terms`, { signal: AbortSignal.timeout(10_000) }),
    ]);
    report(p.status === 200 && t.status === 200, '2. Marketplace Legal Pages', `/privacy=${p.status}, /terms=${t.status}`);
  } catch (err: any) {
    report(false, '2. Marketplace Legal Pages', err.message);
  }

  // 3. OAuth 2.1 Discovery
  try {
    const [pr, as] = await Promise.all([
      fetch(`${targetUrl}/.well-known/oauth-protected-resource`, { signal: AbortSignal.timeout(10_000) }),
      fetch(`${targetUrl}/.well-known/oauth-authorization-server`, { signal: AbortSignal.timeout(10_000) }),
    ]);
    const prj: any = await pr.json().catch(() => ({}));
    const ok = pr.status === 200 && as.status === 200 && prj.resource === targetUrl;
    report(ok, '3. OAuth 2.1 Metadata (RFC 9728/8414)', `resource=${prj.resource || '(missing)'}`);
  } catch (err: any) {
    report(false, '3. OAuth 2.1 Metadata (RFC 9728/8414)', err.message);
  }

  // 4. Unauthenticated 401 + RFC 9728 WWW-Authenticate check
  try {
    const r = await fetch(`${targetUrl}/ingress/claude-duet/mcp`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'ping' }),
      signal: AbortSignal.timeout(10_000),
    });
    const www = r.headers.get('www-authenticate') || '';
    report(
      r.status === 401 && www.includes('oauth-protected-resource'),
      '4. Ingress Auth Gate & RFC 9728 Header',
      `HTTP ${r.status} | WWW-Authenticate=${www ? 'present' : 'MISSING'}`,
    );
  } catch (err: any) {
    report(false, '4. Ingress Auth Gate & RFC 9728 Header', err.message);
  }

  // 5. Authenticated MCP 2025-03-26 notifications/initialized (202) & ping
  if (ingressToken) {
    try {
      const scoped = deriveScopedToken(ingressToken, 'claude-duet');
      const notif = await fetch(`${targetUrl}/ingress/claude-duet/mcp`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${scoped}` },
        body: JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }),
        signal: AbortSignal.timeout(10_000),
      });
      const ping = await fetch(`${targetUrl}/ingress/claude-duet/mcp`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${scoped}` },
        body: JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'ping' }),
        signal: AbortSignal.timeout(10_000),
      });
      report(
        notif.status === 202 && ping.status === 200,
        '5. MCP 2025-03-26 Scoped Token Handshake',
        `notifications/initialized=${notif.status}, ping=${ping.status}`,
      );
    } catch (err: any) {
      report(false, '5. MCP 2025-03-26 Scoped Token Handshake', err.message);
    }
  } else {
    console.log('  [SKIP] 5. MCP 2025-03-26 Scoped Token Handshake: pass --token or set PAM_INGRESS_TOKEN to test');
  }

  // 6. Pure-gRPC over HTTP/2 TLS :443 (or --grpc host:port)
  const grpcTarget = getArg('--grpc', parsed.protocol === 'https:' ? `${parsed.hostname}:${parsed.port || '443'}` : '');
  if (grpcTarget) {
    try {
      const pam = loadPamProto();
      const creds = parsed.protocol === 'https:' ? grpc.credentials.createSsl() : grpc.credentials.createInsecure();
      const client = new pam.MemoryGovernanceService(grpcTarget, creds);
      const res: any = await new Promise((resolve, reject) => {
        const deadline = new Date(Date.now() + 10_000);
        client.InspectRoutes({ pillar: CapabilityPillar.CODING }, { deadline }, (e: any, v: any) =>
          e ? reject(e) : resolve(v),
        );
      });
      client.close();
      report(
        Array.isArray(res.candidates) && res.candidates.length > 0,
        '6. Pure-gRPC HTTP/2 Spine (InspectRoutes)',
        `${grpcTarget} -> ${res.candidates.map((c: any) => c.plugin_id).join(', ')}`,
      );
    } catch (err: any) {
      report(
        false,
        '6. Pure-gRPC HTTP/2 Spine (InspectRoutes)',
        `${err.message} (Hint: verify Nginx grpc_pass / Caddy h2c and disable Cloudflare Orange-Cloud proxy)`,
      );
    }
  }

  console.log(`\nDoctor finished: ${failures === 0 ? 'ALL CHECKS PASSED' : `${failures} check(s) failed`}`);
  if (failures > 0) process.exit(1);
} else if (cmd === 'tokens') {
  const sharedSecret = process.env.PAM_SHARED_SECRET || process.env.PAM_DEFAULT_DEV_SECRET || 'ltt-dev-secret';
  const ingressToken = process.env.PAM_INGRESS_TOKEN || sharedSecret;
  const domain = getArg('--domain', process.env.PAM_DOMAIN || 'mesh.example.com');
  const baseUrl = process.env.PAM_PUBLIC_URL || `https://${domain}`;

  console.log(`${DEFAULT_BRAND.app_name} Scoped Per-Agent Ingress Credentials (${baseUrl})\n`);
  console.log(`OAuth Protected Resource : ${baseUrl}/.well-known/oauth-protected-resource`);
  console.log(`OAuth Auth Server        : ${baseUrl}/.well-known/oauth-authorization-server`);
  console.log(`Privacy Policy           : ${baseUrl}/privacy`);
  console.log(`Terms of Service         : ${baseUrl}/terms\n`);

  const catalog = loadPluginCatalog();
  for (const id of Object.keys(catalog)) {
    const profile = catalog[id];
    const token = deriveScopedToken(ingressToken, id);
    console.log(`[${id}] ${profile.displayName} (${profile.vendor})`);
    console.log(`  MCP URL         : ${baseUrl}/ingress/${id}/mcp`);
    console.log(`  OAuth Client ID : ${DEFAULT_BRAND.app_slug}-${id}`);
    console.log(`  Bearer Token    : ${token}\n`);
  }
} else if (cmd === 'package-plugins') {
  const outDir = path.resolve(getArg('--out', './dist/marketplace'));
  const domain = getArg('--domain', process.env.PAM_DOMAIN || 'mesh.example.com');
  const appName = getArg('--app-name', DEFAULT_BRAND.app_name);
  const appSlug = getArg('--app-slug', DEFAULT_BRAND.app_slug);
  const orgName = getArg('--org-name', DEFAULT_BRAND.org_name);
  const orgUrl = getArg('--org-url', DEFAULT_BRAND.org_url || `https://${domain}`);
  const supportEmail = getArg('--support-email', DEFAULT_BRAND.support_email || `admin@${domain}`);
  const repoUrl = getArg('--repo-url', DEFAULT_BRAND.repo_url);
  const baseUrl = `https://${domain}`;
  const catalogRoot = path.join(REPO_ROOT, 'packages', 'plugins', 'catalog');
  const stagingRoot = path.join(outDir, '_staging');

  fs.mkdirSync(outDir, { recursive: true });
  if (fs.existsSync(stagingRoot)) fs.rmSync(stagingRoot, { recursive: true, force: true });
  fs.mkdirSync(stagingRoot, { recursive: true });

  const bundles: Array<Record<string, unknown>> = [];
  const textExts = new Set(['.json', '.md', '.txt', '.yaml', '.yml', '.toml', '.svg']);

  for (const id of Object.keys(OFFICIAL_PLUGIN_CATALOG) as OfficialPluginId[]) {
    const profile = OFFICIAL_PLUGIN_CATALOG[id];
    const srcDir = path.join(catalogRoot, id);
    if (!fs.existsSync(srcDir)) {
      throw new Error(`Missing plugin catalog directory: ${srcDir}`);
    }

    const stageDir = path.join(stagingRoot, `${appSlug}-${id}`);
    fs.cpSync(srcDir, stageDir, { recursive: true });

    // Strip runtime TypeScript drivers and vendor-restricted files from marketplace ZIP bundles
    for (const stripFile of ['driver.ts', 'workspace-bridge.ts']) {
      const target = path.join(stageDir, stripFile);
      if (fs.existsSync(target)) fs.rmSync(target, { force: true });
    }
    if (id === 'claude-duet') {
      const hooksDir = path.join(stageDir, 'hooks');
      if (fs.existsSync(hooksDir)) fs.rmSync(hooksDir, { recursive: true, force: true });
    }
    if (id === 'chatgpt-dots') {
      const rootPluginJson = path.join(stageDir, 'plugin.json');
      if (fs.existsSync(rootPluginJson)) fs.rmSync(rootPluginJson, { force: true });
    }

    const files = walkFiles(stageDir);
    const jsonManifests: string[] = [];

    for (const file of files) {
      const ext = path.extname(file).toLowerCase();
      if (textExts.has(ext)) {
        const orig = fs.readFileSync(file, 'utf8');
        const stamped = orig
          .replace(/\$\{PAM_DOMAIN:-[^}]+\}/g, domain)
          .replaceAll('${PAM_DOMAIN}', domain)
          .replaceAll('${PAM_APP_NAME}', appName)
          .replaceAll('${PAM_APP_SLUG}', appSlug)
          .replaceAll('${PAM_ORG_NAME}', orgName)
          .replaceAll('${PAM_ORG_URL}', orgUrl)
          .replaceAll('${PAM_SUPPORT_EMAIL}', supportEmail)
          .replaceAll('${PAM_REPO_URL}', repoUrl);
        if (stamped !== orig) {
          fs.writeFileSync(file, stamped, 'utf8');
        }
        if (ext === '.json') {
          try {
            JSON.parse(stamped);
            jsonManifests.push(path.relative(stageDir, file));
          } catch (err: any) {
            throw new Error(`Invalid JSON manifest in ${id}/${path.relative(stageDir, file)}: ${err.message}`);
          }
        }
      }
    }

    const archive = createBundleArchive(stageDir, outDir, `${appSlug}-${id}`);
    const bytes = fs.readFileSync(archive.fullPath);
    const sha256 = crypto.createHash('sha256').update(bytes).digest('hex');

    bundles.push({
      plugin_id: id,
      display_name: profile.displayName,
      vendor: profile.vendor,
      archive: archive.filename,
      bytes: bytes.length,
      sha256,
      mcp_url: `${baseUrl}/ingress/${id}/mcp`,
      oauth_client_id: `${appSlug}-${id}`,
      validated_manifests: jsonManifests,
    });
  }

  fs.rmSync(stagingRoot, { recursive: true, force: true });

  const manifest = {
    generated_at: new Date().toISOString(),
    app_name: appName,
    app_slug: appSlug,
    domain,
    base_url: baseUrl,
    privacy_url: `${baseUrl}/privacy`,
    terms_url: `${baseUrl}/terms`,
    logo_png_url: `${baseUrl}/logo.png`,
    logo_svg_url: `${baseUrl}/logo.svg`,
    oauth_protected_resource_url: `${baseUrl}/.well-known/oauth-protected-resource`,
    oauth_authorization_server_url: `${baseUrl}/.well-known/oauth-authorization-server`,
    bundles,
  };

  const manifestPath = path.join(outDir, 'MANIFEST.json');
  fs.writeFileSync(manifestPath, JSON.stringify(manifest, null, 2) + '\n', 'utf8');

  console.log(`Packaged ${bundles.length} ${appName} marketplace plugin bundles for ${domain}:`);
  for (const b of bundles) {
    console.log(`  - ${String(b.archive).padEnd(32)} ${String(b.bytes).padStart(7)} bytes  sha256:${String(b.sha256).slice(0, 16)}...`);
  }
  console.log(`  - Manifest: ${manifestPath}`);
} else if (cmd === 'backup') {
  const dbPath = path.resolve(getArg('--db', './data/control.db'));
  const outPath = path.resolve(getArg('--out', './data/backup.db'));

  if (!fs.existsSync(dbPath)) {
    console.error(`Source SQLite database not found: ${dbPath}`);
    process.exit(1);
  }

  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  const db = new DatabaseSync(dbPath);
  try {
    const pagesCopied = await backup(db, outPath);
    const size = fs.statSync(outPath).size;
    console.log(`Online SQLite WAL backup complete:`);
    console.log(`  - Source : ${dbPath}`);
    console.log(`  - Backup : ${outPath} (${size} bytes, ${pagesCopied} pages)`);
  } finally {
    db.close();
  }
} else if (cmd === 'approve' || cmd === 'reject') {
  const ticketId = process.argv[3];
  if (!ticketId || ticketId.startsWith('--')) {
    console.error(`Usage: pam ${cmd} <ticketId> [--ui http://127.0.0.1:8080] [--token <adminToken>]`);
    process.exit(1);
  }
  const uiUrl = getArg('--ui', process.env.PAM_UI_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
  const adminToken =
    getArg('--token', '') || process.env.PAM_ADMIN_TOKEN || process.env.PAM_SHARED_SECRET || process.env.PAM_DEFAULT_DEV_SECRET || 'ltt-dev-secret';
  const decision = cmd === 'approve' ? 'yes' : 'no';

  const res = await fetch(`${uiUrl}/approve/${encodeURIComponent(ticketId)}/${decision}`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${adminToken}` },
  });
  const body = await res.json().catch(() => ({ ok: false, error: `HTTP ${res.status}` }));
  if (!res.ok || !body.ok) {
    console.error(`Failed to ${cmd} ticket ${ticketId}:`, body.error || res.statusText);
    process.exit(1);
  }
  console.log(`Ticket ${ticketId} ${cmd === 'approve' ? 'APPROVED (Ed25519 signed & resumed)' : 'REJECTED'}.`);
} else if (cmd === 'connector') {
  const sub = process.argv[3] || 'list';
  const uiBase = getArg('--ui', process.env.PAM_UI_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
  const adminToken = getArg('--token', process.env.PAM_ADMIN_TOKEN || process.env.PAM_SHARED_SECRET || 'ltt-dev-secret');
  const headers: Record<string, string> = {
    'content-type': 'application/json',
    authorization: `Bearer ${adminToken}`,
  };

  if (sub === 'list') {
    const r = await fetch(`${uiBase}/platform-connectors`, { headers });
    const d: any = await r.json();
    if (!r.ok || !d.ok) {
      console.error(d.error || `HTTP ${r.status}`);
      process.exit(1);
    }
    console.log('\nPlatform Connectors:');
    for (const c of Object.values<any>(d.connectors || {})) {
      console.log(
        `  - ${String(c.connector_id).padEnd(14)} enabled=${String(Boolean(c.enabled)).padEnd(5)} mode=${String(c.mode).padEnd(10)} driver=${String(c.driver).padEnd(16)} agents=[${(c.assigned_agents || []).join(', ')}]`,
      );
    }
    const secrets = d.secrets || [];
    console.log(`\nConfigured Vault Secrets (${secrets.length}): ${secrets.map((s: any) => s.secret_key).join(', ') || '(none)'}`);
  } else if (sub === 'bind') {
    const id = process.argv[4];
    if (!id || id.startsWith('--')) {
      console.error(`Usage: ${DEFAULT_BRAND.cli_name} connector bind <id> --agents <a,b|*> [--mode read_only|read_write] [--enable|--disable]`);
      process.exit(1);
    }
    const agentsArg = getArg('--agents', '');
    const modeArg = getArg('--mode', '');
    const patch: Record<string, unknown> = { connector_id: id };
    if (agentsArg) patch.assigned_agents = agentsArg.split(',').map((s) => s.trim()).filter(Boolean);
    if (modeArg) patch.mode = modeArg;
    if (hasFlag('--enable')) patch.enabled = true;
    if (hasFlag('--disable')) patch.enabled = false;
    const r = await fetch(`${uiBase}/platform-connectors`, {
      method: 'PUT',
      headers,
      body: JSON.stringify({ connector_id: id, patch }),
    });
    const d: any = await r.json();
    if (!r.ok || !d.ok) {
      console.error(d.error || `HTTP ${r.status}`);
      process.exit(1);
    }
    console.log(`Updated connector '${id}' (settings v${d.version}):`, JSON.stringify(d.connector));
  } else if (sub === 'add-mcp') {
    const id = process.argv[4];
    const httpUrl = getArg('--http-url', '');
    const command = getArg('--command', '');
    if (!id || (!httpUrl && !command)) {
      console.error(
        `Usage: ${DEFAULT_BRAND.cli_name} connector add-mcp <id> --agents <a,b|*> (--http-url <url> | --command <cmd> [--args a,b]) [--secret-ref KEY]`,
      );
      process.exit(1);
    }
    const agents = getArg('--agents', '*').split(',').map((s) => s.trim()).filter(Boolean);
    const argsList = getArg('--args', '').split(',').map((s) => s.trim()).filter(Boolean);
    const secretRef = getArg('--secret-ref', '');
    const mode = getArg('--mode', 'read_only');
    const patch: Record<string, unknown> = {
      connector_id: id,
      display_name: getArg('--name', id),
      enabled: !hasFlag('--disable'),
      driver: httpUrl ? 'mcp-http' : 'mcp-stdio',
      feature_flag: getArg('--feature-flag', 'WEB_BROWSER_VM'),
      assigned_agents: agents,
      grant_pillars: ['PILLAR_RESEARCH'],
      trigger_keywords: getArg('--keywords', id).split(',').map((s) => s.trim()).filter(Boolean),
      mode,
      config: httpUrl ? { url: httpUrl } : { command, args: argsList },
      ...(secretRef ? { secrets: { bearer_token: secretRef.includes(':') ? secretRef : `secret:${secretRef}` } } : {}),
      difc: { source_integrity: 'INTEGRITY_UNTRUSTED_EXTERNAL', mutations_require_ed25519: true },
    };
    const r = await fetch(`${uiBase}/platform-connectors`, {
      method: 'PUT',
      headers,
      body: JSON.stringify({ connector_id: id, patch }),
    });
    const d: any = await r.json();
    if (!r.ok || !d.ok) {
      console.error(d.error || `HTTP ${r.status}`);
      process.exit(1);
    }
    console.log(`Added custom MCP connector '${id}' (settings v${d.version})`);
  } else if (sub === 'secret') {
    const action = process.argv[4] || 'list';
    if (action === 'set') {
      const key = process.argv[5];
      let val = getArg('--value', '');
      if (!val && !process.stdin.isTTY) {
        val = fs.readFileSync(0, 'utf8').trim();
      }
      if (!key || !val) {
        console.error(`Usage: ${DEFAULT_BRAND.cli_name} connector secret set <KEY> --value <val> (or pipe via stdin)`);
        process.exit(1);
      }
      const r = await fetch(`${uiBase}/platform-connectors/secrets`, {
        method: 'POST',
        headers,
        body: JSON.stringify({ secret_key: key, value: val }),
      });
      const d: any = await r.json();
      if (!r.ok || !d.ok) {
        console.error(d.error || `HTTP ${r.status}`);
        process.exit(1);
      }
      console.log(`Encrypted secret '${key}' stored in vault.`);
    } else if (action === 'delete') {
      const key = process.argv[5];
      const r = await fetch(`${uiBase}/platform-connectors/secrets?key=${encodeURIComponent(key || '')}`, {
        method: 'DELETE',
        headers,
      });
      const d: any = await r.json();
      console.log(d.ok ? `Deleted secret '${key}'.` : d.error || 'Delete failed');
    } else {
      const r = await fetch(`${uiBase}/platform-connectors`, { headers });
      const d: any = await r.json();
      for (const s of d.secrets || []) {
        console.log(`  - ${s.secret_key} (updated ${new Date(s.updated_at_ms).toISOString()} by ${s.updated_by})`);
      }
    }
  } else if (sub === 'test') {
    const id = process.argv[4];
    const target = getArg('--target', '');
    if (!id) {
      console.error(`Usage: ${DEFAULT_BRAND.cli_name} connector test <id> [--target <handle_or_url>]`);
      process.exit(1);
    }
    const r = await fetch(`${uiBase}/platform-connectors/test`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ connector_id: id, ...(target ? { target } : {}) }),
    });
    const d: any = await r.json();
    console.log(JSON.stringify(d, null, 2));
    if (!d.ok) process.exit(1);
  } else if (sub === 'refresh-token') {
    const id = process.argv[4] && !process.argv[4].startsWith('--') ? process.argv[4] : undefined;
    const force = !hasFlag('--no-force');
    const r = await fetch(`${uiBase}/platform-connectors/refresh-token`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ ...(id ? { connector_id: id } : {}), force }),
    });
    const d: any = await r.json();
    console.log(JSON.stringify(d, null, 2));
    if (!r.ok || !d.ok) process.exit(1);
  } else {
    console.error(`Unknown connector subcommand '${sub}'. Use: list | bind | add-mcp | secret | test | refresh-token`);
    process.exit(1);
  }
} else if (cmd === 'config') {
  const sub = process.argv[3] || 'get';
  const addr = getArg('--server', '127.0.0.1:50051');
  const useTls = hasFlag('--tls') || addr.endsWith(':443');
  const pam = loadPamProto();
  const creds = useTls ? grpc.credentials.createSsl() : grpc.credentials.createInsecure();
  const client = new pam.MemoryGovernanceService(addr, creds);

  if (sub === 'get') {
    const resp: any = await new Promise((resolve, reject) =>
      client.GetRuntimeSettings({}, (e: any, r: any) => (e ? reject(e) : resolve(r))),
    );
    console.log(
      JSON.stringify(
        {
          version: resp.version,
          updated_at_ms: resp.updated_at_ms,
          updated_by: resp.updated_by,
          settings: JSON.parse(resp.settings_json || '{}'),
        },
        null,
        2,
      ),
    );
  } else if (sub === 'set') {
    const rawJson = process.argv[4];
    if (!rawJson || rawJson.startsWith('--')) {
      console.error(`Usage: pam config set '<json>' [--server 127.0.0.1:50051] [--replace]`);
      process.exit(1);
    }
    const resp: any = await new Promise((resolve, reject) =>
      client.UpdateRuntimeSettings(
        {
          settings_json: rawJson,
          actor: getArg('--actor', 'pam-cli'),
          merge: !hasFlag('--replace'),
        },
        (e: any, r: any) => (e ? reject(e) : resolve(r)),
      ),
    );
    console.log(`Settings updated to v${resp.version} (protocol=${JSON.parse(resp.settings_json).routing.protocol})`);
  } else if (sub === 'reset') {
    const resp: any = await new Promise((resolve, reject) =>
      client.ResetRuntimeSettings({ actor: getArg('--actor', 'pam-cli') }, (e: any, r: any) =>
        e ? reject(e) : resolve(r),
      ),
    );
    console.log(`Settings reset to defaults (v${resp.version})`);
  } else {
    console.error(`Unknown config subcommand '${sub}'. Use: get | set '<json>' | reset`);
    process.exit(1);
  }
  client.close();
} else if (cmd === 'routes') {
  const addr = getArg('--server', '127.0.0.1:50051');
  const pam = loadPamProto();
  const client = new pam.MemoryGovernanceService(addr, grpc.credentials.createInsecure());
  for (const pillar of [
    CapabilityPillar.RESEARCH,
    CapabilityPillar.CONTENT,
    CapabilityPillar.MEMORY,
    CapabilityPillar.TASKS,
    CapabilityPillar.CODING,
  ]) {
    const resp: any = await new Promise((resolve, reject) =>
      client.InspectRoutes({ pillar, req_features: 0, opt_features: 0 }, (e: any, r: any) => (e ? reject(e) : resolve(r))),
    );
    console.log(`\n${pillar}:`);
    for (const c of resp.candidates || []) {
      console.log(`  - ${c.plugin_id.padEnd(14)} score=${c.utility_score} beta=${c.beta_quality_mean} online=${c.online} circuit_open=${c.circuit_open}`);
    }
  }
  client.close();
} else if (cmd === 'watch') {
  const addr = getArg('--server', '127.0.0.1:50051');
  const pam = loadPamProto();
  const client = new pam.MemoryGovernanceService(addr, grpc.credentials.createInsecure());
  const stream = client.WatchMeshEvents({ graph_id: getArg('--graph', '') });
  stream.on('data', (evt: any) => {
    console.log(`[${new Date(evt.ts_ms).toISOString()}] [${evt.category}] (${evt.plugin_id}) ${evt.summary}`);
  });
  stream.on('error', (err: any) => {
    console.error('Watch stream ended:', err.message);
    process.exit(1);
  });
} else if (cmd === 'worker') {
  const baseUrl = getArg(
    '--url',
    process.env.PAM_PUBLIC_URL || (process.env.PAM_DOMAIN ? `https://${process.env.PAM_DOMAIN}` : 'http://127.0.0.1:8443'),
  ).replace(/\/+$/, '');
  const agentsRaw = getArg('--agents', process.env.PAM_WORKER_AGENTS || 'claude-duet,grok-bot,chatgpt-dots,gemini-spark,meta-muse,muse-spark');
  const agents = agentsRaw
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  const envFile = getArg('--env-file', '');
  const fileEnv: Record<string, string> = {};
  if (envFile && fs.existsSync(envFile)) {
    for (const line of fs.readFileSync(envFile, 'utf8').split('\n')) {
      const m = /^\s*(?:export\s+)?([A-Z0-9_]+)\s*=\s*(.*)\s*$/.exec(line);
      if (m) fileEnv[m[1]] = m[2].replace(/^["']|["']$/g, '');
    }
  }
  const masterToken =
    getArg('--token', '') ||
    process.env.PAM_INGRESS_TOKEN ||
    fileEnv.PAM_INGRESS_TOKEN ||
    process.env.PAM_SHARED_SECRET ||
    fileEnv.PAM_SHARED_SECRET ||
    '';
  const tokenDir = getArg('--token-dir', '');
  const tokensByPlugin: Record<string, string> = {};
  for (const id of agents) {
    const fileTokPath = tokenDir ? path.join(tokenDir, `${id}.token`) : '';
    if (fileTokPath && fs.existsSync(fileTokPath)) {
      tokensByPlugin[id] = fs.readFileSync(fileTokPath, 'utf8').trim();
    } else if (masterToken) {
      tokensByPlugin[id] = deriveScopedToken(masterToken, id);
    }
  }
  const worker = new BackgroundMeshWorker({
    baseUrl,
    tokensByPlugin,
    agents,
    cliTimeoutMs: Number(getArg('--timeout-ms', '90000')) || 90_000,
    claudeModel: getArg('--claude-model', process.env.PAM_CLAUDE_MODEL || 'sonnet'),
  });
  await worker.start();
  const shutdown = async () => {
    await worker.stop();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
} else if (cmd === 'mcp-bridge') {
  const remoteUrl = getArg('--url', process.env.PAM_MCP_URL || '').trim();
  if (remoteUrl) {
    const tokenFile = getArg('--token-file', process.env.PAM_MCP_TOKEN_FILE || '').trim();
    let token = getArg('--token', process.env.PAM_MCP_TOKEN || '').trim();
    if (!token && tokenFile && fs.existsSync(tokenFile)) {
      token = fs.readFileSync(tokenFile, 'utf8').trim();
    }
    const readline = await import('node:readline');
    const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
    rl.on('line', async (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      let parsedId: any = null;
      try {
        const obj = JSON.parse(trimmed);
        parsedId = obj && typeof obj === 'object' && 'id' in obj ? obj.id : null;
        const headers: Record<string, string> = {
          'content-type': 'application/json',
          accept: 'application/json, text/event-stream',
        };
        if (token) headers.authorization = `Bearer ${token}`;
        const res = await fetch(remoteUrl, { method: 'POST', headers, body: trimmed });
        if (res.status === 202 || res.status === 204) return;
        const text = (await res.text()).trim();
        if (text) process.stdout.write(text + '\n');
      } catch (err: any) {
        process.stdout.write(
          JSON.stringify({
            jsonrpc: '2.0',
            id: parsedId,
            error: { code: -32603, message: err?.message ?? 'MCP bridge request failed' },
          }) + '\n',
        );
      }
    });
  } else {
    const pluginId = getArg('--agent', 'claude-duet') as OfficialPluginId;
    const addr = getArg('--server', '127.0.0.1:50051');
    const driver = createOfficialPluginDriver(pluginId, {
      serverAddress: addr,
      authToken: process.env.PAM_SHARED_SECRET || process.env.PAM_DEFAULT_DEV_SECRET || 'ltt-dev-secret',
      supportsLocalCas: addr.startsWith('unix://'),
      tls: hasFlag('--tls') || addr.endsWith(':443'),
    });
    await driver.connect();
    attachStdioMcpBridge(driver);
  }
} else {
  const c = DEFAULT_BRAND.cli_name;
  console.log(`${DEFAULT_BRAND.app_name} CLI (${c} / pam)

Commands:
  ${c} init [--domain --bind-ip]          Generate chmod-600 .env with 256-bit secrets for self-hosting
  ${c} doctor [--url --token --grpc]      Run 6-point self-hosting diagnostic (HTTPS, OAuth, MCP, SSE, gRPC :443)
  ${c} up [--out-of-process] [--with-worker]  Start Control Server + Plugin Drivers + Ingress + Chat/Mission Control UI
  ${c} demo                               Run full 6-agent pure-gRPC demonstration (routing, TaskYield Q&A, 3-tier memory, DIFC)
  ${c} tokens [--domain <host>]           Print public MCP URL, OAuth Client ID, and scoped Bearer token for all agents
  ${c} package-plugins [--out --domain]   Stamp branding & domain, validate JSON manifests, and build marketplace .zip archives
  ${c} backup [--db --out]                Hot online SQLite WAL backup using Node 22 node:sqlite backup()
  ${c} approve <ticketId> [--ui --token]  Approve and resume a pending Ed25519 step-up ticket
  ${c} reject <ticketId> [--ui --token]   Reject a pending Ed25519 step-up ticket
  ${c} config get [--server <addr>]       Fetch live runtime settings JSON & version over gRPC
  ${c} config set '<json>' [--server]     Hot-reload runtime settings (branding, routing protocol, SLAs, policies) over gRPC
  ${c} config reset [--server <addr>]     Reset runtime settings to defaults over gRPC
  ${c} connector <list|bind|add-mcp|secret|test|refresh-token>  Configure platform connectors (Instagram, Browser, MCP) live
  ${c} routes [--server <addr>]           Inspect live Capability Router rankings over gRPC
  ${c} watch [--server <addr> --graph]    Stream live gRPC audit timeline events
  ${c} worker [--url --agents --token]    Run 24/7 push-woken background worker daemon (1-turn isolated CLIs)
  ${c} mcp-bridge [--agent --server]      Optional local stdio MCP bridge
`);
}
