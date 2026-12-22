import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import path from 'node:path';
import { ControlPlaneServer } from '@let-them-talk/core';
import { createOfficialPluginDriver } from '@let-them-talk/plugins';

function wait(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

test('Transport: TCP networked gRPC + remote chunked CAS + UDS + lease_epoch zombie fencing', async () => {
  const udsPath = path.join('/tmp', `km-t1-${crypto.randomBytes(3).toString('hex')}.sock`);
  const server = new ControlPlaneServer({
    dbPath: ':memory:',
    tcpAddress: '127.0.0.1:0',
    udsPath,
  });
  const bound = await server.start();

  try {
    // 1. Remote 24/7 cloud container plugin over TCP with supportsLocalCas = false
    const remoteTcpDriver = createOfficialPluginDriver('claude-duet', {
      serverAddress: `127.0.0.1:${bound.tcpPort}`,
      supportsLocalCas: false,
    });
    const hs1 = await remoteTcpDriver.connect();
    assert.equal(hs1.leaseEpoch, 1);
    assert.equal(hs1.localCasDir, '');

    // Upload > 64 KiB payload over independent ArtifactCasService chunked gRPC stream
    const bigPayload = Buffer.from('A'.repeat(90_000) + '\nLINE2_MARKER\n' + 'B'.repeat(40_000), 'utf8');
    const ref = await remoteTcpDriver.putArtifact(bigPayload, 'text/plain', 'Large 130KB remote artifact');
    assert.equal(ref.size_bytes, bigPayload.length);
    assert.equal(ref.inline_small?.length ?? 0, 0); // > 2 KiB must not inline

    // Download full blob & projected line slice over gRPC
    const downloaded = await remoteTcpDriver.getArtifact(ref);
    assert.equal(downloaded.length, bigPayload.length);
    const sliced = await remoteTcpDriver.getArtifact(ref, 'L2-L2');
    assert.equal(sliced.toString('utf8'), 'LINE2_MARKER');

    // 2. Second instance reconnects with same plugin_id over UDS -> bumps lease_epoch to 2 and fences zombie stream 1!
    let zombieFencedError: any = null;
    remoteTcpDriver.onErrorFrame((err) => {
      zombieFencedError = err;
    });

    const freshUdsDriver = createOfficialPluginDriver('claude-duet', {
      serverAddress: `unix://${bound.udsPath}`,
      supportsLocalCas: true,
    });
    const hs2 = await freshUdsDriver.connect();
    assert.equal(hs2.leaseEpoch, 2);
    assert.ok(hs2.localCasDir.length > 0);

    await wait(80);
    assert.ok(zombieFencedError, 'Expected old zombie stream to receive STALE_LEASE_EPOCH fence notice');
    assert.equal(zombieFencedError.code, 'STALE_LEASE_EPOCH');

    // Local zero-copy CAS read
    const localRead = await freshUdsDriver.getArtifact(ref);
    assert.equal(localRead.length, bigPayload.length);

    await remoteTcpDriver.disconnect();
    await freshUdsDriver.disconnect();
  } finally {
    await server.stop();
  }
});

test('Transport: proactive StreamRotateDrain keeps plugin ONLINE across same-epoch stream rotation', async () => {
  const server = new ControlPlaneServer({
    dbPath: ':memory:',
    tcpAddress: '127.0.0.1:0',
  });
  server.settingsStore.update({ transport: { stream_rotate_after_sec: 0.2 } }, 'test');
  const bound = await server.start();

  try {
    const driver = createOfficialPluginDriver('claude-duet', {
      serverAddress: `127.0.0.1:${bound.tcpPort}`,
      supportsLocalCas: false,
    });
    const hs = await driver.connect();
    assert.equal(hs.leaseEpoch, 1);

    // Wait across multiple proactive rotate cycles + old-stream end teardown
    await wait(650);

    assert.equal(driver.connected, true, 'Driver must remain connected after proactive StreamRotateDrain');
    assert.equal(server.activeStreams.has('claude-duet'), true, 'Server must keep active stream after rotation');
    assert.equal(server.router.plugins.get('claude-duet')?.online, true, 'Router must keep plugin ONLINE after rotation');

    await driver.disconnect();
  } finally {
    await server.stop();
  }
});
