import test from 'node:test';
import assert from 'node:assert/strict';
import { ControlPlaneServer } from '@let-them-talk/core';
import { CapabilityPillar, MemoryTier, OutcomeCode } from '@let-them-talk/proto';
import { CloudIngressServer, createOfficialPluginDriver } from '@let-them-talk/plugins';
import type { PamPluginDriver } from '@let-them-talk/plugins';

function wait(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

test('E2E 24/7 Cloud Mode: Remote Streamable-MCP Ingress + Offline WAL Outbox Wakeup (Zero Laptop Required)', async () => {
  const wokeEvents: Array<{ pluginId: string; seqNo: number }> = [];
  const server = new ControlPlaneServer({
    dbPath: ':memory:',
    tcpAddress: '127.0.0.1:0',
    onWakePlugin: (pluginId, seqNo) => {
      wokeEvents.push({ pluginId, seqNo });
    },
  });
  const bound = await server.start();
  const grpcAddr = `127.0.0.1:${bound.tcpPort}`;

  const muse = createOfficialPluginDriver('meta-muse', { serverAddress: grpcAddr });
  const gemini = createOfficialPluginDriver('gemini-spark', { serverAddress: grpcAddr });

  await muse.connect();
  await gemini.connect();

  const driverMap = new Map<string, PamPluginDriver>([
    ['meta-muse', muse],
    ['gemini-spark', gemini],
  ]);

  const ingress = new CloudIngressServer({
    host: '127.0.0.1',
    port: 0,
    bearerToken: 'cloud-secret-24x7',
    drivers: driverMap,
  });
  const ingressPort = await ingress.start();

  try {
    // 1. Simulate Meta Muse Cloud VM calling /ingress/meta-muse/mcp over HTTPS/HTTP
    const toolsRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/meta-muse/mcp`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer cloud-secret-24x7',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
    });
    assert.equal(toolsRes.status, 200);
    const toolsJson: any = await toolsRes.json();
    assert.ok(toolsJson.result.tools.some((t: any) => t.name === 'pam_submit_task'));

    // Unauthorized request must be rejected with 401
    const unauth = await fetch(`http://127.0.0.1:${ingressPort}/ingress/meta-muse/mcp`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/list' }),
    });
    assert.equal(unauth.status, 401);

    // 2. Simulate 3:00 AM offline/sleeping agent: disconnect gemini-spark, then Meta Muse submits a TASKS graph via Cloud Ingress
    await gemini.disconnect();
    await wait(60);

    const submitRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/meta-muse/mcp`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer cloud-secret-24x7',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 3,
        method: 'tools/call',
        params: {
          name: 'pam_submit_task',
          arguments: {
            prompt: 'Update launch calendar at 3 AM while laptop is off',
            pillars: ['TASKS'],
            namespace: 'global',
          },
        },
      }),
    });
    assert.equal(submitRes.status, 200);

    // Verify Control Server triggered async wake callback and persisted task in durable WAL outbox
    assert.ok(wokeEvents.some((w) => w.pluginId === 'gemini-spark'));

    // 3. Gemini Spark cloud VM wakes up later, reconnects over TCP gRPC, and automatically receives the WAL-queued task!
    let receivedQueuedTask = false;
    const geminiWoken = createOfficialPluginDriver('gemini-spark', { serverAddress: grpcAddr });
    geminiWoken.onTask(async (ctx) => {
      receivedQueuedTask = ctx.dispatch.instruction.includes('3 AM');
      await ctx.putMemory({
        tier: MemoryTier.CANONICAL,
        canonical: { namespace: 'global', entity_id: 'calendar:launch', attribute_slot: 'status' },
        valueText: 'Scheduled automatically at 3 AM via 24/7 cloud wake',
      });
      const ref = await ctx.putArtifact('Calendar updated', 'text/plain', '3 AM Calendar OK');
      return { outcome: OutcomeCode.SUCCEEDED, output: ref };
    });
    await geminiWoken.connect();

    for (let i = 0; i < 30 && !receivedQueuedTask; i++) await wait(40);
    assert.equal(receivedQueuedTask, true, 'Offline WAL-queued task must replay automatically on reconnect');

    // Verify Meta Muse can immediately query the canonical memory Gemini Spark wrote over Cloud Ingress
    const memRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/meta-muse/mcp`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer cloud-secret-24x7',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: 4,
        method: 'tools/call',
        params: {
          name: 'pam_memory_query',
          arguments: { namespace: 'global', query: 'Scheduled automatically' },
        },
      }),
    });
    const memJson: any = await memRes.json();
    assert.ok(memJson.result.content[0].text.includes('3 AM via 24/7 cloud wake'));

    await geminiWoken.disconnect();
    await muse.disconnect();
  } finally {
    await ingress.stop();
    await server.stop();
  }
});

test('MCP Ingress: explicit target_plugin_id / target_tool_id routing, pam_get_task_graph, pam_get_logs, wake & cancel eviction', async () => {
  const wokeEvents: Array<{ pluginId: string; seqNo: number }> = [];
  const server = new ControlPlaneServer({
    dbPath: ':memory:',
    tcpAddress: '127.0.0.1:0',
    onWakePlugin: (pluginId, seqNo) => {
      wokeEvents.push({ pluginId, seqNo });
    },
  });
  const bound = await server.start();
  const grpcAddr = `127.0.0.1:${bound.tcpPort}`;

  const chatgpt = createOfficialPluginDriver('chatgpt-dots', { serverAddress: grpcAddr });
  const gemini = createOfficialPluginDriver('gemini-spark', { serverAddress: grpcAddr });
  const grok = createOfficialPluginDriver('grok-bot', { serverAddress: grpcAddr });
  await Promise.all([chatgpt.connect(), gemini.connect(), grok.connect()]);

  const driverMap = new Map<string, PamPluginDriver>([
    ['chatgpt-dots', chatgpt],
    ['gemini-spark', gemini],
    ['grok-bot', grok],
  ]);

  const ingress = new CloudIngressServer({
    host: '127.0.0.1',
    port: 0,
    bearerToken: 'test-explicit-secret',
    drivers: driverMap,
  });
  const ingressPort = await ingress.start();

  const mcpCall = async (pluginId: string, name: string, args: Record<string, any> = {}) => {
    const res = await fetch(`http://127.0.0.1:${ingressPort}/ingress/${pluginId}/mcp`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer test-explicit-secret',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: Math.floor(Math.random() * 1e6),
        method: 'tools/call',
        params: { name, arguments: args },
      }),
    });
    assert.equal(res.status, 200);
    const j: any = await res.json();
    return JSON.parse(j.result.content[0].text);
  };

  try {
    // 1. tools/list must expose pam_get_task_graph and pam_get_logs
    const listRes = await fetch(`http://127.0.0.1:${ingressPort}/ingress/chatgpt-dots/mcp`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer test-explicit-secret' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
    });
    const listJson: any = await listRes.json();
    const toolNames = listJson.result.tools.map((t: any) => t.name);
    assert.ok(toolNames.includes('pam_get_task_graph'), 'Expected pam_get_task_graph in MCP tools');
    assert.ok(toolNames.includes('pam_get_logs'), 'Expected pam_get_logs in MCP tools');

    // 2. Explicit targeting via target_tool_id ("ChatGPT Dots" on TASKS, which normally routes to gemini-spark)
    const subChatgpt = await mcpCall('grok-bot', 'pam_submit_task', {
      prompt: 'Explicit target test for ChatGPT Dots',
      pillars: ['TASKS'],
      namespace: 'project:demo-launch',
      target_tool_id: 'ChatGPT Dots',
    });
    assert.deepEqual(subChatgpt.unsatisfied_pillars, []);
    assert.deepEqual(subChatgpt.planned_nodes, ['n_tasks->chatgpt-dots']);

    // 3. Explicit targeting via target_tool_id ("Grok") and target_plugin_id ("chatgpt-dots")
    const subGrok = await mcpCall('chatgpt-dots', 'pam_submit_task', {
      prompt: 'Explicit target test for Grok',
      pillars: ['RESEARCH'],
      namespace: 'project:demo-launch',
      target_tool_id: 'Grok',
    });
    assert.deepEqual(subGrok.planned_nodes, ['n_research->grok-bot']);

    // 4. Unknown explicit target must NOT silently fall back to another plugin
    const subUnknown = await mcpCall('chatgpt-dots', 'pam_submit_task', {
      prompt: 'Should fail cleanly',
      pillars: ['RESEARCH'],
      target_plugin_id: 'nonexistent-agent',
    });
    assert.ok(subUnknown.unsatisfied_pillars.length > 0, 'Unknown explicit target must report unsatisfied_pillars');
    assert.deepEqual(subUnknown.planned_nodes, []);

    // 5. onWakePlugin must fire even when in-process gRPC stream is online
    assert.ok(wokeEvents.some((w) => w.pluginId === 'chatgpt-dots'), 'Expected wake event for online in-process driver');

    // 6. pam_get_task_graph with wait_ms=0 must return IMMEDIATELY (not block 30s) while RUNNING
    const t0 = Date.now();
    const runningSnap = await mcpCall('grok-bot', 'pam_get_task_graph', {
      graph_id: subChatgpt.graph_id,
      wait_ms: 0,
    });
    assert.ok(Date.now() - t0 < 2000, 'pam_get_task_graph(wait_ms=0) must not block');
    assert.equal(runningSnap.completed, false);
    assert.equal(runningSnap.status, 'RUNNING');
    assert.deepEqual(runningSnap.outputs, []);

    // 7. Consumer drains chatgpt-dots inbox and replies; pam_get_task_graph hydrates artifact_text
    await wait(50);
    const drained = await mcpCall('chatgpt-dots', 'pam_drain_inbox', {});
    const targetTask = drained.pending_tasks.find((t: any) => t.graph_id === subChatgpt.graph_id);
    assert.ok(targetTask, 'Expected task in chatgpt-dots inbox');
    await mcpCall('chatgpt-dots', 'pam_reply_task', {
      attempt_id: targetTask.attempt_id,
      summary: 'ChatGPT Dots explicit target OK',
      content: 'Verified explicit routing output from chatgpt-dots',
    });
    await wait(50);

    const doneSnap = await mcpCall('grok-bot', 'pam_get_task_graph', {
      graph_id: subChatgpt.graph_id,
      wait_ms: 0,
    });
    assert.equal(doneSnap.completed, true);
    assert.equal(doneSnap.status, 'COMPLETED');
    assert.equal(doneSnap.outputs.length, 1);
    assert.equal(doneSnap.outputs[0].plugin_id, 'chatgpt-dots');
    assert.equal(doneSnap.outputs[0].artifact_text, 'Verified explicit routing output from chatgpt-dots');

    // 8. pam_get_logs returns graph-filtered structured audit logs
    const logsResp = await mcpCall('grok-bot', 'pam_get_logs', {
      graph_id: subChatgpt.graph_id,
      limit: 20,
    });
    assert.ok(logsResp.count >= 2, 'Expected DAG & ROUTER audit logs for graph');
    assert.ok(logsResp.logs.every((l: any) => l.graph_id === subChatgpt.graph_id));

    // 9. Deadline cancel frame must evict stale attempt from driver inboxQueue
    const grokAttemptId = server.graphs.get(subGrok.graph_id)?.nodeToAttempt.get('n_research');
    assert.ok(grokAttemptId, 'Expected active attempt on grok-bot');
    const grokStream = server.activeStreams.get('grok-bot');
    grokStream?.call.write({
      lease_epoch: grokStream.lease_epoch,
      cancel: { attempt_id: grokAttemptId, reason: 'DEADLINE_EXCEEDED' },
    });
    await wait(60);
    const grokInbox = await mcpCall('grok-bot', 'pam_drain_inbox', {});
    assert.equal(
      grokInbox.pending_tasks.some((t: any) => t.attempt_id === grokAttemptId),
      false,
      'Cancelled attempt must be evicted from inboxQueue',
    );

    // 10. MCP tool errors must return HTTP 200 with isError: true (not HTTP 400 -32700)
    const rawMcp = async (pluginId: string, name: string, args: Record<string, any> = {}) => {
      const res = await fetch(`http://127.0.0.1:${ingressPort}/ingress/${pluginId}/mcp`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: 'Bearer test-explicit-secret' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 777, method: 'tools/call', params: { name, arguments: args } }),
      });
      return { status: res.status, json: (await res.json()) as any };
    };

    const denyNs = await rawMcp('chatgpt-dots', 'pam_submit_task', {
      prompt: 'Unauthorized repo namespace',
      pillars: ['RESEARCH'],
      namespace: 'repo:private_core',
    });
    assert.equal(denyNs.status, 200, 'MCP tool error must return HTTP 200');
    assert.equal(denyNs.json.id, 777);
    assert.equal(denyNs.json.result?.isError, true);
    assert.match(denyNs.json.result.content[0].text, /PERMISSION_DENIED/);

    // 11. Shorthand tier ("CANONICAL"), bare namespace ("demo-launch" -> "project:demo-launch"), CAS error envelope, & include_superseded
    const put1 = await mcpCall('chatgpt-dots', 'pam_memory_put', {
      tier: 'CANONICAL',
      namespace: 'demo-launch',
      entity_id: 'demo:plan',
      attribute_slot: 'launch_day',
      value_text: 'Launch Let Them Talk video on Friday',
    });
    assert.equal(put1.record.canonical.namespace, 'project:demo-launch');

    const casErr = await rawMcp('chatgpt-dots', 'pam_memory_put', {
      tier: 'CANONICAL',
      namespace: 'demo-launch',
      entity_id: 'demo:plan',
      attribute_slot: 'launch_day',
      value_text: 'Launch Let Them Talk video on Saturday',
      expected_slot_revision: 0,
    });
    assert.equal(casErr.status, 200);
    assert.equal(casErr.json.result?.isError, true);
    assert.match(casErr.json.result.content[0].text, /CAS_CONFLICT/);

    const sibConf = await mcpCall('gemini-spark', 'pam_memory_put', {
      tier: 'CANONICAL',
      namespace: 'demo-launch',
      entity_id: 'demo:plan',
      attribute_slot: 'alt_launch_day',
      value_text: 'Launch Let Them Talk video on Monday',
    });
    assert.equal(sibConf.record.status, 'CONFLICTED');

    const qConf = await mcpCall('chatgpt-dots', 'pam_memory_query', {
      namespace: 'demo-launch',
      tiers: ['CANONICAL'],
      include_superseded: true,
    });
    assert.ok(qConf.records.some((r: any) => r.status === 'CONFLICTED'), 'include_superseded must surface CONFLICTED records');

    // 12. pam_inspect_routes with unprefixed pillar ("RESEARCH") AND omitted pillar (all 5 + connector_status)
    const rSingle = await mcpCall('chatgpt-dots', 'pam_inspect_routes', { pillar: 'RESEARCH' });
    assert.equal(rSingle.pillar, 'PILLAR_RESEARCH');
    assert.ok(Array.isArray(rSingle.candidates) && rSingle.candidates.length >= 2);
    assert.ok(rSingle.connector_status?.['chatgpt-dots'], 'Expected connector_status telemetry');

    const rAll = await mcpCall('chatgpt-dots', 'pam_inspect_routes', {});
    assert.ok(rAll.pillars?.PILLAR_RESEARCH && rAll.pillars?.PILLAR_TASKS);

    // 13. pam_drain_inbox(peek_only: true) preserves queue; spoofed/duplicate pam_reply_task ignored
    const subPeek = await mcpCall('grok-bot', 'pam_submit_task', {
      prompt: 'Peek and spoof guard test',
      pillars: ['TASKS'],
      target_plugin_id: 'gemini-spark',
    });
    await wait(50);
    const peek1 = await mcpCall('gemini-spark', 'pam_drain_inbox', { peek_only: true });
    assert.equal(peek1.peek_only, true);
    assert.ok(peek1.pending_tasks.some((t: any) => t.graph_id === subPeek.graph_id));
    const peek2 = await mcpCall('gemini-spark', 'pam_drain_inbox', {});
    const peekTask = peek2.pending_tasks.find((t: any) => t.graph_id === subPeek.graph_id);
    assert.ok(peekTask, 'Task must still be present after peek_only');

    // Cross-plugin spoof attempt by grok-bot must be ignored
    await mcpCall('grok-bot', 'pam_reply_task', {
      attempt_id: peekTask.attempt_id,
      content: 'SPOOFED OUTPUT',
    });
    await wait(50);
    const stillRunning = await mcpCall('grok-bot', 'pam_get_task_graph', { graph_id: subPeek.graph_id, wait_ms: 0 });
    assert.equal(stillRunning.status, 'RUNNING', 'Cross-plugin spoofed reply must be ignored');
    assert.ok(Array.isArray(stillRunning.events) && stillRunning.events.length >= 2, 'Expected audit events in pam_get_task_graph');

    // Legitimate reply succeeds, duplicate reply does not overwrite
    await mcpCall('gemini-spark', 'pam_reply_task', {
      attempt_id: peekTask.attempt_id,
      content: 'REAL GEMINI OUTPUT',
    });
    await wait(50);
    await mcpCall('gemini-spark', 'pam_reply_task', {
      attempt_id: peekTask.attempt_id,
      content: 'DUPLICATE OVERWRITE',
    });
    await wait(50);
    const finalSnap = await mcpCall('grok-bot', 'pam_get_task_graph', { graph_id: subPeek.graph_id, wait_ms: 0 });
    assert.equal(finalSnap.status, 'COMPLETED');
    assert.equal(finalSnap.outputs[0].artifact_text, 'REAL GEMINI OUTPUT');

    // 14. grok-bot PROPOSED canonical records are hidden by default and visible when include_superseded=true
    const grokProposed = await mcpCall('grok-bot', 'pam_memory_put', {
      tier: 'CANONICAL',
      namespace: 'project:proposed-test',
      entity_id: 'trend:1',
      attribute_slot: 'summary',
      value_text: 'Unverified external trend summary from X',
    });
    assert.equal(grokProposed.record.status, 'PROPOSED');
    const hiddenProposed = await mcpCall('chatgpt-dots', 'pam_memory_query', {
      namespace: 'project:proposed-test',
      tiers: ['CANONICAL'],
    });
    assert.equal(hiddenProposed.records.length, 0, 'PROPOSED untrusted record must stay hidden by default');
    const shownProposed = await mcpCall('chatgpt-dots', 'pam_memory_query', {
      namespace: 'project:proposed-test',
      tiers: ['CANONICAL'],
      include_superseded: true,
    });
    assert.ok(shownProposed.records.some((r: any) => r.status === 'PROPOSED'), 'PROPOSED record must be visible with include_superseded=true');

    // 15. Compound multi-wave prompt leaves graph.deadline_unix_ms=0 so each wave gets a fresh per-node deadline (>= 170s)
    const subWave = await mcpCall('chatgpt-dots', 'pam_submit_task', {
      prompt: 'Research webhook pain points and build a rollout checklist',
      namespace: 'project:proposed-test',
    });
    const waveGraph = server.graphs.get(subWave.graph_id);
    assert.equal(waveGraph?.graph.deadline_unix_ms, 0, 'Compound graph without explicit deadline must use per-node deadlines');
    const waveAttemptId = waveGraph?.nodeToAttempt.get('n_research');
    const waveAttempt = waveAttemptId ? server.broker.getAttempt(waveAttemptId) : undefined;
    assert.ok(waveAttempt && waveAttempt.deadline_unix_ms >= Date.now() + 170_000, 'Expected >= 170s per-node deadline');

    await Promise.all([chatgpt.disconnect(), gemini.disconnect(), grok.disconnect()]);
  } finally {
    await ingress.stop();
    await server.stop();
  }
});
