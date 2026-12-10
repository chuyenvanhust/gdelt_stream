import test from 'node:test';
import assert from 'node:assert/strict';
import {
  advanceTrackedMessage,
  buildPipelineTelemetry,
  createInitialRuntimeState,
  createTrackedMessage,
  PIPELINE_ACTIONS,
  PRIMARY_TRACE_EDGE_IDS,
  validateActionParams,
} from './pipelineTopology';

test('buildPipelineTelemetry builds a connected graph with valid nodes and edges', () => {
  const runtime = createInitialRuntimeState();
  const snap = buildPipelineTelemetry(runtime, 'mock');
  assert.equal(snap.nodes.length, 16);
  assert.equal(snap.edges.length, 17);

  const nodeIds = new Set(snap.nodes.map((n) => n.id));
  for (const edge of snap.edges) {
    assert.ok(nodeIds.has(edge.from), `Missing source node ${edge.from}`);
    assert.ok(nodeIds.has(edge.to), `Missing target node ${edge.to}`);
    assert.ok(edge.throughputRps >= 0);
    assert.ok(edge.latencyMs >= 0);
  }

  for (const edgeId of PRIMARY_TRACE_EDGE_IDS) {
    assert.ok(
      snap.edges.some((e) => e.id === edgeId && e.isPrimaryTracePath),
      `Primary trace edge ${edgeId} missing`,
    );
  }
});

test('stopped streaming zeros pipe throughput and marks Spark jobs idle', () => {
  const runtime = { ...createInitialRuntimeState(), streamingDeployed: false };
  const snap = buildPipelineTelemetry(runtime, 'mock');
  const silver = snap.nodes.find((n) => n.id === 'silver_job');
  const kafkaToSilver = snap.edges.find((e) => e.id === 'e_kafka_silver');
  assert.equal(silver?.status, 'idle');
  assert.equal(kafkaToSilver?.throughputRps, 0);
});

test('tracked message advances hop-by-hop and computes exact cumulative lag', () => {
  const snap = buildPipelineTelemetry(createInitialRuntimeState(), 'mock');
  const msg = createTrackedMessage(snap.edges, {
    id: 'msg-1',
    globalEventId: '123456789',
    country: 'UP',
    eventCode: '190',
    isBurst: true,
    producedAtMs: 1_700_000_000_000,
    jitterSeed: 0.5,
  });

  assert.equal(msg.status, 'in_flight');
  assert.equal(msg.hops.length, 6);
  assert.equal(msg.cumulativeLagMs, 0);

  const totalTarget = msg.hops.reduce((s, h) => s + h.targetDurationMs, 0);
  const mid = advanceTrackedMessage(msg, Math.floor(totalTarget / 2));
  assert.equal(mid.status, 'in_flight');
  assert.equal(mid.cumulativeLagMs, Math.floor(totalTarget / 2));

  const end = advanceTrackedMessage(mid, totalTarget);
  assert.equal(end.status, 'delivered');
  assert.equal(end.cumulativeLagMs, totalTarget);
  assert.ok(end.hops.every((h) => h.status === 'completed'));
});

test('validateActionParams enforces strict allow-list and parameter constraints', () => {
  assert.ok(PIPELINE_ACTIONS.length >= 14);

  const badAction = validateActionParams('rm -rf /', {});
  assert.equal(badAction.ok, false);

  const badProfile = validateActionParams('check-budget', { profile: 'small; id' });
  assert.equal(badProfile.ok, false);

  const badDate = validateActionParams('download', { start: '2025-01-10', end: '2025-01-01' });
  assert.equal(badDate.ok, false);

  const badCountry = validateActionParams('burst', { country: 'UP; echo hi', event_code: '190', n: 500 });
  assert.equal(badCountry.ok, false);

  const badScenario = validateActionParams('exp4', { scenario: 'invalid_scenario' });
  assert.equal(badScenario.ok, false);

  const goodBurst = validateActionParams('burst', { country: 'us', event_code: '042', n: 1200 });
  assert.equal(goodBurst.ok, true);
  if (goodBurst.ok) {
    assert.equal(goodBurst.params.country, 'US');
    assert.equal(goodBurst.params.event_code, '042');
    assert.equal(goodBurst.params.n, 1200);
  }
});
