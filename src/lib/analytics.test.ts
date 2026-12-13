import test from 'node:test';
import assert from 'node:assert/strict';
import {
  slotForUtc,
  scoreBurst,
  computeGeoConcentration,
  evaluateResourceBudget,
  type GoldEventRow,
  type ResourceProfile,
} from './analytics';

test('slotForUtc matches Spark and ClickHouse Monday=0 15m grid', () => {
  assert.equal(slotForUtc('2025-01-06T00:00:00Z'), 0);
  assert.equal(slotForUtc('2025-01-06T00:14:59Z'), 0);
  assert.equal(slotForUtc('2025-01-06T00:15:00Z'), 1);
  assert.equal(slotForUtc('2025-01-12T23:45:00Z'), 671);
});

test('slotForUtc parses ClickHouse space-separated timestamps as UTC', () => {
  assert.equal(slotForUtc('2025-01-06 00:00:00'), 0);
  assert.equal(slotForUtc('2025-01-06 12:00:00'), 48);
  assert.equal(slotForUtc('2025-01-12 23:45:00'), 671);
  assert.equal(slotForUtc('2025-01-06T12:00:00'), 48);
});

test('scoreBurst applies Poisson std floor and burst thresholds', () => {
  const coldStart = scoreBurst(50, 0, 0, 3.0, 20);
  assert.equal(coldStart.baseline_std, 1);
  assert.equal(coldStart.z_score, 50);
  assert.equal(coldStart.is_burst, true);

  const normal = scoreBurst(12, 10, 2, 3.0, 20);
  assert.equal(normal.baseline_std, 3.16);
  assert.equal(normal.is_burst, false);
});

test('computeGeoConcentration calculates shares and HHI accurately', () => {
  const rows: GoldEventRow[] = [
    {
      window_len: '15m',
      window_start: '2025-01-06T12:00:00Z',
      window_end: '2025-01-06T12:15:00Z',
      country: 'US',
      event_root: '04',
      event_code: '040',
      events: 50,
      mentions: 200,
      articles: 80,
      avg_tone: -1.2,
      avg_goldstein: 1.5,
      baseline_mean: 40,
      baseline_std: 5,
    },
    {
      window_len: '15m',
      window_start: '2025-01-06T12:00:00Z',
      window_end: '2025-01-06T12:15:00Z',
      country: 'UP',
      event_root: '19',
      event_code: '190',
      events: 50,
      mentions: 300,
      articles: 120,
      avg_tone: -4.5,
      avg_goldstein: -7.0,
      baseline_mean: 10,
      baseline_std: 2,
    },
  ];
  const geo = computeGeoConcentration(rows, 10);
  assert.equal(geo.length, 2);
  assert.equal(geo[0].event_share, 0.5);
  assert.equal(geo[0].hhi_index, 0.5);
});

test('evaluateResourceBudget flags over-budget profiles accurately', () => {
  const profile: ResourceProfile = {
    cluster: { cpu: 10, mem_gb: 20, headroom_pct: 20 },
    allocation: { kafka: { cpu: 2, mem_gb: 4 } },
    jobs: {
      silver: { driver: { cores: 1, mem_gb: 1 }, executor: { instances: 2, cores: 2, mem_gb: 3, overhead_gb: 0.5 } },
    },
  };
  const ok = evaluateResourceBudget(profile);
  assert.equal(ok.usableCpu, 8);
  assert.equal(ok.usableMemGb, 16);
  assert.equal(ok.totalCpu, 7);
  assert.equal(ok.totalMemGb, 12);
  assert.equal(ok.withinBudget, true);

  profile.jobs.silver.executor.instances = 4;
  const over = evaluateResourceBudget(profile);
  assert.equal(over.withinBudget, false);
});
