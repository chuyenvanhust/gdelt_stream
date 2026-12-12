export type WindowLen = '15m' | '1h' | '24h';

export interface GoldEventRow {
  window_len: WindowLen;
  window_start: string;
  window_end: string;
  country: string;
  event_root: string;
  event_code: string;
  events: number;
  mentions: number;
  articles: number;
  avg_tone: number;
  avg_goldstein: number;
  baseline_mean: number;
  baseline_std: number;
}

export interface ScoredTopic extends GoldEventRow {
  slot: number;
  z_score: number;
  ratio: number;
  abs_increase: number;
  is_burst: boolean;
}

export interface GeoConcentrationRow {
  country: string;
  events: number;
  mentions: number;
  event_share: number;
  hhi_index: number;
}

export interface ResourceAllocation {
  cpu: number;
  mem_gb: number;
}

export interface SparkJobProfile {
  driver: { cores: number; mem_gb: number };
  executor: { instances: number; cores: number; mem_gb: number; overhead_gb: number };
}

export interface ResourceProfile {
  cluster: { cpu: number; mem_gb: number; headroom_pct: number };
  allocation: Record<string, ResourceAllocation>;
  jobs: Record<string, SparkJobProfile>;
}

export interface BudgetRow {
  component: string;
  kind: 'infra' | 'spark';
  cpu: number;
  mem_gb: number;
}

export interface BudgetSummary {
  rows: BudgetRow[];
  totalCpu: number;
  totalMemGb: number;
  usableCpu: number;
  usableMemGb: number;
  cpuPct: number;
  memPct: number;
  withinBudget: boolean;
}

/**
 * Parse Date or ISO/ClickHouse timestamp string as UTC (treats bare "YYYY-MM-DD HH:mm:ss" as UTC).
 */
function parseUtcDate(ts: Date | string): Date {
  if (ts instanceof Date) return ts;
  const trimmed = ts.trim();
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$/.test(trimmed)) {
    return new Date(`${trimmed.replace(' ', 'T')}Z`);
  }
  if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?$/.test(trimmed)) {
    return new Date(`${trimmed}Z`);
  }
  return new Date(trimmed);
}

/**
 * Week-position slot (Monday = 0, UTC) on an N-minute grid (default 15m -> 0..671).
 * Matches streaming/transforms.py:slot_expr and ClickHouse MATERIALIZED column.
 */
export function slotForUtc(ts: Date | string, slotMinutes = 15): number {
  const d = parseUtcDate(ts);
  const mondayZeroDow = (d.getUTCDay() + 6) % 7;
  const perHour = Math.floor(60 / slotMinutes);
  return mondayZeroDow * 24 * perHour + d.getUTCHours() * perHour + Math.floor(d.getUTCMinutes() / slotMinutes);
}

/**
 * Burst scoring formula identical to streaming/burst.py and serving/clickhouse/queries.sql.
 */
export function scoreBurst(
  events: number,
  baselineMean: number,
  baselineStd: number,
  zThreshold = 3.0,
  minEvents = 20,
) {
  const mean = Math.max(0, baselineMean || 0);
  const std = Math.max(baselineStd || 0, Math.sqrt(mean), 1.0);
  const z_score = (events - mean) / std;
  const ratio = (events + 1) / (mean + 1);
  const abs_increase = events - mean;
  const is_burst = z_score >= zThreshold && events >= minEvents;
  return {
    baseline_mean: Number(mean.toFixed(2)),
    baseline_std: Number(std.toFixed(2)),
    z_score: Number(z_score.toFixed(2)),
    ratio: Number(ratio.toFixed(2)),
    abs_increase: Number(abs_increase.toFixed(1)),
    is_burst,
  };
}

export function scoreTopicRow(row: GoldEventRow, zThreshold = 3.0, minEvents = 20): ScoredTopic {
  const scored = scoreBurst(row.events, row.baseline_mean, row.baseline_std, zThreshold, minEvents);
  return {
    ...row,
    slot: slotForUtc(row.window_start),
    z_score: scored.z_score,
    ratio: scored.ratio,
    abs_increase: scored.abs_increase,
    is_burst: scored.is_burst,
  };
}

export function computeGeoConcentration(rows: GoldEventRow[], limit = 20): GeoConcentrationRow[] {
  const byCountry = new Map<string, { events: number; mentions: number }>();
  for (const r of rows) {
    const cur = byCountry.get(r.country) ?? { events: 0, mentions: 0 };
    cur.events += r.events;
    cur.mentions += r.mentions;
    byCountry.set(r.country, cur);
  }
  const totalEvents = Array.from(byCountry.values()).reduce((acc, v) => acc + v.events, 0);
  if (totalEvents === 0) return [];

  let hhi = 0;
  for (const v of byCountry.values()) {
    const share = v.events / totalEvents;
    hhi += share * share;
  }
  const roundedHhi = Number(hhi.toFixed(4));

  return Array.from(byCountry.entries())
    .map(([country, v]) => ({
      country,
      events: v.events,
      mentions: v.mentions,
      event_share: Number((v.events / totalEvents).toFixed(4)),
      hhi_index: roundedHhi,
    }))
    .sort((a, b) => b.events - a.events)
    .slice(0, limit);
}

/**
 * Resource budget verification identical to scripts/check_budget.py.
 */
export function evaluateResourceBudget(profile: ResourceProfile): BudgetSummary {
  const rows: BudgetRow[] = [];
  for (const [name, alloc] of Object.entries(profile.allocation)) {
    rows.push({
      component: name,
      kind: 'infra',
      cpu: Number(alloc.cpu),
      mem_gb: Number(alloc.mem_gb),
    });
  }
  for (const [job, spec] of Object.entries(profile.jobs)) {
    const ex = spec.executor;
    const dr = spec.driver;
    rows.push({
      component: `spark:${job}`,
      kind: 'spark',
      cpu: Number((ex.instances * ex.cores + dr.cores).toFixed(2)),
      mem_gb: Number((ex.instances * (ex.mem_gb + ex.overhead_gb) + dr.mem_gb).toFixed(2)),
    });
  }
  const totalCpu = Number(rows.reduce((s, r) => s + r.cpu, 0).toFixed(2));
  const totalMemGb = Number(rows.reduce((s, r) => s + r.mem_gb, 0).toFixed(2));
  const factor = 1 - profile.cluster.headroom_pct / 100;
  const usableCpu = Number((profile.cluster.cpu * factor).toFixed(2));
  const usableMemGb = Number((profile.cluster.mem_gb * factor).toFixed(2));
  return {
    rows,
    totalCpu,
    totalMemGb,
    usableCpu,
    usableMemGb,
    cpuPct: usableCpu > 0 ? Number(((totalCpu / usableCpu) * 100).toFixed(1)) : 0,
    memPct: usableMemGb > 0 ? Number(((totalMemGb / usableMemGb) * 100).toFixed(1)) : 0,
    withinBudget: totalCpu <= usableCpu && totalMemGb <= usableMemGb,
  };
}
