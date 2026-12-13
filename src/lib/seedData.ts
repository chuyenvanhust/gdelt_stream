import type { GoldEventRow, WindowLen } from './analytics';

export const CAMEO_ROOT_LABELS: Record<string, string> = {
  '01': 'Make Public Statement',
  '02': 'Appeal',
  '03': 'Express Intent to Cooperate',
  '04': 'Consult',
  '05': 'Engage in Diplomatic Cooperation',
  '07': 'Provide Aid',
  '10': 'Demand',
  '11': 'Disapprove',
  '12': 'Reject',
  '13': 'Threaten',
  '14': 'Protest',
  '17': 'Coerce',
  '18': 'Assault',
  '19': 'Fight',
};

export const COUNTRY_NAMES: Record<string, string> = {
  US: 'United States',
  UP: 'Ukraine',
  UK: 'United Kingdom',
  CH: 'China',
  RS: 'Russia',
  IS: 'Israel',
  GM: 'Germany',
  FR: 'France',
  IN: 'India',
  JA: 'Japan',
  TU: 'Turkey',
  BR: 'Brazil',
};

interface SeedSpec {
  country: string;
  event_root: string;
  event_code: string;
  events15m: number;
  baseMean15m: number;
  baseStd15m: number;
  mentionsPerEvent: number;
  articlesPerEvent: number;
  avg_tone: number;
  avg_goldstein: number;
}

const BASE_SEEDS: SeedSpec[] = [
  { country: 'UP', event_root: '19', event_code: '190', events15m: 148, baseMean15m: 41.2, baseStd15m: 8.4, mentionsPerEvent: 6.4, articlesPerEvent: 4.1, avg_tone: -5.4, avg_goldstein: -8.2 },
  { country: 'US', event_root: '04', event_code: '042', events15m: 264, baseMean15m: 215.0, baseStd15m: 24.5, mentionsPerEvent: 5.1, articlesPerEvent: 3.3, avg_tone: -0.8, avg_goldstein: 1.9 },
  { country: 'IS', event_root: '19', event_code: '193', events15m: 112, baseMean15m: 38.6, baseStd15m: 7.9, mentionsPerEvent: 7.2, articlesPerEvent: 4.8, avg_tone: -6.1, avg_goldstein: -9.1 },
  { country: 'FR', event_root: '14', event_code: '141', events15m: 84, baseMean15m: 26.4, baseStd15m: 6.1, mentionsPerEvent: 4.9, articlesPerEvent: 3.1, avg_tone: -3.7, avg_goldstein: -5.4 },
  { country: 'CH', event_root: '03', event_code: '031', events15m: 129, baseMean15m: 98.0, baseStd15m: 14.0, mentionsPerEvent: 4.3, articlesPerEvent: 2.9, avg_tone: 0.9, avg_goldstein: 4.2 },
  { country: 'RS', event_root: '13', event_code: '138', events15m: 96, baseMean15m: 44.5, baseStd15m: 9.2, mentionsPerEvent: 5.8, articlesPerEvent: 3.6, avg_tone: -4.9, avg_goldstein: -6.8 },
  { country: 'UK', event_root: '01', event_code: '010', events15m: 142, baseMean15m: 136.0, baseStd15m: 16.5, mentionsPerEvent: 3.9, articlesPerEvent: 2.7, avg_tone: -0.4, avg_goldstein: 0.4 },
  { country: 'GM', event_root: '05', event_code: '051', events15m: 74, baseMean15m: 58.2, baseStd15m: 9.8, mentionsPerEvent: 4.1, articlesPerEvent: 2.8, avg_tone: 1.6, avg_goldstein: 3.8 },
  { country: 'IN', event_root: '07', event_code: '071', events15m: 91, baseMean15m: 72.0, baseStd15m: 11.4, mentionsPerEvent: 4.6, articlesPerEvent: 3.2, avg_tone: 1.2, avg_goldstein: 5.1 },
  { country: 'JA', event_root: '04', event_code: '046', events15m: 63, baseMean15m: 49.0, baseStd15m: 8.5, mentionsPerEvent: 3.8, articlesPerEvent: 2.5, avg_tone: 0.7, avg_goldstein: 2.6 },
  { country: 'TU', event_root: '11', event_code: '112', events15m: 58, baseMean15m: 31.0, baseStd15m: 6.4, mentionsPerEvent: 4.5, articlesPerEvent: 2.9, avg_tone: -2.8, avg_goldstein: -2.5 },
  { country: 'US', event_root: '14', event_code: '145', events15m: 67, baseMean15m: 28.0, baseStd15m: 7.2, mentionsPerEvent: 5.4, articlesPerEvent: 3.4, avg_tone: -4.2, avg_goldstein: -6.1 },
  { country: 'BR', event_root: '02', event_code: '020', events15m: 48, baseMean15m: 45.0, baseStd15m: 7.1, mentionsPerEvent: 3.6, articlesPerEvent: 2.4, avg_tone: 0.3, avg_goldstein: 2.9 },
  { country: 'UP', event_root: '07', event_code: '072', events15m: 52, baseMean15m: 22.0, baseStd15m: 5.3, mentionsPerEvent: 6.1, articlesPerEvent: 3.9, avg_tone: 0.6, avg_goldstein: 6.4 },
];

const SCALE: Record<WindowLen, { mult: number; start: string; end: string }> = {
  '15m': { mult: 1, start: '2025-01-06T12:00:00Z', end: '2025-01-06T12:15:00Z' },
  '1h': { mult: 3.8, start: '2025-01-06T11:15:00Z', end: '2025-01-06T12:15:00Z' },
  '24h': { mult: 74, start: '2025-01-05T12:15:00Z', end: '2025-01-06T12:15:00Z' },
};

export function buildInitialGoldRows(): GoldEventRow[] {
  const rows: GoldEventRow[] = [];
  (['15m', '1h', '24h'] as WindowLen[]).forEach((win) => {
    const { mult, start, end } = SCALE[win];
    BASE_SEEDS.forEach((s) => {
      const events = Math.round(s.events15m * mult);
      rows.push({
        window_len: win,
        window_start: start,
        window_end: end,
        country: s.country,
        event_root: s.event_root,
        event_code: s.event_code,
        events,
        mentions: Math.round(events * s.mentionsPerEvent),
        articles: Math.round(events * s.articlesPerEvent),
        avg_tone: s.avg_tone,
        avg_goldstein: s.avg_goldstein,
        baseline_mean: Number((s.baseMean15m * mult).toFixed(1)),
        baseline_std: Number((s.baseStd15m * Math.sqrt(mult)).toFixed(2)),
      });
    });
  });
  return rows;
}

export interface RollingPoint {
  window_start: string;
  events: number;
  mentions: number;
  articles: number;
  avg_tone: number;
}

export function buildRollingSeries(win: WindowLen, latestEvents?: number): RollingPoint[] {
  const stepMs = win === '15m' ? 15 * 60_000 : win === '1h' ? 60 * 60_000 : 24 * 60 * 60_000;
  const count = win === '24h' ? 10 : 16;
  const latest = new Date(SCALE[win].start).getTime();
  const baseVol = win === '15m' ? 1320 : win === '1h' ? 5000 : 98000;
  const points: RollingPoint[] = [];

  for (let i = count - 1; i >= 0; i--) {
    const ts = new Date(latest - i * stepMs).toISOString();
    const wave = Math.sin((count - i) * 0.65) * 0.12 + Math.cos((count - i) * 0.35) * 0.07;
    const isLatest = i === 0;
    const events = isLatest && latestEvents !== undefined ? latestEvents : Math.round(baseVol * (1 + wave));
    points.push({
      window_start: ts,
      events,
      mentions: Math.round(events * 5.1),
      articles: Math.round(events * 3.3),
      avg_tone: Number((-1.6 + Math.sin(i * 0.5) * 0.9).toFixed(2)),
    });
  }
  return points;
}
