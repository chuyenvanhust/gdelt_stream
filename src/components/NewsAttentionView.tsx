import React, { useMemo, useState } from 'react';
import { Search, RotateCcw } from 'lucide-react';
import type { GeoConcentrationRow, ScoredTopic, WindowLen } from '../lib/analytics';
import type { RollingPoint } from '../lib/seedData';
import { CAMEO_ROOT_LABELS, COUNTRY_NAMES } from '../lib/seedData';
import { RollingChart } from './RollingChart';

interface NewsAttentionViewProps {
  windowLen: WindowLen;
  onWindowChange: (w: WindowLen) => void;
  topics: ScoredTopic[];
  totalEvents: number;
  burstCount: number;
  geoItems: (GeoConcentrationRow & { country_name?: string })[];
  hhiIndex: number;
  rollingSeries: RollingPoint[];
  loading: boolean;
  onSelectCountry: (country: string) => void;
  onResetDemo: () => void;
}

export const NewsAttentionView: React.FC<NewsAttentionViewProps> = ({
  windowLen,
  onWindowChange,
  topics,
  totalEvents,
  burstCount,
  geoItems,
  hhiIndex,
  rollingSeries,
  loading,
  onSelectCountry,
  onResetDemo,
}) => {
  const [search, setSearch] = useState('');
  const [burstOnly, setBurstOnly] = useState(false);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return topics.filter((t) => {
      if (burstOnly && !t.is_burst) return false;
      if (!q) return true;
      const countryName = (COUNTRY_NAMES[t.country] ?? '').toLowerCase();
      const rootLabel = (CAMEO_ROOT_LABELS[t.event_root] ?? '').toLowerCase();
      return (
        t.country.toLowerCase().includes(q) ||
        countryName.includes(q) ||
        t.event_code.includes(q) ||
        t.event_root.includes(q) ||
        rootLabel.includes(q)
      );
    });
  }, [topics, search, burstOnly]);

  const topTopic = topics[0];

  return (
    <div className="space-y-6">
      {/* KPI Strip */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        <div className="bg-white border border-slate-200 rounded-lg p-4">
          <p className="text-xs text-slate-500">Window events ({windowLen})</p>
          <p className="mt-1.5 text-2xl font-semibold text-slate-900 font-mono tabular-nums">
            {totalEvents.toLocaleString()}
          </p>
          <p className="mt-1 text-xs text-slate-500">Deduplicated on GLOBALEVENTID</p>
        </div>

        <div className="bg-white border border-slate-200 rounded-lg p-4">
          <p className="text-xs text-slate-500">Active bursts (z ≥ 3.0)</p>
          <p className="mt-1.5 text-2xl font-semibold text-slate-900 font-mono tabular-nums">
            {burstCount}
          </p>
          <p className="mt-1 text-xs text-slate-500">
            Min threshold 20 events · Poisson floor
          </p>
        </div>

        <div className="bg-white border border-slate-200 rounded-lg p-4">
          <p className="text-xs text-slate-500">Peak z-score topic</p>
          <p className="mt-1.5 text-2xl font-semibold text-slate-900 font-mono tabular-nums">
            {topTopic ? `${topTopic.z_score.toFixed(1)}σ` : '—'}
          </p>
          <p className="mt-1 text-xs text-slate-500 truncate">
            {topTopic
              ? `${COUNTRY_NAMES[topTopic.country] ?? topTopic.country} · code ${topTopic.event_code}`
              : 'Waiting for window rows'}
          </p>
        </div>

        <div className="bg-white border border-slate-200 rounded-lg p-4">
          <p className="text-xs text-slate-500">Geo concentration (HHI)</p>
          <p className="mt-1.5 text-2xl font-semibold text-slate-900 font-mono tabular-nums">
            {hhiIndex.toFixed(4)}
          </p>
          <p className="mt-1 text-xs text-slate-500">
            {geoItems[0]
              ? `Top share: ${geoItems[0].country} (${(geoItems[0].event_share * 100).toFixed(1)}%)`
              : 'Computed over latest window'}
          </p>
        </div>
      </div>

      {/* Primary Focal Anchor: Top Rising Topics Table */}
      <section className="bg-white border border-slate-200 rounded-lg">
        <div className="flex flex-col lg:flex-row lg:items-center justify-between gap-3 px-5 py-4 border-b border-slate-200">
          <div>
            <h2 className="text-base font-semibold text-slate-900">Top rising topics</h2>
            <p className="text-xs text-slate-500 mt-0.5">
              Serving query: top_rising_topics · Click a country to open drilldown
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-3">
            <div className="relative">
              <Search className="w-3.5 h-3.5 text-slate-400 absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none" />
              <input
                type="search"
                value={search}
                onChange={(e) => setSearch(e.target.value)}
                placeholder="Filter country or code"
                aria-label="Filter topics by country or CAMEO code"
                className="pl-8 pr-3 py-1.5 text-xs bg-white border border-slate-300 rounded-md w-48 focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
              />
            </div>

            <div className="flex items-center gap-1 p-0.5 bg-slate-100 rounded-md" role="group" aria-label="Window duration">
              {(['15m', '1h', '24h'] as WindowLen[]).map((w) => (
                <button
                  key={w}
                  type="button"
                  onClick={() => onWindowChange(w)}
                  className={`px-3 py-1 text-xs font-medium rounded transition-colors whitespace-nowrap ${
                    windowLen === w
                      ? 'bg-white text-slate-900 shadow-xs'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {w}
                </button>
              ))}
            </div>

            <button
              type="button"
              onClick={() => setBurstOnly((v) => !v)}
              className={`px-3 py-1.5 text-xs font-medium rounded-md border transition-colors whitespace-nowrap ${
                burstOnly
                  ? 'bg-red-50 border-red-200 text-red-700'
                  : 'bg-white border-slate-300 text-slate-700 hover:bg-slate-50'
              }`}
            >
              {burstOnly ? 'Bursts only' : 'All topics'}
            </button>

            <button
              type="button"
              onClick={onResetDemo}
              title="Reset injected bursts"
              className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium text-slate-600 bg-white border border-slate-300 rounded-md hover:bg-slate-50 transition-colors whitespace-nowrap"
            >
              <RotateCcw className="w-3.5 h-3.5" />
              Reset
            </button>
          </div>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-slate-200 text-xs font-medium text-slate-500 bg-slate-50/70">
                <th className="py-2.5 px-5">Country</th>
                <th className="py-2.5 px-4">CAMEO category</th>
                <th className="py-2.5 px-4 text-right">Events</th>
                <th className="py-2.5 px-4 text-right">Baseline mean</th>
                <th className="py-2.5 px-4 text-right">Z-score</th>
                <th className="py-2.5 px-4 text-right">Ratio</th>
                <th className="py-2.5 px-4 text-right">Avg tone</th>
                <th className="py-2.5 px-5 text-right">State</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 text-sm">
              {loading ? (
                Array.from({ length: 5 }).map((_, idx) => (
                  <tr key={idx}>
                    <td colSpan={8} className="py-3 px-5">
                      <div className="h-4 bg-slate-100 rounded animate-pulse" />
                    </td>
                  </tr>
                ))
              ) : filtered.length === 0 ? (
                <tr>
                  <td colSpan={8} className="py-10 px-5 text-center text-sm text-slate-500">
                    No matching topics for the current filter. Clear search or switch window size.
                  </td>
                </tr>
              ) : (
                filtered.map((row) => (
                  <tr
                    key={`${row.window_len}-${row.country}-${row.event_code}`}
                    className="hover:bg-slate-50/90 transition-colors"
                  >
                    <td className="py-2.5 px-5 whitespace-nowrap">
                      <button
                        type="button"
                        onClick={() => onSelectCountry(row.country)}
                        className="text-left group focus:outline-none"
                      >
                        <span className="font-medium text-slate-900 group-hover:text-blue-700 group-hover:underline">
                          {COUNTRY_NAMES[row.country] ?? row.country}
                        </span>
                        <span className="ml-2 text-xs font-mono text-slate-400">{row.country}</span>
                      </button>
                    </td>
                    <td className="py-2.5 px-4 whitespace-nowrap">
                      <span className="text-slate-800">{CAMEO_ROOT_LABELS[row.event_root] ?? `Root ${row.event_root}`}</span>
                      <span className="ml-2 text-xs font-mono text-slate-400">
                        {row.event_root} / {row.event_code}
                      </span>
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums font-medium text-slate-900">
                      {row.events.toLocaleString()}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-600">
                      {row.baseline_mean.toFixed(1)}
                    </td>
                    <td
                      className={`py-2.5 px-4 text-right font-mono tabular-nums font-semibold ${
                        row.is_burst ? 'text-red-700' : 'text-slate-800'
                      }`}
                    >
                      {row.z_score >= 0 ? `+${row.z_score.toFixed(2)}` : row.z_score.toFixed(2)}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-700">
                      {row.ratio.toFixed(2)}x
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-600">
                      {row.avg_tone >= 0 ? `+${row.avg_tone.toFixed(1)}` : row.avg_tone.toFixed(1)}
                    </td>
                    <td className="py-2.5 px-5 text-right whitespace-nowrap text-xs font-medium">
                      {row.is_burst ? (
                        <span className="text-red-700">Burst alert</span>
                      ) : row.z_score >= 2.0 ? (
                        <span className="text-amber-700">Elevated</span>
                      ) : (
                        <span className="text-slate-500">Nominal</span>
                      )}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>

      {/* Secondary Row: Rolling Chart + Geographic Concentration */}
      <div className="grid grid-cols-1 xl:grid-cols-3 gap-6">
        <section className="xl:col-span-2 bg-white border border-slate-200 rounded-lg p-5">
          <RollingChart series={rollingSeries} windowLen={windowLen} />
        </section>

        <section className="bg-white border border-slate-200 rounded-lg p-5">
          <div className="flex items-baseline justify-between mb-4">
            <div>
              <h3 className="text-sm font-semibold text-slate-900">Geographic concentration</h3>
              <p className="text-xs text-slate-500 mt-0.5">Top country share · HHI {hhiIndex.toFixed(4)}</p>
            </div>
          </div>

          <div className="space-y-3">
            {geoItems.slice(0, 8).map((g) => (
              <div key={g.country} className="space-y-1">
                <div className="flex items-center justify-between text-xs">
                  <button
                    type="button"
                    onClick={() => onSelectCountry(g.country)}
                    className="font-medium text-slate-800 hover:text-blue-700 hover:underline"
                  >
                    {g.country_name ?? g.country}{' '}
                    <span className="font-mono text-slate-400">{g.country}</span>
                  </button>
                  <span className="font-mono tabular-nums text-slate-600">
                    {g.events.toLocaleString()} · {(g.event_share * 100).toFixed(1)}%
                  </span>
                </div>
                <div className="h-1.5 w-full bg-slate-100 rounded-full overflow-hidden">
                  <div
                    className="h-full bg-blue-700 rounded-full"
                    style={{ width: `${Math.min(100, g.event_share * 100 * 2.2)}%` }}
                  />
                </div>
              </div>
            ))}
          </div>
        </section>
      </div>
    </div>
  );
};
