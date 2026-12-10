import React, { useEffect, useState } from 'react';
import type { ScoredTopic, WindowLen } from '../lib/analytics';
import type { PipelineMode } from '../lib/pipelineTopology';
import { COUNTRY_NAMES } from '../lib/seedData';

interface CountryDrilldownViewProps {
  mode: PipelineMode;
  country: string;
  windowLen: WindowLen;
  onCountryChange: (c: string) => void;
  onWindowChange: (w: WindowLen) => void;
}

interface CountryItem extends ScoredTopic {
  root_label: string;
}

const COUNTRY_OPTIONS = Object.entries(COUNTRY_NAMES);

export const CountryDrilldownView: React.FC<CountryDrilldownViewProps> = ({
  mode,
  country,
  windowLen,
  onCountryChange,
  onWindowChange,
}) => {
  const [items, setItems] = useState<CountryItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    setLoading(true);
    setErrorMsg(null);
    fetch(`/api/country/${encodeURIComponent(country)}?window=${windowLen}&mode=${mode}`)
      .then((r) => r.json())
      .then((data) => {
        if (!active) return;
        setItems(data.items ?? []);
        if (data.error) setErrorMsg(data.error);
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [country, windowLen, mode]);

  const totalEvents = items.reduce((s, r) => s + r.events, 0);
  const totalMentions = items.reduce((s, r) => s + r.mentions, 0);
  const weightedTone =
    totalEvents > 0 ? items.reduce((s, r) => s + r.avg_tone * r.events, 0) / totalEvents : 0;

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4 bg-white border border-slate-200 rounded-lg px-5 py-4">
        <div>
          <h2 className="text-base font-semibold text-slate-900">
            {COUNTRY_NAMES[country] ?? country}{' '}
            <span className="font-mono text-sm font-normal text-slate-500">({country})</span>
          </h2>
          <p className="text-xs text-slate-500 mt-0.5">
            Serving query: country_drilldown · {totalEvents.toLocaleString()} events · {totalMentions.toLocaleString()} mentions · avg tone{' '}
            {weightedTone.toFixed(2)}
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <label htmlFor="country-select" className="sr-only">
            Select country
          </label>
          <select
            id="country-select"
            value={country}
            onChange={(e) => onCountryChange(e.target.value)}
            className="px-3 py-1.5 text-xs font-medium bg-white border border-slate-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
          >
            {COUNTRY_OPTIONS.map(([code, name]) => (
              <option key={code} value={code}>
                {name} ({code})
              </option>
            ))}
            {!COUNTRY_NAMES[country] && <option value={country}>{country}</option>}
          </select>

          <div className="flex items-center gap-1 p-0.5 bg-slate-100 rounded-md">
            {(['15m', '1h', '24h'] as WindowLen[]).map((w) => (
              <button
                key={w}
                type="button"
                onClick={() => onWindowChange(w)}
                className={`px-3 py-1 text-xs font-medium rounded transition-colors whitespace-nowrap ${
                  windowLen === w ? 'bg-white text-slate-900 shadow-xs' : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {w}
              </button>
            ))}
          </div>
        </div>
      </div>

      <section className="bg-white border border-slate-200 rounded-lg overflow-hidden">
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-slate-200 text-xs font-medium text-slate-500 bg-slate-50/70">
                <th className="py-2.5 px-5">CAMEO root</th>
                <th className="py-2.5 px-4">Event code</th>
                <th className="py-2.5 px-4 text-right">Events</th>
                <th className="py-2.5 px-4 text-right">Mentions</th>
                <th className="py-2.5 px-4 text-right">Avg tone</th>
                <th className="py-2.5 px-4 text-right">Goldstein</th>
                <th className="py-2.5 px-5 text-right">Z-score</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 text-sm">
              {loading ? (
                <tr>
                  <td colSpan={7} className="py-8 px-5 text-center text-xs text-slate-500">
                    Loading country breakdown...
                  </td>
                </tr>
              ) : errorMsg ? (
                <tr>
                  <td colSpan={7} className="py-8 px-5 text-center text-xs text-amber-800 bg-amber-50/50">
                    {errorMsg}
                  </td>
                </tr>
              ) : items.length === 0 ? (
                <tr>
                  <td colSpan={7} className="py-8 px-5 text-center text-sm text-slate-500">
                    No events recorded for {country} in the {windowLen} window.
                  </td>
                </tr>
              ) : (
                items.map((row) => (
                  <tr key={`${row.event_root}-${row.event_code}`} className="hover:bg-slate-50">
                    <td className="py-2.5 px-5 font-medium text-slate-900">
                      {row.root_label}{' '}
                      <span className="ml-1.5 text-xs font-mono text-slate-400">{row.event_root}</span>
                    </td>
                    <td className="py-2.5 px-4 font-mono text-slate-700">{row.event_code}</td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums font-medium text-slate-900">
                      {row.events.toLocaleString()}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-600">
                      {row.mentions.toLocaleString()}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-600">
                      {row.avg_tone.toFixed(2)}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-600">
                      {row.avg_goldstein.toFixed(2)}
                    </td>
                    <td
                      className={`py-2.5 px-5 text-right font-mono tabular-nums font-semibold ${
                        row.is_burst ? 'text-red-700' : 'text-slate-800'
                      }`}
                    >
                      {row.z_score >= 0 ? `+${row.z_score.toFixed(2)}` : row.z_score.toFixed(2)}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
};
