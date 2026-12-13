import React, { useState } from 'react';
import type { RollingPoint } from '../lib/seedData';

interface RollingChartProps {
  series: RollingPoint[];
  windowLen: string;
}

export const RollingChart: React.FC<RollingChartProps> = ({ series, windowLen }) => {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  if (series.length === 0) {
    return (
      <div className="h-56 flex items-center justify-center text-sm text-slate-500">
        No rolling window observations available for {windowLen}.
      </div>
    );
  }

  const width = 760;
  const height = 210;
  const pad = { top: 18, right: 20, bottom: 28, left: 54 };
  const innerW = width - pad.left - pad.right;
  const innerH = height - pad.top - pad.bottom;

  const maxEvents = Math.max(...series.map((p) => p.events), 1);
  const yMax = Math.ceil((maxEvents * 1.12) / 100) * 100;

  const xAt = (i: number) => pad.left + (series.length === 1 ? innerW / 2 : (i / (series.length - 1)) * innerW);
  const yAt = (v: number) => pad.top + innerH - (v / yMax) * innerH;

  const linePath = series.map((p, i) => `${i === 0 ? 'M' : 'L'} ${xAt(i).toFixed(1)} ${yAt(p.events).toFixed(1)}`).join(' ');
  const areaPath = `${linePath} L ${xAt(series.length - 1).toFixed(1)} ${(pad.top + innerH).toFixed(1)} L ${xAt(0).toFixed(1)} ${(pad.top + innerH).toFixed(1)} Z`;

  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((f) => Math.round(yMax * f));
  const active = hoverIdx !== null ? series[hoverIdx] : series[series.length - 1];

  const formatTime = (iso?: string) => {
    if (!iso) return '--:--';
    const normalized = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}/.test(iso)
      ? `${iso.replace(' ', 'T')}Z`
      : iso;
    const d = new Date(normalized);
    if (Number.isNaN(d.getTime())) return '--:--';
    if (windowLen === '24h') {
      return d.toISOString().slice(5, 10);
    }
    return d.toISOString().slice(11, 16);
  };

  const activeEvents = Number.isFinite(Number(active?.events)) ? Number(active.events) : 0;
  const activeMentions = Number.isFinite(Number(active?.mentions)) ? Number(active.mentions) : 0;
  const activeTone = Number.isFinite(Number(active?.avg_tone)) ? Number(active.avg_tone) : 0;

  return (
    <div>
      <div className="flex flex-wrap items-baseline justify-between gap-4 mb-3">
        <div>
          <h3 className="text-sm font-semibold text-slate-900">Rolling event volume ({windowLen})</h3>
          <p className="text-xs text-slate-500 mt-0.5">
            Anchored to latest replay event time · UTC window start
          </p>
        </div>
        <div className="flex items-center gap-4 text-xs text-slate-600 font-mono tabular-nums">
          <span>{formatTime(active?.window_start)} UTC</span>
          <span aria-hidden="true" className="text-slate-300">·</span>
          <span className="text-slate-900 font-medium">{activeEvents.toLocaleString()} events</span>
          <span aria-hidden="true" className="text-slate-300">·</span>
          <span>{activeMentions.toLocaleString()} mentions</span>
          <span aria-hidden="true" className="text-slate-300">·</span>
          <span>tone {activeTone >= 0 ? `+${activeTone.toFixed(2)}` : activeTone.toFixed(2)}</span>
        </div>
      </div>

      <div className="w-full overflow-x-auto">
        <svg
          viewBox={`0 0 ${width} ${height}`}
          className="w-full h-52 select-none"
          role="img"
          aria-label={`Rolling ${windowLen} GDELT event volume trend`}
          onMouseLeave={() => setHoverIdx(null)}
        >
          <defs>
            <linearGradient id="gdeltAreaGrad" x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="#1D4ED8" stopOpacity="0.16" />
              <stop offset="100%" stopColor="#1D4ED8" stopOpacity="0.01" />
            </linearGradient>
          </defs>

          {yTicks.map((tick) => {
            const y = yAt(tick);
            return (
              <g key={tick}>
                <line x1={pad.left} y1={y} x2={width - pad.right} y2={y} stroke="#E2E8F0" strokeWidth="1" />
                <text
                  x={pad.left - 8}
                  y={y + 4}
                  textAnchor="end"
                  className="fill-slate-400 text-[10px] font-mono"
                >
                  {tick >= 1000 ? `${(tick / 1000).toFixed(tick % 1000 === 0 ? 0 : 1)}k` : tick}
                </text>
              </g>
            );
          })}

          <path d={areaPath} fill="url(#gdeltAreaGrad)" />
          <path d={linePath} fill="none" stroke="#1D4ED8" strokeWidth="2" strokeLinejoin="round" />

          {series.map((p, i) => {
            const x = xAt(i);
            const y = yAt(p.events);
            const isHovered = hoverIdx === i || (hoverIdx === null && i === series.length - 1);
            const showLabel = i === 0 || i === series.length - 1 || i % Math.max(1, Math.floor(series.length / 5)) === 0;
            return (
              <g key={`${p.window_start || 'pt'}-${i}`}>
                {isHovered && (
                  <line x1={x} y1={pad.top} x2={x} y2={pad.top + innerH} stroke="#94A3B8" strokeDasharray="3 3" strokeWidth="1" />
                )}
                <circle
                  cx={x}
                  cy={y}
                  r={isHovered ? 4 : 2.2}
                  fill={isHovered ? '#1D4ED8' : '#FFFFFF'}
                  stroke="#1D4ED8"
                  strokeWidth="1.75"
                />
                <rect
                  x={x - innerW / (series.length * 2)}
                  y={pad.top}
                  width={innerW / series.length}
                  height={innerH}
                  fill="transparent"
                  onMouseEnter={() => setHoverIdx(i)}
                />
                {showLabel && (
                  <text
                    x={x}
                    y={height - 8}
                    textAnchor="middle"
                    className="fill-slate-400 text-[10px] font-mono"
                  >
                    {formatTime(p.window_start)}
                  </text>
                )}
              </g>
            );
          })}
        </svg>
      </div>
    </div>
  );
};
