import React, { useState } from 'react';

interface AdrItem {
  id: string;
  filename: string;
  title: string;
  content: string;
}

interface ArchitectureViewProps {
  adrs: AdrItem[];
  queriesSql: string;
  architectureMd: string;
  pipelineConfig: Record<string, unknown>;
}

export const ArchitectureView: React.FC<ArchitectureViewProps> = ({
  adrs,
  queriesSql,
  architectureMd,
  pipelineConfig,
}) => {
  const tabs = [
    ...adrs.map((a) => ({ key: a.filename, label: `ADR-${a.id}` })),
    { key: 'architecture', label: 'Architecture' },
    { key: 'queries', label: 'ClickHouse SQL' },
    { key: 'pipeline', label: 'pipeline.yaml' },
  ];
  const [activeKey, setActiveKey] = useState(tabs[0]?.key ?? 'architecture');

  const activeAdr = adrs.find((a) => a.filename === activeKey);

  return (
    <div className="space-y-5">
      <div className="bg-white border border-slate-200 rounded-lg px-5 py-4 flex flex-wrap items-center justify-between gap-4">
        <div>
          <h2 className="text-base font-semibold text-slate-900">Architecture decisions & queries</h2>
          <p className="text-xs text-slate-500 mt-0.5">
            Loaded directly from docs/adr/, serving/clickhouse/queries.sql, and config/pipeline.yaml
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-1 p-0.5 bg-slate-100 rounded-md">
          {tabs.map((t) => (
            <button
              key={t.key}
              type="button"
              onClick={() => setActiveKey(t.key)}
              className={`px-3 py-1 text-xs font-medium rounded transition-colors whitespace-nowrap ${
                activeKey === t.key ? 'bg-white text-slate-900 shadow-xs' : 'text-slate-600 hover:text-slate-900'
              }`}
            >
              {t.label}
            </button>
          ))}
        </div>
      </div>

      <section className="bg-white border border-slate-200 rounded-lg p-6">
        {activeAdr ? (
          <div>
            <h3 className="text-base font-semibold text-slate-900 mb-1">{activeAdr.title}</h3>
            <p className="text-xs font-mono text-slate-400 mb-4">docs/adr/{activeAdr.filename}</p>
            <pre className="whitespace-pre-wrap font-sans text-sm leading-relaxed text-slate-700 bg-slate-50 border border-slate-200 rounded-md p-4 overflow-x-auto">
              {activeAdr.content}
            </pre>
          </div>
        ) : activeKey === 'architecture' ? (
          <div>
            <h3 className="text-base font-semibold text-slate-900 mb-1">Platform Architecture</h3>
            <p className="text-xs font-mono text-slate-400 mb-4">docs/architecture.md</p>
            <pre className="whitespace-pre-wrap font-sans text-sm leading-relaxed text-slate-700 bg-slate-50 border border-slate-200 rounded-md p-4 overflow-x-auto">
              {architectureMd}
            </pre>
          </div>
        ) : activeKey === 'queries' ? (
          <div>
            <h3 className="text-base font-semibold text-slate-900 mb-1">Serving Analytical Queries</h3>
            <p className="text-xs font-mono text-slate-400 mb-4">serving/clickhouse/queries.sql</p>
            <pre className="whitespace-pre font-mono text-xs leading-relaxed text-slate-800 bg-slate-50 border border-slate-200 rounded-md p-4 overflow-x-auto">
              {queriesSql}
            </pre>
          </div>
        ) : (
          <div>
            <h3 className="text-base font-semibold text-slate-900 mb-1">Central Pipeline Configuration</h3>
            <p className="text-xs font-mono text-slate-400 mb-4">config/pipeline.yaml</p>
            <pre className="whitespace-pre font-mono text-xs leading-relaxed text-slate-800 bg-slate-50 border border-slate-200 rounded-md p-4 overflow-x-auto">
              {JSON.stringify(pipelineConfig, null, 2)}
            </pre>
          </div>
        )}
      </section>
    </div>
  );
};
