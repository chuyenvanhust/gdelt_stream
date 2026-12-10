import React, { useCallback, useEffect, useState } from 'react';
import { Activity, GitBranch, Terminal, Globe, Sliders, FileText, Zap, Menu, X } from 'lucide-react';
import type { GeoConcentrationRow, ResourceProfile, ScoredTopic, WindowLen } from './lib/analytics';
import type { PipelineMode } from './lib/pipelineTopology';
import type { RollingPoint } from './lib/seedData';
import { NewsAttentionView } from './components/NewsAttentionView';
import { PipelineFlowView } from './components/PipelineFlowView';
import { PipelineRunnerView, type ModeStatusInfo } from './components/PipelineRunnerView';
import { CountryDrilldownView } from './components/CountryDrilldownView';
import { ResourceBudgetView } from './components/ResourceBudgetView';
import { ArchitectureView } from './components/ArchitectureView';
import { BurstModal } from './components/BurstModal';

type Section = 'news' | 'flow' | 'runner' | 'country' | 'budget' | 'docs';

interface AdrItem {
  id: string;
  filename: string;
  title: string;
  content: string;
}

const NAV_ITEMS: { id: Section; label: string; icon: React.ComponentType<{ className?: string }> }[] = [
  { id: 'news', label: 'News Attention', icon: Activity },
  { id: 'flow', label: 'Pipeline Flow', icon: GitBranch },
  { id: 'runner', label: 'Pipeline Runner', icon: Terminal },
  { id: 'country', label: 'Country Drilldown', icon: Globe },
  { id: 'budget', label: 'Resource Budget', icon: Sliders },
  { id: 'docs', label: 'Architecture & ADRs', icon: FileText },
];

export default function App() {
  const [section, setSection] = useState<Section>('news');
  const [mode, setMode] = useState<PipelineMode>('mock');
  const [modeStatus, setModeStatus] = useState<ModeStatusInfo | null>(null);
  const [liveError, setLiveError] = useState<string | null>(null);

  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const [windowLen, setWindowLen] = useState<WindowLen>('15m');
  const [selectedCountry, setSelectedCountry] = useState('UP');
  const [burstModalOpen, setBurstModalOpen] = useState(false);

  const [topics, setTopics] = useState<ScoredTopic[]>([]);
  const [totalEvents, setTotalEvents] = useState(0);
  const [burstCount, setBurstCount] = useState(0);
  const [geoItems, setGeoItems] = useState<(GeoConcentrationRow & { country_name?: string })[]>([]);
  const [hhiIndex, setHhiIndex] = useState(0);
  const [rollingSeries, setRollingSeries] = useState<RollingPoint[]>([]);
  const [loading, setLoading] = useState(true);

  const [profiles, setProfiles] = useState<Record<string, { profile: ResourceProfile }>>({});
  const [pipelineConfig, setPipelineConfig] = useState<Record<string, unknown>>({});
  const [adrs, setAdrs] = useState<AdrItem[]>([]);
  const [queriesSql, setQueriesSql] = useState('');
  const [architectureMd, setArchitectureMd] = useState('');

  const fetchModeStatus = useCallback(async () => {
    try {
      const res = await fetch('/api/mode-status');
      const data = (await res.json()) as ModeStatusInfo;
      setModeStatus(data);
    } catch {
      // ignore transient error
    }
  }, []);

  const fetchAnalytics = useCallback(
    async (w: WindowLen, currentMode: PipelineMode) => {
      setLoading(true);
      setLiveError(null);
      try {
        const [risingRes, geoRes, rollingRes] = await Promise.all([
          fetch(`/api/top-rising?window=${w}&min_events=10&limit=50&mode=${currentMode}`).then((r) => r.json()),
          fetch(`/api/geo-concentration?window=${w}&limit=15&mode=${currentMode}`).then((r) => r.json()),
          fetch(`/api/rolling?window=${w}&mode=${currentMode}`).then((r) => r.json()),
        ]);
        if (currentMode === 'live' && (risingRes.error || geoRes.error || rollingRes.error)) {
          setLiveError(risingRes.error ?? geoRes.error ?? rollingRes.error);
        }
        setTopics(risingRes.items ?? []);
        setTotalEvents(risingRes.total_events ?? 0);
        setBurstCount(risingRes.burst_count ?? 0);
        setGeoItems(geoRes.items ?? []);
        setHhiIndex(geoRes.hhi_index ?? 0);
        setRollingSeries(rollingRes.series ?? []);
      } finally {
        setLoading(false);
      }
    },
    [],
  );

  useEffect(() => {
    fetchAnalytics(windowLen, mode);
  }, [windowLen, mode, fetchAnalytics]);

  useEffect(() => {
    fetchModeStatus();
    Promise.all([
      fetch('/api/config').then((r) => r.json()),
      fetch('/api/docs').then((r) => r.json()),
    ]).then(([cfg, docs]) => {
      setProfiles(cfg.profiles ?? {});
      setPipelineConfig(cfg.pipeline ?? {});
      setAdrs(docs.adrs ?? []);
      setQueriesSql(docs.queriesSql ?? '');
      setArchitectureMd(docs.architectureMd ?? '');
    });
  }, [fetchModeStatus]);

  const handleInjectBurst = async (payload: { country: string; event_code: string; n: number }) => {
    const res = await fetch('/api/inject-burst', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...payload, mode }),
    });
    if (!res.ok) throw new Error('Burst injection failed');
    await fetchAnalytics(windowLen, mode);
    if (mode === 'live') {
      setSection('runner');
    } else {
      setSection('news');
    }
  };

  const handleResetDemo = async () => {
    await fetch('/api/reset-demo', { method: 'POST' });
    await fetchAnalytics(windowLen, mode);
  };

  const activeNav = NAV_ITEMS.find((n) => n.id === section);

  return (
    <div className="min-h-screen flex bg-[#F8FAFC] text-slate-900">
      {/* Desktop Sidebar */}
      <aside className="hidden lg:flex lg:flex-col w-60 shrink-0 bg-white border-r border-slate-200">
        <div className="h-14 flex items-center px-5 border-b border-slate-200">
          <span className="text-sm font-bold tracking-tight text-slate-900 whitespace-nowrap">
            GDELT Streaming
          </span>
        </div>

        <nav className="flex-1 p-3 space-y-1" aria-label="Primary navigation">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active = section === item.id;
            return (
              <button
                key={item.id}
                type="button"
                onClick={() => setSection(item.id)}
                className={`w-full flex items-center gap-2.5 px-3 py-2 text-sm font-medium rounded-md transition-colors whitespace-nowrap ${
                  active
                    ? 'bg-slate-100 text-slate-900'
                    : 'text-slate-600 hover:bg-slate-50 hover:text-slate-900'
                }`}
              >
                <Icon className="w-4 h-4 shrink-0" />
                <span>{item.label}</span>
              </button>
            );
          })}
        </nav>

        <div className="p-4 border-t border-slate-200 text-xs text-slate-500 space-y-1.5">
          <p className="font-medium text-slate-700">BDSP Topic 2</p>
          <p>Kafka · Spark · Iceberg · ClickHouse</p>
          <p className="font-mono text-[11px] text-slate-600">
            Mode:{' '}
            <span className={mode === 'live' ? 'text-emerald-700 font-semibold' : 'text-blue-700 font-semibold'}>
              {mode === 'live' ? 'Live' : 'Mock'}
            </span>
            {mode === 'live' && (
              <span className="text-slate-400">
                {' '}
                · {modeStatus?.clickhouse.reachable ? 'CH online' : 'CH offline'}
              </span>
            )}
          </p>
        </div>
      </aside>

      {/* Mobile Drawer */}
      {mobileNavOpen && (
        <div className="fixed inset-0 z-40 lg:hidden flex">
          <div className="w-60 bg-white border-r border-slate-200 flex flex-col shadow-xl">
            <div className="h-14 flex items-center justify-between px-4 border-b border-slate-200">
              <span className="text-sm font-bold tracking-tight text-slate-900">GDELT Streaming</span>
              <button
                type="button"
                onClick={() => setMobileNavOpen(false)}
                aria-label="Close navigation menu"
                className="p-1.5 text-slate-500 hover:text-slate-900"
              >
                <X className="w-4 h-4" />
              </button>
            </div>
            <nav className="p-3 space-y-1">
              {NAV_ITEMS.map((item) => {
                const Icon = item.icon;
                return (
                  <button
                    key={item.id}
                    type="button"
                    onClick={() => {
                      setSection(item.id);
                      setMobileNavOpen(false);
                    }}
                    className={`w-full flex items-center gap-2.5 px-3 py-2.5 text-sm font-medium rounded-md ${
                      section === item.id ? 'bg-slate-100 text-slate-900' : 'text-slate-600 hover:bg-slate-50'
                    }`}
                  >
                    <Icon className="w-4 h-4 shrink-0" />
                    <span>{item.label}</span>
                  </button>
                );
              })}
            </nav>
          </div>
          <button
            type="button"
            aria-label="Dismiss navigation backdrop"
            className="flex-1 bg-slate-900/30"
            onClick={() => setMobileNavOpen(false)}
          />
        </div>
      )}

      {/* Main Column */}
      <div className="flex-1 min-w-0 flex flex-col">
        <header className="h-14 bg-white border-b border-slate-200 px-4 lg:px-6 flex items-center justify-between gap-4 shrink-0">
          <div className="flex items-center gap-3 min-w-0">
            <button
              type="button"
              onClick={() => setMobileNavOpen(true)}
              aria-label="Open navigation menu"
              className="lg:hidden p-1.5 text-slate-600 hover:text-slate-900 rounded-md"
            >
              <Menu className="w-5 h-5" />
            </button>
            <div className="flex items-center gap-2 text-sm truncate">
              <span className="text-slate-400 hidden sm:inline">GDELT Platform</span>
              <span className="text-slate-300 hidden sm:inline" aria-hidden="true">/</span>
              <h1 className="font-semibold text-slate-900 truncate">{activeNav?.label}</h1>
            </div>
          </div>

          <div className="flex items-center gap-3 shrink-0">
            {/* Mock / Live Segmented Control */}
            <div
              role="group"
              aria-label="Execution mode"
              className="flex items-center gap-0.5 p-0.5 bg-slate-100 border border-slate-200 rounded-md"
            >
              <button
                type="button"
                onClick={() => setMode('mock')}
                className={`px-3 py-1 text-xs font-medium rounded transition-colors whitespace-nowrap ${
                  mode === 'mock'
                    ? 'bg-white text-slate-900 shadow-xs'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                Mock
              </button>
              <button
                type="button"
                onClick={() => setMode('live')}
                className={`px-3 py-1 text-xs font-medium rounded transition-colors whitespace-nowrap ${
                  mode === 'live'
                    ? 'bg-emerald-700 text-white shadow-xs'
                    : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                Live
              </button>
            </div>

            <button
              type="button"
              onClick={() => setBurstModalOpen(true)}
              className="inline-flex items-center gap-1.5 px-4 py-2 text-xs font-medium text-white bg-blue-700 rounded-md hover:bg-blue-800 transition-colors whitespace-nowrap shrink-0"
            >
              <Zap className="w-3.5 h-3.5" />
              Inject burst
            </button>
          </div>
        </header>

        <main className="flex-1 p-4 lg:p-6 max-w-[1320px] w-full mx-auto space-y-4">
          {mode === 'live' && liveError && (section === 'news' || section === 'country') && (
            <div className="bg-amber-50 border border-amber-200 rounded-lg px-4 py-3 text-xs text-amber-900 flex flex-wrap items-center justify-between gap-3">
              <span>
                <strong className="font-semibold">Live ClickHouse unavailable:</strong> {liveError}{' '}
                Switch to <strong className="font-semibold">Mock</strong> mode for local simulation or configure{' '}
                <code className="font-mono bg-amber-100 px-1 py-0.5 rounded">CLICKHOUSE_HOST</code> in{' '}
                <code className="font-mono">.env</code>.
              </span>
              <button
                type="button"
                onClick={() => setMode('mock')}
                className="px-2.5 py-1 text-xs font-medium bg-white border border-amber-300 rounded text-amber-900 hover:bg-amber-100 whitespace-nowrap"
              >
                Switch to Mock
              </button>
            </div>
          )}

          {section === 'news' && (
            <NewsAttentionView
              windowLen={windowLen}
              onWindowChange={setWindowLen}
              topics={topics}
              totalEvents={totalEvents}
              burstCount={burstCount}
              geoItems={geoItems}
              hhiIndex={hhiIndex}
              rollingSeries={rollingSeries}
              loading={loading}
              onSelectCountry={(c) => {
                setSelectedCountry(c);
                setSection('country');
              }}
              onResetDemo={handleResetDemo}
            />
          )}

          {section === 'flow' && <PipelineFlowView mode={mode} />}

          {section === 'runner' && (
            <PipelineRunnerView
              mode={mode}
              modeStatus={modeStatus}
              onRefreshModeStatus={fetchModeStatus}
              onPipelineMutated={() => fetchAnalytics(windowLen, mode)}
            />
          )}

          {section === 'country' && (
            <CountryDrilldownView
              mode={mode}
              country={selectedCountry}
              windowLen={windowLen}
              onCountryChange={setSelectedCountry}
              onWindowChange={setWindowLen}
            />
          )}

          {section === 'budget' && <ResourceBudgetView profiles={profiles} />}

          {section === 'docs' && (
            <ArchitectureView
              adrs={adrs}
              queriesSql={queriesSql}
              architectureMd={architectureMd}
              pipelineConfig={pipelineConfig}
            />
          )}
        </main>
      </div>

      <BurstModal
        open={burstModalOpen}
        onClose={() => setBurstModalOpen(false)}
        onSubmit={handleInjectBurst}
      />
    </div>
  );
}
