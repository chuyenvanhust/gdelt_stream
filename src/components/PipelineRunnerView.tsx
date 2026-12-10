import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { Play, Square, Terminal, CheckCircle2, XCircle, Clock, RefreshCw } from 'lucide-react';
import type { ActionPhase, PipelineActionDef, PipelineMode } from '../lib/pipelineTopology';

export interface ModeStatusInfo {
  clickhouse: {
    configured: boolean;
    host: string | null;
    reachable: boolean;
    error: string | null;
  };
  tools: {
    python3: boolean;
    kubectl: boolean;
    sparkSubmit: boolean;
    clickhouseClient: boolean;
  };
}

interface PipelineJob {
  id: string;
  actionId: string;
  label: string;
  mode: PipelineMode;
  commandDisplay: string;
  status: 'running' | 'succeeded' | 'failed' | 'stopped';
  startedAt: string;
  finishedAt: string | null;
  exitCode: number | null;
  outputLines: string[];
}

interface PipelineRunnerViewProps {
  mode: PipelineMode;
  modeStatus: ModeStatusInfo | null;
  onRefreshModeStatus: () => void;
  onPipelineMutated: () => void;
}

const PHASES: { id: ActionPhase; title: string; subtitle: string }[] = [
  { id: 'setup', title: '1. Cluster & Schema', subtitle: 'Budget check, K8s stack, ClickHouse & Iceberg DDL' },
  { id: 'ingestion', title: '2. Ingestion & Baseline', subtitle: 'GDELT download, Silver backfill, 7-day slot baseline' },
  { id: 'streaming', title: '3. Streaming & Demo', subtitle: 'Deploy/stop Spark jobs, replay stream, burst spike' },
  { id: 'verification', title: '4. Verify & Experiments', subtitle: 'E2E canary probe, consistency audit, exp1 & chaos exp4' },
];

export const PipelineRunnerView: React.FC<PipelineRunnerViewProps> = ({
  mode,
  modeStatus,
  onRefreshModeStatus,
  onPipelineMutated,
}) => {
  const [actions, setActions] = useState<PipelineActionDef[]>([]);
  const [jobs, setJobs] = useState<PipelineJob[]>([]);
  const [activePhase, setActivePhase] = useState<ActionPhase>('streaming');
  const [paramState, setParamState] = useState<Record<string, Record<string, string | number>>>({});
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [errorBanner, setErrorBanner] = useState<string | null>(null);
  const [submittingId, setSubmittingId] = useState<string | null>(null);

  const loadActionsAndJobs = useCallback(async () => {
    try {
      const res = await fetch('/api/pipeline/actions');
      const data = await res.json();
      const loadedActions: PipelineActionDef[] = data.actions ?? [];
      setActions(loadedActions);
      setJobs(data.jobs ?? []);
      setParamState((prev) => {
        if (Object.keys(prev).length > 0) return prev;
        const init: Record<string, Record<string, string | number>> = {};
        for (const a of loadedActions) {
          init[a.id] = {};
          for (const p of a.params) {
            init[a.id][p.key] = p.defaultValue;
          }
        }
        return init;
      });
    } catch {
      // ignore transient error
    }
  }, []);

  useEffect(() => {
    loadActionsAndJobs();
  }, [loadActionsAndJobs]);

  const hasRunningJob = useMemo(() => jobs.some((j) => j.status === 'running'), [jobs]);

  useEffect(() => {
    if (!hasRunningJob) return;
    const timer = setInterval(async () => {
      const res = await fetch('/api/pipeline/actions');
      const data = await res.json();
      const nextJobs: PipelineJob[] = data.jobs ?? [];
      setJobs(nextJobs);
      if (!nextJobs.some((j) => j.status === 'running')) {
        onPipelineMutated();
      }
    }, 650);
    return () => clearInterval(timer);
  }, [hasRunningJob, onPipelineMutated]);

  const handleParamChange = (actionId: string, key: string, value: string | number) => {
    setParamState((prev) => ({
      ...prev,
      [actionId]: {
        ...(prev[actionId] ?? {}),
        [key]: value,
      },
    }));
  };

  const handleRun = async (action: PipelineActionDef) => {
    setErrorBanner(null);
    setSubmittingId(action.id);
    try {
      const res = await fetch('/api/pipeline/run', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          actionId: action.id,
          mode,
          params: paramState[action.id] ?? {},
        }),
      });
      const data = await res.json();
      if (!res.ok) {
        setErrorBanner(data.error ?? 'Failed to start command.');
        return;
      }
      const newJob: PipelineJob = data.job;
      setJobs((prev) => [newJob, ...prev.filter((j) => j.id !== newJob.id)]);
      setSelectedJobId(newJob.id);
    } catch {
      setErrorBanner('Network error while invoking pipeline command.');
    } finally {
      setSubmittingId(null);
    }
  };

  const handleStop = async (jobId: string) => {
    const res = await fetch(`/api/pipeline/jobs/${encodeURIComponent(jobId)}/stop`, { method: 'POST' });
    if (res.ok) {
      const data = await res.json();
      setJobs((prev) => prev.map((j) => (j.id === jobId ? data.job : j)));
    }
  };

  const visibleActions = useMemo(
    () => actions.filter((a) => a.phase === activePhase),
    [actions, activePhase],
  );

  const selectedJob = useMemo(
    () => jobs.find((j) => j.id === selectedJobId) ?? jobs[0] ?? null,
    [jobs, selectedJobId],
  );

  return (
    <div className="space-y-5">
      {/* Execution Mode & Environment Readiness Header */}
      <div className="bg-white border border-slate-200 rounded-lg px-5 py-4 flex flex-wrap items-center justify-between gap-4">
        <div className="space-y-1">
          <div className="flex items-center gap-2.5">
            <h2 className="text-base font-semibold text-slate-900">End-to-End Pipeline Runner</h2>
            <span
              className={`text-xs font-mono font-semibold ${
                mode === 'live' ? 'text-emerald-700' : 'text-blue-700'
              }`}
            >
              {mode === 'live' ? 'LIVE EXECUTION' : 'MOCK SIMULATION'}
            </span>
          </div>
          <p className="text-xs text-slate-500">
            {mode === 'live'
              ? 'Buttons invoke allow-listed Makefile/Python/K8s commands directly on this host and query real ClickHouse.'
              : 'Buttons simulate each pipeline stage safely, stream realistic logs, and update the Pipeline Flow & News Attention views.'}
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-4 text-xs font-mono text-slate-600">
          <span>
            ClickHouse:{' '}
            <strong className={modeStatus?.clickhouse.reachable ? 'text-emerald-700' : 'text-slate-900'}>
              {modeStatus?.clickhouse.reachable ? modeStatus.clickhouse.host : 'not connected'}
            </strong>
          </span>
          <span className="text-slate-300" aria-hidden="true">·</span>
          <span>
            python3: <strong className="text-slate-900">{modeStatus?.tools.python3 ? 'ready' : 'missing'}</strong>
          </span>
          <span className="text-slate-300" aria-hidden="true">·</span>
          <span>
            kubectl: <strong className="text-slate-900">{modeStatus?.tools.kubectl ? 'ready' : 'missing'}</strong>
          </span>
          <span className="text-slate-300" aria-hidden="true">·</span>
          <span>
            spark-submit:{' '}
            <strong className="text-slate-900">{modeStatus?.tools.sparkSubmit ? 'ready' : 'missing'}</strong>
          </span>
          <button
            type="button"
            onClick={onRefreshModeStatus}
            className="inline-flex items-center gap-1 px-2.5 py-1 text-xs font-sans font-medium bg-white border border-slate-300 rounded hover:bg-slate-50 text-slate-700"
          >
            <RefreshCw className="w-3 h-3" /> Check
          </button>
        </div>
      </div>

      {errorBanner && (
        <div className="bg-red-50 border border-red-200 rounded-lg px-4 py-3 text-xs text-red-800">
          {errorBanner}
        </div>
      )}

      {/* Phase Navigation */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        {PHASES.map((phase) => {
          const active = activePhase === phase.id;
          return (
            <button
              key={phase.id}
              type="button"
              onClick={() => setActivePhase(phase.id)}
              className={`text-left px-4 py-3 rounded-lg border transition-colors ${
                active
                  ? 'bg-white border-blue-600 ring-1 ring-blue-600/20'
                  : 'bg-white border-slate-200 hover:border-slate-300'
              }`}
            >
              <div className={`text-sm font-semibold ${active ? 'text-blue-700' : 'text-slate-900'}`}>
                {phase.title}
              </div>
              <p className="text-xs text-slate-500 mt-0.5 line-clamp-1">{phase.subtitle}</p>
            </button>
          );
        })}
      </div>

      {/* Main Split: Action Cards + Live Execution Console */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-5 items-start">
        {/* Left: Action Buttons for Selected Phase */}
        <div className="lg:col-span-7 space-y-3">
          {visibleActions.map((action) => {
            const values = paramState[action.id] ?? {};
            const isPrimary = action.id === 'deploy-streaming' || action.id === 'replay' || action.id === 'burst';

            return (
              <div
                key={action.id}
                className="bg-white border border-slate-200 rounded-lg p-4 space-y-3"
              >
                <div className="flex flex-wrap items-start justify-between gap-3">
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <h3 className="text-sm font-semibold text-slate-900">{action.label}</h3>
                      <span className="text-xs font-mono text-slate-500">{action.makeTarget}</span>
                    </div>
                    <p className="text-xs text-slate-600 mt-1">{action.description}</p>
                    <p className="text-[11px] font-mono text-slate-400 mt-1.5 truncate">
                      $ {action.commandPreview}
                    </p>
                  </div>

                  <button
                    type="button"
                    disabled={submittingId === action.id}
                    onClick={() => handleRun(action)}
                    className={`inline-flex items-center gap-1.5 px-3.5 py-2 text-xs font-medium rounded-md transition-colors whitespace-nowrap shrink-0 disabled:opacity-60 ${
                      isPrimary
                        ? 'text-white bg-blue-700 hover:bg-blue-800'
                        : 'text-slate-800 bg-slate-100 hover:bg-slate-200 border border-slate-200'
                    }`}
                  >
                    <Play className="w-3.5 h-3.5" />
                    Run ({mode})
                  </button>
                </div>

                {action.params.length > 0 && (
                  <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 pt-2.5 border-t border-slate-100">
                    {action.params.map((param) => {
                      const val = values[param.key] ?? param.defaultValue;
                      const inputId = `param-${action.id}-${param.key}`;
                      return (
                        <div key={param.key}>
                          <label htmlFor={inputId} className="block text-[11px] font-medium text-slate-600 mb-1">
                            {param.label}
                          </label>
                          {param.type === 'select' ? (
                            <select
                              id={inputId}
                              value={String(val)}
                              onChange={(e) => handleParamChange(action.id, param.key, e.target.value)}
                              className="w-full px-2.5 py-1.5 text-xs bg-white border border-slate-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
                            >
                              {param.options?.map((opt) => (
                                <option key={opt.value} value={opt.value}>
                                  {opt.label}
                                </option>
                              ))}
                            </select>
                          ) : (
                            <input
                              id={inputId}
                              type={param.type === 'number' ? 'number' : param.type === 'date' ? 'date' : 'text'}
                              min={param.min}
                              max={param.max}
                              placeholder={param.placeholder}
                              value={String(val)}
                              onChange={(e) =>
                                handleParamChange(
                                  action.id,
                                  param.key,
                                  param.type === 'number' ? Number(e.target.value) : e.target.value,
                                )
                              }
                              className="w-full px-2.5 py-1.5 text-xs font-mono bg-white border border-slate-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-600/20 focus:border-blue-600"
                            />
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            );
          })}
        </div>

        {/* Right: Job History & Live Output Console */}
        <div className="lg:col-span-5 space-y-4">
          <section className="bg-white border border-slate-200 rounded-lg overflow-hidden">
            <div className="px-4 py-3 border-b border-slate-200 flex items-center justify-between gap-2">
              <div className="flex items-center gap-2 min-w-0">
                <Terminal className="w-4 h-4 text-slate-600 shrink-0" />
                <h3 className="text-sm font-semibold text-slate-900 truncate">
                  {selectedJob ? selectedJob.label : 'Execution Output'}
                </h3>
              </div>

              {selectedJob && selectedJob.status === 'running' && (
                <button
                  type="button"
                  onClick={() => handleStop(selectedJob.id)}
                  className="inline-flex items-center gap-1 px-2.5 py-1 text-xs font-medium text-red-700 bg-red-50 border border-red-200 rounded hover:bg-red-100 whitespace-nowrap"
                >
                  <Square className="w-3 h-3" /> Stop
                </button>
              )}
            </div>

            {selectedJob ? (
              <div className="space-y-0">
                <div className="px-4 py-2 bg-slate-50 border-b border-slate-200 flex flex-wrap items-center justify-between gap-2 text-xs font-mono text-slate-600">
                  <span>
                    mode={selectedJob.mode} · status={selectedJob.status}
                    {selectedJob.exitCode !== null ? ` · exit=${selectedJob.exitCode}` : ''}
                  </span>
                  <span>{selectedJob.startedAt.slice(11, 19)} UTC</span>
                </div>
                <pre className="p-4 bg-slate-950 text-slate-100 font-mono text-xs leading-relaxed overflow-x-auto min-h-[220px] max-h-[340px] overflow-y-auto whitespace-pre-wrap">
                  {selectedJob.outputLines.join('\n')}
                </pre>
              </div>
            ) : (
              <div className="p-6 text-center text-xs text-slate-500">
                Click any pipeline stage button on the left to execute and inspect its output logs here.
              </div>
            )}
          </section>

          <section className="bg-white border border-slate-200 rounded-lg overflow-hidden">
            <div className="px-4 py-2.5 border-b border-slate-200 flex items-center justify-between">
              <h3 className="text-xs font-semibold text-slate-700 uppercase tracking-wide">
                Recent Runs ({jobs.length})
              </h3>
            </div>
            {jobs.length === 0 ? (
              <p className="p-4 text-xs text-slate-500">No commands executed in this session yet.</p>
            ) : (
              <div className="divide-y divide-slate-100 max-h-[220px] overflow-y-auto">
                {jobs.map((job) => {
                  const active = selectedJob?.id === job.id;
                  return (
                    <button
                      key={job.id}
                      type="button"
                      onClick={() => setSelectedJobId(job.id)}
                      className={`w-full text-left px-4 py-2.5 flex items-center justify-between gap-3 text-xs transition-colors ${
                        active ? 'bg-blue-50/70' : 'hover:bg-slate-50'
                      }`}
                    >
                      <div className="min-w-0">
                        <div className="font-medium text-slate-900 truncate">{job.label}</div>
                        <div className="font-mono text-[11px] text-slate-500 truncate">
                          {job.mode} · {job.startedAt.slice(11, 19)} UTC
                        </div>
                      </div>
                      <span className="shrink-0 inline-flex items-center gap-1 font-medium">
                        {job.status === 'succeeded' && <CheckCircle2 className="w-3.5 h-3.5 text-emerald-600" />}
                        {job.status === 'failed' && <XCircle className="w-3.5 h-3.5 text-red-600" />}
                        {(job.status === 'running' || job.status === 'stopped') && (
                          <Clock className="w-3.5 h-3.5 text-blue-600" />
                        )}
                        <span
                          className={
                            job.status === 'succeeded'
                              ? 'text-emerald-700'
                              : job.status === 'failed'
                                ? 'text-red-700'
                                : 'text-blue-700'
                          }
                        >
                          {job.status}
                        </span>
                      </span>
                    </button>
                  );
                })}
              </div>
            )}
          </section>
        </div>
      </div>
    </div>
  );
};
