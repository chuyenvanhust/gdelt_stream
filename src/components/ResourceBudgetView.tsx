import React, { useMemo, useState } from 'react';
import { evaluateResourceBudget, type ResourceProfile } from '../lib/analytics';

interface ResourceBudgetViewProps {
  profiles: Record<string, { profile: ResourceProfile }>;
}

export const ResourceBudgetView: React.FC<ResourceBudgetViewProps> = ({ profiles }) => {
  const profileKeys = Object.keys(profiles);
  const [selectedKey, setSelectedKey] = useState<string>(profileKeys[0] ?? 'laptop');
  const [customOverrides, setCustomOverrides] = useState<Record<string, Record<string, number>>>({});

  const activeProfile = useMemo<ResourceProfile | null>(() => {
    const base = profiles[selectedKey]?.profile;
    if (!base) return null;
    const cloned: ResourceProfile = JSON.parse(JSON.stringify(base));
    const jobOverrides = customOverrides[selectedKey] ?? {};
    for (const [jobName, instances] of Object.entries(jobOverrides)) {
      if (cloned.jobs[jobName]) {
        cloned.jobs[jobName].executor.instances = instances;
      }
    }
    return cloned;
  }, [profiles, selectedKey, customOverrides]);

  const budget = useMemo(
    () => (activeProfile ? evaluateResourceBudget(activeProfile) : null),
    [activeProfile],
  );

  if (!activeProfile || !budget) {
    return (
      <div className="bg-white border border-slate-200 rounded-lg p-6 text-sm text-slate-500">
        No resource profiles found in config/resource_profiles/*.yaml.
      </div>
    );
  }

  const updateInstances = (jobName: string, delta: number) => {
    const cur = activeProfile.jobs[jobName].executor.instances;
    const next = Math.max(1, Math.min(12, cur + delta));
    setCustomOverrides((prev) => ({
      ...prev,
      [selectedKey]: { ...(prev[selectedKey] ?? {}), [jobName]: next },
    }));
  };

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4 bg-white border border-slate-200 rounded-lg px-5 py-4">
        <div>
          <h2 className="text-base font-semibold text-slate-900">Kubernetes cluster resource budget</h2>
          <p className="text-xs text-slate-500 mt-0.5">
            Live verification of config/resource_profiles/{selectedKey}.yaml · Mirrors scripts/check_budget.py
          </p>
        </div>

        <div className="flex items-center gap-3">
          <div className="flex items-center gap-1 p-0.5 bg-slate-100 rounded-md">
            {profileKeys.map((key) => (
              <button
                key={key}
                type="button"
                onClick={() => setSelectedKey(key)}
                className={`px-3 py-1 text-xs font-medium rounded capitalize transition-colors whitespace-nowrap ${
                  selectedKey === key ? 'bg-white text-slate-900 shadow-xs' : 'text-slate-600 hover:text-slate-900'
                }`}
              >
                {key}
              </button>
            ))}
          </div>

          <button
            type="button"
            onClick={() => setCustomOverrides((prev) => ({ ...prev, [selectedKey]: {} }))}
            className="px-3 py-1.5 text-xs font-medium text-slate-600 bg-white border border-slate-300 rounded-md hover:bg-slate-50 transition-colors whitespace-nowrap"
          >
            Reset profile
          </button>
        </div>
      </div>

      {/* Summary Bar */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
        <div className="bg-white border border-slate-200 rounded-lg p-4">
          <p className="text-xs text-slate-500">Budget status</p>
          <p
            className={`mt-1.5 text-xl font-semibold ${
              budget.withinBudget ? 'text-emerald-700' : 'text-red-700'
            }`}
          >
            {budget.withinBudget ? 'Within budget' : 'Over budget'}
          </p>
          <p className="mt-1 text-xs text-slate-500">
            Cluster {activeProfile.cluster.cpu} CPU / {activeProfile.cluster.mem_gb} GB ({activeProfile.cluster.headroom_pct}% headroom)
          </p>
        </div>

        <div className="bg-white border border-slate-200 rounded-lg p-4">
          <div className="flex items-baseline justify-between">
            <p className="text-xs text-slate-500">Requested CPU</p>
            <span className="text-xs font-mono tabular-nums text-slate-500">{budget.cpuPct}%</span>
          </div>
          <p className="mt-1.5 text-xl font-semibold text-slate-900 font-mono tabular-nums">
            {budget.totalCpu} / {budget.usableCpu} cores
          </p>
          <div className="mt-2 h-1.5 w-full bg-slate-100 rounded-full overflow-hidden">
            <div
              className={`h-full rounded-full ${budget.totalCpu > budget.usableCpu ? 'bg-red-600' : 'bg-blue-700'}`}
              style={{ width: `${Math.min(100, budget.cpuPct)}%` }}
            />
          </div>
        </div>

        <div className="bg-white border border-slate-200 rounded-lg p-4">
          <div className="flex items-baseline justify-between">
            <p className="text-xs text-slate-500">Requested memory</p>
            <span className="text-xs font-mono tabular-nums text-slate-500">{budget.memPct}%</span>
          </div>
          <p className="mt-1.5 text-xl font-semibold text-slate-900 font-mono tabular-nums">
            {budget.totalMemGb} / {budget.usableMemGb} GB
          </p>
          <div className="mt-2 h-1.5 w-full bg-slate-100 rounded-full overflow-hidden">
            <div
              className={`h-full rounded-full ${budget.totalMemGb > budget.usableMemGb ? 'bg-red-600' : 'bg-blue-700'}`}
              style={{ width: `${Math.min(100, budget.memPct)}%` }}
            />
          </div>
        </div>
      </div>

      {/* Allocation Breakdown Table */}
      <section className="bg-white border border-slate-200 rounded-lg overflow-hidden">
        <div className="px-5 py-3.5 border-b border-slate-200">
          <h3 className="text-sm font-semibold text-slate-900">Component allocation & executor scaling</h3>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="border-b border-slate-200 text-xs font-medium text-slate-500 bg-slate-50/70">
                <th className="py-2.5 px-5">Component</th>
                <th className="py-2.5 px-4">Layer</th>
                <th className="py-2.5 px-4">Executor instances</th>
                <th className="py-2.5 px-4 text-right">CPU cores</th>
                <th className="py-2.5 px-5 text-right">Memory (GB)</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 text-sm">
              {budget.rows.map((row) => {
                const jobKey = row.kind === 'spark' ? row.component.replace('spark:', '') : null;
                const jobSpec = jobKey ? activeProfile.jobs[jobKey] : null;
                return (
                  <tr key={row.component} className="hover:bg-slate-50">
                    <td className="py-2.5 px-5 font-mono text-xs font-medium text-slate-900">{row.component}</td>
                    <td className="py-2.5 px-4 text-xs text-slate-600">
                      {row.kind === 'spark' ? 'Spark Streaming' : 'Core Infrastructure'}
                    </td>
                    <td className="py-2.5 px-4">
                      {jobKey && jobSpec ? (
                        <div className="inline-flex items-center gap-2">
                          <button
                            type="button"
                            onClick={() => updateInstances(jobKey, -1)}
                            aria-label={`Decrease executors for ${jobKey}`}
                            className="w-6 h-6 text-xs font-mono border border-slate-300 rounded hover:bg-slate-100"
                          >
                            -
                          </button>
                          <span className="w-6 text-center font-mono tabular-nums text-xs font-medium text-slate-900">
                            {jobSpec.executor.instances}
                          </span>
                          <button
                            type="button"
                            onClick={() => updateInstances(jobKey, 1)}
                            aria-label={`Increase executors for ${jobKey}`}
                            className="w-6 h-6 text-xs font-mono border border-slate-300 rounded hover:bg-slate-100"
                          >
                            +
                          </button>
                          <span className="text-xs text-slate-400 font-mono">
                            ({jobSpec.executor.cores}c · {jobSpec.executor.mem_gb}+{jobSpec.executor.overhead_gb}g)
                          </span>
                        </div>
                      ) : (
                        <span className="text-xs text-slate-400">Fixed pod</span>
                      )}
                    </td>
                    <td className="py-2.5 px-4 text-right font-mono tabular-nums text-slate-900">
                      {row.cpu.toFixed(2)}
                    </td>
                    <td className="py-2.5 px-5 text-right font-mono tabular-nums text-slate-900">
                      {row.mem_gb.toFixed(1)}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
};
