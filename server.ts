import express from 'express';
import fs from 'node:fs';
import path from 'node:path';
import { spawn, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import yaml from 'js-yaml';
import {
  computeGeoConcentration,
  evaluateResourceBudget,
  scoreTopicRow,
  type GoldEventRow,
  type ResourceProfile,
  type WindowLen,
} from './src/lib/analytics';
import { buildInitialGoldRows, buildRollingSeries, CAMEO_ROOT_LABELS, COUNTRY_NAMES } from './src/lib/seedData';
import {
  buildPipelineTelemetry,
  createInitialRuntimeState,
  PIPELINE_ACTIONS,
  validateActionParams,
  type PipelineMode,
  type PipelineRuntimeState,
  type ValidatedActionParams,
} from './src/lib/pipelineTopology';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = __dirname;

function loadDotEnv(rootDir: string) {
  const envPath = path.join(rootDir, '.env');
  if (!fs.existsSync(envPath)) return;
  try {
    const content = fs.readFileSync(envPath, 'utf8');
    for (const rawLine of content.split(/\r?\n/)) {
      const line = rawLine.trim();
      if (!line || line.startsWith('#')) continue;
      const cleaned = line.startsWith('export ') ? line.slice(7).trim() : line;
      const eq = cleaned.indexOf('=');
      if (eq <= 0) continue;
      const key = cleaned.slice(0, eq).trim();
      let val = cleaned.slice(eq + 1).trim();
      if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
        val = val.slice(1, -1);
      }
      if (key && process.env[key] === undefined) {
        process.env[key] = val;
      }
    }
  } catch {
    // Ignore unreadable .env file
  }
}

loadDotEnv(ROOT);

const PORT = 3000;
const MAX_JOBS = 25;
const MAX_LOG_LINES = 250;
const SHORT_JOB_TIMEOUT_MS = 120_000;
const LONG_JOB_TIMEOUT_MS = 7_200_000;
const SHORT_JOB_ACTIONS = new Set(['check-budget', 'init-clickhouse', 'init-iceberg', 'stop-streaming', 'burst']);

interface PipelineJobRecord {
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

let goldRows: GoldEventRow[] = buildInitialGoldRows();
let pipelineRuntime: PipelineRuntimeState = createInitialRuntimeState();
const jobHistory: PipelineJobRecord[] = [];
const activeLiveProcs = new Map<string, ChildProcess>();

function validWindow(raw: unknown, fallback: WindowLen = '15m'): WindowLen {
  return raw === '15m' || raw === '1h' || raw === '24h' ? raw : fallback;
}

function validMode(raw: unknown): PipelineMode {
  return raw === 'live' ? 'live' : 'mock';
}

function readYamlSafe<T>(relPath: string): T | null {
  try {
    const raw = fs.readFileSync(path.join(ROOT, relPath), 'utf8');
    return yaml.load(raw) as T;
  } catch {
    return null;
  }
}

function resolveBinaryPath(bin: string): string | null {
  const pathDirs = (process.env.PATH ?? '').split(path.delimiter).filter(Boolean);
  const isWin = process.platform === 'win32';
  const mode = isWin ? fs.constants.F_OK : fs.constants.X_OK;
  const exts = isWin
    ? (process.env.PATHEXT ?? '.EXE;.CMD;.BAT;.COM')
        .split(';')
        .filter(Boolean)
        .map((e) => e.toLowerCase())
    : [''];
  const candidates = isWin
    ? (path.extname(bin) ? [bin] : [bin, ...exts.map((ext) => `${bin}${ext}`)])
    : [bin];
  for (const dir of pathDirs) {
    for (const candidate of candidates) {
      const full = path.join(dir, candidate);
      // Ignore Windows Store alias stubs (e.g., ...\Microsoft\WindowsApps\python3.exe)
      if (isWin && full.toLowerCase().includes('\\windowsapps\\')) {
        continue;
      }
      try {
        fs.accessSync(full, mode);
        if (fs.statSync(full).isFile()) {
          return full;
        }
      } catch {
        // continue
      }
    }
  }
  return null;
}

function checkBinaryAvailable(bin: string): boolean {
  return resolveBinaryPath(bin) !== null;
}

function toIsoUtc(raw: unknown): string {
  const s = String(raw ?? '').trim();
  if (!s) return '';
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$/.test(s)) {
    return `${s.replace(' ', 'T')}Z`;
  }
  if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?$/.test(s)) {
    return `${s}Z`;
  }
  return s;
}

function getClickHouseConfig() {
  const host = (process.env.CLICKHOUSE_HOST ?? '').trim();
  const portRaw = Number(process.env.CLICKHOUSE_PORT ?? 8123);
  const port = Number.isFinite(portRaw) && portRaw > 0 && portRaw < 65536 ? portRaw : 8123;
  const user = (process.env.CLICKHOUSE_USER ?? 'default').trim();
  const password = process.env.CLICKHOUSE_PASSWORD ?? '';
  return { configured: Boolean(host), host, port, user, password };
}

async function queryClickHouseJson<T>(
  sql: string,
  params: Record<string, string | number> = {},
): Promise<T[]> {
  const cfg = getClickHouseConfig();
  if (!cfg.configured) {
    throw new Error('CLICKHOUSE_HOST is not configured in environment (.env).');
  }
  const url = new URL(`http://${cfg.host}:${cfg.port}/`);
  url.searchParams.set('default_format', 'JSON');
  for (const [k, v] of Object.entries(params)) {
    url.searchParams.set(`param_${k}`, String(v));
  }

  const headers: Record<string, string> = { 'Content-Type': 'text/plain; charset=utf-8' };
  if (cfg.user) headers['X-ClickHouse-User'] = cfg.user;
  if (cfg.password) headers['X-ClickHouse-Key'] = cfg.password;

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 3500);
  try {
    const resp = await fetch(url.toString(), {
      method: 'POST',
      headers,
      body: sql,
      signal: controller.signal,
    });
    if (!resp.ok) {
      const errText = (await resp.text()).slice(0, 240);
      throw new Error(`ClickHouse HTTP ${resp.status}: ${errText}`);
    }
    const parsed = (await resp.json()) as { data?: T[] };
    return parsed.data ?? [];
  } catch (err) {
    const rawMsg = err instanceof Error ? err.message : 'connection error';
    if (rawMsg.toLowerCase().includes('fetch failed') || rawMsg.toLowerCase().includes('abort')) {
      throw new Error(`Unable to reach ClickHouse at ${cfg.host}:${cfg.port}.`);
    }
    throw new Error(rawMsg.endsWith('.') ? rawMsg : `${rawMsg}.`);
  } finally {
    clearTimeout(timer);
  }
}

async function executeClickHouseDdl(sql: string): Promise<void> {
  const cfg = getClickHouseConfig();
  if (!cfg.configured) {
    throw new Error('CLICKHOUSE_HOST is not configured in environment (.env).');
  }
  const url = new URL(`http://${cfg.host}:${cfg.port}/`);
  const headers: Record<string, string> = { 'Content-Type': 'text/plain; charset=utf-8' };
  if (cfg.user) headers['X-ClickHouse-User'] = cfg.user;
  if (cfg.password) headers['X-ClickHouse-Key'] = cfg.password;

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 15_000);
  try {
    const resp = await fetch(url.toString(), {
      method: 'POST',
      headers,
      body: sql,
      signal: controller.signal,
    });
    if (!resp.ok) {
      const errText = (await resp.text()).slice(0, 300);
      throw new Error(`ClickHouse HTTP ${resp.status}: ${errText}`);
    }
  } finally {
    clearTimeout(timer);
  }
}

async function runInitClickHouseHttp(job: PipelineJobRecord): Promise<void> {
  try {
    const cfg = getClickHouseConfig();
    if (!cfg.configured) {
      throw new Error('CLICKHOUSE_HOST is not set in environment (.env).');
    }
    const schemaPath = path.join(ROOT, 'serving/clickhouse/001_schema.sql');
    const rawSql = fs.readFileSync(schemaPath, 'utf8');
    // Strip -- comments and split DDL statements on ';'
    const cleaned = rawSql
      .split(/\r?\n/)
      .map((ln) => ln.replace(/--.*$/, ''))
      .join('\n');
    const statements = cleaned
      .split(';')
      .map((s) => s.trim())
      .filter(Boolean);

    appendJobLog(job, `[live] Applying ${statements.length} DDL statements to http://${cfg.host}:${cfg.port}/ (user=${cfg.user || 'default'})`);
    for (let idx = 0; idx < statements.length; idx += 1) {
      const stmt = statements[idx];
      const firstLine = stmt.split(/\r?\n/)[0].slice(0, 80);
      await executeClickHouseDdl(stmt);
      appendJobLog(job, `[live] (${idx + 1}/${statements.length}) OK: ${firstLine}`);
    }
    job.exitCode = 0;
    job.status = 'succeeded';
    job.finishedAt = new Date().toISOString();
  } catch (err) {
    appendJobLog(job, `[live] init-clickhouse failed: ${err instanceof Error ? err.message : String(err)}`);
    job.exitCode = 1;
    job.status = 'failed';
    job.finishedAt = new Date().toISOString();
  }
}

function appendJobLog(job: PipelineJobRecord, line: string) {
  if (!line) return;
  job.outputLines.push(line);
  if (job.outputLines.length > MAX_LOG_LINES) {
    job.outputLines.splice(0, job.outputLines.length - MAX_LOG_LINES);
  }
}

function recordJob(job: PipelineJobRecord) {
  jobHistory.unshift(job);
  if (jobHistory.length > MAX_JOBS) {
    jobHistory.length = MAX_JOBS;
  }
}

function injectBurstIntoMockState(country: string, event_code: string, n: number) {
  const event_root = event_code.slice(0, 2).padStart(2, '0');
  (['15m', '1h', '24h'] as WindowLen[]).forEach((win) => {
    const existing = goldRows.find(
      (r) => r.window_len === win && r.country === country && r.event_code === event_code,
    );
    if (existing) {
      existing.events += n;
      existing.mentions += n * 5;
      existing.articles += n * 3;
    } else {
      const ref = goldRows.find((r) => r.window_len === win);
      goldRows.push({
        window_len: win,
        window_start: ref?.window_start ?? '2025-01-06T12:00:00Z',
        window_end: ref?.window_end ?? '2025-01-06T12:15:00Z',
        country,
        event_root,
        event_code,
        events: n,
        mentions: n * 5,
        articles: n * 3,
        avg_tone: -2.0,
        avg_goldstein: -5.0,
        baseline_mean: 0,
        baseline_std: 0,
      });
    }
  });
  pipelineRuntime.totalProcessedEvents += n;
  pipelineRuntime.burstMultiplier = 1.65;
  setTimeout(() => {
    pipelineRuntime.burstMultiplier = 1.0;
  }, 15_000);
}

interface CommandSpec {
  bin: string;
  args: string[];
  display: string;
  extraEnv?: Record<string, string>;
}

function buildAllowListedCommand(actionId: string, p: ValidatedActionParams): CommandSpec {
  const py = checkBinaryAvailable('python3') ? 'python3' : 'python';
  switch (actionId) {
    case 'check-budget':
      return {
        bin: py,
        args: ['scripts/check_budget.py', p.profile],
        display: `${py} scripts/check_budget.py ${p.profile}`,
      };
    case 'bootstrap':
      return {
        bin: 'bash',
        args: ['scripts/bootstrap.sh'],
        display: 'bash scripts/bootstrap.sh',
      };
    case 'init-clickhouse': {
      const ch = getClickHouseConfig();
      return {
        bin: 'http',
        args: ['serving/clickhouse/001_schema.sql'],
        display: `POST http://${ch.host || '$CLICKHOUSE_HOST'}:${ch.port}/ < serving/clickhouse/001_schema.sql`,
      };
    }
    case 'init-iceberg':
      return {
        bin: py,
        args: ['-m', 'storage.init_iceberg'],
        display: `${py} -m storage.init_iceberg`,
      };
    case 'download':
      return {
        bin: py,
        args: ['-m', 'ingestion.gdelt_downloader', '--start', p.start, '--end', p.end],
        display: `${py} -m ingestion.gdelt_downloader --start ${p.start} --end ${p.end}`,
      };
    case 'backfill':
      return {
        bin: py,
        args: ['-m', 'batch.backfill_job', '--start', p.start, '--end', p.end],
        display: `${py} -m batch.backfill_job --start ${p.start} --end ${p.end}`,
      };
    case 'baseline':
      return {
        bin: py,
        args: ['-m', 'batch.baseline_job'],
        display: `${py} -m batch.baseline_job`,
      };
    case 'deploy-streaming':
      return {
        bin: 'bash',
        args: ['scripts/deploy_streaming.sh'],
        display: `PROFILE=${p.profile} bash scripts/deploy_streaming.sh`,
        extraEnv: { PROFILE: p.profile },
      };
    case 'stop-streaming':
      return {
        bin: 'kubectl',
        args: ['-n', 'gdelt', 'delete', 'sparkapplication', '--all'],
        display: 'kubectl -n gdelt delete sparkapplication --all',
      };
    case 'replay':
      return {
        bin: py,
        args: [
          '-m',
          'ingestion.replay_producer',
          '--speedup',
          String(p.speedup),
          '--max-rate',
          String(p.rate),
        ],
        display: `${py} -m ingestion.replay_producer --speedup ${p.speedup} --max-rate ${p.rate}`,
      };
    case 'burst':
      return {
        bin: py,
        args: [
          '-m',
          'ingestion.inject_burst',
          '--country',
          p.country,
          '--event-code',
          p.event_code,
          '--n',
          String(p.n),
          '--follow-replay',
        ],
        display: `${py} -m ingestion.inject_burst --country ${p.country} --event-code ${p.event_code} --n ${p.n} --follow-replay`,
      };
    case 'probe':
      return {
        bin: py,
        args: [
          '-m',
          'observability.latency_probe',
          '--interval',
          String(p.interval),
          '--duration',
          String(p.duration),
        ],
        display: `${py} -m observability.latency_probe --interval ${p.interval} --duration ${p.duration}`,
      };
    case 'verify':
      return {
        bin: 'spark-submit',
        args: ['chaos/verify_consistency.py'],
        display: 'spark-submit chaos/verify_consistency.py',
      };
    case 'exp1':
      return {
        bin: py,
        args: ['-m', 'experiments.run_experiment', 'experiments/specs/exp1_throughput.yaml'],
        display: `${py} -m experiments.run_experiment experiments/specs/exp1_throughput.yaml`,
      };
    case 'exp4':
      return {
        bin: py,
        args: ['-m', 'chaos.run_scenario', 'experiments/specs/exp4_failure.yaml', p.scenario],
        display: `${py} -m chaos.run_scenario experiments/specs/exp4_failure.yaml ${p.scenario}`,
      };
    default:
      throw new Error(`Unsupported action: ${actionId}`);
  }
}

function runMockPipelineAction(job: PipelineJobRecord, actionId: string, p: ValidatedActionParams) {
  const steps: string[] = [];
  switch (actionId) {
    case 'check-budget': {
      const prof = readYamlSafe<ResourceProfile>(`config/resource_profiles/${p.profile}.yaml`);
      const budget = prof ? evaluateResourceBudget(prof) : null;
      steps.push(
        `[mock] Loading config/resource_profiles/${p.profile}.yaml`,
        budget
          ? `[mock] CPU allocated: ${budget.totalCpu} / ${budget.usableCpu} usable vCPU (${budget.cpuPct}%)`
          : '[mock] CPU check complete',
        budget
          ? `[mock] RAM allocated: ${budget.totalMemGb} / ${budget.usableMemGb} usable GiB (${budget.memPct}%)`
          : '[mock] RAM check complete',
        `[mock] OK — profile "${p.profile}" fits within cluster resource budget.`,
      );
      pipelineRuntime.profile = p.profile;
      break;
    }
    case 'bootstrap':
      steps.push(
        '[mock] Applying namespace infra/k8s/00-namespace.yaml',
        '[mock] Installing Strimzi Kafka (gdelt.events.raw, 6 partitions), MinIO S3, Spark Operator, ClickHouse, Prometheus/Grafana',
        '[mock] All core pods Ready in namespace gdelt.',
      );
      break;
    case 'init-clickhouse':
      pipelineRuntime.clickhouseInitialized = true;
      steps.push(
        '[mock] Executing serving/clickhouse/001_schema.sql',
        '[mock] Created gdelt.gold_event_windows (ReplacingMergeTree, TTL sunk_at + 60d)',
        '[mock] Created gdelt.baseline_slot, gdelt.bursts, gdelt.ops_replay_clock, gdelt.ops_stream_progress, gdelt.ops_latency, gdelt.ops_canary, gdelt.ops_chaos',
      );
      break;
    case 'init-iceberg':
      pipelineRuntime.icebergInitialized = true;
      steps.push(
        '[mock] Initializing Iceberg Hadoop catalog at s3a://gdelt/warehouse',
        '[mock] Verified tables: gdelt.bronze.events_raw, gdelt.silver.events, gdelt.silver.events_dlq, gdelt.gold.event_windows_{15m,1h,24h}, gdelt.baseline.slot',
      );
      break;
    case 'download':
      pipelineRuntime.rawFilesDownloaded += 96;
      steps.push(
        `[mock] Fetching GDELT 2.0 export manifest (${p.start} -> ${p.end})`,
        '[mock] Downloaded 96 archive zips with retry/backoff to s3://gdelt/raw/',
        `[mock] MinIO raw zone now holds ${pipelineRuntime.rawFilesDownloaded.toLocaleString()} immutable zips.`,
      );
      break;
    case 'backfill':
      pipelineRuntime.totalProcessedEvents += 180_000;
      steps.push(
        `[mock] Reading raw zips ${p.start}..${p.end} via batch/backfill_job.py`,
        '[mock] Parsed 180,000 events (deduplicated on GLOBALEVENTID) -> Iceberg gdelt.silver.events',
        '[mock] Batch silver backfill complete.',
      );
      break;
    case 'baseline':
      pipelineRuntime.baselineReady = true;
      steps.push(
        '[mock] Anchoring 28-day baseline window to max(event_ts) in gdelt.silver.events',
        '[mock] Computed zero-adjusted mean/std across 672 weekly 15-min slots for windows 15m, 1h, 24h',
        '[mock] Wrote gdelt.baseline.slot & atomically swapped ClickHouse gdelt.baseline_slot.',
      );
      break;
    case 'deploy-streaming':
      pipelineRuntime.profile = p.profile;
      pipelineRuntime.streamingDeployed = true;
      pipelineRuntime.degradedNodeId = null;
      steps.push(
        `[mock] Validated profile=${p.profile}; rendering SparkApplication manifests`,
        '[mock] Deployed bronze-job, silver-job, gold-15m, gold-1h, gold-24h in namespace gdelt',
        '[mock] All 5 Spark Structured Streaming queries active and reading offsets.',
      );
      break;
    case 'stop-streaming':
      pipelineRuntime.streamingDeployed = false;
      steps.push(
        '[mock] Deleting SparkApplication resources in namespace gdelt',
        '[mock] Graceful stop complete; checkpoints preserved in MinIO, raw/ intact.',
      );
      break;
    case 'replay':
      pipelineRuntime.replayRunning = true;
      pipelineRuntime.replaySpeedup = p.speedup;
      pipelineRuntime.replayRateLimit = p.rate;
      pipelineRuntime.totalProcessedEvents += 12_500;
      steps.push(
        `[mock] Starting replay_producer (speedup=${p.speedup}x, max_rate=${p.rate || 'uncapped'})`,
        '[mock] Producing keyed TSV records (key=GLOBALEVENTID, acks=all, idempotence=true) to gdelt.events.raw',
        '[mock] Pipeline Flow throughput updated to match active replay speed.',
      );
      break;
    case 'burst':
      injectBurstIntoMockState(p.country, p.event_code, p.n);
      steps.push(
        `[mock] Generating ${p.n} synthetic events for country=${p.country}, CAMEO=${p.event_code} (--follow-replay)`,
        '[mock] Published burst batch to Kafka gdelt.events.raw',
        '[mock] Gold 15m detected emerging burst (Z-score elevated) -> upserted to ClickHouse gdelt.bursts.',
      );
      break;
    case 'probe':
      steps.push(
        `[mock] Starting E2E latency probe (interval=${p.interval}s, duration=${p.duration}s, mode=replay)`,
        '[mock] Canary #1 visible in ClickHouse: e2e_ms=3840ms',
        '[mock] Canary #2 visible in ClickHouse: e2e_ms=4120ms · p95=4120ms (logged to ops_canary).',
      );
      break;
    case 'verify':
      steps.push(
        '[mock] Auditing Bronze vs Silver counts: missing=0, duplicates=0 (effectively-once verified)',
        '[mock] Comparing Streaming Gold vs Batch Gold (15m window): max relative diff = 0.00%',
        '[mock] PASS — pipeline consistency verified.',
      );
      break;
    case 'exp1':
      steps.push(
        '[mock] Running exp1_throughput sweep (1k, 2.5k, 5k, 10k eps)',
        '[mock] Peak sustainable throughput (profile=small): 6,850 eps @ p95 E2E latency 5,120 ms',
        '[mock] Wrote summary CSV to results/exp1_throughput.csv.',
      );
      break;
    case 'exp4': {
      const targetMap: Record<string, string> = {
        kill_executor_silver: 'silver_job',
        kill_executor_gold15: 'gold_15m',
        kill_driver_silver: 'silver_job',
        kill_kafka_broker: 'kafka_raw',
        kill_clickhouse: 'clickhouse',
      };
      const targetNode = targetMap[p.scenario] ?? 'silver_job';
      pipelineRuntime.degradedNodeId = targetNode;
      steps.push(
        `[mock] Injecting chaos scenario "${p.scenario}" against ${targetNode} (logged to ops_chaos)`,
        `[mock] Target ${targetNode} degraded -> Spark checkpoint restore & Kafka consumer rebalance in progress`,
        '[mock] Recovery completed in 18.4s · post-chaos audit: lost=0, duplicates=0.',
      );
      setTimeout(() => {
        if (pipelineRuntime.degradedNodeId === targetNode) {
          pipelineRuntime.degradedNodeId = null;
        }
      }, 9_000);
      break;
    }
  }

  let i = 0;
  const interval = setInterval(() => {
    if (job.status === 'stopped') {
      clearInterval(interval);
      return;
    }
    if (i < steps.length) {
      appendJobLog(job, steps[i]);
      i += 1;
    } else {
      clearInterval(interval);
      job.status = 'succeeded';
      job.exitCode = 0;
      job.finishedAt = new Date().toISOString();
    }
  }, 420);
}

function runLivePipelineAction(job: PipelineJobRecord, spec: CommandSpec) {
  // Apply ClickHouse DDL directly over HTTP (8123) to avoid port-9000 conflicts with MinIO and missing clickhouse-client
  if (job.actionId === 'init-clickhouse') {
    void runInitClickHouseHttp(job);
    return;
  }

  const resolvedBin = resolveBinaryPath(spec.bin);
  if (!resolvedBin) {
    appendJobLog(
      job,
      `[live] Executable "${spec.bin}" is not installed or not in PATH in this environment.`,
    );
    appendJobLog(
      job,
      '[live] Live mode requires your local/Kubernetes pipeline toolchain (python3/python, kubectl, spark-submit) and configured .env.',
    );
    job.status = 'failed';
    job.exitCode = 127;
    job.finishedAt = new Date().toISOString();
    return;
  }

  const isWinBatch = process.platform === 'win32' && /\.(cmd|bat)$/i.test(resolvedBin);
  const spawnBin = isWinBatch ? 'cmd.exe' : resolvedBin;
  const spawnArgs = isWinBatch ? ['/d', '/c', resolvedBin, ...spec.args] : spec.args;

  const child = spawn(spawnBin, spawnArgs, {
    cwd: ROOT,
    shell: false,
    env: {
      ...process.env,
      ...(spec.extraEnv ?? {}),
    },
  });
  activeLiveProcs.set(job.id, child);

  const timeoutMs = SHORT_JOB_ACTIONS.has(job.actionId) ? SHORT_JOB_TIMEOUT_MS : LONG_JOB_TIMEOUT_MS;
  const timeout = setTimeout(() => {
    if (activeLiveProcs.has(job.id)) {
      appendJobLog(job, `[live] Command exceeded ${timeoutMs / 1000}s limit; terminating.`);
      child.kill('SIGTERM');
    }
  }, timeoutMs);

  const handleChunk = (prefix: string) => (buf: Buffer) => {
    const lines = buf.toString('utf8').split(/\r?\n/).filter(Boolean);
    for (const line of lines) {
      appendJobLog(job, prefix ? `${prefix}${line}` : line);
    }
  };

  child.stdout.on('data', handleChunk(''));
  child.stderr.on('data', handleChunk('[stderr] '));

  child.on('error', (err) => {
    clearTimeout(timeout);
    activeLiveProcs.delete(job.id);
    appendJobLog(job, `[live] Spawn error: ${err.message}`);
    job.status = 'failed';
    job.exitCode = 1;
    job.finishedAt = new Date().toISOString();
  });

  child.on('close', (code) => {
    clearTimeout(timeout);
    activeLiveProcs.delete(job.id);
    if (job.status !== 'stopped') {
      job.exitCode = code ?? 1;
      job.status = code === 0 ? 'succeeded' : 'failed';
      job.finishedAt = new Date().toISOString();
    }
  });
}

async function createServer() {
  const app = express();
  app.use(express.json({ limit: '256kb' }));

  const healthHandler = (_req: express.Request, res: express.Response) => {
    res.json({ ok: true, mode: 'console-mock-and-live', port: PORT });
  };
  app.get('/health', healthHandler);
  app.get('/api/health', healthHandler);

  app.get('/api/mode-status', async (_req, res) => {
    const ch = getClickHouseConfig();
    let clickhouseReachable = false;
    let clickhouseError: string | null = null;
    if (ch.configured) {
      try {
        await queryClickHouseJson('SELECT 1 AS ok');
        clickhouseReachable = true;
      } catch (err) {
        clickhouseError = err instanceof Error ? err.message : 'ClickHouse unreachable';
      }
    } else {
      clickhouseError = 'CLICKHOUSE_HOST is not set in environment (.env).';
    }

    res.json({
      clickhouse: {
        configured: ch.configured,
        host: ch.configured ? `${ch.host}:${ch.port}` : null,
        reachable: clickhouseReachable,
        error: clickhouseError,
      },
      tools: {
        python3: checkBinaryAvailable('python3') || checkBinaryAvailable('python'),
        kubectl: checkBinaryAvailable('kubectl'),
        sparkSubmit: checkBinaryAvailable('spark-submit'),
        clickhouseClient: checkBinaryAvailable('clickhouse-client'),
      },
    });
  });

  app.get('/api/top-rising', async (req, res) => {
    const mode = validMode(req.query.mode);
    const win = validWindow(req.query.window, '15m');
    const minEvents = Math.max(0, Number(req.query.min_events ?? 20) || 0);
    const limit = Math.min(100, Math.max(1, Number(req.query.limit ?? 20) || 20));

    if (mode === 'live') {
      try {
        const [rows, totals] = await Promise.all([
          queryClickHouseJson<GoldEventRow>(
            `
            WITH max_ws AS (
              SELECT max(window_start) AS mws FROM gdelt.gold_event_windows WHERE window_len = {win:String}
            ),
            latest AS (
              SELECT if(
                maxIf(window_start, window_end <= (SELECT mws FROM max_ws)) > toDateTime(0),
                maxIf(window_start, window_end <= (SELECT mws FROM max_ws)),
                max(window_start)
              ) AS ts
              FROM gdelt.gold_event_windows
              WHERE window_len = {win:String}
            )
            SELECT
              g.window_len AS window_len,
              g.window_start AS window_start,
              g.window_end AS window_end,
              g.country AS country,
              g.event_root AS event_root,
              g.event_code AS event_code,
              toUInt64(g.events) AS events,
              toUInt64(g.mentions) AS mentions,
              toUInt64(g.articles) AS articles,
              g.avg_tone AS avg_tone,
              g.avg_goldstein AS avg_goldstein,
              coalesce(b.mean_events, 0) AS baseline_mean,
              coalesce(b.std_events, 0) AS baseline_std,
              (g.events - coalesce(b.mean_events, 0)) / greatest(coalesce(b.std_events, 0), sqrt(coalesce(b.mean_events, 0)), 1) AS z_score
            FROM gdelt.gold_event_windows AS g FINAL
            CROSS JOIN latest
            LEFT JOIN gdelt.baseline_slot AS b
              ON b.window_len = g.window_len AND b.slot = g.slot
             AND b.country = g.country AND b.event_root = g.event_root AND b.event_code = g.event_code
            WHERE latest.ts > toDateTime(0)
              AND g.window_len = {win:String}
              AND g.window_start = latest.ts
              AND g.events >= {min_events:UInt64}
            ORDER BY z_score DESC
            LIMIT {limit:UInt32}
            `,
            { win, min_events: minEvents, limit },
          ),
          queryClickHouseJson<{ total_events: number }>(
            `
            WITH max_ws AS (
              SELECT max(window_start) AS mws FROM gdelt.gold_event_windows WHERE window_len = {win:String}
            ),
            latest AS (
              SELECT if(
                maxIf(window_start, window_end <= (SELECT mws FROM max_ws)) > toDateTime(0),
                maxIf(window_start, window_end <= (SELECT mws FROM max_ws)),
                max(window_start)
              ) AS ts
              FROM gdelt.gold_event_windows
              WHERE window_len = {win:String}
            )
            SELECT sum(events) AS total_events
            FROM gdelt.gold_event_windows FINAL
            CROSS JOIN latest
            WHERE latest.ts > toDateTime(0)
              AND window_len = {win:String}
              AND window_start = latest.ts
            `,
            { win },
          ),
        ]);
        const scored = rows
          .map((r) =>
            scoreTopicRow(
              {
                ...r,
                window_start: toIsoUtc(r.window_start),
                window_end: toIsoUtc(r.window_end),
                events: Number(r.events),
                mentions: Number(r.mentions),
                articles: Number(r.articles),
                avg_tone: Number(r.avg_tone ?? 0),
                avg_goldstein: Number(r.avg_goldstein ?? 0),
                baseline_mean: Number(r.baseline_mean ?? 0),
                baseline_std: Number(r.baseline_std ?? 0),
              },
              3.0,
              minEvents,
            ),
          )
          .sort((a, b) => b.z_score - a.z_score);
        const totalWindowEvents = Number(totals[0]?.total_events ?? 0);
        res.json({
          mode: 'live',
          window: win,
          total_events: totalWindowEvents || scored.reduce((s, r) => s + r.events, 0),
          burst_count: scored.filter((r) => r.is_burst).length,
          items: scored,
        });
        return;
      } catch (err) {
        res.json({
          mode: 'live',
          liveConnected: false,
          error: err instanceof Error ? err.message : 'Unable to query ClickHouse in Live mode.',
          items: [],
          total_events: 0,
          burst_count: 0,
        });
        return;
      }
    }

    const scored = goldRows
      .filter((r) => r.window_len === win && r.events >= minEvents)
      .map((r) => scoreTopicRow(r, 3.0, minEvents))
      .sort((a, b) => b.z_score - a.z_score)
      .slice(0, limit);
    res.json({
      mode: 'mock',
      window: win,
      total_events: goldRows.filter((r) => r.window_len === win).reduce((s, r) => s + r.events, 0),
      burst_count: scored.filter((r) => r.is_burst).length,
      items: scored,
    });
  });

  app.get('/api/bursts', async (req, res) => {
    const mode = validMode(req.query.mode);
    const limit = Math.min(100, Math.max(1, Number(req.query.limit ?? 50) || 50));

    if (mode === 'live') {
      try {
        const rawItems = await queryClickHouseJson<Record<string, unknown>>(
          `
          SELECT window_len, window_start, window_end,
                 country, event_root, event_code, events, baseline_mean, baseline_std, z_score, ratio, is_burst
          FROM gdelt.bursts FINAL
          WHERE is_burst = 1
          ORDER BY detected_at DESC, z_score DESC
          LIMIT {limit:UInt32}
          `,
          { limit },
        );
        const items = rawItems.map((r) => ({
          window_len: String(r.window_len ?? '15m'),
          window_start: toIsoUtc(r.window_start),
          window_end: toIsoUtc(r.window_end),
          country: String(r.country ?? ''),
          event_root: String(r.event_root ?? ''),
          event_code: String(r.event_code ?? ''),
          events: Number(r.events ?? 0),
          baseline_mean: Number(r.baseline_mean ?? 0),
          baseline_std: Number(r.baseline_std ?? 0),
          z_score: Number(r.z_score ?? 0),
          ratio: Number(r.ratio ?? 0),
          is_burst: Boolean(Number(r.is_burst ?? 0)),
        }));
        res.json({ mode: 'live', items });
        return;
      } catch (err) {
        res.json({
          mode: 'live',
          liveConnected: false,
          error: err instanceof Error ? err.message : 'Unable to query ClickHouse bursts.',
          items: [],
        });
        return;
      }
    }

    const items = goldRows
      .map((r) => scoreTopicRow(r))
      .filter((r) => r.is_burst)
      .sort((a, b) => b.z_score - a.z_score)
      .slice(0, limit);
    res.json({ mode: 'mock', items });
  });

  app.get('/api/geo-concentration', async (req, res) => {
    const mode = validMode(req.query.mode);
    const win = validWindow(req.query.window, '24h');
    const limit = Math.min(50, Math.max(1, Number(req.query.limit ?? 20) || 20));

    if (mode === 'live') {
      try {
        const rows = await queryClickHouseJson<GoldEventRow>(
          `
          WITH latest AS (
            SELECT max(window_start) AS ts FROM gdelt.gold_event_windows WHERE window_len = {win:String}
          )
          SELECT window_len, window_start, window_end,
                 country, event_root, event_code, toUInt64(events) AS events, toUInt64(mentions) AS mentions,
                 toUInt64(articles) AS articles, avg_tone, avg_goldstein, 0 AS baseline_mean, 0 AS baseline_std
          FROM gdelt.gold_event_windows FINAL
          CROSS JOIN latest
          WHERE latest.ts > toDateTime(0) AND window_len = {win:String} AND window_start = latest.ts
          `,
          { win },
        );
        const normalized = rows.map((r) => ({
          ...r,
          window_start: toIsoUtc(r.window_start),
          window_end: toIsoUtc(r.window_end),
          events: Number(r.events),
          mentions: Number(r.mentions),
          articles: Number(r.articles),
          avg_tone: Number(r.avg_tone ?? 0),
          avg_goldstein: Number(r.avg_goldstein ?? 0),
          baseline_mean: 0,
          baseline_std: 0,
        }));
        const items = computeGeoConcentration(normalized, limit);
        res.json({
          mode: 'live',
          window: win,
          hhi_index: items[0]?.hhi_index ?? 0,
          items: items.map((r) => ({ ...r, country_name: COUNTRY_NAMES[r.country] ?? r.country })),
        });
        return;
      } catch (err) {
        res.json({
          mode: 'live',
          liveConnected: false,
          error: err instanceof Error ? err.message : 'Unable to query ClickHouse geo concentration.',
          hhi_index: 0,
          items: [],
        });
        return;
      }
    }

    const items = computeGeoConcentration(
      goldRows.filter((r) => r.window_len === win),
      limit,
    );
    res.json({
      mode: 'mock',
      window: win,
      hhi_index: items[0]?.hhi_index ?? 0,
      items: items.map((r) => ({ ...r, country_name: COUNTRY_NAMES[r.country] ?? r.country })),
    });
  });

  app.get('/api/rolling', async (req, res) => {
    const mode = validMode(req.query.mode);
    const win = validWindow(req.query.window, '15m');

    if (mode === 'live') {
      try {
        const rows = await queryClickHouseJson<{
          window_start: string;
          total_events: number;
          total_mentions: number;
          total_articles: number;
          weighted_tone: number;
        }>(
          `
          SELECT window_start,
                 sum(events) AS total_events,
                 sum(mentions) AS total_mentions,
                 sum(articles) AS total_articles,
                 sum(avg_tone * events) / nullIf(sum(events), 0) AS weighted_tone
          FROM gdelt.gold_event_windows FINAL
          WHERE window_len = {win:String}
          GROUP BY window_start
          ORDER BY window_start DESC
          LIMIT 24
          `,
          { win },
        );
        const series = rows.reverse().map((r) => {
          const tone = Number(r.weighted_tone ?? 0);
          return {
            window_start: toIsoUtc(r.window_start),
            events: Number(r.total_events ?? 0),
            mentions: Number(r.total_mentions ?? 0),
            articles: Number(r.total_articles ?? 0),
            avg_tone: Number.isFinite(tone) ? Number(tone.toFixed(2)) : 0,
          };
        });
        res.json({ mode: 'live', window: win, series });
        return;
      } catch (err) {
        res.json({
          mode: 'live',
          liveConnected: false,
          error: err instanceof Error ? err.message : 'Unable to query ClickHouse rolling series.',
          series: [],
        });
        return;
      }
    }

    const latestTotal = goldRows.filter((r) => r.window_len === win).reduce((s, r) => s + r.events, 0);
    res.json({ mode: 'mock', window: win, series: buildRollingSeries(win, latestTotal) });
  });

  app.get('/api/categories', async (req, res) => {
    const mode = validMode(req.query.mode);
    const win = validWindow(req.query.window, '1h');

    if (mode === 'live') {
      try {
        const rows = await queryClickHouseJson<{
          event_root: string;
          total_events: number;
          total_mentions: number;
          weighted_tone: number;
        }>(
          `
          WITH latest AS (
            SELECT max(window_start) AS ts FROM gdelt.gold_event_windows WHERE window_len = {win:String}
          )
          SELECT event_root,
                 sum(events) AS total_events,
                 sum(mentions) AS total_mentions,
                 sum(avg_tone * events) / nullIf(sum(events), 0) AS weighted_tone
          FROM gdelt.gold_event_windows FINAL
          CROSS JOIN latest
          WHERE latest.ts > toDateTime(0)
            AND window_len = {win:String}
            AND (
              (window_len = '15m' AND toMinute(window_start) % 15 = 0 AND window_start > latest.ts - INTERVAL 6 HOUR)
              OR (window_len = '1h' AND toMinute(window_start) = 0 AND window_start > latest.ts - INTERVAL 24 HOUR)
              OR (window_len = '24h' AND window_start = latest.ts)
            )
          GROUP BY event_root
          ORDER BY total_events DESC
          `,
          { win },
        );
        const items = rows.map((r) => {
          const tone = Number(r.weighted_tone ?? 0);
          return {
            event_root: String(r.event_root),
            label: CAMEO_ROOT_LABELS[String(r.event_root)] ?? `CAMEO ${r.event_root}`,
            events: Number(r.total_events ?? 0),
            mentions: Number(r.total_mentions ?? 0),
            avg_tone: Number.isFinite(tone) ? Number(tone.toFixed(2)) : 0,
          };
        });
        res.json({ mode: 'live', window: win, items });
        return;
      } catch (err) {
        res.json({
          mode: 'live',
          liveConnected: false,
          window: win,
          error: err instanceof Error ? err.message : 'Unable to query ClickHouse categories.',
          items: [],
        });
        return;
      }
    }

    const byRoot = new Map<string, { events: number; mentions: number; toneSum: number; count: number }>();
    for (const r of goldRows.filter((x) => x.window_len === win)) {
      const cur = byRoot.get(r.event_root) ?? { events: 0, mentions: 0, toneSum: 0, count: 0 };
      cur.events += r.events;
      cur.mentions += r.mentions;
      cur.toneSum += r.avg_tone * r.events;
      cur.count += r.events;
      byRoot.set(r.event_root, cur);
    }
    const items = Array.from(byRoot.entries())
      .map(([event_root, v]) => ({
        event_root,
        label: CAMEO_ROOT_LABELS[event_root] ?? `CAMEO ${event_root}`,
        events: v.events,
        mentions: v.mentions,
        avg_tone: v.count > 0 ? Number((v.toneSum / v.count).toFixed(2)) : 0,
      }))
      .sort((a, b) => b.events - a.events);
    res.json({ mode: 'mock', window: win, items });
  });

  app.get('/api/country/:country', async (req, res) => {
    const mode = validMode(req.query.mode);
    const country = String(req.params.country || '').toUpperCase().replace(/[^A-Z]/g, '').slice(0, 3);
    const win = validWindow(req.query.window, '1h');

    if (mode === 'live') {
      try {
        const rows = await queryClickHouseJson<GoldEventRow>(
          `
          WITH latest AS (
            SELECT max(window_start) AS ts FROM gdelt.gold_event_windows WHERE window_len = {win:String}
          )
          SELECT g.window_len AS window_len,
                 g.window_start AS window_start,
                 g.window_end AS window_end,
                 g.country AS country, g.event_root AS event_root, g.event_code AS event_code,
                 toUInt64(g.events) AS events, toUInt64(g.mentions) AS mentions, toUInt64(g.articles) AS articles,
                 g.avg_tone AS avg_tone, g.avg_goldstein AS avg_goldstein,
                 coalesce(b.mean_events, 0) AS baseline_mean, coalesce(b.std_events, 0) AS baseline_std
          FROM gdelt.gold_event_windows AS g FINAL
          CROSS JOIN latest
          LEFT JOIN gdelt.baseline_slot AS b
            ON b.window_len = g.window_len AND b.slot = g.slot
           AND b.country = g.country AND b.event_root = g.event_root AND b.event_code = g.event_code
          WHERE latest.ts > toDateTime(0) AND g.window_len = {win:String} AND g.window_start = latest.ts AND g.country = {country:String}
          ORDER BY g.events DESC
          LIMIT 50
          `,
          { win, country },
        );
        const items = rows.map((r) => ({
          ...scoreTopicRow({
            ...r,
            window_start: toIsoUtc(r.window_start),
            window_end: toIsoUtc(r.window_end),
            events: Number(r.events),
            mentions: Number(r.mentions),
            articles: Number(r.articles),
            avg_tone: Number(r.avg_tone ?? 0),
            avg_goldstein: Number(r.avg_goldstein ?? 0),
            baseline_mean: Number(r.baseline_mean ?? 0),
            baseline_std: Number(r.baseline_std ?? 0),
          }),
          root_label: CAMEO_ROOT_LABELS[r.event_root] ?? `CAMEO ${r.event_root}`,
        }));
        res.json({ mode: 'live', country, country_name: COUNTRY_NAMES[country] ?? country, window: win, items });
        return;
      } catch (err) {
        res.json({
          mode: 'live',
          liveConnected: false,
          country,
          country_name: COUNTRY_NAMES[country] ?? country,
          window: win,
          error: err instanceof Error ? err.message : 'Unable to query ClickHouse country breakdown.',
          items: [],
        });
        return;
      }
    }

    const items = goldRows
      .filter((r) => r.window_len === win && r.country === country)
      .map((r) => ({
        ...scoreTopicRow(r),
        root_label: CAMEO_ROOT_LABELS[r.event_root] ?? `CAMEO ${r.event_root}`,
      }))
      .sort((a, b) => b.events - a.events);
    res.json({
      mode: 'mock',
      country,
      country_name: COUNTRY_NAMES[country] ?? country,
      window: win,
      items,
    });
  });

  app.post('/api/inject-burst', (req, res) => {
    const mode = validMode(req.body?.mode ?? req.query.mode);
    const country = String(req.body?.country ?? 'UP').trim().toUpperCase().replace(/[^A-Z]/g, '').slice(0, 3) || 'ZZ';
    const event_code = String(req.body?.event_code ?? '190').trim().replace(/[^0-9]/g, '').slice(0, 4) || '190';
    const n = Math.min(10000, Math.max(10, Number(req.body?.n ?? 500) || 500));

    if (mode === 'live') {
      const validated = validateActionParams('burst', { country, event_code, n });
      if (!validated.ok) {
        res.status(400).json({ error: validated.error });
        return;
      }
      const spec = buildAllowListedCommand('burst', validated.params);
      const job: PipelineJobRecord = {
        id: `job-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
        actionId: 'burst',
        label: validated.action.label,
        mode: 'live',
        commandDisplay: spec.display,
        status: 'running',
        startedAt: new Date().toISOString(),
        finishedAt: null,
        exitCode: null,
        outputLines: [`$ ${spec.display}`],
      };
      recordJob(job);
      runLivePipelineAction(job, spec);
      res.json({ mode: 'live', job, injected: n, country, event_code });
      return;
    }

    injectBurstIntoMockState(country, event_code, n);
    const latest15m = goldRows.find(
      (r) => r.window_len === '15m' && r.country === country && r.event_code === event_code,
    );
    res.json({
      mode: 'mock',
      injected: n,
      country,
      event_code,
      scored_15m: latest15m ? scoreTopicRow(latest15m) : null,
    });
  });

  app.post('/api/reset-demo', (_req, res) => {
    goldRows = buildInitialGoldRows();
    pipelineRuntime = createInitialRuntimeState();
    res.json({ ok: true });
  });

  // ===== Pipeline Runner & Live Telemetry Routes =====

  app.get('/api/pipeline/actions', (_req, res) => {
    res.json({
      actions: PIPELINE_ACTIONS,
      jobs: jobHistory,
    });
  });

  app.post('/api/pipeline/run', (req, res) => {
    const actionId = String(req.body?.actionId ?? '');
    const mode = validMode(req.body?.mode);
    const rawParams = typeof req.body?.params === 'object' && req.body.params !== null ? req.body.params : {};

    const validated = validateActionParams(actionId, rawParams);
    if (!validated.ok) {
      res.status(400).json({ error: validated.error });
      return;
    }

    const spec = buildAllowListedCommand(actionId, validated.params);
    const job: PipelineJobRecord = {
      id: `job-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
      actionId,
      label: validated.action.label,
      mode,
      commandDisplay: spec.display,
      status: 'running',
      startedAt: new Date().toISOString(),
      finishedAt: null,
      exitCode: null,
      outputLines: [`$ ${spec.display}`],
    };
    recordJob(job);

    if (mode === 'live') {
      runLivePipelineAction(job, spec);
    } else {
      runMockPipelineAction(job, actionId, validated.params);
    }

    res.status(202).json({ job });
  });

  app.get('/api/pipeline/jobs/:id', (req, res) => {
    const job = jobHistory.find((j) => j.id === req.params.id);
    if (!job) {
      res.status(404).json({ error: 'Job not found' });
      return;
    }
    res.json({ job });
  });

  app.post('/api/pipeline/jobs/:id/stop', (req, res) => {
    const job = jobHistory.find((j) => j.id === req.params.id);
    if (!job) {
      res.status(404).json({ error: 'Job not found' });
      return;
    }
    const proc = activeLiveProcs.get(job.id);
    if (proc) {
      proc.kill('SIGTERM');
      activeLiveProcs.delete(job.id);
    }
    if (job.status === 'running') {
      job.status = 'stopped';
      job.exitCode = 143;
      job.finishedAt = new Date().toISOString();
      appendJobLog(job, '[runner] Job terminated by operator.');
    }
    res.json({ job });
  });

  app.get('/api/pipeline/telemetry', async (req, res) => {
    const mode = validMode(req.query.mode);
    if (mode === 'mock') {
      if (pipelineRuntime.streamingDeployed && pipelineRuntime.replayRunning) {
        pipelineRuntime.totalProcessedEvents += Math.round(350 * (pipelineRuntime.replaySpeedup / 900));
      }
      res.json(buildPipelineTelemetry(pipelineRuntime, 'mock'));
      return;
    }

    try {
      const [progressRows, latencyRows, goldCountRows, baselineCountRows, burstCountRows, replayClockRows] =
        await Promise.all([
          queryClickHouseJson<{
            job: string;
            latest_input_rps: number;
            latest_processed_rps: number;
            latest_kafka_lag: number;
            latest_state_rows: number;
            latest_state_bytes: number;
            latest_trigger_ms: number;
            total_input_rows: number;
          }>(
            `
            SELECT job,
                   argMax(input_rps, ts) AS latest_input_rps,
                   argMax(processed_rps, ts) AS latest_processed_rps,
                   argMax(kafka_lag, ts) AS latest_kafka_lag,
                   argMax(state_rows, ts) AS latest_state_rows,
                   argMax(state_bytes, ts) AS latest_state_bytes,
                   argMax(trigger_ms, ts) AS latest_trigger_ms,
                   sum(input_rows) AS total_input_rows
            FROM gdelt.ops_stream_progress
            WHERE ts >= now() - INTERVAL 15 MINUTE
            GROUP BY job
            `,
          ),
          queryClickHouseJson<{ job: string; latest_e2e_p95_ms: number }>(
            `
            SELECT job, argMax(e2e_p95_ms, ts) AS latest_e2e_p95_ms
            FROM gdelt.ops_latency
            WHERE ts >= now() - INTERVAL 15 MINUTE
            GROUP BY job
            `,
          ),
          queryClickHouseJson<{ cnt: number }>('SELECT count() AS cnt FROM gdelt.gold_event_windows FINAL'),
          queryClickHouseJson<{ cnt: number }>('SELECT count() AS cnt FROM gdelt.baseline_slot'),
          queryClickHouseJson<{ cnt: number }>(
            'SELECT count() AS cnt FROM gdelt.bursts FINAL WHERE is_burst = 1',
          ),
          queryClickHouseJson<{ replay_event_time: string; recent: number }>(
            `
            SELECT toString(argMax(event_ts, updated_at)) AS replay_event_time,
                   if(max(updated_at) >= now() - INTERVAL 2 MINUTE, 1, 0) AS recent
            FROM gdelt.ops_replay_clock FINAL
            `,
          ),
        ]);

      const latByJob = new Map(latencyRows.map((r) => [r.job, Number(r.latest_e2e_p95_ms ?? 0)]));
      const jobs: Partial<
        Record<
          'bronze' | 'silver' | 'gold_15m' | 'gold_1h' | 'gold_24h',
          {
            inputRps: number;
            processedRps: number;
            kafkaLag: number;
            stateRows: number;
            stateBytes: number;
            triggerMs: number;
            totalInputRows: number;
            e2eP95Ms?: number;
          }
        >
      > = {};

      for (const r of progressRows) {
        const key = r.job.includes('bronze')
          ? 'bronze'
          : r.job.includes('silver')
            ? 'silver'
            : r.job.includes('15m')
              ? 'gold_15m'
              : r.job.includes('1h')
                ? 'gold_1h'
                : r.job.includes('24h')
                  ? 'gold_24h'
                  : null;
        if (!key) continue;
        jobs[key] = {
          inputRps: Number(r.latest_input_rps ?? 0),
          processedRps: Number(r.latest_processed_rps ?? 0),
          kafkaLag: Number(r.latest_kafka_lag ?? 0),
          stateRows: Number(r.latest_state_rows ?? 0),
          stateBytes: Number(r.latest_state_bytes ?? 0),
          triggerMs: Number(r.latest_trigger_ms ?? 0),
          totalInputRows: Number(r.total_input_rows ?? 0),
          e2eP95Ms: latByJob.get(r.job),
        };
      }

      for (const r of latencyRows) {
        const key = r.job.includes('15m')
          ? 'gold_15m'
          : r.job.includes('1h')
            ? 'gold_1h'
            : r.job.includes('24h')
              ? 'gold_24h'
              : null;
        if (!key || jobs[key]) continue;
        jobs[key] = {
          inputRps: 0,
          processedRps: 0,
          kafkaLag: 0,
          stateRows: 0,
          stateBytes: 0,
          triggerMs: 0,
          totalInputRows: 0,
          e2eP95Ms: Number(r.latest_e2e_p95_ms ?? 0),
        };
      }

      const goldRowsCount = Number(goldCountRows[0]?.cnt ?? 0);
      const baselineRows = Number(baselineCountRows[0]?.cnt ?? 0);
      const activeBursts = Number(burstCountRows[0]?.cnt ?? 0);
      const replayClock = replayClockRows[0];

      res.json(
        buildPipelineTelemetry(pipelineRuntime, 'live', {
          liveConnected: true,
          liveNote: 'Connected to ClickHouse ops_stream_progress, ops_latency & ops_replay_clock.',
          silverInputRps: jobs.silver?.inputRps ?? 0,
          silverKafkaLag: jobs.silver?.kafkaLag ?? 0,
          silverStateRows: jobs.silver?.stateRows ?? 0,
          gold15InputRps: jobs.gold_15m?.inputRps ?? 0,
          gold15StateRows: jobs.gold_15m?.stateRows ?? 0,
          gold15LatencyMs: jobs.gold_15m?.e2eP95Ms ?? 0,
          clickhouseGoldRows: goldRowsCount,
          baselineRows,
          activeBursts,
          replayActive: Boolean(replayClock && Number(replayClock.recent) === 1),
          replayEventTime: replayClock?.replay_event_time && !replayClock.replay_event_time.startsWith('1970-')
            ? replayClock.replay_event_time
            : null,
          jobs,
        }),
      );
    } catch (err) {
      res.json(
        buildPipelineTelemetry(pipelineRuntime, 'live', {
          liveConnected: false,
          liveNote:
            err instanceof Error
              ? err.message
              : 'Live ClickHouse telemetry unavailable. Configure CLICKHOUSE_HOST in .env.',
          silverInputRps: 0,
          silverKafkaLag: 0,
          silverStateRows: 0,
          gold15InputRps: 0,
          gold15StateRows: 0,
          gold15LatencyMs: 0,
          clickhouseGoldRows: 0,
          baselineRows: 0,
          activeBursts: 0,
          replayActive: false,
          replayEventTime: null,
          jobs: {},
        }),
      );
    }
  });

  app.get('/api/config', (_req, res) => {
    const pipeline = readYamlSafe<Record<string, unknown>>('config/pipeline.yaml') ?? {};
    const laptop = readYamlSafe<ResourceProfile>('config/resource_profiles/laptop.yaml');
    const small = readYamlSafe<ResourceProfile>('config/resource_profiles/small.yaml');
    const medium = readYamlSafe<ResourceProfile>('config/resource_profiles/medium.yaml');
    res.json({
      pipeline,
      profiles: {
        ...(laptop ? { laptop: { profile: laptop, budget: evaluateResourceBudget(laptop) } } : {}),
        ...(small ? { small: { profile: small, budget: evaluateResourceBudget(small) } } : {}),
        ...(medium ? { medium: { profile: medium, budget: evaluateResourceBudget(medium) } } : {}),
      },
    });
  });

  app.get('/api/docs', (_req, res) => {
    const adrDir = path.join(ROOT, 'docs/adr');
    const adrs: { id: string; filename: string; title: string; content: string }[] = [];
    if (fs.existsSync(adrDir)) {
      for (const file of fs.readdirSync(adrDir).filter((f) => f.endsWith('.md') && !f.startsWith('0000')).sort()) {
        const content = fs.readFileSync(path.join(adrDir, file), 'utf8');
        const title = content.split('\n')[0]?.replace(/^#\s*/, '') || file;
        adrs.push({ id: file.slice(0, 4), filename: file, title, content });
      }
    }
    const queriesSql = fs.existsSync(path.join(ROOT, 'serving/clickhouse/queries.sql'))
      ? fs.readFileSync(path.join(ROOT, 'serving/clickhouse/queries.sql'), 'utf8')
      : '';
    const architectureMd = fs.existsSync(path.join(ROOT, 'docs/architecture.md'))
      ? fs.readFileSync(path.join(ROOT, 'docs/architecture.md'), 'utf8')
      : '';
    res.json({ adrs, queriesSql, architectureMd });
  });

  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.join(ROOT, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`GDELT Streaming Analytics server listening on http://0.0.0.0:${PORT}`);
  });
}

createServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
