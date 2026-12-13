export type PipelineMode = 'mock' | 'live';

export type NodeKind = 'source' | 'storage' | 'processor' | 'serving';

export type NodeStatus = 'active' | 'idle' | 'degraded' | 'offline';

export interface PipelineNodeDef {
  id: string;
  label: string;
  sublabel: string;
  kind: NodeKind;
  zone: string;
  x: number;
  y: number;
  width: number;
  height: number;
  resources: string;
  description: string;
  recordsInBlock: number;
  storageLabel: string;
  status: NodeStatus;
  extraMetrics: { label: string; value: string }[];
}

export interface PipelineEdgeDef {
  id: string;
  from: string;
  to: string;
  label: string;
  throughputRps: number;
  bandwidthMbps: number;
  latencyMs: number;
  lagRecords: number;
  semantics: string;
  isPrimaryTracePath?: boolean;
}

export interface MessageHopTrace {
  edgeId: string;
  fromNodeId: string;
  toNodeId: string;
  stageLabel: string;
  targetDurationMs: number;
  elapsedMs: number;
  status: 'completed' | 'in_flight' | 'pending';
}

export interface TrackedMessage {
  id: string;
  globalEventId: string;
  country: string;
  eventCode: string;
  eventRoot: string;
  isBurst: boolean;
  isCanary: boolean;
  producedAtMs: number;
  currentHopIndex: number;
  hopProgress: number; // 0..1 within current hop
  cumulativeLagMs: number;
  status: 'in_flight' | 'delivered';
  hops: MessageHopTrace[];
}

export interface PipelineRuntimeState {
  streamingDeployed: boolean;
  replayRunning: boolean;
  replaySpeedup: number;
  replayRateLimit: number;
  profile: 'laptop' | 'small' | 'medium';
  burstMultiplier: number;
  baselineReady: boolean;
  clickhouseInitialized: boolean;
  icebergInitialized: boolean;
  rawFilesDownloaded: number;
  totalProcessedEvents: number;
  dlqRecords: number;
  degradedNodeId: string | null;
}

export interface PipelineTelemetrySnapshot {
  mode: PipelineMode;
  liveConnected: boolean;
  liveNote?: string;
  updatedAt: string;
  runtime: PipelineRuntimeState;
  nodes: PipelineNodeDef[];
  edges: PipelineEdgeDef[];
}

export type ActionPhase = 'setup' | 'ingestion' | 'streaming' | 'verification';

export interface ActionParamSpec {
  key: string;
  label: string;
  type: 'select' | 'number' | 'text' | 'date';
  defaultValue: string | number;
  options?: { value: string; label: string }[];
  min?: number;
  max?: number;
  placeholder?: string;
}

export interface PipelineActionDef {
  id: string;
  phase: ActionPhase;
  label: string;
  description: string;
  makeTarget: string;
  commandPreview: string;
  params: ActionParamSpec[];
}

export const PRIMARY_TRACE_EDGE_IDS = [
  'e_replay_kafka',
  'e_kafka_silver',
  'e_silver_iceberg',
  'e_iceberg_gold15',
  'e_gold15_ch',
  'e_ch_api',
] as const;

export const ALLOWED_PROFILES = ['laptop', 'small', 'medium'] as const;
export const ALLOWED_CHAOS_SCENARIOS = [
  'kill_executor_silver',
  'kill_executor_gold15',
  'kill_driver_silver',
  'kill_kafka_broker',
  'kill_clickhouse',
] as const;

export function createInitialRuntimeState(): PipelineRuntimeState {
  return {
    streamingDeployed: true,
    replayRunning: true,
    replaySpeedup: 900,
    replayRateLimit: 0,
    profile: 'small',
    burstMultiplier: 1,
    baselineReady: true,
    clickhouseInitialized: true,
    icebergInitialized: true,
    rawFilesDownloaded: 1344,
    totalProcessedEvents: 1_842_600,
    dlqRecords: 412,
    degradedNodeId: null,
  };
}

export interface LiveJobTelemetry {
  inputRps: number;
  processedRps: number;
  kafkaLag: number;
  stateRows: number;
  stateBytes: number;
  triggerMs: number;
  totalInputRows: number;
  e2eP95Ms?: number;
}

export function buildPipelineTelemetry(
  runtime: PipelineRuntimeState,
  mode: PipelineMode,
  liveOverrides?: {
    liveConnected: boolean;
    liveNote?: string;
    silverInputRps?: number;
    silverKafkaLag?: number;
    silverStateRows?: number;
    gold15InputRps?: number;
    gold15LatencyMs?: number;
    gold15StateRows?: number;
    clickhouseGoldRows?: number;
    baselineRows?: number;
    activeBursts?: number;
    replayActive?: boolean;
    replayEventTime?: string | null;
    jobs?: Partial<Record<'bronze' | 'silver' | 'gold_15m' | 'gold_1h' | 'gold_24h', LiveJobTelemetry>>;
  },
): PipelineTelemetrySnapshot {
  const isLive = mode === 'live';
  const liveConnected = liveOverrides?.liveConnected ?? !isLive;
  const liveJobs = liveOverrides?.jobs ?? {};
  const fmtBytes = (b: number) =>
    b >= 1024 * 1024 ? `${(b / (1024 * 1024)).toFixed(1)} MB` : b >= 1024 ? `${(b / 1024).toFixed(0)} KB` : `${b} B`;

  const activeStream = isLive
    ? liveConnected && (Boolean(liveJobs.silver) || Boolean(liveJobs.gold_15m) || Boolean(liveOverrides?.replayActive))
    : runtime.streamingDeployed && runtime.replayRunning;
  const speedFactor = Math.max(0.15, Math.min(4.0, runtime.replaySpeedup / 900));
  const rateCap = runtime.replayRateLimit > 0 ? runtime.replayRateLimit : Infinity;
  const baseRps = isLive
    ? Math.round(liveJobs.silver?.inputRps ?? liveOverrides?.silverInputRps ?? 0)
    : activeStream
      ? Math.min(rateCap, Math.round(2400 * speedFactor * runtime.burstMultiplier))
      : 0;

  const bronzeJob = liveJobs.bronze;
  const silverJob = liveJobs.silver;
  const gold15Job = liveJobs.gold_15m;
  const gold1hJob = liveJobs.gold_1h;
  const gold24hJob = liveJobs.gold_24h;

  const bronzeRps = isLive ? Math.round(bronzeJob?.inputRps ?? 0) : activeStream ? baseRps : 0;
  const silverRps = isLive
    ? Math.round(silverJob?.inputRps ?? liveOverrides?.silverInputRps ?? 0)
    : baseRps;
  const silverLag = isLive
    ? Math.max(0, Math.round(silverJob?.kafkaLag ?? liveOverrides?.silverKafkaLag ?? 0))
    : activeStream
      ? Math.round(1450 * speedFactor * runtime.burstMultiplier)
      : 0;
  const gold15Rps = isLive
    ? Math.round(gold15Job?.inputRps ?? liveOverrides?.gold15InputRps ?? 0)
    : Math.round(silverRps * 0.992);
  const gold1hRps = isLive ? Math.round(gold1hJob?.inputRps ?? 0) : Math.round(silverRps * 0.992);
  const gold24hRps = isLive ? Math.round(gold24hJob?.inputRps ?? 0) : Math.round(silverRps * 0.992);
  const gold15Latency = isLive
    ? Math.round(gold15Job?.e2eP95Ms ?? liveOverrides?.gold15LatencyMs ?? 0)
    : activeStream
      ? Math.round(4200 + 850 * speedFactor)
      : 0;
  const chRows = isLive
    ? (liveOverrides?.clickhouseGoldRows ?? 0)
    : Math.round(runtime.totalProcessedEvents * 0.085);
  const silverTotalEvents = isLive
    ? (silverJob?.totalInputRows ?? 0)
    : runtime.totalProcessedEvents;
  const bronzeTotalEvents = isLive
    ? (bronzeJob?.totalInputRows ?? 0)
    : runtime.totalProcessedEvents + runtime.dlqRecords;
  const baselineReady = isLive ? (liveOverrides?.baselineRows ?? 0) > 0 : runtime.baselineReady;

  const nodeStatus = (id: string, requiresStream = false): NodeStatus => {
    if (runtime.degradedNodeId === id) return 'degraded';
    if (isLive && !liveConnected) return 'offline';
    if (isLive) {
      if (id === 'bronze_job') return bronzeJob ? 'active' : 'idle';
      if (id === 'silver_job') return silverJob ? 'active' : 'idle';
      if (id === 'gold_15m') return gold15Job ? 'active' : 'idle';
      if (id === 'gold_1h') return gold1hJob ? 'active' : 'idle';
      if (id === 'gold_24h') return gold24hJob ? 'active' : 'idle';
      if (id === 'iceberg_bronze') return bronzeJob ? 'active' : 'idle';
      if (id === 'replay_producer') return liveOverrides?.replayActive || silverRps > 0 ? 'active' : 'idle';
      if (id === 'downloader') return 'idle';
      if (id === 'clickhouse' || id === 'serving_api') return 'active';
      if (id === 'kafka_raw' || id === 'minio_raw' || id === 'gdelt_source' || id === 'iceberg_silver' || id === 'iceberg_gold' || id === 'silver_dlq') {
        return activeStream || chRows > 0 ? 'active' : 'idle';
      }
      return 'active';
    }
    if (requiresStream && !runtime.streamingDeployed) return 'idle';
    if (id === 'replay_producer' && !runtime.replayRunning) return 'idle';
    return 'active';
  };

  const nodes: PipelineNodeDef[] = [
    // Col 1: Ingestion & Raw
    {
      id: 'gdelt_source',
      label: 'GDELT 2.0 Feed',
      sublabel: 'Global events (15m CSV)',
      kind: 'source',
      zone: 'Ingestion',
      x: 22,
      y: 66,
      width: 158,
      height: 66,
      resources: 'External HTTP feed',
      description: 'Public GDELT 2.0 export feed publishing 15-minute event snapshots worldwide.',
      recordsInBlock: isLive ? silverTotalEvents : runtime.rawFilesDownloaded * 2150,
      storageLabel: isLive ? 'GDELT 2.0 export' : `${runtime.rawFilesDownloaded.toLocaleString()} files`,
      status: nodeStatus('gdelt_source'),
      extraMetrics: [
        { label: 'Cadence', value: '1 file / 15m' },
        { label: 'Columns', value: '61 TSV fields' },
      ],
    },
    {
      id: 'downloader',
      label: 'Downloader / Poller',
      sublabel: 'ingestion/gdelt_downloader',
      kind: 'processor',
      zone: 'Ingestion',
      x: 22,
      y: 186,
      width: 158,
      height: 66,
      resources: '0.25 vCPU · 512 MiB',
      description: 'Downloads immutable GDELT zip files with retry/backoff into MinIO raw zone.',
      recordsInBlock: isLive ? 0 : activeStream ? 2400 : 0,
      storageLabel: 'Batch / poller worker',
      status: nodeStatus('downloader'),
      extraMetrics: [
        { label: 'Retries', value: '3× + dead-letter' },
        { label: 'Mode', value: isLive ? (liveOverrides?.replayActive ? 'Archive replay' : 'Standby') : runtime.replayRunning ? 'Replay archive' : 'Standby' },
      ],
    },
    {
      id: 'minio_raw',
      label: 'MinIO Raw Zone',
      sublabel: 's3://gdelt/raw/*.zip',
      kind: 'storage',
      zone: 'Ingestion',
      x: 22,
      y: 306,
      width: 158,
      height: 66,
      resources: runtime.profile === 'medium' ? '1 vCPU · 4 GiB · S3' : runtime.profile === 'laptop' ? '0.25 vCPU · 0.5 GiB · S3' : '0.5 vCPU · 2 GiB · S3',
      description: 'Immutable archive of raw GDELT export zips plus Spark streaming checkpoints.',
      recordsInBlock: isLive ? silverTotalEvents : runtime.rawFilesDownloaded * 2150,
      storageLabel: isLive ? 's3://gdelt/raw/' : `${(runtime.rawFilesDownloaded * 0.42).toFixed(1)} MB`,
      status: nodeStatus('minio_raw'),
      extraMetrics: [
        { label: 'Source', value: isLive ? 'Live MinIO archive' : `${runtime.rawFilesDownloaded.toLocaleString()} files` },
        { label: 'Protected', value: 'Never reset' },
      ],
    },
    {
      id: 'replay_producer',
      label: 'Replay Producer',
      sublabel: isLive ? (liveOverrides?.replayEventTime ? `clock ${liveOverrides.replayEventTime.slice(0, 16)}` : 'ops_replay_clock') : `${runtime.replaySpeedup}× speedup`,
      kind: 'processor',
      zone: 'Ingestion',
      x: 22,
      y: 426,
      width: 158,
      height: 66,
      resources: runtime.profile === 'medium' ? '1 vCPU · 2 GiB' : runtime.profile === 'laptop' ? '0.25 vCPU · 0.5 GiB' : '0.5 vCPU · 1 GiB',
      description: 'Streams raw CSV rows into Kafka with configurable speedup, rate cap, and burst injection.',
      recordsInBlock: isLive ? silverRps : activeStream ? Math.round(baseRps * 0.45) : 0,
      storageLabel: isLive ? `${silverRps.toLocaleString()} rps` : 'Buffer 1M msgs',
      status: nodeStatus('replay_producer'),
      extraMetrics: [
        { label: 'Replay clock', value: isLive ? (liveOverrides?.replayEventTime?.slice(0, 19) ?? 'Idle') : `${runtime.replaySpeedup}×` },
        { label: 'Output rate', value: `${silverRps.toLocaleString()} rps` },
      ],
    },

    // Col 2: Event Bus
    {
      id: 'kafka_raw',
      label: 'Kafka Bus',
      sublabel: 'gdelt.events.raw (6p)',
      kind: 'storage',
      zone: 'Kafka',
      x: 222,
      y: 230,
      width: 158,
      height: 112,
      resources: runtime.profile === 'medium' ? '3 vCPU · 8 GiB' : runtime.profile === 'laptop' ? '0.5 vCPU · 1 GiB' : '1.5 vCPU · 4 GiB',
      description: 'Partitioned event log keyed by GLOBALEVENTID with idempotent producers and 168h retention.',
      recordsInBlock: isLive ? silverLag : silverLag + (activeStream ? 18_400 : 12_000),
      storageLabel: '6 partitions · LZ4',
      status: nodeStatus('kafka_raw'),
      extraMetrics: [
        { label: 'Consumer lag', value: `${silverLag.toLocaleString()} recs` },
        { label: 'Ingress rate', value: `${silverRps.toLocaleString()} rps` },
      ],
    },

    // Col 3: Spark Bronze & Silver
    {
      id: 'bronze_job',
      label: 'Spark Bronze Job',
      sublabel: 'streaming/bronze_job.py',
      kind: 'processor',
      zone: 'Spark Streaming',
      x: 424,
      y: 86,
      width: 162,
      height: 70,
      resources: runtime.profile === 'medium' ? '2 exec · 3 vCPU · 10 GiB' : runtime.profile === 'laptop' ? '1 exec · 1 vCPU · 1.25 GiB' : '1 exec · 2 vCPU · 3.5 GiB',
      description: 'Appends raw Kafka envelopes directly into Iceberg Bronze for full audit replay.',
      recordsInBlock: isLive ? (bronzeJob ? Math.round(bronzeJob.processedRps) : 0) : activeStream ? Math.round(baseRps * 12) : 0,
      storageLabel: isLive ? (bronzeJob ? `Trigger ${Math.round(bronzeJob.triggerMs)} ms` : 'Not deployed / idle') : 'Trigger 10s',
      status: nodeStatus('bronze_job', true),
      extraMetrics: [
        { label: 'Input rate', value: `${bronzeRps.toLocaleString()} rps` },
        { label: 'State', value: bronzeJob ? 'Active (stateless)' : isLive ? 'Idle' : 'Stateless' },
      ],
    },
    {
      id: 'silver_job',
      label: 'Spark Silver Job',
      sublabel: 'parse · validate · dedup',
      kind: 'processor',
      zone: 'Spark Streaming',
      x: 424,
      y: 248,
      width: 162,
      height: 76,
      resources: runtime.profile === 'medium' ? '2 exec · 3 vCPU' : runtime.profile === 'laptop' ? '1 exec · 1 vCPU · 1.5 GiB' : '1 exec · 2 vCPU',
      description: 'Parses 61-column TSV, enforces DATEADDED watermark (30m), deduplicates GLOBALEVENTID, routes malformed rows to DLQ.',
      recordsInBlock: isLive ? (silverJob?.stateRows ?? 0) : activeStream ? 48_200 : 0,
      storageLabel: isLive
        ? silverJob
          ? `RocksDB ${fmtBytes(silverJob.stateBytes)}`
          : 'Not deployed / idle'
        : 'RocksDB state 184 MB',
      status: nodeStatus('silver_job', true),
      extraMetrics: [
        { label: 'Trigger', value: isLive && silverJob ? `${Math.round(silverJob.triggerMs)} ms` : '30 min (DATEADDED)' },
        { label: 'Dedup state', value: `${(isLive ? (silverJob?.stateRows ?? 0) : 48_200).toLocaleString()} keys` },
      ],
    },

    // Col 4: Iceberg Bronze/Silver/DLQ
    {
      id: 'iceberg_bronze',
      label: 'Iceberg Bronze',
      sublabel: 'gdelt.bronze.events_raw',
      kind: 'storage',
      zone: 'Iceberg Lakehouse',
      x: 628,
      y: 86,
      width: 162,
      height: 70,
      resources: 'Parquet · MinIO S3',
      description: 'Immutable append-only raw event table partitioned by days(kafka_ts).',
      recordsInBlock: bronzeTotalEvents,
      storageLabel: isLive ? (bronzeJob ? 'Active Iceberg table' : 'Idle (bronze off)') : '642 MB Parquet',
      status: isLive ? nodeStatus('iceberg_bronze') : runtime.icebergInitialized ? nodeStatus('iceberg_bronze') : 'idle',
      extraMetrics: [
        { label: 'Partition', value: 'days(kafka_ts)' },
        { label: 'Snapshots', value: 'Retain last 20' },
      ],
    },
    {
      id: 'iceberg_silver',
      label: 'Iceberg Silver',
      sublabel: 'gdelt.silver.events',
      kind: 'storage',
      zone: 'Iceberg Lakehouse',
      x: 628,
      y: 234,
      width: 162,
      height: 74,
      resources: 'Parquet · MinIO S3',
      description: 'Typed, validated, deduplicated events read incrementally by all three Gold window jobs.',
      recordsInBlock: silverTotalEvents,
      storageLabel: isLive ? 'Parquet ZSTD · S3' : '418 MB Parquet',
      status: isLive ? nodeStatus('iceberg_silver') : runtime.icebergInitialized ? nodeStatus('iceberg_silver') : 'idle',
      extraMetrics: [
        { label: 'Partition', value: 'days(event_ts)' },
        { label: 'Live ingested', value: `${silverTotalEvents.toLocaleString()} rows` },
      ],
    },
    {
      id: 'silver_dlq',
      label: 'Silver DLQ',
      sublabel: 'gdelt.silver.events_dlq',
      kind: 'storage',
      zone: 'Iceberg Lakehouse',
      x: 628,
      y: 376,
      width: 162,
      height: 66,
      resources: 'Parquet · MinIO S3',
      description: 'Dead-letter quarantine table storing malformed TSV rows with parse reason.',
      recordsInBlock: isLive ? 0 : runtime.dlqRecords,
      storageLabel: isLive ? 'Iceberg DLQ table' : '1.2 MB Parquet',
      status: nodeStatus('silver_dlq'),
      extraMetrics: [
        { label: 'Audit', value: isLive ? 'verify_consistency.py' : `${((runtime.dlqRecords / Math.max(1, runtime.totalProcessedEvents)) * 100).toFixed(3)}%` },
        { label: 'Quarantine', value: 'Non-blocking' },
      ],
    },

    // Col 5: Gold Sliding Windows
    {
      id: 'gold_15m',
      label: 'Gold Job (15m)',
      sublabel: 'slide 5m · burst Z-score',
      kind: 'processor',
      zone: 'Gold Analytics',
      x: 832,
      y: 120,
      width: 158,
      height: 70,
      resources: runtime.profile === 'medium' ? '2 exec · 3 vCPU' : runtime.profile === 'laptop' ? '1 exec · 1 vCPU · 1.5 GiB' : '1 exec · 2 vCPU',
      description: 'Real-time 15m sliding window aggregation, baseline Z-score burst detection, and ClickHouse upsert.',
      recordsInBlock: isLive ? (gold15Job?.stateRows ?? 0) : activeStream ? 14_820 : 0,
      storageLabel: isLive
        ? gold15Job
          ? `RocksDB ${fmtBytes(gold15Job.stateBytes)}`
          : 'Not deployed / idle'
        : 'State 62 MB',
      status: nodeStatus('gold_15m', true),
      extraMetrics: [
        { label: 'Trigger', value: isLive && gold15Job ? `${Math.round(gold15Job.triggerMs)} ms` : '15s micro-batch' },
        { label: 'E2E p95', value: `${gold15Latency.toLocaleString()} ms` },
      ],
    },
    {
      id: 'gold_1h',
      label: 'Gold Job (1h)',
      sublabel: 'slide 15m · regional trend',
      kind: 'processor',
      zone: 'Gold Analytics',
      x: 832,
      y: 236,
      width: 158,
      height: 70,
      resources: runtime.profile === 'medium' ? '2 exec · 3 vCPU' : runtime.profile === 'laptop' ? '1 exec · 1 vCPU · 1.25 GiB' : '1 exec · 2 vCPU',
      description: '1-hour sliding window aggregation for medium-horizon event momentum and country drilldowns.',
      recordsInBlock: isLive ? (gold1hJob?.stateRows ?? 0) : activeStream ? 29_400 : 0,
      storageLabel: isLive
        ? gold1hJob
          ? `RocksDB ${fmtBytes(gold1hJob.stateBytes)}`
          : 'Not deployed / idle'
        : 'State 108 MB',
      status: nodeStatus('gold_1h', true),
      extraMetrics: [
        { label: 'Trigger', value: isLive ? (gold1hJob ? `${Math.round(gold1hJob.triggerMs)} ms` : 'Idle') : '15s micro-batch' },
        { label: 'Baseline', value: baselineReady ? 'Loaded (672 slots)' : 'Pending' },
      ],
    },
    {
      id: 'gold_24h',
      label: 'Gold Job (24h)',
      sublabel: 'slide 1h · geo HHI',
      kind: 'processor',
      zone: 'Gold Analytics',
      x: 832,
      y: 352,
      width: 158,
      height: 70,
      resources: runtime.profile === 'medium' ? '2 exec · 3 vCPU' : runtime.profile === 'laptop' ? '1 exec · 1 vCPU · 1.5 GiB' : '1 exec · 2 vCPU',
      description: '24-hour sliding window aggregation computing geographic concentration (HHI) and daily rollups.',
      recordsInBlock: isLive ? (gold24hJob?.stateRows ?? 0) : activeStream ? 76_100 : 0,
      storageLabel: isLive
        ? gold24hJob
          ? `RocksDB ${fmtBytes(gold24hJob.stateBytes)}`
          : 'Not deployed / idle'
        : 'State 240 MB',
      status: nodeStatus('gold_24h', true),
      extraMetrics: [
        { label: 'Trigger', value: isLive ? (gold24hJob ? `${Math.round(gold24hJob.triggerMs)} ms` : 'Idle') : '15s micro-batch' },
        { label: 'Baseline', value: baselineReady ? 'Loaded (672 slots)' : 'Pending' },
      ],
    },

    // Col 6: Gold Storage & Serving
    {
      id: 'iceberg_gold',
      label: 'Iceberg Gold',
      sublabel: 'gdelt.gold.event_windows_*',
      kind: 'storage',
      zone: 'Serving',
      x: 1036,
      y: 100,
      width: 176,
      height: 70,
      resources: 'MERGE INTO · Parquet',
      description: 'Per-window lakehouse gold tables (15m, 1h, 24h) written idempotently via single-writer MERGE INTO.',
      recordsInBlock: chRows,
      storageLabel: isLive ? '3 single-writer tables' : '94 MB Parquet',
      status: isLive ? nodeStatus('iceberg_gold') : runtime.icebergInitialized ? nodeStatus('iceberg_gold') : 'idle',
      extraMetrics: [
        { label: 'Upsert', value: 'MERGE on key' },
        { label: 'Audit', value: 'Stream vs Batch' },
      ],
    },
    {
      id: 'clickhouse',
      label: 'ClickHouse Serving',
      sublabel: 'ReplacingMergeTree(ver)',
      kind: 'storage',
      zone: 'Serving',
      x: 1036,
      y: 236,
      width: 176,
      height: 74,
      resources: runtime.profile === 'medium' ? '2 vCPU · 8 GiB' : runtime.profile === 'laptop' ? '0.5 vCPU · 1 GiB' : '1 vCPU · 4 GiB',
      description: 'Low-latency OLAP store holding gold_event_windows, bursts, baseline_slot, and ops_* telemetry.',
      recordsInBlock: chRows,
      storageLabel: 'TTL 60d (sunk_at)',
      status: isLive ? nodeStatus('clickhouse') : runtime.clickhouseInitialized ? nodeStatus('clickhouse') : 'idle',
      extraMetrics: [
        { label: 'Baseline slots', value: isLive ? `${(liveOverrides?.baselineRows ?? 0).toLocaleString()} rows` : 'Loaded' },
        { label: 'Active bursts', value: isLive ? `${(liveOverrides?.activeBursts ?? 0).toLocaleString()}` : 'Simulated' },
      ],
    },
    {
      id: 'serving_api',
      label: 'API · Grafana · UI',
      sublabel: 'FastAPI + Dashboards',
      kind: 'serving',
      zone: 'Serving',
      x: 1036,
      y: 376,
      width: 176,
      height: 70,
      resources: runtime.profile === 'medium' ? '0.5 vCPU · 1 GiB' : runtime.profile === 'laptop' ? '0.15 vCPU · 0.25 GiB' : '0.25 vCPU · 0.5 GiB',
      description: 'Serves /top-rising, /bursts, /geo-concentration, Grafana News Attention & Stream Ops, and this Web Console.',
      recordsInBlock: isLive ? (liveOverrides?.activeBursts ?? 0) : activeStream ? 120 : 0,
      storageLabel: 'REST + Prometheus',
      status: nodeStatus('serving_api'),
      extraMetrics: [
        { label: 'Refresh', value: '2.5s–15s polling' },
        { label: 'Endpoints', value: '6 serving routes' },
      ],
    },
  ];

  const mbps = (rps: number, bytesPerRec = 420) => Number(((rps * bytesPerRec) / (1024 * 1024)).toFixed(2));

  const edges: PipelineEdgeDef[] = [
    {
      id: 'e_gdelt_dl',
      from: 'gdelt_source',
      to: 'downloader',
      label: 'HTTPS zip',
      throughputRps: isLive ? 0 : activeStream ? 120 : 0,
      bandwidthMbps: mbps(isLive ? 0 : activeStream ? 120 : 0, 180),
      latencyMs: isLive ? 0 : 320,
      lagRecords: 0,
      semantics: 'Idempotent file fetch (MD5/name dedup)',
    },
    {
      id: 'e_dl_minio',
      from: 'downloader',
      to: 'minio_raw',
      label: 'S3 PutObject',
      throughputRps: isLive ? 0 : activeStream ? 120 : 0,
      bandwidthMbps: mbps(isLive ? 0 : activeStream ? 120 : 0, 180),
      latencyMs: isLive ? 0 : 85,
      lagRecords: 0,
      semantics: 'Immutable raw archive',
    },
    {
      id: 'e_minio_replay',
      from: 'minio_raw',
      to: 'replay_producer',
      label: 'Zip stream read',
      throughputRps: silverRps,
      bandwidthMbps: mbps(silverRps, 380),
      latencyMs: silverRps > 0 ? 140 : 0,
      lagRecords: 0,
      semantics: 'Ordered DATEADDED replay',
    },
    {
      id: 'e_replay_kafka',
      from: 'replay_producer',
      to: 'kafka_raw',
      label: 'Kafka produce',
      throughputRps: silverRps,
      bandwidthMbps: mbps(silverRps, 440),
      latencyMs: silverRps > 0 ? Math.round(45 + 15 * speedFactor) : 0,
      lagRecords: isLive ? 0 : activeStream ? Math.round(baseRps * 0.08) : 0,
      semantics: 'enable.idempotence=true · acks=all',
      isPrimaryTracePath: true,
    },
    {
      id: 'e_kafka_bronze',
      from: 'kafka_raw',
      to: 'bronze_job',
      label: 'Kafka consumer',
      throughputRps: bronzeRps,
      bandwidthMbps: mbps(bronzeRps, 440),
      latencyMs: isLive ? Math.round(bronzeJob?.triggerMs ?? 0) : activeStream ? 1100 : 0,
      lagRecords: isLive ? Math.max(0, Math.round(bronzeJob?.kafkaLag ?? 0)) : activeStream ? Math.round(silverLag * 0.8) : 0,
      semantics: 'Checkpoint offsets in S3',
    },
    {
      id: 'e_bronze_iceberg',
      from: 'bronze_job',
      to: 'iceberg_bronze',
      label: 'Iceberg append',
      throughputRps: bronzeRps,
      bandwidthMbps: mbps(bronzeRps, 220),
      latencyMs: isLive ? Math.round(bronzeJob?.triggerMs ?? 0) : activeStream ? 2400 : 0,
      lagRecords: 0,
      semantics: 'Epoch-idempotent Iceberg commit',
    },
    {
      id: 'e_kafka_silver',
      from: 'kafka_raw',
      to: 'silver_job',
      label: 'Kafka consumer',
      throughputRps: silverRps,
      bandwidthMbps: mbps(silverRps, 440),
      latencyMs: isLive ? Math.round(silverJob?.triggerMs ?? 0) : activeStream ? Math.round(620 + 240 * speedFactor) : 0,
      lagRecords: silverLag,
      semantics: 'At-least-once read + watermark dedup',
      isPrimaryTracePath: true,
    },
    {
      id: 'e_silver_iceberg',
      from: 'silver_job',
      to: 'iceberg_silver',
      label: 'Valid events',
      throughputRps: isLive ? Math.round(silverJob?.processedRps ?? silverRps) : Math.round(silverRps * 0.996),
      bandwidthMbps: mbps(isLive ? Math.round(silverJob?.processedRps ?? silverRps) : Math.round(silverRps * 0.996), 310),
      latencyMs: isLive ? Math.round(silverJob?.triggerMs ?? 0) : activeStream ? Math.round(1450 + 280 * speedFactor) : 0,
      lagRecords: 0,
      semantics: 'dropDuplicatesWithinWatermark + Iceberg commit',
      isPrimaryTracePath: true,
    },
    {
      id: 'e_silver_dlq',
      from: 'silver_job',
      to: 'silver_dlq',
      label: 'Malformed rows',
      throughputRps: isLive ? 0 : activeStream ? Math.max(1, Math.round(silverRps * 0.004)) : 0,
      bandwidthMbps: mbps(isLive ? 0 : activeStream ? Math.max(1, Math.round(silverRps * 0.004)) : 0, 420),
      latencyMs: isLive ? 0 : activeStream ? 480 : 0,
      lagRecords: 0,
      semantics: 'Quarantine DLQ (never fails batch)',
    },
    {
      id: 'e_iceberg_gold15',
      from: 'iceberg_silver',
      to: 'gold_15m',
      label: 'Iceberg stream',
      throughputRps: gold15Rps,
      bandwidthMbps: mbps(gold15Rps, 260),
      latencyMs: isLive ? Math.round(gold15Job?.triggerMs ?? 0) : activeStream ? Math.round(1250 + 260 * speedFactor) : 0,
      lagRecords: isLive ? 0 : activeStream ? Math.round(gold15Rps * 0.6) : 0,
      semantics: 'Snapshot incremental read · 15s trigger',
      isPrimaryTracePath: true,
    },
    {
      id: 'e_iceberg_gold1h',
      from: 'iceberg_silver',
      to: 'gold_1h',
      label: 'Iceberg stream',
      throughputRps: gold1hRps,
      bandwidthMbps: mbps(gold1hRps, 260),
      latencyMs: isLive ? Math.round(gold1hJob?.triggerMs ?? 0) : activeStream ? 2900 : 0,
      lagRecords: isLive ? 0 : activeStream ? Math.round(silverRps * 1.4) : 0,
      semantics: 'Snapshot incremental read · 15s trigger',
    },
    {
      id: 'e_iceberg_gold24h',
      from: 'iceberg_silver',
      to: 'gold_24h',
      label: 'Iceberg stream',
      throughputRps: gold24hRps,
      bandwidthMbps: mbps(gold24hRps, 260),
      latencyMs: isLive ? Math.round(gold24hJob?.triggerMs ?? 0) : activeStream ? 4600 : 0,
      lagRecords: isLive ? 0 : activeStream ? Math.round(silverRps * 2.5) : 0,
      semantics: 'Snapshot incremental read · 15s trigger',
    },
    {
      id: 'e_gold15_iceberg',
      from: 'gold_15m',
      to: 'iceberg_gold',
      label: 'MERGE INTO',
      throughputRps: isLive ? Math.round(gold15Job?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.09) : 0,
      bandwidthMbps: mbps(isLive ? Math.round(gold15Job?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.09) : 0, 190),
      latencyMs: isLive ? Math.round(gold15Job?.triggerMs ?? 0) : activeStream ? 760 : 0,
      lagRecords: 0,
      semantics: 'Idempotent key MERGE (foreachBatch)',
    },
    {
      id: 'e_gold15_ch',
      from: 'gold_15m',
      to: 'clickhouse',
      label: 'JDBC upsert',
      throughputRps: isLive ? Math.round(gold15Job?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.09) : 0,
      bandwidthMbps: mbps(isLive ? Math.round(gold15Job?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.09) : 0, 190),
      latencyMs: isLive ? gold15Latency : activeStream ? Math.round(520 + 110 * speedFactor) : 0,
      lagRecords: 0,
      semantics: 'ReplacingMergeTree(version) upsert',
      isPrimaryTracePath: true,
    },
    {
      id: 'e_gold1h_ch',
      from: 'gold_1h',
      to: 'clickhouse',
      label: 'JDBC upsert',
      throughputRps: isLive ? Math.round(gold1hJob?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.05) : 0,
      bandwidthMbps: mbps(isLive ? Math.round(gold1hJob?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.05) : 0, 190),
      latencyMs: isLive ? Math.round(gold1hJob?.e2eP95Ms ?? gold1hJob?.triggerMs ?? 0) : activeStream ? 640 : 0,
      lagRecords: 0,
      semantics: 'ReplacingMergeTree(version) upsert',
    },
    {
      id: 'e_gold24h_ch',
      from: 'gold_24h',
      to: 'clickhouse',
      label: 'JDBC upsert',
      throughputRps: isLive ? Math.round(gold24hJob?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.03) : 0,
      bandwidthMbps: mbps(isLive ? Math.round(gold24hJob?.processedRps ?? 0) : activeStream ? Math.round(gold15Rps * 0.03) : 0, 190),
      latencyMs: isLive ? Math.round(gold24hJob?.e2eP95Ms ?? gold24hJob?.triggerMs ?? 0) : activeStream ? 810 : 0,
      lagRecords: 0,
      semantics: 'ReplacingMergeTree(version) upsert',
    },
    {
      id: 'e_ch_api',
      from: 'clickhouse',
      to: 'serving_api',
      label: 'HTTP/SQL query',
      throughputRps: isLive ? (liveConnected ? 1 : 0) : activeStream ? 48 : 12,
      bandwidthMbps: 0.08,
      latencyMs: 24,
      lagRecords: 0,
      semantics: 'ClickHouse FINAL read · sub-50ms p95',
      isPrimaryTracePath: true,
    },
  ];

  return {
    mode,
    liveConnected: liveOverrides?.liveConnected ?? mode === 'mock',
    liveNote: liveOverrides?.liveNote,
    updatedAt: new Date().toISOString(),
    runtime,
    nodes,
    edges,
  };
}

export function createTrackedMessage(
  edges: PipelineEdgeDef[],
  opts: {
    id: string;
    globalEventId: string;
    country: string;
    eventCode: string;
    isBurst?: boolean;
    isCanary?: boolean;
    producedAtMs: number;
    jitterSeed?: number;
  },
): TrackedMessage {
  const edgeMap = new Map(edges.map((e) => [e.id, e]));
  const hopMeta: { edgeId: string; stageLabel: string; fallbackMs: number }[] = [
    { edgeId: 'e_replay_kafka', stageLabel: 'Producer linger & Kafka ACK', fallbackMs: 65 },
    { edgeId: 'e_kafka_silver', stageLabel: 'Kafka queue -> Silver fetch', fallbackMs: 820 },
    { edgeId: 'e_silver_iceberg', stageLabel: 'Silver parse/dedup -> Iceberg commit', fallbackMs: 1650 },
    { edgeId: 'e_iceberg_gold15', stageLabel: 'Iceberg snapshot -> Gold 15m window', fallbackMs: 1480 },
    { edgeId: 'e_gold15_ch', stageLabel: 'Gold burst score -> ClickHouse upsert', fallbackMs: 610 },
    { edgeId: 'e_ch_api', stageLabel: 'ClickHouse FINAL -> API / Dashboard', fallbackMs: 32 },
  ];

  const jitterBase = opts.jitterSeed ?? 0.5;
  const hops: MessageHopTrace[] = hopMeta.map((h, idx) => {
    const edge = edgeMap.get(h.edgeId);
    const base = edge && edge.latencyMs > 0 ? edge.latencyMs : h.fallbackMs;
    const jitterMultiplier = 0.88 + (((jitterBase * (idx + 3) * 1.37) % 1) * 0.26);
    const targetDurationMs = Math.max(20, Math.round(base * jitterMultiplier));
    return {
      edgeId: h.edgeId,
      fromNodeId: edge?.from ?? 'replay_producer',
      toNodeId: edge?.to ?? 'serving_api',
      stageLabel: h.stageLabel,
      targetDurationMs,
      elapsedMs: 0,
      status: idx === 0 ? 'in_flight' : 'pending',
    };
  });

  return {
    id: opts.id,
    globalEventId: opts.globalEventId,
    country: opts.country,
    eventCode: opts.eventCode,
    eventRoot: opts.eventCode.slice(0, 2).padStart(2, '0'),
    isBurst: Boolean(opts.isBurst),
    isCanary: Boolean(opts.isCanary),
    producedAtMs: opts.producedAtMs,
    currentHopIndex: 0,
    hopProgress: 0,
    cumulativeLagMs: 0,
    status: 'in_flight',
    hops,
  };
}

export function advanceTrackedMessage(msg: TrackedMessage, deltaMs: number): TrackedMessage {
  if (msg.status === 'delivered' || deltaMs <= 0) return msg;

  const hops = msg.hops.map((h) => ({ ...h }));
  let remaining = deltaMs;
  let idx = msg.currentHopIndex;

  while (remaining > 0 && idx < hops.length) {
    const hop = hops[idx];
    const needed = hop.targetDurationMs - hop.elapsedMs;
    if (remaining >= needed) {
      hop.elapsedMs = hop.targetDurationMs;
      hop.status = 'completed';
      remaining -= needed;
      idx += 1;
      if (idx < hops.length) {
        hops[idx].status = 'in_flight';
      }
    } else {
      hop.elapsedMs += remaining;
      hop.status = 'in_flight';
      remaining = 0;
    }
  }

  const delivered = idx >= hops.length;
  const clampedIdx = delivered ? hops.length - 1 : idx;
  const activeHop = hops[clampedIdx];
  const hopProgress = delivered
    ? 1
    : Math.min(1, activeHop.elapsedMs / Math.max(1, activeHop.targetDurationMs));
  const cumulativeLagMs = hops.reduce((sum, h) => sum + h.elapsedMs, 0);

  return {
    ...msg,
    currentHopIndex: clampedIdx,
    hopProgress,
    cumulativeLagMs: Math.round(cumulativeLagMs),
    status: delivered ? 'delivered' : 'in_flight',
    hops,
  };
}

export const PIPELINE_ACTIONS: PipelineActionDef[] = [
  // Phase 1: Setup & Infrastructure
  {
    id: 'check-budget',
    phase: 'setup',
    label: 'Check Resource Budget',
    description: 'Validate that total CPU/RAM allocations in the chosen profile fit within cluster capacity.',
    makeTarget: 'make check-budget',
    commandPreview: 'python3 scripts/check_budget.py small',
    params: [
      {
        key: 'profile',
        label: 'Profile',
        type: 'select',
        defaultValue: 'small',
        options: [
          { value: 'small', label: 'small (20 vCPU / 48 GiB)' },
          { value: 'medium', label: 'medium (32 vCPU / 112 GiB)' },
        ],
      },
    ],
  },
  {
    id: 'bootstrap',
    phase: 'setup',
    label: 'Bootstrap K8s Stack',
    description: 'Deploy Kafka (Strimzi), MinIO, Spark Operator, ClickHouse, and Prometheus/Grafana.',
    makeTarget: 'make bootstrap',
    commandPreview: 'bash scripts/bootstrap.sh',
    params: [],
  },
  {
    id: 'init-clickhouse',
    phase: 'setup',
    label: 'Init ClickHouse Schema',
    description: 'Create gdelt database, gold_event_windows, baseline_slot, bursts, and ops_* tables.',
    makeTarget: 'make init-clickhouse',
    commandPreview: 'clickhouse-client --multiquery < serving/clickhouse/001_schema.sql',
    params: [],
  },
  {
    id: 'init-iceberg',
    phase: 'setup',
    label: 'Init Iceberg Tables',
    description: 'Create Iceberg catalog tables: bronze.events_raw, silver.events, silver.events_dlq, gold.event_windows_{15m,1h,24h}, baseline.slot.',
    makeTarget: 'make init-iceberg',
    commandPreview: 'python3 -m storage.init_iceberg',
    params: [],
  },

  // Phase 2: Ingestion & Historical Baseline
  {
    id: 'download',
    phase: 'ingestion',
    label: 'Download GDELT Raw',
    description: 'Fetch 15-minute GDELT 2.0 export zips into immutable MinIO raw zone.',
    makeTarget: 'make download',
    commandPreview: 'python3 -m ingestion.gdelt_downloader --start 2025-01-01 --end 2025-01-08',
    params: [
      { key: 'start', label: 'Start date', type: 'date', defaultValue: '2025-01-01' },
      { key: 'end', label: 'End date', type: 'date', defaultValue: '2025-01-08' },
    ],
  },
  {
    id: 'backfill',
    phase: 'ingestion',
    label: 'Batch Silver Backfill',
    description: 'Run Spark batch backfill from MinIO raw into Iceberg silver_events for historical range.',
    makeTarget: 'make backfill',
    commandPreview: 'python3 -m batch.backfill_job --start 2025-01-01 --end 2025-01-08',
    params: [
      { key: 'start', label: 'Start date', type: 'date', defaultValue: '2025-01-01' },
      { key: 'end', label: 'End date', type: 'date', defaultValue: '2025-01-08' },
    ],
  },
  {
    id: 'baseline',
    phase: 'ingestion',
    label: 'Compute Slot Baseline',
    description: 'Aggregate 28-day zero-adjusted slot mean & std into Iceberg gdelt.baseline.slot and ClickHouse gdelt.baseline_slot.',
    makeTarget: 'make baseline',
    commandPreview: 'python3 -m batch.baseline_job',
    params: [],
  },

  // Phase 3: Streaming & Demo Controls
  {
    id: 'deploy-streaming',
    phase: 'streaming',
    label: 'Deploy Streaming Jobs',
    description: 'Submit SparkApplication manifests for Bronze, Silver, and Gold (15m / 1h / 24h).',
    makeTarget: 'make deploy-streaming',
    commandPreview: 'PROFILE=small bash scripts/deploy_streaming.sh',
    params: [
      {
        key: 'profile',
        label: 'Profile',
        type: 'select',
        defaultValue: 'small',
        options: [
          { value: 'small', label: 'small' },
          { value: 'medium', label: 'medium' },
        ],
      },
    ],
  },
  {
    id: 'replay',
    phase: 'streaming',
    label: 'Start Replay Producer',
    description: 'Stream archived GDELT raw zips to Kafka at configured speedup and optional rate limit.',
    makeTarget: 'make replay',
    commandPreview: 'python3 -m ingestion.replay_producer --speedup 900 --max-rate 0',
    params: [
      { key: 'speedup', label: 'Speedup (×)', type: 'number', defaultValue: 900, min: 1, max: 3600 },
      { key: 'rate', label: 'Max rate (0=off)', type: 'number', defaultValue: 0, min: 0, max: 50000 },
    ],
  },
  {
    id: 'burst',
    phase: 'streaming',
    label: 'Inject Synthetic Burst',
    description: 'Produce an emerging event spike aligned to replay event-time and trace it end-to-end.',
    makeTarget: 'make burst',
    commandPreview: 'python3 -m ingestion.inject_burst --country UP --event-code 190 --n 800 --follow-replay',
    params: [
      { key: 'country', label: 'FIPS Country', type: 'text', defaultValue: 'UP', placeholder: 'UP' },
      { key: 'event_code', label: 'CAMEO Code', type: 'text', defaultValue: '190', placeholder: '190' },
      { key: 'n', label: 'Events (n)', type: 'number', defaultValue: 800, min: 10, max: 10000 },
    ],
  },
  {
    id: 'stop-streaming',
    phase: 'streaming',
    label: 'Stop Streaming Jobs',
    description: 'Terminate running SparkApplication jobs in namespace gdelt without wiping raw data.',
    makeTarget: 'make stop-streaming',
    commandPreview: 'kubectl -n gdelt delete sparkapplication --all',
    params: [],
  },

  // Phase 4: Verification, Probe & Experiments
  {
    id: 'probe',
    phase: 'verification',
    label: 'Run E2E Latency Probe',
    description: 'Emit canary markers into Kafka and measure visibility lag in ClickHouse ops_canary.',
    makeTarget: 'make probe',
    commandPreview: 'python3 -m observability.latency_probe --interval 30 --duration 120',
    params: [
      { key: 'interval', label: 'Interval (s)', type: 'number', defaultValue: 30, min: 5, max: 300 },
      { key: 'duration', label: 'Duration (s)', type: 'number', defaultValue: 120, min: 15, max: 1800 },
    ],
  },
  {
    id: 'verify',
    phase: 'verification',
    label: 'Verify Consistency',
    description: 'Audit Bronze/Silver loss & duplicate counts and compare Streaming Gold vs Batch Gold.',
    makeTarget: 'make verify',
    commandPreview: 'spark-submit chaos/verify_consistency.py && spark-submit tests/correctness/verify_stream_vs_batch.py',
    params: [],
  },
  {
    id: 'exp1',
    phase: 'verification',
    label: 'Run Exp 1 (Throughput)',
    description: 'Execute throughput & latency benchmark sweep across replay rates (exp1_throughput.yaml).',
    makeTarget: 'make exp1',
    commandPreview: 'python3 -m experiments.run_experiment experiments/specs/exp1_throughput.yaml',
    params: [],
  },
  {
    id: 'exp4',
    phase: 'verification',
    label: 'Run Exp 4 (Chaos)',
    description: 'Inject a fault scenario and verify checkpoint recovery and zero data loss.',
    makeTarget: 'make exp4',
    commandPreview: 'python3 -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver',
    params: [
      {
        key: 'scenario',
        label: 'Chaos Scenario',
        type: 'select',
        defaultValue: 'kill_executor_silver',
        options: [
          { value: 'kill_executor_silver', label: 'Kill Silver executor' },
          { value: 'kill_executor_gold15', label: 'Kill Gold 15m executor' },
          { value: 'kill_driver_silver', label: 'Kill Silver driver (checkpoint)' },
          { value: 'kill_kafka_broker', label: 'Kill Kafka broker 0' },
          { value: 'kill_clickhouse', label: 'Kill ClickHouse sink' },
        ],
      },
    ],
  },
];

export interface ValidatedActionParams {
  profile: 'small' | 'medium';
  start: string;
  end: string;
  speedup: number;
  rate: number;
  country: string;
  event_code: string;
  n: number;
  interval: number;
  duration: number;
  scenario: (typeof ALLOWED_CHAOS_SCENARIOS)[number];
}

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const COUNTRY_RE = /^[A-Z]{2,3}$/;
const EVENT_CODE_RE = /^\d{2,4}$/;

export function validateActionParams(
  actionId: string,
  raw: Record<string, unknown> = {},
): { ok: true; action: PipelineActionDef; params: ValidatedActionParams } | { ok: false; error: string } {
  const action = PIPELINE_ACTIONS.find((a) => a.id === actionId);
  if (!action) {
    return { ok: false, error: `Unsupported pipeline action: ${actionId}` };
  }

  const profileRaw = String(raw.profile ?? 'small');
  const profile = (ALLOWED_PROFILES as readonly string[]).includes(profileRaw)
    ? (profileRaw as 'small' | 'medium')
    : 'small';
  if (raw.profile !== undefined && !(ALLOWED_PROFILES as readonly string[]).includes(profileRaw)) {
    return { ok: false, error: 'Profile must be small or medium.' };
  }

  const start = String(raw.start ?? '2025-01-01');
  const end = String(raw.end ?? '2025-01-08');
  if ((actionId === 'download' || actionId === 'backfill') && (!DATE_RE.test(start) || !DATE_RE.test(end))) {
    return { ok: false, error: 'Dates must match YYYY-MM-DD format.' };
  }
  if ((actionId === 'download' || actionId === 'backfill') && start > end) {
    return { ok: false, error: 'Start date must be on or before end date.' };
  }

  const speedup = Math.min(3600, Math.max(1, Math.round(Number(raw.speedup ?? 900) || 900)));
  const rate = Math.min(50000, Math.max(0, Math.round(Number(raw.rate ?? 0) || 0)));

  const country = String(raw.country ?? 'UP').trim().toUpperCase();
  const event_code = String(raw.event_code ?? '190').trim();
  if (actionId === 'burst') {
    if (!COUNTRY_RE.test(country)) {
      return { ok: false, error: 'Country must be a 2–3 letter uppercase FIPS code (e.g. UP, US).' };
    }
    if (!EVENT_CODE_RE.test(event_code)) {
      return { ok: false, error: 'Event code must be 2–4 digits (e.g. 190).' };
    }
  }
  const n = Math.min(10000, Math.max(10, Math.round(Number(raw.n ?? 800) || 800)));

  const interval = Math.min(300, Math.max(5, Math.round(Number(raw.interval ?? 30) || 30)));
  const duration = Math.min(1800, Math.max(15, Math.round(Number(raw.duration ?? 120) || 120)));

  const scenarioRaw = String(raw.scenario ?? 'kill_executor_silver');
  if (actionId === 'exp4' && !(ALLOWED_CHAOS_SCENARIOS as readonly string[]).includes(scenarioRaw)) {
    return { ok: false, error: 'Unknown chaos scenario.' };
  }
  const scenario = ((ALLOWED_CHAOS_SCENARIOS as readonly string[]).includes(scenarioRaw)
    ? scenarioRaw
    : 'kill_executor_silver') as (typeof ALLOWED_CHAOS_SCENARIOS)[number];

  return {
    ok: true,
    action,
    params: { profile, start, end, speedup, rate, country, event_code, n, interval, duration, scenario },
  };
}
