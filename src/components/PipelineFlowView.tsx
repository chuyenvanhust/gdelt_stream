import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Play, Pause, Plus, Radio, RefreshCw, Layers } from 'lucide-react';
import {
  advanceTrackedMessage,
  createTrackedMessage,
  type PipelineEdgeDef,
  type PipelineMode,
  type PipelineNodeDef,
  type PipelineTelemetrySnapshot,
  type TrackedMessage,
} from '../lib/pipelineTopology';

interface PipelineFlowViewProps {
  mode: PipelineMode;
}

interface HoverTarget {
  type: 'node' | 'edge';
  id: string;
  clientX: number;
  clientY: number;
}

const SVG_W = 1236;
const SVG_H = 516;

const SAMPLE_EVENTS: { country: string; code: string; isBurst?: boolean; isCanary?: boolean }[] = [
  { country: 'UP', code: '190', isBurst: true },
  { country: 'US', code: '042' },
  { country: 'IS', code: '173', isBurst: true },
  { country: 'GM', code: '051' },
  { country: 'CH', code: '031' },
  { country: 'FR', code: '141' },
  { country: 'ZZ', code: '010', isCanary: true },
];

const ZONES = [
  { label: '1. Ingestion', x: 16, width: 170 },
  { label: '2. Event Bus', x: 212, width: 178 },
  { label: '3. Bronze & Silver', x: 414, width: 182 },
  { label: '4. Iceberg Store', x: 618, width: 182 },
  { label: '5. Gold Windows', x: 822, width: 178 },
  { label: '6. Serving', x: 1024, width: 196 },
];

interface CurvePoints {
  x1: number;
  y1: number;
  cx1: number;
  cy1: number;
  cx2: number;
  cy2: number;
  x2: number;
  y2: number;
}

function getEdgeCurve(from: PipelineNodeDef, to: PipelineNodeDef): CurvePoints {
  // Same-column vertical edge (e.g. Col 1 chain or ClickHouse -> API)
  if (Math.abs(from.x - to.x) < 20) {
    const x = from.x + from.width / 2;
    const y1 = from.y + from.height;
    const y2 = to.y;
    const midY = (y1 + y2) / 2;
    return { x1: x, y1, cx1: x, cy1: midY, cx2: x, cy2: midY, x2: x, y2 };
  }

  const x1 = from.x + from.width;
  const y1 = from.y + from.height / 2;
  const x2 = to.x;
  const y2 = to.y + to.height / 2;
  const dx = Math.max(36, (x2 - x1) * 0.5);
  return { x1, y1, cx1: x1 + dx, cy1: y1, cx2: x2 - dx, cy2: y2, x2, y2 };
}

function curveToSvgPath(c: CurvePoints): string {
  return `M ${c.x1} ${c.y1} C ${c.cx1} ${c.cy1}, ${c.cx2} ${c.cy2}, ${c.x2} ${c.y2}`;
}

function pointOnCubicBezier(c: CurvePoints, t: number): { x: number; y: number } {
  const u = 1 - t;
  const tt = t * t;
  const uu = u * u;
  const uuu = uu * u;
  const ttt = tt * t;
  return {
    x: uuu * c.x1 + 3 * uu * t * c.cx1 + 3 * u * tt * c.cx2 + ttt * c.x2,
    y: uuu * c.y1 + 3 * uu * t * c.cy1 + 3 * u * tt * c.cy2 + ttt * c.y2,
  };
}

function statusMeta(status: PipelineNodeDef['status']): { text: string; color: string; bg: string } {
  switch (status) {
    case 'active':
      return { text: 'Active', color: '#047857', bg: '#ECFDF5' };
    case 'degraded':
      return { text: 'Degraded', color: '#B91C1C', bg: '#FEF2F2' };
    case 'offline':
      return { text: 'Offline', color: '#64748B', bg: '#F1F5F9' };
    default:
      return { text: 'Idle', color: '#B45309', bg: '#FFFBEB' };
  }
}

function kindAccent(kind: PipelineNodeDef['kind']): string {
  switch (kind) {
    case 'source':
      return '#475569';
    case 'storage':
      return '#0369A1';
    case 'processor':
      return '#1D4ED8';
    case 'serving':
      return '#047857';
  }
}

export const PipelineFlowView: React.FC<PipelineFlowViewProps> = ({ mode }) => {
  const [telemetry, setTelemetry] = useState<PipelineTelemetrySnapshot | null>(null);
  const [paused, setPaused] = useState(false);
  const [hover, setHover] = useState<HoverTarget | null>(null);
  const [messages, setMessages] = useState<TrackedMessage[]>([]);
  const [selectedMsgId, setSelectedMsgId] = useState<string | null>(null);
  const [dashOffset, setDashOffset] = useState(0);
  const [emitKind, setEmitKind] = useState<'normal' | 'burst' | 'canary'>('burst');

  const containerRef = useRef<HTMLDivElement>(null);
  const seqRef = useRef(1001);
  const sampleIdxRef = useRef(0);
  const telemetryRef = useRef<PipelineTelemetrySnapshot | null>(null);
  telemetryRef.current = telemetry;

  const fetchTelemetry = useCallback(async () => {
    try {
      const res = await fetch(`/api/pipeline/telemetry?mode=${mode}`);
      const data = (await res.json()) as PipelineTelemetrySnapshot;
      setTelemetry(data);
    } catch {
      // keep last known snapshot
    }
  }, [mode]);

  useEffect(() => {
    fetchTelemetry();
    const timer = setInterval(fetchTelemetry, 2500);
    return () => clearInterval(timer);
  }, [fetchTelemetry]);

  const spawnMessage = useCallback(
    (edges: PipelineEdgeDef[], override?: { country?: string; code?: string; isBurst?: boolean; isCanary?: boolean }, selectIt = false) => {
      const idx = sampleIdxRef.current % SAMPLE_EVENTS.length;
      sampleIdxRef.current += 1;
      const sample = SAMPLE_EVENTS[idx];
      const seq = seqRef.current++;
      const msg = createTrackedMessage(edges, {
        id: `evt-${seq}`,
        globalEventId: String(1184200000 + seq * 37),
        country: override?.country ?? sample.country,
        eventCode: override?.code ?? sample.code,
        isBurst: override?.isBurst ?? sample.isBurst,
        isCanary: override?.isCanary ?? sample.isCanary,
        producedAtMs: Date.now(),
        jitterSeed: (seq % 17) / 17,
      });
      setMessages((prev) => [msg, ...prev].slice(0, 12));
      if (selectIt) {
        setSelectedMsgId(msg.id);
      }
      return msg;
    },
    [],
  );

  // Seed initial in-flight messages once telemetry arrives
  useEffect(() => {
    if (!telemetry || messages.length > 0) return;
    const m1 = advanceTrackedMessage(
      createTrackedMessage(telemetry.edges, {
        id: 'evt-998',
        globalEventId: '1184199842',
        country: 'UP',
        eventCode: '190',
        isBurst: true,
        producedAtMs: Date.now() - 2200,
        jitterSeed: 0.35,
      }),
      2200,
    );
    const m2 = advanceTrackedMessage(
      createTrackedMessage(telemetry.edges, {
        id: 'evt-999',
        globalEventId: '1184199915',
        country: 'IS',
        eventCode: '173',
        producedAtMs: Date.now() - 950,
        jitterSeed: 0.62,
      }),
      950,
    );
    const m3 = advanceTrackedMessage(
      createTrackedMessage(telemetry.edges, {
        id: 'evt-1000',
        globalEventId: '1184200004',
        country: 'ZZ',
        eventCode: '010',
        isCanary: true,
        producedAtMs: Date.now() - 320,
        jitterSeed: 0.18,
      }),
      320,
    );
    setMessages([m3, m2, m1]);
    setSelectedMsgId(m1.id);
  }, [telemetry, messages.length]);

  // Smooth animation loop advancing pipe flow & tracked messages
  useEffect(() => {
    if (paused) return;
    let lastTs = performance.now();
    let spawnAccumulator = 0;
    let rafId = 0;

    const tick = (now: number) => {
      const dt = Math.min(120, now - lastTs);
      lastTs = now;

      const snap = telemetryRef.current;
      const isFlowing = Boolean(
        snap && snap.edges.some((e) => e.id === 'e_kafka_silver' && e.throughputRps > 0),
      );

      if (isFlowing) {
        setDashOffset((prev) => (prev - dt * 0.032) % 24);
        // Scale simulation tick so human eyes can track a message smoothly across the 6 hops (~9s full traversal)
        const simDeltaMs = dt * 0.55;
        setMessages((prev) => prev.map((m) => advanceTrackedMessage(m, simDeltaMs)));

        spawnAccumulator += dt;
        if (spawnAccumulator >= 2600 && snap) {
          spawnAccumulator = 0;
          setMessages((prev) => {
            const inFlightCount = prev.filter((m) => m.status === 'in_flight').length;
            if (inFlightCount >= 5) return prev;
            const idx = sampleIdxRef.current % SAMPLE_EVENTS.length;
            sampleIdxRef.current += 1;
            const sample = SAMPLE_EVENTS[idx];
            const seq = seqRef.current++;
            const nextMsg = createTrackedMessage(snap.edges, {
              id: `evt-${seq}`,
              globalEventId: String(1184200000 + seq * 37),
              country: sample.country,
              eventCode: sample.code,
              isBurst: sample.isBurst,
              isCanary: sample.isCanary,
              producedAtMs: Date.now(),
              jitterSeed: (seq % 17) / 17,
            });
            return [nextMsg, ...prev].slice(0, 12);
          });
        }
      }

      rafId = requestAnimationFrame(tick);
    };

    rafId = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(rafId);
  }, [paused]);

  const nodeMap = useMemo(() => {
    const map = new Map<string, PipelineNodeDef>();
    telemetry?.nodes.forEach((n) => map.set(n.id, n));
    return map;
  }, [telemetry]);

  const edgeCurves = useMemo(() => {
    const map = new Map<string, CurvePoints>();
    telemetry?.edges.forEach((edge) => {
      const from = nodeMap.get(edge.from);
      const to = nodeMap.get(edge.to);
      if (from && to) map.set(edge.id, getEdgeCurve(from, to));
    });
    return map;
  }, [telemetry, nodeMap]);

  const selectedMessage = useMemo(
    () => messages.find((m) => m.id === selectedMsgId) ?? messages[0] ?? null,
    [messages, selectedMsgId],
  );

  const selectedPathEdgeIds = useMemo(() => {
    if (!selectedMessage) return new Set<string>();
    return new Set(
      selectedMessage.hops
        .filter((h) => h.status === 'completed' || h.status === 'in_flight')
        .map((h) => h.edgeId),
    );
  }, [selectedMessage]);

  const hoveredNode = hover?.type === 'node' ? nodeMap.get(hover.id) ?? null : null;
  const hoveredEdge =
    hover?.type === 'edge' ? telemetry?.edges.find((e) => e.id === hover.id) ?? null : null;

  const tooltipCoords = useMemo(() => {
    if (!hover || !containerRef.current) return { left: 16, top: 16 };
    const rect = containerRef.current.getBoundingClientRect();
    const relX = hover.clientX - rect.left;
    const relY = hover.clientY - rect.top;
    const tipW = 300;
    const tipH = 290;
    const left = relX + 16 + tipW > rect.width ? Math.max(12, relX - tipW - 14) : relX + 16;
    const top = relY + 12 + tipH > rect.height ? Math.max(12, relY - tipH - 12) : relY + 12;
    return { left, top };
  }, [hover]);

  const handleEmitTracked = () => {
    if (!telemetry) return;
    if (emitKind === 'burst') {
      spawnMessage(telemetry.edges, { country: 'UP', code: '190', isBurst: true, isCanary: false }, true);
    } else if (emitKind === 'canary') {
      spawnMessage(telemetry.edges, { country: 'ZZ', code: '010', isBurst: false, isCanary: true }, true);
    } else {
      spawnMessage(telemetry.edges, { country: 'US', code: '042', isBurst: false, isCanary: false }, true);
    }
  };

  const totalThroughput = telemetry?.edges.find((e) => e.id === 'e_kafka_silver')?.throughputRps ?? 0;
  const totalKafkaLag = telemetry?.edges.find((e) => e.id === 'e_kafka_silver')?.lagRecords ?? 0;
  const silverRecords = nodeMap.get('iceberg_silver')?.recordsInBlock ?? 0;
  const chRecords = nodeMap.get('clickhouse')?.recordsInBlock ?? 0;

  return (
    <div className="space-y-5">
      {/* Summary Header Bar */}
      <div className="flex flex-wrap items-center justify-between gap-4 bg-white border border-slate-200 rounded-lg px-5 py-3.5">
        <div className="space-y-0.5">
          <div className="flex items-center gap-2.5">
            <h2 className="text-base font-semibold text-slate-900">Live Pipeline Flow &amp; Lag Tracer</h2>
            <span className="text-xs font-mono text-slate-500">
              {mode === 'live'
                ? telemetry?.liveConnected
                  ? 'Live · ClickHouse connected'
                  : 'Live · Cluster offline'
                : 'Mock · Simulated telemetry'}
            </span>
          </div>
          <p className="text-xs text-slate-500">
            Hover any pipe for throughput &amp; lag · Hover any block for records in block · Click a moving packet to track its E2E lag
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-4 text-xs font-mono tabular-nums text-slate-700">
          <div>
            <span className="text-slate-400 mr-1.5">Silver in</span>
            <span className="font-semibold text-slate-900">{totalThroughput.toLocaleString()} rps</span>
          </div>
          <div className="h-3.5 w-px bg-slate-200" aria-hidden="true" />
          <div>
            <span className="text-slate-400 mr-1.5">Kafka lag</span>
            <span className="font-semibold text-slate-900">{totalKafkaLag.toLocaleString()}</span>
          </div>
          <div className="h-3.5 w-px bg-slate-200" aria-hidden="true" />
          <div>
            <span className="text-slate-400 mr-1.5">Iceberg Silver</span>
            <span className="font-semibold text-slate-900">{silverRecords.toLocaleString()}</span>
          </div>
          <div className="h-3.5 w-px bg-slate-200" aria-hidden="true" />
          <div>
            <span className="text-slate-400 mr-1.5">ClickHouse</span>
            <span className="font-semibold text-slate-900">{chRecords.toLocaleString()}</span>
          </div>
        </div>
      </div>

      {mode === 'live' && telemetry && !telemetry.liveConnected && (
        <div className="bg-amber-50 border border-amber-200 rounded-lg px-4 py-3 text-xs text-amber-900 flex items-center justify-between gap-4">
          <span>
            <strong className="font-semibold">Live telemetry disconnected:</strong> {telemetry.liveNote} Switch to{' '}
            <strong className="font-semibold">Mock</strong> mode to simulate live data flow, or configure{' '}
            <code className="font-mono bg-amber-100/80 px-1 py-0.5 rounded">CLICKHOUSE_HOST</code> in <code className="font-mono">.env</code>.
          </span>
          <button
            type="button"
            onClick={fetchTelemetry}
            className="inline-flex items-center gap-1 px-2.5 py-1 text-xs font-medium bg-white border border-amber-300 rounded text-amber-900 hover:bg-amber-100 whitespace-nowrap shrink-0"
          >
            <RefreshCw className="w-3 h-3" /> Retry
          </button>
        </div>
      )}

      {/* Interactive Block Diagram */}
      <section
        ref={containerRef}
        className="relative bg-white border border-slate-200 rounded-lg"
      >
        <div className="px-5 py-3 border-b border-slate-200 flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-4 text-xs text-slate-600">
            <span className="font-semibold text-slate-900 inline-flex items-center gap-1.5">
              <Layers className="w-3.5 h-3.5 text-blue-700" />
              Medallion Architecture Topology
            </span>
            <span className="hidden sm:inline text-slate-400">
              Primary trace path: Replay → Kafka → Silver → Iceberg Silver → Gold 15m → ClickHouse → API
            </span>
          </div>

          <div className="flex items-center gap-2">
            <label htmlFor="emit-kind-select" className="sr-only">
              Event type to emit
            </label>
            <select
              id="emit-kind-select"
              value={emitKind}
              onChange={(e) => setEmitKind(e.target.value as 'normal' | 'burst' | 'canary')}
              className="px-2.5 py-1.5 text-xs bg-white border border-slate-300 rounded-md text-slate-700"
            >
              <option value="burst">Burst (UP · 190)</option>
              <option value="canary">Canary probe (ZZ · 010)</option>
              <option value="normal">Standard (US · 042)</option>
            </select>
            <button
              type="button"
              onClick={handleEmitTracked}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium text-white bg-blue-700 hover:bg-blue-800 rounded-md transition-colors whitespace-nowrap"
            >
              <Plus className="w-3.5 h-3.5" />
              Emit &amp; track event
            </button>
            <button
              type="button"
              onClick={() => setPaused((p) => !p)}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 text-xs font-medium text-slate-700 bg-white border border-slate-300 hover:bg-slate-50 rounded-md transition-colors whitespace-nowrap"
            >
              {paused ? <Play className="w-3.5 h-3.5" /> : <Pause className="w-3.5 h-3.5" />}
              {paused ? 'Resume' : 'Pause'}
            </button>
          </div>
        </div>

        <div className="overflow-x-auto bg-slate-50/40">
          <svg
            viewBox={`0 0 ${SVG_W} ${SVG_H}`}
            className="w-full min-w-[960px] h-auto block select-none"
            role="img"
            aria-label="Interactive GDELT streaming pipeline topology diagram"
          >
            <defs>
              <marker id="arrow-muted" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto">
                <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#94A3B8" />
              </marker>
              <marker id="arrow-active" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5.5" markerHeight="5.5" orient="auto">
                <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#1D4ED8" />
              </marker>
            </defs>

            {/* Zone Columns */}
            {ZONES.map((z) => (
              <g key={z.label}>
                <rect
                  x={z.x}
                  y={14}
                  width={z.width}
                  height={SVG_H - 28}
                  rx={8}
                  fill="#FFFFFF"
                  fillOpacity={0.75}
                  stroke="#E2E8F0"
                  strokeDasharray="3 3"
                />
                <text
                  x={z.x + 12}
                  y={36}
                  fill="#64748B"
                  fontSize="11"
                  fontWeight="600"
                  fontFamily="Plus Jakarta Sans, sans-serif"
                >
                  {z.label}
                </text>
              </g>
            ))}

            {/* Pipes (Edges) */}
            {telemetry?.edges.map((edge) => {
              const curve = edgeCurves.get(edge.id);
              if (!curve) return null;
              const d = curveToSvgPath(curve);
              const isHovered = hover?.type === 'edge' && hover.id === edge.id;
              const isSelectedPath = selectedPathEdgeIds.has(edge.id);
              const isFlowing = edge.throughputRps > 0;
              const strokeColor = isHovered
                ? '#1D4ED8'
                : isSelectedPath
                  ? '#2563EB'
                  : isFlowing
                    ? '#94A3B8'
                    : '#CBD5E1';

              return (
                <g
                  key={edge.id}
                  data-edge-id={edge.id}
                  className="cursor-pointer"
                  onMouseEnter={(e) =>
                    setHover({ type: 'edge', id: edge.id, clientX: e.clientX, clientY: e.clientY })
                  }
                  onMouseMove={(e) =>
                    setHover({ type: 'edge', id: edge.id, clientX: e.clientX, clientY: e.clientY })
                  }
                  onMouseLeave={() => setHover(null)}
                >
                  {/* Base pipe */}
                  <path
                    d={d}
                    fill="none"
                    stroke={strokeColor}
                    strokeWidth={isHovered ? 3.5 : isSelectedPath ? 2.8 : 2}
                    markerEnd={isHovered || isSelectedPath ? 'url(#arrow-active)' : 'url(#arrow-muted)'}
                  />
                  {/* Animated flow dashes */}
                  {isFlowing && (
                    <path
                      d={d}
                      fill="none"
                      stroke={isHovered || isSelectedPath ? '#1D4ED8' : '#3B82F6'}
                      strokeOpacity={isHovered || isSelectedPath ? 0.95 : 0.45}
                      strokeWidth={isHovered ? 3 : 2}
                      strokeDasharray="6 18"
                      strokeDashoffset={dashOffset}
                    />
                  )}
                  {/* Wide invisible hit target for easy hover */}
                  <path d={d} fill="none" stroke="transparent" strokeWidth={18} />
                </g>
              );
            })}

            {/* Blocks (Nodes) */}
            {telemetry?.nodes.map((node) => {
              const isHovered = hover?.type === 'node' && hover.id === node.id;
              const status = statusMeta(node.status);
              const accent = kindAccent(node.kind);
              const isTargetOfSelected =
                selectedMessage &&
                selectedMessage.status === 'in_flight' &&
                selectedMessage.hops[selectedMessage.currentHopIndex]?.toNodeId === node.id;

              return (
                <g
                  key={node.id}
                  data-node-id={node.id}
                  className="cursor-pointer"
                  onMouseEnter={(e) =>
                    setHover({ type: 'node', id: node.id, clientX: e.clientX, clientY: e.clientY })
                  }
                  onMouseMove={(e) =>
                    setHover({ type: 'node', id: node.id, clientX: e.clientX, clientY: e.clientY })
                  }
                  onMouseLeave={() => setHover(null)}
                >
                  <rect
                    x={node.x}
                    y={node.y}
                    width={node.width}
                    height={node.height}
                    rx={7}
                    fill="#FFFFFF"
                    stroke={
                      isHovered
                        ? '#1D4ED8'
                        : node.status === 'degraded'
                          ? '#DC2626'
                          : isTargetOfSelected
                            ? '#2563EB'
                            : '#CBD5E1'
                    }
                    strokeWidth={isHovered || isTargetOfSelected ? 2 : 1.2}
                  />
                  {/* Top subtle hairline bar denoting node kind */}
                  <rect
                    x={node.x + 1}
                    y={node.y + 1}
                    width={node.width - 2}
                    height={3.5}
                    rx={2}
                    fill={node.status === 'degraded' ? '#DC2626' : accent}
                    fillOpacity={node.status === 'idle' || node.status === 'offline' ? 0.35 : 0.85}
                  />

                  <text
                    x={node.x + 10}
                    y={node.y + 22}
                    fill="#0F172A"
                    fontSize="12"
                    fontWeight="600"
                    fontFamily="Plus Jakarta Sans, sans-serif"
                  >
                    {node.label}
                  </text>
                  <text
                    x={node.x + 10}
                    y={node.y + 37}
                    fill="#64748B"
                    fontSize="10"
                    fontFamily="IBM Plex Mono, monospace"
                  >
                    {node.sublabel}
                  </text>

                  {/* Bottom telemetry row: records in block + status */}
                  <text
                    x={node.x + 10}
                    y={node.y + node.height - 10}
                    fill="#334155"
                    fontSize="10"
                    fontWeight="500"
                    fontFamily="IBM Plex Mono, monospace"
                  >
                    {node.recordsInBlock.toLocaleString()} recs
                  </text>
                  <text
                    x={node.x + node.width - 10}
                    y={node.y + node.height - 10}
                    textAnchor="end"
                    fill={status.color}
                    fontSize="9.5"
                    fontWeight="600"
                    fontFamily="DM Sans, sans-serif"
                  >
                    {status.text}
                  </text>
                </g>
              );
            })}

            {/* Moving In-Flight Message Packets */}
            {messages
              .filter((m) => m.status === 'in_flight')
              .map((msg) => {
                const hop = msg.hops[msg.currentHopIndex];
                const curve = hop ? edgeCurves.get(hop.edgeId) : null;
                if (!curve) return null;
                const pos = pointOnCubicBezier(curve, msg.hopProgress);
                const isSelected = selectedMessage?.id === msg.id;
                const fill = msg.isBurst ? '#DC2626' : msg.isCanary ? '#047857' : '#1D4ED8';

                return (
                  <g
                    key={msg.id}
                    data-packet-id={msg.id}
                    className="cursor-pointer"
                    onClick={() => setSelectedMsgId(msg.id)}
                  >
                    {isSelected && (
                      <circle
                        cx={pos.x}
                        cy={pos.y}
                        r={12}
                        fill={fill}
                        fillOpacity={0.14}
                        stroke={fill}
                        strokeWidth={1.5}
                      />
                    )}
                    <circle
                      cx={pos.x}
                      cy={pos.y}
                      r={isSelected ? 6.5 : 5}
                      fill={fill}
                      stroke="#FFFFFF"
                      strokeWidth={1.8}
                    />
                    {isSelected && (
                      <g transform={`translate(${Math.min(SVG_W - 132, Math.max(12, pos.x - 56))}, ${Math.max(18, pos.y - 32)})`}>
                        <rect
                          x={0}
                          y={0}
                          width={122}
                          height={20}
                          rx={4}
                          fill="#0F172A"
                          fillOpacity={0.92}
                        />
                        <text
                          x={61}
                          y={13.5}
                          textAnchor="middle"
                          fill="#FFFFFF"
                          fontSize="10"
                          fontFamily="IBM Plex Mono, monospace"
                        >
                          {msg.country}/{msg.eventCode} · {msg.cumulativeLagMs}ms
                        </text>
                      </g>
                    )}
                  </g>
                );
              })}
          </svg>
        </div>

        {/* Rich Hover Tooltip Overlay */}
        {(hoveredNode || hoveredEdge) && (
          <div
            role="tooltip"
            style={{ left: tooltipCoords.left, top: tooltipCoords.top }}
            className="pointer-events-none absolute z-30 w-[290px] bg-white border border-slate-300 rounded-lg shadow-lg p-3.5 text-xs space-y-2"
          >
            {hoveredNode && (
              <>
                <div className="flex items-start justify-between gap-2 border-b border-slate-100 pb-2">
                  <div>
                    <p className="font-semibold text-slate-900">{hoveredNode.label}</p>
                    <p className="font-mono text-[11px] text-slate-500">
                      {hoveredNode.zone} · {hoveredNode.kind}
                    </p>
                  </div>
                  <span
                    className="font-medium text-[11px]"
                    style={{ color: statusMeta(hoveredNode.status).color }}
                  >
                    {statusMeta(hoveredNode.status).text}
                  </span>
                </div>
                <p className="text-slate-600 leading-relaxed">{hoveredNode.description}</p>
                <div className="grid grid-cols-2 gap-x-3 gap-y-1.5 pt-1 font-mono tabular-nums">
                  <div>
                    <span className="block text-[10px] font-sans text-slate-400">Records in block</span>
                    <span className="font-semibold text-slate-900">
                      {hoveredNode.recordsInBlock.toLocaleString()}
                    </span>
                  </div>
                  <div>
                    <span className="block text-[10px] font-sans text-slate-400">State / Storage</span>
                    <span className="font-semibold text-slate-900">{hoveredNode.storageLabel}</span>
                  </div>
                  <div>
                    <span className="block text-[10px] font-sans text-slate-400">Allocation</span>
                    <span className="text-slate-700">{hoveredNode.resources}</span>
                  </div>
                  {hoveredNode.extraMetrics.map((m) => (
                    <div key={m.label}>
                      <span className="block text-[10px] font-sans text-slate-400">{m.label}</span>
                      <span className="text-slate-700">{m.value}</span>
                    </div>
                  ))}
                </div>
              </>
            )}

            {hoveredEdge && (
              <>
                <div className="border-b border-slate-100 pb-2">
                  <p className="font-semibold text-slate-900">
                    {nodeMap.get(hoveredEdge.from)?.label} → {nodeMap.get(hoveredEdge.to)?.label}
                  </p>
                  <p className="font-mono text-[11px] text-slate-500">Pipe · {hoveredEdge.label}</p>
                </div>
                <div className="grid grid-cols-2 gap-x-3 gap-y-1.5 font-mono tabular-nums">
                  <div>
                    <span className="block text-[10px] font-sans text-slate-400">Throughput</span>
                    <span className="font-semibold text-blue-700">
                      {hoveredEdge.throughputRps.toLocaleString()} rec/s
                    </span>
                  </div>
                  <div>
                    <span className="block text-[10px] font-sans text-slate-400">Bandwidth</span>
                    <span className="font-semibold text-slate-900">{hoveredEdge.bandwidthMbps.toFixed(2)} MB/s</span>
                  </div>
                  <div>
                    <span className="block text-[10px] font-sans text-slate-400">Stage latency</span>
                    <span className="font-semibold text-slate-900">
                      {hoveredEdge.latencyMs.toLocaleString()} ms
                    </span>
                  </div>
                  <div>
                    <span className="block text-[10px] font-sans text-slate-400">Queue / Lag</span>
                    <span className="font-semibold text-slate-900">
                      {hoveredEdge.lagRecords.toLocaleString()} recs
                    </span>
                  </div>
                </div>
                <p className="text-[11px] text-slate-500 pt-1 border-t border-slate-100">
                  Semantics: <span className="text-slate-700">{hoveredEdge.semantics}</span>
                </p>
              </>
            )}
          </div>
        )}
      </section>

      {/* Bottom 2-Column Panel: In-Flight Messages List + Selected Message Live Lag Tracer */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-5">
        {/* Left: Selectable In-Flight Messages */}
        <section className="lg:col-span-5 bg-white border border-slate-200 rounded-lg overflow-hidden flex flex-col">
          <div className="px-4 py-3 border-b border-slate-200 flex items-center justify-between">
            <div>
              <h3 className="text-sm font-semibold text-slate-900">Events in Pipeline</h3>
              <p className="text-xs text-slate-500">Select an event to trace stage-by-stage lag</p>
            </div>
            <span className="text-xs font-mono tabular-nums text-slate-500">
              {messages.filter((m) => m.status === 'in_flight').length} in-flight
            </span>
          </div>

          <div className="divide-y divide-slate-100 overflow-y-auto max-h-[340px]">
            {messages.map((msg) => {
              const isSelected = selectedMessage?.id === msg.id;
              const currentHop = msg.hops[msg.currentHopIndex];
              const stageName =
                msg.status === 'delivered'
                  ? 'Visible in ClickHouse'
                  : nodeMap.get(currentHop.toNodeId)?.label ?? currentHop.stageLabel;

              return (
                <button
                  key={msg.id}
                  type="button"
                  onClick={() => setSelectedMsgId(msg.id)}
                  className={`w-full text-left px-4 py-2.5 flex items-center justify-between gap-3 transition-colors ${
                    isSelected ? 'bg-blue-50/70' : 'hover:bg-slate-50'
                  }`}
                >
                  <div className="min-w-0">
                    <div className="flex items-center gap-2 text-xs">
                      <span className="font-mono font-semibold text-slate-900">
                        #{msg.globalEventId}
                      </span>
                      <span className="font-mono text-slate-600">
                        {msg.country} · {msg.eventCode}
                      </span>
                      {msg.isBurst && (
                        <span className="text-[11px] font-semibold text-red-700">Burst</span>
                      )}
                      {msg.isCanary && (
                        <span className="text-[11px] font-semibold text-emerald-700">Canary</span>
                      )}
                    </div>
                    <p className="text-xs text-slate-500 truncate mt-0.5">{stageName}</p>
                  </div>

                  <div className="text-right shrink-0 font-mono tabular-nums">
                    <div className="text-xs font-semibold text-slate-900">
                      {msg.cumulativeLagMs.toLocaleString()} ms
                    </div>
                    <div
                      className={`text-[11px] font-sans ${
                        msg.status === 'delivered' ? 'text-emerald-700' : 'text-blue-700'
                      }`}
                    >
                      {msg.status === 'delivered' ? 'Delivered' : `Hop ${msg.currentHopIndex + 1}/6`}
                    </div>
                  </div>
                </button>
              );
            })}
          </div>
        </section>

        {/* Right: Detailed Lag Tracker for Selected Event */}
        <section className="lg:col-span-7 bg-white border border-slate-200 rounded-lg p-5 space-y-4">
          {selectedMessage ? (
            <>
              <div className="flex flex-wrap items-start justify-between gap-4 border-b border-slate-200 pb-3.5">
                <div>
                  <div className="flex items-center gap-2">
                    <Radio className="w-4 h-4 text-blue-700" />
                    <h3 className="text-sm font-semibold text-slate-900">
                      Tracking Event{' '}
                      <span className="font-mono text-blue-700">#{selectedMessage.globalEventId}</span>
                    </h3>
                  </div>
                  <p className="text-xs text-slate-500 mt-1 font-mono">
                    Country: {selectedMessage.country} · CAMEO: {selectedMessage.eventCode} (root{' '}
                    {selectedMessage.eventRoot}) ·{' '}
                    {selectedMessage.isBurst
                      ? 'Synthetic burst'
                      : selectedMessage.isCanary
                        ? 'Latency canary'
                        : 'Standard replay event'}
                  </p>
                </div>

                <div className="text-right font-mono tabular-nums">
                  <div className="text-[11px] font-sans text-slate-500">Cumulative E2E Lag</div>
                  <div className="text-2xl font-bold text-slate-900">
                    {selectedMessage.cumulativeLagMs.toLocaleString()}{' '}
                    <span className="text-xs font-normal text-slate-500">ms</span>
                  </div>
                  <div
                    className={`text-xs font-sans font-medium ${
                      selectedMessage.status === 'delivered' ? 'text-emerald-700' : 'text-blue-700'
                    }`}
                  >
                    {selectedMessage.status === 'delivered'
                      ? 'Visible in ClickHouse & API'
                      : `In transit · Hop ${selectedMessage.currentHopIndex + 1} of ${selectedMessage.hops.length}`}
                  </div>
                </div>
              </div>

              {/* Hop-by-Hop Breakdown */}
              <div className="space-y-2.5">
                {selectedMessage.hops.map((hop, idx) => {
                  const pct = Math.min(
                    100,
                    Math.round((hop.elapsedMs / Math.max(1, hop.targetDurationMs)) * 100),
                  );
                  return (
                    <div key={hop.edgeId} className="space-y-1">
                      <div className="flex items-center justify-between text-xs gap-2">
                        <div className="flex items-center gap-2 min-w-0">
                          <span className="font-mono text-slate-400 w-4">{idx + 1}.</span>
                          <span
                            className={`truncate ${
                              hop.status === 'in_flight'
                                ? 'font-semibold text-blue-700'
                                : hop.status === 'completed'
                                  ? 'text-slate-900'
                                  : 'text-slate-400'
                            }`}
                          >
                            {hop.stageLabel}
                          </span>
                        </div>
                        <div className="flex items-center gap-3 shrink-0 font-mono tabular-nums">
                          <span className="text-slate-700">
                            {Math.round(hop.elapsedMs).toLocaleString()} / {hop.targetDurationMs.toLocaleString()} ms
                          </span>
                          <span
                            className={`w-16 text-right font-sans text-[11px] font-medium ${
                              hop.status === 'completed'
                                ? 'text-emerald-700'
                                : hop.status === 'in_flight'
                                  ? 'text-blue-700'
                                  : 'text-slate-400'
                            }`}
                          >
                            {hop.status === 'completed'
                              ? 'Done'
                              : hop.status === 'in_flight'
                                ? 'Moving'
                                : 'Queued'}
                          </span>
                        </div>
                      </div>
                      <div className="h-1.5 bg-slate-100 rounded-full overflow-hidden">
                        <div
                          className={`h-full rounded-full transition-all duration-100 ${
                            hop.status === 'completed'
                              ? 'bg-emerald-600'
                              : hop.status === 'in_flight'
                                ? 'bg-blue-600'
                                : 'bg-slate-200'
                          }`}
                          style={{ width: `${pct}%` }}
                        />
                      </div>
                    </div>
                  );
                })}
              </div>
            </>
          ) : (
            <p className="text-sm text-slate-500">Click an event on the pipeline diagram to trace its lag.</p>
          )}
        </section>
      </div>
    </div>
  );
};
