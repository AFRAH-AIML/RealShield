"use client";

import { AnimatePresence, motion } from "framer-motion";
import {
  Activity,
  Brain,
  Cpu,
  Dna,
  Globe2,
  LayoutDashboard,
  PlayCircle,
  Radar,
  ScrollText,
  ShieldAlert,
  Sparkles,
} from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import io from "socket.io-client";
import {
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";

import { FraudCytoscape } from "@/components/nexus/FraudCytoscape";
import { NEXUS_GATEWAY, INCIDENT_API, REPLAY_API, SIM_API } from "@/lib/nexus-config";
import { useNexusStore, type NexusEnvelope } from "@/store/nexus-store";

const TABS = [
  { id: "executive", label: "Executive", icon: LayoutDashboard },
  { id: "threat", label: "Live Threat Mesh", icon: Radar },
  { id: "xai", label: "Explainability", icon: Brain },
  { id: "graph", label: "Relationship Graph", icon: Globe2 },
  { id: "dna", label: "Behavioral DNA", icon: Dna },
  { id: "incidents", label: "Incident Ops", icon: ShieldAlert },
  { id: "replay", label: "Fraud Time Machine", icon: PlayCircle },
  { id: "copilot", label: "Analyst Copilot", icon: Sparkles },
] as const;

type TabId = (typeof TABS)[number]["id"];

type ExecSnapshot = {
  fraudRatePct: number;
  blockedCount: number;
  lossPreventedUsd: number;
  kafkaTopic: string;
  kafkaType: string;
  nAssess: number;
  nIncidents: number;
  nDna: number;
  nReplay: number;
  nOrch: number;
  nAlerts: number;
};

function emptyExecSnapshot(): ExecSnapshot {
  return {
    fraudRatePct: 0,
    blockedCount: 0,
    lossPreventedUsd: 0,
    kafkaTopic: "idle",
    kafkaType: "awaiting telemetry",
    nAssess: 0,
    nIncidents: 0,
    nDna: 0,
    nReplay: 0,
    nOrch: 0,
    nAlerts: 0,
  };
}

export function NexusCommandCenter() {
  const [tab, setTab] = useState<TabId>("executive");
  const [connected, setConnected] = useState(false);
  const [selectedAssessment, setSelectedAssessment] = useState<Record<string, unknown> | null>(
    null,
  );
  const [selectedIncident, setSelectedIncident] = useState<Record<string, unknown> | null>(null);
  const [copilotDraft, setCopilotDraft] = useState("");
  const [meshHint, setMeshHint] = useState<string | null>(null);

  const {
    assessments,
    incidents,
    dna,
    replay,
    orchestration,
    alerts,
    blockedCount,
    lossPreventedUsd,
    pushEnvelope,
    lastEvent,
  } = useNexusStore();

  useEffect(() => {
    const socket = io(NEXUS_GATEWAY, {
      path: "/socket.io/",
      transports: ["websocket", "polling"],
      reconnectionDelay: 1500,
    });
    socket.on("connect", () => setConnected(true));
    socket.on("disconnect", () => setConnected(false));
    socket.on("nexus", (payload: NexusEnvelope) => {
      pushEnvelope(payload);
      if (payload.type === "assessment") {
        setSelectedAssessment(payload.data);
      }
      if (payload.type === "incident") {
        setSelectedIncident(payload.data);
      }
    });
    return () => {
      socket.disconnect();
    };
  }, [pushEnvelope]);

  useEffect(() => {
    const load = async () => {
      try {
        const r = await fetch(`${INCIDENT_API}/incidents?limit=80`);
        if (!r.ok) return;
        const rows = (await r.json()) as Record<string, unknown>[];
        rows.forEach((row) =>
          pushEnvelope({ type: "incident", topic: "rest-hydrate", data: row }),
        );
      } catch {
        /* local dev without backend */
      }
    };
    load();
    const id = setInterval(load, 30_000);
    return () => clearInterval(id);
  }, [pushEnvelope]);

  const fraudRate = useMemo(() => {
    const sample = assessments.slice(0, 120);
    if (!sample.length) return 0;
    const frauds = sample.filter((a) => a.is_fraud).length;
    return Math.round((frauds / sample.length) * 1000) / 10;
  }, [assessments]);

  /** Executive KPIs sampled slowly so high TPS streams remain readable */
  const EXEC_REFRESH_MS = 2500;
  const execSnapRef = useRef<ExecSnapshot>(emptyExecSnapshot());
  useEffect(() => {
    execSnapRef.current = {
      fraudRatePct: fraudRate,
      blockedCount,
      lossPreventedUsd,
      kafkaTopic: lastEvent?.topic ?? "idle",
      kafkaType: lastEvent?.type ?? "awaiting telemetry",
      nAssess: assessments.length,
      nIncidents: incidents.length,
      nDna: dna.length,
      nReplay: replay.length,
      nOrch: orchestration.length,
      nAlerts: alerts.length,
    };
  }, [
    fraudRate,
    blockedCount,
    lossPreventedUsd,
    lastEvent,
    assessments.length,
    incidents.length,
    dna.length,
    replay.length,
    orchestration.length,
    alerts.length,
  ]);

  const [execSnap, setExecSnap] = useState<ExecSnapshot>(emptyExecSnapshot);
  useEffect(() => {
    const tick = () => setExecSnap({ ...execSnapRef.current });
    const id = window.setInterval(tick, EXEC_REFRESH_MS);
    tick();
    return () => clearInterval(id);
  }, []);

  const explainRows = useMemo(() => {
    const src = selectedAssessment ?? assessments[0];
    if (!src?.feature_importance) return [];
    const fi = src.feature_importance as Record<string, number>;
    return Object.entries(fi)
      .map(([name, value]) => ({ name, value: Number(value) }))
      .sort((a, b) => b.value - a.value);
  }, [selectedAssessment, assessments]);

  const waterfall = useMemo(() => {
    const src = selectedAssessment ?? assessments[0];
    if (!src?.shap_values) return [];
    const sv = src.shap_values as Record<string, number>;
    return Object.entries(sv).map(([name, value]) => ({ name, value: Number(value) }));
  }, [selectedAssessment, assessments]);

  const reasonList = (selectedAssessment ?? assessments[0])?.reasons as string[] | undefined;

  const humanFetchError = (err: unknown, serviceUrl: string) => {
    if (err instanceof TypeError && err.message === "Failed to fetch") {
      return `Network error — is the service running and reachable at ${serviceUrl}? (CORS / firewall / docker port.)`;
    }
    return err instanceof Error ? err.message : "Request failed";
  };

  const runReplay = async () => {
    if (!selectedIncident?.incident_id) return;
    setMeshHint(null);
    try {
      const r = await fetch(`${REPLAY_API}/replay/${encodeURIComponent(String(selectedIncident.incident_id))}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ speed_ms: 420 }),
      });
      if (!r.ok) {
        const t = await r.text();
        throw new Error(t || `${r.status} ${r.statusText}`);
      }
      setMeshHint("Replay scheduled — open the Fraud Time Machine tab to see frame cards.");
    } catch (e) {
      setMeshHint(`Replay: ${humanFetchError(e, REPLAY_API)}`);
    }
  };

  const runSimulation = async () => {
    setMeshHint(null);
    try {
      const r = await fetch(`${SIM_API}/simulate/card-testing`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ bursts: 24, delay_ms: 100 }),
      });
      if (!r.ok) {
        const t = await r.text();
        throw new Error(t || `${r.status} ${r.statusText}`);
      }
      setMeshHint("Card-testing swarm scheduled — Kafka pipeline will ingest within seconds.");
    } catch (e) {
      setMeshHint(`Simulation: ${humanFetchError(e, SIM_API)}`);
    }
  };

  const buildCopilot = () => {
    const inc = selectedIncident ?? incidents[0];
    if (!inc) {
      setCopilotDraft("Select or wait for an incident to activate the copilot.");
      return;
    }
    const t = String(inc.fraud_type ?? "Unknown typology");
    const sev = String(inc.severity ?? "n/a");
    const act = String(inc.orchestrated_action ?? "n/a");
    setCopilotDraft(
      `Pattern match: ${t} (${sev}). Autonomous stack executed ${act}. ` +
        `Recommend correlating device cohorts in Merchant Cluster B and escalating if velocity repeats within 15 minutes. ` +
        `Incident ${String(inc.incident_id).slice(0, 8)}… resembles coordinated card-testing telemetry observed in prior swarm campaigns.`,
    );
  };

  return (
    <div className="space-y-8">
      <div className="relative flex flex-wrap items-center gap-1 rounded-2xl border border-white/[0.07] bg-slate-950/55 p-1.5 shadow-[0_12px_48px_rgba(0,0,0,0.45)] ring-1 ring-white/[0.04] backdrop-blur-xl">
        {TABS.map(({ id, label, icon: Icon }) => (
          <button
            key={id}
            type="button"
            onClick={() => setTab(id)}
            className={`relative z-0 flex items-center gap-2 rounded-xl px-3.5 py-2.5 text-sm font-medium transition-all duration-200 ${
              tab === id
                ? "text-white shadow-[inset_0_1px_0_rgba(255,255,255,0.12)]"
                : "text-slate-500 hover:bg-white/[0.04] hover:text-slate-200"
            }`}
          >
            <Icon className={`relative z-10 h-4 w-4 ${tab === id ? "text-cyan-200" : "opacity-70"}`} />
            <span className="relative z-10">{label}</span>
            {tab === id && (
              <motion.span
                layoutId="nexus-tab"
                className="absolute inset-0 -z-10 rounded-xl bg-gradient-to-b from-cyan-500/32 to-cyan-600/[0.07] ring-1 ring-cyan-400/35"
                transition={{ type: "spring", stiffness: 400, damping: 35 }}
              />
            )}
          </button>
        ))}
        <div
          className={`ml-auto flex items-center gap-2 rounded-xl border px-3 py-2 text-xs font-medium ${
            connected
              ? "border-emerald-500/30 bg-emerald-500/[0.08] text-emerald-200/95"
              : "border-amber-500/35 bg-amber-500/10 text-amber-100"
          }`}
        >
          <Cpu className={`h-4 w-4 ${connected ? "text-emerald-400" : "text-amber-400"}`} />
          <span>{connected ? "Socket.IO online" : "Reconnecting…"}</span>
        </div>
      </div>

      {meshHint && (
        <div
          role="status"
          className={`flex items-start justify-between gap-4 rounded-2xl border px-5 py-4 text-sm shadow-lg ${
            meshHint.startsWith("Replay:") || meshHint.startsWith("Simulation:")
              ? "border-rose-400/30 bg-gradient-to-br from-rose-500/[0.12] to-slate-950/80 text-rose-50"
              : "border-emerald-400/30 bg-gradient-to-br from-emerald-500/[0.12] to-slate-950/80 text-emerald-50"
          }`}
        >
          <span className="leading-relaxed">{meshHint}</span>
          <button
            type="button"
            onClick={() => setMeshHint(null)}
            className="shrink-0 rounded-lg border border-white/10 bg-white/5 px-3 py-1 text-xs text-slate-300 transition hover:bg-white/10"
          >
            Dismiss
          </button>
        </div>
      )}

      <AnimatePresence mode="wait">
        <motion.div
          key={tab}
          initial={{ opacity: 0, y: 16 }}
          animate={{ opacity: 1, y: 0 }}
          exit={{ opacity: 0, y: -10 }}
          transition={{ duration: 0.32, ease: [0.22, 1, 0.36, 1] }}
        >
          {tab === "executive" && (
            <div className="grid gap-6 lg:grid-cols-4">
              <Metric
                label="Live fraud rate (sampled)"
                value={`${execSnap.fraudRatePct}%`}
                hint={`Rolling assessments (UI snapshot every ${EXEC_REFRESH_MS / 1000}s)`}
              />
              <Metric
                label="Autonomous blocks"
                value={`${execSnap.blockedCount}`}
                hint="Holds / freezes / OTP"
                alert
              />
              <Metric
                label="Loss signaling (synthetic)"
                value={`$${execSnap.lossPreventedUsd.toLocaleString(undefined, { maximumFractionDigits: 0 })}`}
                hint="Heuristic exposure brake"
              />
              <Metric
                label="Kafka fan-out"
                value={execSnap.kafkaTopic}
                hint={execSnap.kafkaType}
              />
              <div className="glass-card lg:col-span-4 rounded-2xl p-6 md:p-8">
                <h3 className="mb-1 flex items-center gap-2.5 text-lg font-semibold tracking-tight text-slate-100">
                  <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-emerald-500/15 ring-1 ring-emerald-400/20">
                    <Activity className="h-5 w-5 text-emerald-400" />
                  </span>
                  Nexus throughput echo
                </h3>
                <p className="mb-6 text-xs leading-relaxed text-slate-500 md:text-[13px]">
                  Counts below refresh every {EXEC_REFRESH_MS / 1000}s; live stream continues in the
                  background. The alerts table stays near-real-time.
                </p>
                <div className="grid gap-4 md:grid-cols-3 text-sm text-slate-300">
                  <StatBlock title="Assessments buffered" value={execSnap.nAssess} />
                  <StatBlock title="Incidents (feed)" value={execSnap.nIncidents} />
                  <StatBlock title="DNA beacons" value={execSnap.nDna} />
                  <StatBlock title="Replay frames" value={execSnap.nReplay} />
                  <StatBlock title="Policy traces" value={execSnap.nOrch} />
                  <StatBlock title="High-fidelity alerts" value={execSnap.nAlerts} />
                </div>
                <div className="mt-8 border-t border-white/[0.06] pt-8">
                  <h4 className="mb-4 flex flex-wrap items-center gap-2 text-sm font-semibold text-rose-100">
                    <span className="flex h-8 w-8 items-center justify-center rounded-lg bg-rose-500/15 ring-1 ring-rose-400/25">
                      <ShieldAlert className="h-4 w-4 text-rose-400" />
                    </span>
                    Fraud alerts feed
                    <span className="font-normal text-slate-500">
                      · <code className="text-slate-400">fraud-alerts</code>
                    </span>
                  </h4>
                  {alerts.length === 0 ? (
                    <p className="text-sm text-slate-500">
                      No alerts in the buffer yet. They appear when assessments meet the engine&apos;s
                      fraud threshold (including <code className="text-slate-400">suspicious_attacker</code>{" "}
                      persona rule).
                    </p>
                  ) : (
                    <div className="max-h-[280px] overflow-auto rounded-xl border border-white/[0.08] bg-slate-950/40 shadow-inner">
                      <table className="w-full text-left text-sm text-slate-200">
                        <thead className="sticky top-0 z-[1] border-b border-white/[0.06] bg-slate-950/95 text-[11px] font-semibold uppercase tracking-wider text-slate-500 backdrop-blur-md">
                          <tr>
                            <th className="px-3 py-2">Transaction</th>
                            <th className="px-3 py-2">Score</th>
                            <th className="px-3 py-2">Typology</th>
                            <th className="px-3 py-2">Persona</th>
                          </tr>
                        </thead>
                        <tbody>
                          {alerts.slice(0, 20).map((a, i) => (
                            <tr key={i} className="border-t border-white/5">
                              <td className="px-3 py-2 font-mono text-xs text-slate-300">
                                {String(a.transaction_id ?? "—").slice(0, 14)}…
                              </td>
                              <td className="px-3 py-2 text-rose-300">
                                {Number(a.fraud_score ?? 0).toFixed(3)}
                              </td>
                              <td className="px-3 py-2">{String(a.fraud_type ?? "—")}</td>
                              <td className="px-3 py-2 text-slate-400">{String(a.persona ?? "—")}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </div>
              </div>
            </div>
          )}

          {tab === "threat" && (
            <div className="glass-card max-h-[540px] overflow-auto rounded-2xl p-6 md:p-8">
              <div className="mb-6 flex flex-wrap items-center justify-between gap-4">
                <h3 className="flex items-center gap-3 text-lg font-semibold tracking-tight">
                  <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-rose-500/15 ring-1 ring-rose-400/20">
                    <Radar className="h-5 w-5 text-rose-400" />
                  </span>
                  Live threat lattice
                </h3>
                <button
                  type="button"
                  onClick={runSimulation}
                  className="btn-nexus rounded-xl px-4 py-2.5 text-xs font-semibold text-cyan-50"
                >
                  Inject card-testing swarm
                </button>
              </div>
              <table className="w-full text-left text-sm">
                <thead className="sticky top-0 z-[1] border-b border-white/[0.06] bg-slate-950/90 text-[11px] font-semibold uppercase tracking-wider text-slate-500 backdrop-blur-md">
                  <tr>
                    <th className="pb-3">Signal</th>
                    <th>Typology</th>
                    <th>Risk</th>
                    <th>Score</th>
                    <th>Action (model)</th>
                  </tr>
                </thead>
                <tbody>
                  {assessments.slice(0, 40).map((a, i) => (
                    <tr key={i} className="border-t border-white/5 text-slate-200">
                      <td className="py-3 font-mono text-xs">{String(a.transaction_id).slice(0, 10)}…</td>
                      <td>{String(a.fraud_type)}</td>
                      <td>
                        <span className="rounded-full bg-white/5 px-2 py-0.5 text-xs text-amber-200">
                          {String(a.risk_level)}
                        </span>
                      </td>
                      <td className="text-rose-300">{Number(a.fraud_score ?? 0).toFixed(3)}</td>
                      <td className="text-cyan-200">{String(a.recommended_action)}</td>
                    </tr>
                  ))}
                  {!assessments.length && (
                    <tr>
                      <td colSpan={5} className="py-10 text-center text-slate-500">
                        Start `docker compose up` to hydrate the mesh.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          )}

          {tab === "xai" && (
            <div className="grid gap-6 lg:grid-cols-2">
              <div className="glass-card rounded-2xl p-6 md:p-8">
                <h3 className="mb-6 flex items-center gap-3 text-lg font-semibold tracking-tight">
                  <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-indigo-500/15 ring-1 ring-indigo-400/25">
                    <Brain className="h-5 w-5 text-indigo-300" />
                  </span>
                  Feature contributions
                </h3>
                <div className="h-[320px]">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={explainRows} layout="vertical" margin={{ left: 16 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
                      <XAxis type="number" stroke="#94a3b8" />
                      <YAxis type="category" dataKey="name" width={120} stroke="#94a3b8" />
                      <Tooltip
                        contentStyle={{
                          background: "rgba(15,23,42,0.95)",
                          border: "1px solid rgba(56,189,248,0.3)",
                        }}
                      />
                      <Bar dataKey="value" fill="#38bdf8" radius={[0, 6, 6, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>
              <div className="glass-card space-y-4 rounded-2xl p-6 md:p-8">
                <h3 className="flex items-center gap-3 text-lg font-semibold tracking-tight">
                  <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-purple-500/15 ring-1 ring-purple-400/25">
                    <ScrollText className="h-5 w-5 text-purple-300" />
                  </span>
                  Investigator narrative hooks
                </h3>
                <ul className="space-y-3 text-sm text-slate-300">
                  {reasonList?.map((r) => (
                    <li
                      key={r}
                      className="rounded-xl border border-white/[0.06] bg-slate-950/40 px-4 py-3 text-slate-200 leading-relaxed shadow-inner"
                    >
                      {r}
                    </li>
                  ))}
                  {!assessments.length && (
                    <li className="text-slate-500">Awaiting SHAP-ready assessments…</li>
                  )}
                </ul>
                <div>
                  <p className="mb-2 text-xs uppercase tracking-wide text-slate-500">
                    Signed SHAP vector (waterfall substrate)
                  </p>
                  <div className="max-h-40 overflow-auto rounded-xl border border-white/[0.08] bg-slate-950/50 p-3 font-mono text-xs text-emerald-200/90 shadow-inner">
                    {waterfall.map((w) => (
                      <div key={w.name} className="flex justify-between gap-4">
                        <span>{w.name}</span>
                        <span>{w.value.toFixed(4)}</span>
                      </div>
                    ))}
                    {!waterfall.length && <span className="text-slate-500">No SHAP payload yet.</span>}
                  </div>
                </div>
              </div>
            </div>
          )}

          {tab === "graph" && (
            <div className="glass-card space-y-6 rounded-2xl p-6 md:p-8">
              <div>
                <h3 className="mb-2 flex items-center gap-3 text-lg font-semibold tracking-tight">
                  <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-cyan-500/15 ring-1 ring-cyan-400/25">
                    <Globe2 className="h-5 w-5 text-cyan-300" />
                  </span>
                  Entity relationship graph
                </h3>
                <p className="text-sm leading-relaxed text-slate-400">
                  Live assessments + incidents. Each <span className="text-indigo-300">user</span> links to{" "}
                  <span className="text-cyan-300">transactions</span> (label = fraud score),{" "}
                  <span className="text-yellow-300">devices</span>, and{" "}
                  <span className="text-rose-300">incident cases</span>. Projected from the SOC stream — pan/zoom
                  in the canvas.
                </p>
              </div>
              <div className="flex flex-wrap gap-2">
                <span className="rounded-lg border border-indigo-500/25 bg-indigo-500/10 px-2.5 py-1 text-[11px] font-medium text-indigo-200">
                  User
                </span>
                <span className="rounded-lg border border-cyan-500/25 bg-cyan-500/10 px-2.5 py-1 text-[11px] font-medium text-cyan-200">
                  Tx score
                </span>
                <span className="rounded-lg border border-yellow-500/25 bg-yellow-500/10 px-2.5 py-1 text-[11px] font-medium text-yellow-100">
                  Device
                </span>
                <span className="rounded-lg border border-rose-500/25 bg-rose-500/10 px-2.5 py-1 text-[11px] font-medium text-rose-200">
                  Incident
                </span>
              </div>
              <FraudCytoscape assessments={assessments} incidents={incidents} />
            </div>
          )}

          {tab === "dna" && (
            <div className="glass-card max-h-[520px] overflow-auto rounded-2xl p-6 md:p-8">
              <h3 className="mb-6 flex items-center gap-3 text-lg font-semibold tracking-tight">
                <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-lime-500/15 ring-1 ring-lime-400/25">
                  <Dna className="h-5 w-5 text-lime-300" />
                </span>
                Behavioral DNA drift beacons
              </h3>
              <div className="grid gap-3 md:grid-cols-2">
                {dna.slice(0, 24).map((row, i) => (
                  <div
                    key={i}
                    className="rounded-xl border border-lime-500/20 bg-gradient-to-br from-lime-500/[0.07] to-slate-950/60 p-4 text-sm text-slate-200 shadow-[0_8px_32px_rgba(0,0,0,0.2)] transition hover:border-lime-400/35"
                  >
                    <div className="flex justify-between text-xs text-slate-400">
                      <span className="font-mono">{String(row.user_id).slice(0, 12)}…</span>
                      <span>{String(row.persona ?? "—")}</span>
                    </div>
                    <p className="mt-2 text-lg font-semibold text-lime-100">
                      μ amt {String(row.rolling_amount_mean)}
                    </p>
                    <p className="text-xs text-slate-400">
                      Drift index {(row.behavioral_drift_score as number)?.toFixed?.(3) ?? row.behavioral_drift_score}
                    </p>
                  </div>
                ))}
                {!dna.length && (
                  <div className="space-y-3 text-slate-500 md:col-span-2">
                    <p>No drift beacons in the UI buffer yet.</p>
                    <p className="text-xs leading-relaxed text-slate-400">
                      The <strong className="text-slate-300">behavioral-dna-engine</strong> service
                      consumes <code className="text-slate-300">engineered-features</code> and emits{" "}
                      <code className="text-slate-300">behavioral-dna-updates</code> (rolling amount
                      mean, velocity, drift). Start it with{" "}
                      <code className="rounded bg-slate-800 px-1 text-slate-200">
                        docker compose up -d behavioral-dna-engine
                      </code>{" "}
                      and cards will stream here; watch the DNA beacons counter on the Executive
                      tab.
                    </p>
                  </div>
                )}
              </div>
            </div>
          )}

          {tab === "incidents" && (
            <div className="grid gap-6 lg:grid-cols-3">
              <div className="glass-card lg:col-span-2 max-h-[560px] overflow-auto rounded-2xl p-0 ring-1 ring-white/[0.04]">
                <table className="w-full text-left text-sm">
                  <thead className="sticky top-0 z-[1] border-b border-white/[0.06] bg-slate-950/95 text-[11px] font-semibold uppercase tracking-wider text-slate-500 backdrop-blur-md">
                    <tr>
                      <th className="p-4">Case</th>
                      <th>Severity</th>
                      <th>Action</th>
                      <th>Score</th>
                    </tr>
                  </thead>
                  <tbody>
                    {incidents.map((inc) => (
                      <tr
                        key={String(inc.incident_id)}
                        onClick={() => setSelectedIncident(inc)}
                        className={`cursor-pointer border-t border-white/5 hover:bg-white/5 ${
                          selectedIncident?.incident_id === inc.incident_id ? "bg-cyan-500/10" : ""
                        }`}
                      >
                        <td className="p-4 font-mono text-xs">{String(inc.incident_id).slice(0, 18)}…</td>
                        <td>{String(inc.severity)}</td>
                        <td className="text-cyan-200">{String(inc.orchestrated_action)}</td>
                        <td className="text-rose-300">{Number(inc.fraud_score).toFixed(3)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <div className="glass-card rounded-2xl p-6 text-sm text-slate-200 md:p-8">
                <h4 className="mb-4 text-xs font-semibold uppercase tracking-wider text-slate-500">
                  Case file
                </h4>
                {selectedIncident ? (
                  <div className="space-y-3">
                    <p className="text-xs text-slate-400">{String(selectedIncident.policy_rationale)}</p>
                    <div className="rounded-xl border border-white/[0.08] bg-slate-950/50 p-3 text-xs leading-relaxed shadow-inner">
                      {String(selectedIncident.narrative ?? "Narrative engine synthesizing…")}
                    </div>
                    <div className="flex flex-wrap gap-2">
                      {["investigating", "escalated", "resolved", "false_positive"].map((s) => (
                        <button
                          key={s}
                          type="button"
                          className="rounded-lg border border-white/[0.08] bg-white/[0.03] px-2.5 py-1.5 text-[11px] font-medium uppercase tracking-wide text-slate-300 transition hover:border-cyan-400/40 hover:bg-cyan-500/10"
                          onClick={async () => {
                            await fetch(
                              `${INCIDENT_API}/incidents/${selectedIncident.incident_id}/status`,
                              {
                                method: "PATCH",
                                headers: { "Content-Type": "application/json" },
                                body: JSON.stringify({ status: s }),
                              },
                            );
                          }}
                        >
                          {s.replace("_", " ")}
                        </button>
                      ))}
                    </div>
                  </div>
                ) : (
                  <p className="text-slate-500">Select an incident from the queue.</p>
                )}
              </div>
            </div>
          )}

          {tab === "replay" && (
            <div className="grid gap-6 lg:grid-cols-2">
              <div className="glass-card rounded-2xl p-6 md:p-8">
                <h3 className="mb-4 flex items-center gap-3 text-lg font-semibold tracking-tight">
                  <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-fuchsia-500/15 ring-1 ring-fuchsia-400/25">
                    <PlayCircle className="h-5 w-5 text-fuchsia-300" />
                  </span>
                  Fraud Time Machine
                </h3>
                <p className="mb-6 text-sm leading-relaxed text-slate-400">
                  Replays are <strong className="text-slate-200">three timed story beats</strong> for the same
                  incident: <em>telemetry</em> (ingest), <em>rules</em> (policy), <em>response</em> (playbooks).
                  Cards on the right summarize each beat; expand Raw JSON when needed.
                </p>
                <button
                  type="button"
                  onClick={runReplay}
                  disabled={!selectedIncident}
                  className="w-full rounded-xl border border-fuchsia-400/35 bg-gradient-to-b from-fuchsia-500/25 to-fuchsia-600/[0.12] py-3.5 text-sm font-semibold text-white shadow-[0_8px_32px_rgba(217,70,239,0.2)] ring-1 ring-fuchsia-400/25 transition hover:from-fuchsia-500/35 disabled:pointer-events-none disabled:opacity-40"
                >
                  Replay selected incident
                </button>
              </div>
              <div className="glass-card max-h-[480px] space-y-3 overflow-y-auto rounded-2xl p-6 md:p-8 text-sm text-slate-200">
                {replay.map((frame, i) => (
                  <ReplayFrameCard
                    key={`${String(frame.session_id)}-${String(frame.phase)}-${i}`}
                    frame={frame}
                  />
                ))}
                {!replay.length && (
                  <p className="text-slate-500">No cinematic frames yet — launch a replay.</p>
                )}
              </div>
            </div>
          )}

          {tab === "copilot" && (
            <div className="glass-card rounded-2xl p-6 md:p-8">
              <h3 className="mb-4 flex items-center gap-3 text-lg font-semibold tracking-tight">
                <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-amber-500/15 ring-1 ring-amber-400/25">
                  <Sparkles className="h-5 w-5 text-amber-200" />
                </span>
                Analyst Copilot
              </h3>
              <p className="mb-4 text-xs leading-relaxed text-slate-500">
                This is <strong className="text-slate-400">not</strong> an LLM: it stitches your selected
                incident&apos;s <em>fraud_type</em>, <em>severity</em>, and <em>orchestrated_action</em> into a
                fixed analyst-style paragraph for demos. Replace with a model or retrieval stack when you wire
                real copilot backends.
              </p>
              <button
                type="button"
                onClick={buildCopilot}
                className="btn-nexus-amber mb-4 rounded-xl px-5 py-2.5 text-sm font-semibold text-amber-50"
              >
                Generate investigation brief
              </button>
              <textarea
                className="h-52 w-full resize-none rounded-xl border border-white/[0.08] bg-slate-950/50 p-4 text-sm leading-relaxed text-slate-100 shadow-inner outline-none ring-0 transition focus:border-amber-400/30 focus:shadow-[0_0_0_3px_rgba(251,191,36,0.12)]"
                value={copilotDraft}
                readOnly
                placeholder="Copilot insights appear here…"
              />
            </div>
          )}
        </motion.div>
      </AnimatePresence>
    </div>
  );
}

function ReplayFrameCard({ frame }: { frame: Record<string, unknown> }) {
  const phase = String(frame.phase ?? "");
  const meta = frame.meta as Record<string, unknown> | undefined;
  const snap = frame.snapshot as Record<string, unknown> | undefined;
  const assessment = snap?.assessment_snapshot as Record<string, unknown> | undefined;
  const label = String(meta?.label ?? phase);

  const phaseStyle =
    phase === "telemetry"
      ? "border-cyan-500/30 from-cyan-500/15 to-slate-950/80"
      : phase === "rules"
        ? "border-amber-500/30 from-amber-500/15 to-slate-950/80"
        : "border-fuchsia-500/30 from-fuchsia-500/15 to-slate-950/80";

  const fraudScore = snap != null ? Number(snap.fraud_score ?? assessment?.fraud_score ?? 0) : null;
  const action = snap != null ? String(snap.orchestrated_action ?? "—") : "—";
  const fraudType = snap != null ? String(snap.fraud_type ?? "—") : "—";
  const txId =
    snap != null
      ? String(snap.transaction_id ?? assessment?.transaction_id ?? "").slice(0, 12)
      : "";

  return (
    <motion.div
      initial={{ opacity: 0, x: 8 }}
      animate={{ opacity: 1, x: 0 }}
      className={`rounded-xl border bg-gradient-to-br p-4 ${phaseStyle}`}
    >
      <div className="mb-2 flex flex-wrap items-center gap-2">
        <span className="rounded-md bg-black/35 px-2 py-0.5 font-mono text-[11px] uppercase tracking-wide text-white/90">
          {phase || "phase"}
        </span>
        <span className="text-slate-200">{label}</span>
      </div>
      {snap != null && (
        <dl className="grid grid-cols-2 gap-x-4 gap-y-1 text-xs text-slate-300">
          <dt className="text-slate-500">Fraud score</dt>
          <dd className="font-mono text-rose-200">{fraudScore?.toFixed(4) ?? "—"}</dd>
          <dt className="text-slate-500">Orchestrated action</dt>
          <dd className="text-cyan-200">{action}</dd>
          <dt className="text-slate-500">Typology</dt>
          <dd className="text-slate-200">{fraudType}</dd>
          {txId ? (
            <>
              <dt className="text-slate-500">Transaction</dt>
              <dd className="font-mono text-slate-400">{txId}…</dd>
            </>
          ) : null}
        </dl>
      )}
      <details className="mt-3 text-xs text-slate-500">
        <summary className="cursor-pointer text-fuchsia-300/90 hover:text-fuchsia-200">
          Raw JSON (debug)
        </summary>
        <pre className="mt-2 max-h-48 overflow-auto rounded-lg border border-white/10 bg-slate-950/80 p-2 font-mono text-[10px] text-fuchsia-100/90">
          {JSON.stringify(frame, null, 2)}
        </pre>
      </details>
    </motion.div>
  );
}

function Metric({
  label,
  value,
  hint,
  alert,
}: {
  label: string;
  value: string;
  hint: string;
  alert?: boolean;
}) {
  return (
    <div
      className={`glass-card relative overflow-hidden rounded-2xl p-5 transition hover:border-white/[0.12] ${
        alert
          ? "ring-1 ring-rose-500/25 shadow-[0_0_36px_rgba(244,63,94,0.12)]"
          : "ring-1 ring-transparent hover:ring-cyan-500/10"
      }`}
    >
      <div
        className={`pointer-events-none absolute inset-x-0 top-0 h-px bg-gradient-to-r from-transparent ${
          alert ? "via-rose-400/50" : "via-cyan-400/45"
        } to-transparent`}
      />
      <p className="text-[11px] font-semibold uppercase tracking-[0.2em] text-slate-500">{label}</p>
      <p className="mt-3 text-3xl font-semibold tabular-nums tracking-tight text-white">{value}</p>
      <p className="mt-2 text-xs leading-relaxed text-slate-500">{hint}</p>
    </div>
  );
}

function StatBlock({ title, value }: { title: string; value: number }) {
  return (
    <div className="group relative overflow-hidden rounded-xl border border-white/[0.06] bg-gradient-to-br from-white/[0.04] via-transparent to-transparent p-4 transition duration-300 hover:border-cyan-500/20 hover:from-cyan-500/[0.06]">
      <p className="text-[11px] font-medium uppercase tracking-wide text-slate-500">{title}</p>
      <p className="mt-2 text-2xl font-semibold tabular-nums tracking-tight text-cyan-200/95">{value}</p>
    </div>
  );
}
