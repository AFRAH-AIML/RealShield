import { create } from "zustand";

export type NexusEnvelope = {
  type: string;
  topic: string;
  data: Record<string, unknown>;
};

type NexusState = {
  assessments: Record<string, unknown>[];
  incidents: Record<string, unknown>[];
  dna: Record<string, unknown>[];
  replay: Record<string, unknown>[];
  orchestration: Record<string, unknown>[];
  alerts: Record<string, unknown>[];
  lastEvent?: NexusEnvelope;
  blockedCount: number;
  lossPreventedUsd: number;
  pushEnvelope: (env: NexusEnvelope) => void;
  resetMetrics: () => void;
};

export const useNexusStore = create<NexusState>((set) => ({
  assessments: [],
  incidents: [],
  dna: [],
  replay: [],
  orchestration: [],
  alerts: [],
  lastEvent: undefined,
  blockedCount: 0,
  lossPreventedUsd: 0,
  pushEnvelope: (env) => {
    const data = env.data;
    set((s) => {
      const next: Partial<NexusState> = { lastEvent: env };
      if (env.type === "assessment" || env.topic === "fraud-assessments") {
        next.assessments = [data, ...s.assessments].slice(0, 250);
      }
      if (env.type === "incident" || env.topic === "nexus-incidents") {
        const id = String(data.incident_id ?? "");
        const filtered = s.incidents.filter((i) => String(i.incident_id) !== id);
        next.incidents = [data, ...filtered].slice(0, 200);
        const action = String(data.orchestrated_action ?? "");
        if (action.includes("FREEZE") || action.includes("LOCK") || action.includes("HOLD")) {
          next.blockedCount = s.blockedCount + 1;
          const snap = data.assessment_snapshot as Record<string, unknown> | undefined;
          const raw = snap?.raw_features as Record<string, unknown> | undefined;
          const amt = Number(raw?.amount ?? 0);
          next.lossPreventedUsd = s.lossPreventedUsd + (Number.isFinite(amt) ? amt : 420);
        }
      }
      if (env.type === "dna" || env.topic === "behavioral-dna-updates") {
        next.dna = [data, ...s.dna].slice(0, 150);
      }
      if (env.type === "replay" || env.topic === "replay-events") {
        next.replay = [data, ...s.replay].slice(0, 120);
      }
      if (env.type === "orchestration" || env.topic === "nexus-orchestration-trace") {
        next.orchestration = [data, ...s.orchestration].slice(0, 120);
      }
      if (env.type === "alert" || env.topic === "fraud-alerts") {
        next.alerts = [data, ...s.alerts].slice(0, 100);
      }
      return next;
    });
  },
  resetMetrics: () =>
    set({ blockedCount: 0, lossPreventedUsd: 0, replay: [], orchestration: [] }),
}));
