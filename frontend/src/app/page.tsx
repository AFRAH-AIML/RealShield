import { NexusCommandCenter } from "@/components/nexus/NexusCommandCenter";

export default function Home() {
  return (
    <main className="nexus-page-bg relative min-h-screen overflow-hidden p-4 md:p-8">
      {/* Soft orbs — decorative depth */}
      <div
        aria-hidden
        className="pointer-events-none absolute -right-32 top-20 h-72 w-72 rounded-full bg-cyan-500/15 blur-3xl"
      />
      <div
        aria-hidden
        className="pointer-events-none absolute -left-24 bottom-40 h-80 w-80 rounded-full bg-violet-600/12 blur-3xl"
      />

      <div className="relative z-10 mx-auto max-w-[1600px] space-y-10">
        <header className="flex flex-col gap-6 border-b border-white/[0.06] pb-8 md:flex-row md:items-end md:justify-between">
          <div className="max-w-3xl">
            <div className="mb-3 flex items-center gap-3">
              <span className="h-px w-8 bg-gradient-to-r from-cyan-400 to-transparent" />
              <p className="text-[11px] font-semibold uppercase tracking-[0.42em] text-cyan-400/90">
                RealShield Nexus
              </p>
            </div>
            <h1 className="text-3xl font-bold leading-tight tracking-tight text-gradient md:text-4xl lg:text-[2.5rem]">
              Explainable AI Fraud Intelligence
            </h1>
            <p className="mt-4 text-sm leading-relaxed text-slate-400 md:text-[15px]">
              Autonomous response orchestration · Behavioral DNA · Graph intelligence · SHAP-native
              assessments streaming over Kafka into your analyst mesh.
            </p>
          </div>
          <div className="flex flex-shrink-0 flex-wrap items-center gap-3 md:flex-col md:items-end lg:flex-row lg:items-center">
            <div className="flex items-center gap-2.5 rounded-2xl border border-emerald-400/25 bg-emerald-500/[0.09] px-4 py-2.5 text-sm font-medium text-emerald-100 shadow-[0_0_28px_rgba(52,211,153,0.12)]">
              <span className="relative flex h-2.5 w-2.5">
                <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-emerald-400 opacity-50" />
                <span className="relative inline-flex h-2.5 w-2.5 rounded-full bg-emerald-400 shadow-[0_0_8px_rgba(52,211,153,0.8)]" />
              </span>
              Live mesh
            </div>
            <div className="rounded-2xl border border-white/[0.08] bg-slate-950/50 px-3 py-2 font-mono text-[11px] tracking-wide text-slate-400 backdrop-blur-sm">
              RBAC · analyst / admin
            </div>
          </div>
        </header>

        <NexusCommandCenter />
      </div>
    </main>
  );
}
