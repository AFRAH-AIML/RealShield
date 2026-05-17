import Dashboard from "@/components/Dashboard";

export default function Home() {
  return (
    <main className="min-h-screen p-4 md:p-8">
      <div className="max-w-7xl mx-auto space-y-6">
        <header className="flex justify-between items-center pb-4 border-b border-white/10">
          <div>
            <h1 className="text-3xl font-bold tracking-tight text-gradient">RealShield</h1>
            <p className="text-sm text-slate-400 mt-1">Real-Time Fraud Detection Pipeline</p>
          </div>
          <div className="flex items-center gap-4">
            <div className="flex items-center gap-2">
              <span className="relative flex h-3 w-3">
                <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-emerald-400 opacity-75"></span>
                <span className="relative inline-flex rounded-full h-3 w-3 bg-emerald-500"></span>
              </span>
              <span className="text-sm text-slate-300 font-medium">System Online</span>
            </div>
            <div className="px-3 py-1.5 rounded-md bg-slate-800 border border-slate-700 text-xs font-mono">
              Admin Role
            </div>
          </div>
        </header>
        
        <Dashboard />
      </div>
    </main>
  );
}
