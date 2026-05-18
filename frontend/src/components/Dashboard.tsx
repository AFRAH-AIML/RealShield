"use client";

import React, { useState, useEffect, useRef } from "react";
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  BarChart,
  Bar,
} from "recharts";
import {
  AlertTriangle,
  ShieldCheck,
  Activity,
  Map,
  ArrowUpRight,
  Zap,
  Target,
  Search,
} from "lucide-react";

type ChartPoint = {
  time: string;
  transactions: number;
  fraudRate: number;
};

type FraudAlertRow = {
  transaction_id?: string;
  user_id?: string;
  amount?: string;
  location?: string;
  explanation?: string;
  fraud_score: number;
};

function buildInitialChartData(): ChartPoint[] {
  return Array.from({ length: 20 }).map((_, i) => ({
    time: new Date(Date.now() - (20 - i) * 1000).toLocaleTimeString(),
    transactions: 0,
    fraudRate: 0,
  }));
}

export default function Dashboard() {
  const [chartData, setChartData] = useState<ChartPoint[]>(buildInitialChartData);
  const [alerts, setAlerts] = useState<FraudAlertRow[]>([]);
  const [metrics, setMetrics] = useState({
    tps: 0,
    activeThreats: 0,
    latency: "2.1ms",
    accuracy: "98.4%"
  });
  
  const txCountRef = useRef(0);
  const fraudCountRef = useRef(0);

  useEffect(() => {
    const ws = new WebSocket("ws://localhost:8000/ws");

    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data) as { type?: string; data?: unknown };

        if (msg.type === "score") {
          txCountRef.current += 1;
          const data = msg.data as { is_fraud?: boolean } | undefined;
          if (data?.is_fraud) {
            fraudCountRef.current += 1;
          }
        }

        if (msg.type === "alert") {
          const row = msg.data as FraudAlertRow;
          setAlerts((prev) => [row, ...prev].slice(0, 50));
        }
      } catch (e) {
        console.error("WebSocket payload error:", e);
      }
    };

    // Update chart every second
    const interval = setInterval(() => {
      setChartData(prev => {
        const newData = [...prev.slice(1)];
        const currentTps = txCountRef.current;
        const currentFraud = fraudCountRef.current;
        
        newData.push({
          time: new Date().toLocaleTimeString(),
          transactions: currentTps,
          fraudRate: currentTps > 0 ? (currentFraud / currentTps) : 0,
        });
        
        setMetrics(m => ({
          ...m,
          tps: currentTps,
          activeThreats: m.activeThreats + currentFraud
        }));
        
        // Reset counters for next second
        txCountRef.current = 0;
        fraudCountRef.current = 0;
        
        return newData;
      });
    }, 1000);

    return () => {
      ws.close();
      clearInterval(interval);
    };
  }, []);

  return (
    <div className="space-y-6">
      {/* Metrics Row */}
      <div className="grid grid-cols-1 md:grid-cols-4 gap-4">
        <MetricCard title="Transactions / Sec" value={metrics.tps.toString()} trend="Live" icon={<Zap className="w-5 h-5 text-blue-400" />} />
        <MetricCard title="Active Threats" value={metrics.activeThreats.toString()} trend="Cumulative" icon={<AlertTriangle className="w-5 h-5 text-rose-400" />} alert />
        <MetricCard title="System Latency" value={metrics.latency} trend="Stable" icon={<Activity className="w-5 h-5 text-emerald-400" />} />
        <MetricCard title="Model Accuracy" value={metrics.accuracy} trend="XGBoost" icon={<Target className="w-5 h-5 text-purple-400" />} />
      </div>

      {/* Main Charts */}
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <div className="lg:col-span-2 glass-card rounded-xl p-5">
          <h3 className="text-lg font-medium mb-4 flex items-center gap-2">
            <Activity className="w-5 h-5 text-indigo-400" />
            Live Processing Volume (TPS)
          </h3>
          <div style={{ width: '100%', height: 300 }}>
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={chartData}>
                <CartesianGrid strokeDasharray="3 3" stroke="rgba(255,255,255,0.1)" />
                <XAxis dataKey="time" stroke="#94a3b8" fontSize={12} tickMargin={10} />
                <YAxis stroke="#94a3b8" fontSize={12} />
                <Tooltip 
                  contentStyle={{ backgroundColor: 'rgba(15, 23, 42, 0.9)', border: '1px solid rgba(255,255,255,0.1)', borderRadius: '8px' }}
                />
                <Line type="monotone" dataKey="transactions" stroke="#38bdf8" strokeWidth={3} dot={false} isAnimationActive={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>
        
        <div className="glass-card rounded-xl p-5">
          <h3 className="text-lg font-medium mb-4 flex items-center gap-2">
            <ShieldCheck className="w-5 h-5 text-rose-400" />
            Live Fraud Ratio
          </h3>
          <div style={{ width: '100%', height: 300 }}>
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={chartData}>
                <CartesianGrid strokeDasharray="3 3" stroke="rgba(255,255,255,0.1)" />
                <XAxis dataKey="time" stroke="#94a3b8" fontSize={12} />
                <YAxis stroke="#94a3b8" fontSize={12} />
                <Tooltip 
                  cursor={{ fill: 'rgba(255,255,255,0.05)' }}
                  contentStyle={{ backgroundColor: 'rgba(15, 23, 42, 0.9)', border: '1px solid rgba(255,255,255,0.1)', borderRadius: '8px' }}
                />
                <Bar dataKey="fraudRate" fill="#f43f5e" radius={[4, 4, 0, 0]} isAnimationActive={false} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      {/* Alerts Table */}
      <div className="glass-card rounded-xl p-5 overflow-hidden">
        <div className="flex justify-between items-center mb-6">
          <h3 className="text-lg font-medium flex items-center gap-2">
            <AlertTriangle className="w-5 h-5 text-orange-400" />
            Critical Fraud Alerts
          </h3>
          <button className="text-sm flex items-center gap-1 text-slate-300 hover:text-white transition-colors bg-white/5 px-3 py-1.5 rounded-md">
            <Search className="w-4 h-4" /> View All
          </button>
        </div>
        
        <div className="overflow-x-auto h-[400px] overflow-y-auto">
          <table className="w-full text-left border-collapse">
            <thead className="sticky top-0 bg-slate-900/90 backdrop-blur-sm z-10">
              <tr className="border-b border-white/10 text-slate-400 text-sm">
                <th className="pb-3 font-medium">Transaction ID</th>
                <th className="pb-3 font-medium">User</th>
                <th className="pb-3 font-medium">Amount</th>
                <th className="pb-3 font-medium">Location</th>
                <th className="pb-3 font-medium">Explanation</th>
                <th className="pb-3 font-medium">Risk Score</th>
                <th className="pb-3 font-medium text-right">Action</th>
              </tr>
            </thead>
            <tbody className="text-sm">
              {alerts.length === 0 && (
                <tr>
                  <td colSpan={7} className="text-center py-8 text-slate-400">Waiting for live fraud alerts...</td>
                </tr>
              )}
              {alerts.map((alert, idx) => (
                <tr key={idx} className="border-b border-white/5 hover:bg-white/5 transition-colors group animate-in fade-in slide-in-from-top-2">
                  <td className="py-4 font-mono text-slate-300 text-xs truncate max-w-[100px]">{alert.transaction_id}</td>
                  <td className="py-4 truncate max-w-[80px]">{alert.user_id}</td>
                  <td className="py-4 font-medium text-rose-300">{alert.amount}</td>
                  <td className="py-4 flex items-center gap-1.5 text-slate-300 truncate max-w-[120px]">
                    <Map className="w-3.5 h-3.5 text-slate-500 flex-shrink-0" /> {alert.location}
                  </td>
                  <td className="py-4">
                    <span className="px-2 py-1 bg-rose-500/10 text-rose-400 rounded text-xs border border-rose-500/20 whitespace-nowrap">
                      {alert.explanation}
                    </span>
                  </td>
                  <td className="py-4">
                    <div className="flex items-center gap-2">
                      <div className="w-16 h-1.5 bg-slate-800 rounded-full overflow-hidden">
                        <div className="h-full bg-rose-500" style={{ width: `${(alert.fraud_score ?? 0) * 100}%` }}></div>
                      </div>
                      <span className="text-rose-400 font-medium">{(alert.fraud_score ?? 0).toFixed(2)}</span>
                    </div>
                  </td>
                  <td className="py-4 text-right">
                    <button className="opacity-0 group-hover:opacity-100 transition-opacity p-1.5 hover:bg-white/10 rounded text-slate-300">
                      <ArrowUpRight className="w-4 h-4" />
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

function MetricCard({ title, value, trend, icon, alert = false }: { title: string, value: string, trend: string, icon: React.ReactNode, alert?: boolean }) {
  return (
    <div className={`glass-card rounded-xl p-5 relative overflow-hidden ${alert ? 'border-rose-500/30' : ''}`}>
      {alert && <div className="absolute top-0 right-0 w-16 h-16 bg-rose-500/10 rounded-bl-full blur-xl"></div>}
      <div className="flex justify-between items-start mb-4">
        <p className="text-slate-400 text-sm font-medium">{title}</p>
        <div className={`p-2 rounded-lg ${alert ? 'bg-rose-500/10' : 'bg-slate-800/50'}`}>
          {icon}
        </div>
      </div>
      <div className="flex items-baseline gap-2">
        <h4 className="text-3xl font-semibold tracking-tight">{value}</h4>
        <span className={`text-xs font-medium ${!alert ? 'text-emerald-400' : 'text-rose-400'}`}>
          {trend}
        </span>
      </div>
    </div>
  );
}
