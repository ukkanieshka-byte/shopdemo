import { ArrowLeft, RefreshCw, RotateCcw, Server, ShieldAlert, Trash2 } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';

interface ProcessEntry {
  pid: number;
  name: string;
  cpu_percent: number;
  memory_mb: number;
}

interface LogEntry {
  timestamp: string;
  level: string;
  service: string;
  message: string;
}

interface HealthSummary {
  status: string;
  latency_ms: number;
  error_rate_percent: number;
  auto_stop_in_seconds?: number | null;
}

interface HiddenAdminViewProps {
  onExit: () => void;
}

function formatCountdown(totalSeconds: number | null | undefined): string {
  if (totalSeconds === null || totalSeconds === undefined) return 'Off';
  const mins = Math.floor(totalSeconds / 60);
  const secs = totalSeconds % 60;
  return `${mins}:${String(secs).padStart(2, '0')}`;
}

export function HiddenAdminView({ onExit }: HiddenAdminViewProps) {
  const [health, setHealth] = useState<HealthSummary>({
    status: 'HEALTHY',
    latency_ms: 42,
    error_rate_percent: 0,
    auto_stop_in_seconds: null,
  });
  const [processes, setProcesses] = useState<ProcessEntry[]>([]);
  const [logs, setLogs] = useState<LogEntry[]>([]);
  const [busyAction, setBusyAction] = useState(false);
  const [feedback, setFeedback] = useState<string | null>(null);

  const fetchSnapshot = useCallback(async () => {
    try {
      const [healthRes, telemetryRes] = await Promise.all([
        fetch('/health'),
        fetch('/api/telemetry'),
      ]);
      if (healthRes.ok) {
        setHealth((await healthRes.json()) as HealthSummary);
      }
      if (telemetryRes.ok) {
        const data = await telemetryRes.json();
        setProcesses(Array.isArray(data.processes) ? data.processes : []);
        setLogs(Array.isArray(data.logs) ? data.logs : []);
      }
    } catch {
      // Ignore transient polling failures
    }
  }, []);

  useEffect(() => {
    void fetchSnapshot();
    const timer = window.setInterval(() => {
      void fetchSnapshot();
    }, 2000);
    return () => window.clearInterval(timer);
  }, [fetchSnapshot]);

  const handleRestartWorker = async () => {
    setBusyAction(true);
    try {
      const res = await fetch('/api/action/restart-worker', { method: 'POST' });
      const data = await res.json();
      setFeedback(`Restarted report-worker (PID ${data.old_pid} -> ${data.new_pid})`);
      await fetchSnapshot();
    } finally {
      setBusyAction(false);
    }
  };

  const handleKillProcess = async (proc: ProcessEntry) => {
    setBusyAction(true);
    try {
      const res = await fetch('/api/action/kill-process', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ pid: proc.pid, process_name: proc.name }),
      });
      if (res.ok) {
        setFeedback(`Terminated ${proc.name} (PID ${proc.pid})`);
      }
      await fetchSnapshot();
    } finally {
      setBusyAction(false);
    }
  };

  const handleTriggerMode = async (
    mode: 'cpu_spike' | 'stubborn_sync' | 'reset',
    label: string
  ) => {
    setBusyAction(true);
    try {
      await fetch('/api/admin/trigger', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mode }),
      });
      setFeedback(label);
      await fetchSnapshot();
    } finally {
      setBusyAction(false);
    }
  };

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 font-sans">
      <header className="border-b border-slate-800 bg-slate-900">
        <div className="max-w-6xl mx-auto px-6 py-4 flex items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <Server className="w-5 h-5 text-emerald-400" aria-hidden="true" />
            <h1 className="font-display text-lg font-bold text-white">
              ShopDemo Internal Operations
            </h1>
          </div>
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={() => void fetchSnapshot()}
              className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg border border-slate-700 bg-slate-800 text-xs font-semibold text-slate-200 hover:bg-slate-700 transition-colors"
            >
              <RefreshCw className="w-3.5 h-3.5" aria-hidden="true" />
              <span>Refresh</span>
            </button>
            <button
              type="button"
              onClick={onExit}
              className="inline-flex items-center gap-1.5 px-3.5 py-1.5 rounded-lg bg-emerald-500 text-slate-950 text-xs font-semibold hover:bg-emerald-400 transition-colors"
            >
              <ArrowLeft className="w-3.5 h-3.5" aria-hidden="true" />
              <span>Back to Storefront</span>
            </button>
          </div>
        </div>
      </header>

      <main className="max-w-6xl mx-auto px-6 py-8 space-y-6">
        {feedback && (
          <div className="rounded-lg border border-slate-700 bg-slate-900 px-4 py-2.5 text-xs font-mono text-emerald-300">
            {feedback}
          </div>
        )}

        <div className="grid grid-cols-1 sm:grid-cols-4 gap-4">
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
            <div className="text-xs text-slate-400">Service Health</div>
            <div
              className={`mt-1 font-mono text-lg font-bold ${
                health.status === 'HEALTHY' ? 'text-emerald-400' : 'text-amber-400'
              }`}
            >
              {health.status}
            </div>
          </div>
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
            <div className="text-xs text-slate-400">Current API Latency</div>
            <div className="mt-1 font-mono text-lg font-bold text-white tabular-nums">
              {health.latency_ms} ms
            </div>
          </div>
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
            <div className="text-xs text-slate-400">Error Rate</div>
            <div className="mt-1 font-mono text-lg font-bold text-white tabular-nums">
              {health.error_rate_percent}%
            </div>
          </div>
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
            <div className="text-xs text-slate-400">10m Auto-Stop Safety Net</div>
            <div className="mt-1 font-mono text-lg font-bold text-sky-300 tabular-nums">
              {formatCountdown(health.auto_stop_in_seconds)}
            </div>
          </div>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
          <section className="lg:col-span-2 rounded-xl border border-slate-800 bg-slate-900 overflow-hidden">
            <div className="px-5 py-3.5 border-b border-slate-800 flex items-center justify-between">
              <h2 className="font-display text-sm font-bold text-white">Active Processes</h2>
              <button
                type="button"
                disabled={busyAction}
                onClick={() => void handleRestartWorker()}
                className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-slate-800 border border-slate-700 text-xs font-semibold text-slate-200 hover:bg-slate-700 disabled:opacity-50 transition-colors"
              >
                <RotateCcw className="w-3.5 h-3.5" aria-hidden="true" />
                <span>Restart Worker</span>
              </button>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs font-mono tabular-nums">
                <thead className="bg-slate-950/60 text-slate-400 border-b border-slate-800">
                  <tr>
                    <th className="px-4 py-2.5">PID</th>
                    <th className="px-4 py-2.5">Process</th>
                    <th className="px-4 py-2.5 text-right">CPU %</th>
                    <th className="px-4 py-2.5 text-right">Memory</th>
                    <th className="px-4 py-2.5 text-right">Action</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800">
                  {processes.map((proc) => (
                    <tr key={`${proc.pid}-${proc.name}`}>
                      <td className="px-4 py-2.5 text-slate-300">{proc.pid}</td>
                      <td className="px-4 py-2.5 font-semibold text-white">{proc.name}</td>
                      <td
                        className={`px-4 py-2.5 text-right ${
                          proc.cpu_percent > 60 ? 'text-amber-400 font-bold' : 'text-slate-300'
                        }`}
                      >
                        {proc.cpu_percent.toFixed(1)}%
                      </td>
                      <td className="px-4 py-2.5 text-right text-slate-300">
                        {proc.memory_mb.toFixed(1)} MB
                      </td>
                      <td className="px-4 py-2.5 text-right">
                        {proc.name !== 'api-gateway' ? (
                          <button
                            type="button"
                            disabled={busyAction}
                            onClick={() => void handleKillProcess(proc)}
                            className="inline-flex items-center gap-1 px-2.5 py-1 rounded bg-rose-950/70 border border-rose-800 text-rose-200 hover:bg-rose-900 disabled:opacity-50 transition-colors"
                          >
                            <Trash2 className="w-3 h-3" aria-hidden="true" />
                            <span>Kill</span>
                          </button>
                        ) : (
                          <span className="text-slate-500">Core</span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>

          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 space-y-3">
            <div className="flex items-center gap-2">
              <ShieldAlert className="w-4 h-4 text-amber-400" aria-hidden="true" />
              <h2 className="font-display text-sm font-bold text-white">Secret Fault Controls</h2>
            </div>
            <p className="text-xs text-slate-400">
              All faults auto-stop after 10 minutes as a safety net.
            </p>
            <div className="space-y-2.5 pt-1">
              <button
                type="button"
                disabled={busyAction}
                onClick={() =>
                  void handleTriggerMode('cpu_spike', 'Started runaway worker workload (10m safety net active)')
                }
                className="w-full px-3.5 py-2.5 rounded-lg bg-amber-500/15 border border-amber-500/40 text-amber-200 text-xs font-semibold text-left hover:bg-amber-500/25 transition-colors"
              >
                Start Runaway Worker
              </button>
              <button
                type="button"
                disabled={busyAction}
                onClick={() =>
                  void handleTriggerMode('stubborn_sync', 'Started stubborn worker + sync-agent contention (10m safety net active)')
                }
                className="w-full px-3.5 py-2.5 rounded-lg bg-rose-500/15 border border-rose-500/40 text-rose-200 text-xs font-semibold text-left hover:bg-rose-500/25 transition-colors"
              >
                Start Stubborn Worker
              </button>
              <button
                type="button"
                disabled={busyAction}
                onClick={() => void handleTriggerMode('reset', 'Fault stopped; baseline state restored')}
                className="w-full px-3.5 py-2.5 rounded-lg bg-slate-800 border border-slate-700 text-slate-200 text-xs font-semibold text-left hover:bg-slate-700 transition-colors"
              >
                Stop Fault
              </button>
            </div>
          </section>
        </div>

        <section className="rounded-xl border border-slate-800 bg-slate-900 overflow-hidden">
          <div className="px-5 py-3.5 border-b border-slate-800">
            <h2 className="font-display text-sm font-bold text-white">Last 20 System Log Lines</h2>
          </div>
          <div className="max-h-72 overflow-y-auto divide-y divide-slate-800/80 font-mono text-xs">
            {logs.length === 0 ? (
              <div className="px-5 py-6 text-slate-500">No log entries recorded yet.</div>
            ) : (
              [...logs].reverse().map((entry, idx) => (
                <div key={`${entry.timestamp}-${idx}`} className="px-5 py-2.5 flex flex-wrap items-baseline gap-2.5">
                  <span className="text-slate-500 shrink-0">
                    {new Date(entry.timestamp).toLocaleTimeString()}
                  </span>
                  <span
                    className={`font-semibold shrink-0 ${
                      entry.level === 'ERROR'
                        ? 'text-rose-400'
                        : entry.level === 'WARN'
                          ? 'text-amber-400'
                          : 'text-emerald-400'
                    }`}
                  >
                    [{entry.level}]
                  </span>
                  <span className="text-sky-300 shrink-0">{entry.service}</span>
                  <span className="text-slate-200">{entry.message}</span>
                </div>
              ))
            )}
          </div>
        </section>
      </main>
    </div>
  );
}
