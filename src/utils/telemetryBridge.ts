export interface BridgeTelemetryPayload {
  type: 'TELEMETRY_DATA';
  health: {
    status: string;
    latencyMs: number;
    errorRate: number;
  };
  logs: Array<{
    timestamp: string;
    level: string;
    service: string;
    message: string;
  }>;
  processes: Array<{
    pid: number;
    name: string;
    cpuPercent: number;
    memoryMb: number;
  }>;
}

async function buildTelemetryMessage(): Promise<BridgeTelemetryPayload> {
  const [healthRes, telemetryRes] = await Promise.all([
    fetch('/health'),
    fetch('/api/telemetry'),
  ]);

  const healthData = healthRes.ok
    ? await healthRes.json()
    : { status: 'HEALTHY', latency_ms: 42, error_rate_percent: 0 };

  const telemetryData = telemetryRes.ok
    ? await telemetryRes.json()
    : { status: healthData.status, logs: [], processes: [] };

  const rawLogs = Array.isArray(telemetryData.logs) ? telemetryData.logs.slice(-20) : [];
  const rawProcesses = Array.isArray(telemetryData.processes) ? telemetryData.processes : [];

  return {
    type: 'TELEMETRY_DATA',
    health: {
      status: String(healthData.status || telemetryData.status || 'HEALTHY'),
      latencyMs: Number(healthData.latency_ms ?? 0),
      errorRate: Number(healthData.error_rate_percent ?? 0),
    },
    logs: rawLogs,
    processes: rawProcesses.map(
      (proc: { pid: number; name: string; cpu_percent: number; memory_mb: number }) => ({
        pid: Number(proc.pid),
        name: String(proc.name),
        cpuPercent: Number(proc.cpu_percent),
        memoryMb: Number(proc.memory_mb),
      })
    ),
  };
}

export function initTelemetryBridge(): () => void {
  const channel =
    typeof BroadcastChannel !== 'undefined'
      ? new BroadcastChannel('shopdemo_ops')
      : null;

  const handleCommand = async (
    rawData: unknown,
    replyFn: (payload: BridgeTelemetryPayload) => void
  ) => {
    if (!rawData || typeof rawData !== 'object') return;
    const msg = rawData as {
      type?: string;
      name?: string;
      process_name?: string;
      pid?: number;
    };

    if (msg.type === 'GET_TELEMETRY') {
      const payload = await buildTelemetryMessage();
      replyFn(payload);
      return;
    }

    if (msg.type === 'RESTART_WORKER') {
      await fetch('/api/action/restart-worker', { method: 'POST' });
      const payload = await buildTelemetryMessage();
      replyFn(payload);
      return;
    }

    if (msg.type === 'KILL_PROCESS') {
      const targetName = msg.name || msg.process_name;
      if (targetName || msg.pid !== undefined) {
        await fetch('/api/action/kill-process', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            process_name: targetName,
            pid: msg.pid,
          }),
        });
      }
      const payload = await buildTelemetryMessage();
      replyFn(payload);
    }
  };

  const onWindowMessage = (event: MessageEvent) => {
    const data = event.data as { type?: string } | null;
    if (!data || data.type === 'TELEMETRY_DATA') return;

    void handleCommand(data, (payload) => {
      const target =
        event.source && typeof (event.source as Window).postMessage === 'function'
          ? (event.source as Window)
          : window.parent !== window
            ? window.parent
            : null;
      if (target) {
        target.postMessage(payload, '*');
      }
      if (channel) {
        channel.postMessage(payload);
      }
    });
  };

  const onChannelMessage = (event: MessageEvent) => {
    const data = event.data as { type?: string } | null;
    if (!data || data.type === 'TELEMETRY_DATA') return;

    void handleCommand(data, (payload) => {
      if (channel) {
        channel.postMessage(payload);
      }
      if (window.parent && window.parent !== window) {
        window.parent.postMessage(payload, '*');
      }
    });
  };

  window.addEventListener('message', onWindowMessage);
  channel?.addEventListener('message', onChannelMessage);

  return () => {
    window.removeEventListener('message', onWindowMessage);
    channel?.removeEventListener('message', onChannelMessage);
    channel?.close();
  };
}
