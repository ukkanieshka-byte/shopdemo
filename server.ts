import express from 'express';
import type { Request, Response } from 'express';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import type { HiddenAnomaly, StorefrontProduct } from './src/types.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const TEN_MINUTES_MS = 10 * 60 * 1000;

const PRODUCTS: StorefrontProduct[] = [
  {
    id: 'kb-01',
    name: 'Wireless Mechanical Keyboard',
    price: 129,
    category: 'Input',
    description:
      'Low-profile hot-swappable tactile switches with multi-host Bluetooth 5.3 and machined aluminum frame.',
    image: '/src/assets/images/product_keyboard_1796469506084.jpg',
  },
  {
    id: 'cam-02',
    name: '4K Webcam',
    price: 149,
    category: 'Video',
    description:
      'Sony STARVIS 4K CMOS sensor with dual beamforming mics, auto-framing, and magnetic privacy shutter.',
    image: '/src/assets/images/product_webcam_1796469507302.jpg',
  },
  {
    id: 'hub-03',
    name: 'USB-C Hub',
    price: 79,
    category: 'Connectivity',
    description:
      '8-in-1 anodized aluminum hub featuring 100W PD pass-through, dual 4K HDMI, and 10Gbps data ports.',
    image: '/src/assets/images/product_dock_1796469506596.jpg',
  },
  {
    id: 'anc-04',
    name: 'ANC Headphones',
    price: 249,
    category: 'Audio',
    description:
      'Adaptive hybrid active noise cancellation with 40-hour battery life and memory-foam acoustic cushions.',
    image: '/src/assets/images/product_headphones_1796469506971.jpg',
  },
  {
    id: 'mse-05',
    name: 'Ergonomic Mouse',
    price: 89,
    category: 'Input',
    description:
      'Sculpted wireless precision mouse with MagSpeed electromagnetic scroll wheel and 8,000 DPI darkfield sensor.',
  },
  {
    id: 'ssd-06',
    name: 'Portable SSD',
    price: 159,
    category: 'Storage',
    description:
      '2TB IP65 rugged NVMe external drive delivering up to 2,000 MB/s read/write over USB 3.2 Gen 2x2.',
  },
];

type InternalFaultState = 'none' | 'cpu_spike' | 'memory_leak' | 'db_pool_lock' | 'stubborn_sync';

const AUTO_ANOMALY_CHOICES: Array<Exclude<InternalFaultState, 'none'>> = [
  'cpu_spike',
  'stubborn_sync',
  'db_pool_lock',
];

interface InternalLog {
  timestamp: string;
  level: 'INFO' | 'WARN' | 'ERROR';
  service: string;
  message: string;
}

interface RequestMetric {
  timestamp: string;
  endpoint: string;
  status_code: number;
  latency_ms: number;
}

interface ActiveProcess {
  pid: number;
  name: string;
  cpu_percent: number;
  memory_mb: number;
}

const APP_STATE = {
  sentinel_connected: false,
  sentinel_callback_url: null as string | null,
  worker_pid: 4102,
  next_rogue_pid: 4288,
  hidden_anomaly: 'none' as InternalFaultState,
  worker_saturated: false,
  sync_agent_active: false,
  fault_expires_at: null as number | null,
  checkout_count: 0,
  leaked_memory: [] as string[],
  internal_logs: [] as InternalLog[],
  recent_metrics: [] as RequestMetric[],
  processes: [
    { pid: 4100, name: 'api-gateway', cpu_percent: 2.4, memory_mb: 64.2 },
    { pid: 4102, name: 'report-worker', cpu_percent: 4.1, memory_mb: 92.8 },
    { pid: 4108, name: 'db-pool-manager', cpu_percent: 1.8, memory_mb: 48.5 },
  ] as ActiveProcess[],
};

let safetyTimer: NodeJS.Timeout | null = null;

function addInternalLog(
  level: InternalLog['level'],
  service: string,
  message: string
): void {
  APP_STATE.internal_logs.push({
    timestamp: new Date().toISOString(),
    level,
    service,
    message,
  });
  if (APP_STATE.internal_logs.length > 50) {
    APP_STATE.internal_logs = APP_STATE.internal_logs.slice(-50);
  }
}

function recordMetric(endpoint: string, status_code: number, latency_ms: number): void {
  APP_STATE.recent_metrics.push({
    timestamp: new Date().toISOString(),
    endpoint,
    status_code,
    latency_ms: Number(latency_ms.toFixed(2)),
  });
  if (APP_STATE.recent_metrics.length > 30) {
    APP_STATE.recent_metrics = APP_STATE.recent_metrics.slice(-30);
  }
}

function clearSafetyTimer(): void {
  if (safetyTimer) {
    clearTimeout(safetyTimer);
    safetyTimer = null;
  }
  APP_STATE.fault_expires_at = null;
}

function stopAllFaults(reason: string): void {
  clearSafetyTimer();
  APP_STATE.hidden_anomaly = 'none';
  APP_STATE.worker_saturated = false;
  APP_STATE.sync_agent_active = false;
  APP_STATE.leaked_memory = [];
  APP_STATE.checkout_count = 0;
  APP_STATE.processes = APP_STATE.processes.filter((p) => p.name !== 'sync-agent');
  for (const proc of APP_STATE.processes) {
    if (proc.name === 'report-worker') {
      proc.cpu_percent = 4.1;
      proc.memory_mb = 92.8;
    }
  }
  addInternalLog('INFO', 'shopdemo-api', reason);
}

function scheduleSafetyAutoStop(): void {
  clearSafetyTimer();
  APP_STATE.fault_expires_at = Date.now() + TEN_MINUTES_MS;
  safetyTimer = setTimeout(() => {
    if (APP_STATE.hidden_anomaly !== 'none' || APP_STATE.sync_agent_active || APP_STATE.worker_saturated) {
      stopAllFaults('Automatic 10-minute workload safety limit reached; restored baseline state');
    }
  }, TEN_MINUTES_MS);
}

function spawnSyncAgent(highMem: boolean): void {
  APP_STATE.sync_agent_active = true;
  const hasSync = APP_STATE.processes.some((p) => p.name === 'sync-agent');
  if (!hasSync) {
    const roguePid = APP_STATE.next_rogue_pid;
    APP_STATE.next_rogue_pid += 1;
    APP_STATE.processes.push({
      pid: roguePid,
      name: 'sync-agent',
      cpu_percent: highMem ? 68.4 : 81.2,
      memory_mb: highMem ? 224.6 : 178.4,
    });
  }
}

function activateAnomaly(anomaly: Exclude<InternalFaultState, 'none'>): void {
  APP_STATE.hidden_anomaly = anomaly;
  scheduleSafetyAutoStop();

  if (anomaly === 'cpu_spike') {
    APP_STATE.worker_saturated = true;
    for (const proc of APP_STATE.processes) {
      if (proc.name === 'report-worker') {
        proc.cpu_percent = 89.6;
        proc.memory_mb = 148.6;
      }
    }
    addInternalLog(
      'WARN',
      'report-worker',
      'Worker thread pool utilization crossed 85% threshold'
    );
  } else if (anomaly === 'stubborn_sync') {
    APP_STATE.worker_saturated = true;
    for (const proc of APP_STATE.processes) {
      if (proc.name === 'report-worker') {
        proc.cpu_percent = 84.2;
        proc.memory_mb = 142.0;
      }
    }
    spawnSyncAgent(false);
    addInternalLog(
      'WARN',
      'report-worker',
      'Elevated queue pressure detected alongside external sync job contention'
    );
    addInternalLog(
      'WARN',
      'sync-agent',
      'Background sync process holding lock on shared order ledger'
    );
  } else {
    spawnSyncAgent(anomaly === 'memory_leak');
    addInternalLog(
      'WARN',
      anomaly === 'db_pool_lock' ? 'db-pool-manager' : 'sync-agent',
      anomaly === 'db_pool_lock'
        ? 'Connection pool utilization reached 100%; waiting queries queued'
        : 'Unreleased buffer allocation growth detected in background job'
    );
  }
}

function isSystemDegraded(): boolean {
  return (
    APP_STATE.hidden_anomaly !== 'none' ||
    APP_STATE.worker_saturated ||
    APP_STATE.sync_agent_active
  );
}

function currentSyntheticLatencyMs(): number {
  const metrics = APP_STATE.recent_metrics;
  if (APP_STATE.worker_saturated && APP_STATE.sync_agent_active) {
    return 2240;
  }
  if (APP_STATE.worker_saturated) {
    return 2180;
  }
  if (APP_STATE.sync_agent_active) {
    return 1180;
  }
  return metrics.length ? metrics[metrics.length - 1].latency_ms : 42.0;
}

function restartWorker(): {
  ok: boolean;
  action: string;
  service: string;
  old_pid: number;
  new_pid: number;
  status: string;
} {
  const oldPid = APP_STATE.worker_pid;
  const newPid = oldPid + 1;
  APP_STATE.worker_pid = newPid;
  APP_STATE.worker_saturated = false;

  for (const proc of APP_STATE.processes) {
    if (proc.name === 'report-worker') {
      proc.pid = newPid;
      proc.cpu_percent = 3.9;
      proc.memory_mb = 91.4;
    }
  }

  if (APP_STATE.hidden_anomaly === 'cpu_spike') {
    APP_STATE.hidden_anomaly = 'none';
    APP_STATE.checkout_count = 0;
    clearSafetyTimer();
  }

  // Note: If sync_agent_active is still true (stubborn scenario), sync-agent stays running!
  const degraded = isSystemDegraded();
  addInternalLog(
    'INFO',
    'report-worker',
    degraded
      ? `Restarted report-worker cleanly (PID ${oldPid} -> ${newPid}); background contention persists`
      : `Restarted report-worker cleanly (PID ${oldPid} -> ${newPid})`
  );

  return {
    ok: true,
    action: 'restart_worker',
    service: 'report-worker',
    old_pid: oldPid,
    new_pid: newPid,
    status: degraded ? 'DEGRADED' : 'HEALTHY',
  };
}

function killProcessByTarget(
  processName?: string,
  pid?: number
): { status: number; body: Record<string, unknown> } {
  const targetName = processName?.trim().toLowerCase();
  const idx = APP_STATE.processes.findIndex((proc) => {
    if (pid !== undefined && Number.isFinite(pid) && proc.pid === pid) {
      return true;
    }
    if (targetName && proc.name.toLowerCase() === targetName) {
      return true;
    }
    return false;
  });

  if (idx === -1) {
    return { status: 404, body: { ok: false, detail: 'Process not found' } };
  }

  const proc = APP_STATE.processes[idx];
  if (proc.name === 'api-gateway') {
    return {
      status: 400,
      body: { ok: false, detail: 'Cannot terminate core api-gateway' },
    };
  }

  let killedInfo: { pid: number; name: string };
  if (proc.name === 'report-worker') {
    const oldPid = proc.pid;
    APP_STATE.worker_pid += 1;
    APP_STATE.worker_saturated = false;
    proc.pid = APP_STATE.worker_pid;
    proc.cpu_percent = 3.9;
    proc.memory_mb = 91.4;
    if (APP_STATE.hidden_anomaly === 'cpu_spike') {
      APP_STATE.hidden_anomaly = 'none';
      APP_STATE.checkout_count = 0;
      clearSafetyTimer();
    }
    killedInfo = { pid: oldPid, name: 'report-worker' };
  } else {
    const [removed] = APP_STATE.processes.splice(idx, 1);
    killedInfo = { pid: removed.pid, name: removed.name };
    if (removed.name === 'sync-agent') {
      APP_STATE.sync_agent_active = false;
      APP_STATE.leaked_memory = [];
      if (
        APP_STATE.hidden_anomaly === 'memory_leak' ||
        APP_STATE.hidden_anomaly === 'db_pool_lock' ||
        APP_STATE.hidden_anomaly === 'stubborn_sync'
      ) {
        APP_STATE.hidden_anomaly = APP_STATE.worker_saturated ? 'cpu_spike' : 'none';
        if (!APP_STATE.worker_saturated) {
          APP_STATE.checkout_count = 0;
          clearSafetyTimer();
        }
      }
    }
  }

  const degraded = isSystemDegraded();
  addInternalLog(
    'INFO',
    'process-supervisor',
    `Terminated process ${killedInfo.name} (PID ${killedInfo.pid})`
  );

  return {
    status: 200,
    body: {
      ok: true,
      killed: killedInfo,
      status: degraded ? 'DEGRADED' : 'HEALTHY',
    },
  };
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

let lastCpuSample = process.cpuUsage();
let lastCpuTime = Date.now();

function sampleCpuPercent(): number {
  const now = Date.now();
  const elapsedMs = Math.max(now - lastCpuTime, 1);
  const diff = process.cpuUsage(lastCpuSample);
  lastCpuSample = process.cpuUsage();
  lastCpuTime = now;
  const totalCpuMs = (diff.user + diff.system) / 1000;
  const pct = (totalCpuMs / elapsedMs) * 100;
  if (APP_STATE.worker_saturated) {
    return Number(Math.max(pct, 84.5).toFixed(1));
  }
  return Number(Math.min(pct, 100).toFixed(1));
}

function startHiddenAnomalyLoop(): void {
  addInternalLog('INFO', 'shopdemo-api', 'ShopDemo storefront worker initialized');

  let lastLeakAt = 0;
  setInterval(() => {
    if (APP_STATE.worker_saturated) {
      const end = performance.now() + 80;
      let acc = 1.0;
      while (performance.now() < end) {
        acc = Math.sqrt(acc * 1.000001 + 12345.6789);
      }
      void acc;
    } else if (APP_STATE.hidden_anomaly === 'memory_leak') {
      const now = Date.now();
      if (now - lastLeakAt >= 2000 && APP_STATE.leaked_memory.length < 45) {
        lastLeakAt = now;
        APP_STATE.leaked_memory.push('X'.repeat(4_000_000));
        const leakedMb = APP_STATE.leaked_memory.length * 4;
        for (const proc of APP_STATE.processes) {
          if (proc.name === 'sync-agent') {
            proc.memory_mb = Number((180.0 + leakedMb).toFixed(1));
          }
        }
        addInternalLog(
          'WARN',
          'sync-agent',
          `Heap allocation growth detected: +${leakedMb}MB unreleased buffers`
        );
      }
    }
  }, 100);
}

async function startServer() {
  const app = express();
  app.use(express.json());
  app.use((_req, res, next) => {
    res.removeHeader('X-Frame-Options');
    res.setHeader('Content-Security-Policy', 'frame-ancestors *');
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    next();
  });

  startHiddenAnomalyLoop();

  app.get('/health', (_req: Request, res: Response) => {
    const metrics = APP_STATE.recent_metrics;
    const errorCount = metrics.filter((item) => item.status_code >= 500).length;
    const errorRatePercent = metrics.length
      ? Number(((errorCount / metrics.length) * 100).toFixed(2))
      : 0.0;

    res.json({
      status: isSystemDegraded() ? 'DEGRADED' : 'HEALTHY',
      latency_ms: currentSyntheticLatencyMs(),
      error_rate_percent: errorRatePercent,
      auto_stop_in_seconds: APP_STATE.fault_expires_at
        ? Math.max(0, Math.ceil((APP_STATE.fault_expires_at - Date.now()) / 1000))
        : null,
    });
  });

  app.get('/api/telemetry', (_req: Request, res: Response) => {
    const liveCpu = sampleCpuPercent();
    const processes = APP_STATE.processes.map((proc) => ({
      ...proc,
      cpu_percent:
        proc.name === 'report-worker' && APP_STATE.worker_saturated
          ? Math.max(proc.cpu_percent, liveCpu)
          : proc.cpu_percent,
    }));

    res.json({
      status: isSystemDegraded() ? 'DEGRADED' : 'HEALTHY',
      logs: APP_STATE.internal_logs.slice(-20),
      processes,
    });
  });

  app.post('/api/action/restart-worker', (_req: Request, res: Response) => {
    res.json(restartWorker());
  });

  app.post('/api/action/kill-process', (req: Request, res: Response) => {
    const processName =
      (typeof req.body?.process_name === 'string' && req.body.process_name) ||
      (typeof req.body?.name === 'string' && req.body.name) ||
      (typeof req.query?.process_name === 'string' && req.query.process_name) ||
      (typeof req.query?.name === 'string' && req.query.name) ||
      undefined;

    const rawPid = req.body?.pid ?? req.query?.pid;
    const parsedPid = rawPid !== undefined ? Number(rawPid) : undefined;

    if (!processName && (parsedPid === undefined || !Number.isFinite(parsedPid))) {
      res.status(400).json({ ok: false, detail: 'Provide process_name or pid' });
      return;
    }

    const result = killProcessByTarget(processName, parsedPid);
    res.status(result.status).json(result.body);
  });

  app.post('/api/admin/trigger', (req: Request, res: Response) => {
    const mode = req.body?.mode;
    if (mode === 'reset') {
      stopAllFaults('Fault stopped manually via operations console');
      res.json({ ok: true, status: 'HEALTHY' });
      return;
    }

    if (
      mode !== 'cpu_spike' &&
      mode !== 'memory_leak' &&
      mode !== 'db_pool_lock' &&
      mode !== 'stubborn_sync'
    ) {
      res.status(400).json({ ok: false, detail: 'Unsupported mode' });
      return;
    }

    activateAnomaly(mode);
    res.json({
      ok: true,
      status: 'DEGRADED',
      auto_stop_in_seconds: Math.ceil(TEN_MINUTES_MS / 1000),
    });
  });

  app.get('/api/products', (_req: Request, res: Response) => {
    const start = performance.now();
    recordMetric('/api/products', 200, Math.max(performance.now() - start, 4));
    res.json({ products: PRODUCTS });
  });

  app.post('/api/checkout', async (req: Request, res: Response) => {
    const start = performance.now();
    const productName =
      typeof req.body?.product_name === 'string' && req.body.product_name.trim()
        ? req.body.product_name.trim()
        : 'Storefront Order';

    APP_STATE.checkout_count += 1;
    if (!isSystemDegraded() && APP_STATE.checkout_count % 5 === 0) {
      const chosen =
        AUTO_ANOMALY_CHOICES[Math.floor(Math.random() * AUTO_ANOMALY_CHOICES.length)];
      activateAnomaly(chosen);
    }

    if (!isSystemDegraded()) {
      await delay(60);
      const latency = performance.now() - start;
      const orderId = `ORD-${1000 + Math.floor(Math.random() * 9000)}`;
      recordMetric('/api/checkout', 200, latency);
      addInternalLog(
        'INFO',
        'shopdemo-checkout',
        `Completed ${orderId} (${productName}) in ${Math.round(latency)}ms`
      );
      res.status(200).json({
        ok: true,
        order_id: orderId,
        message: 'Order placed successfully!',
      });
      return;
    }

    if (APP_STATE.worker_saturated && !APP_STATE.sync_agent_active) {
      await delay(2200);
      const latency = performance.now() - start;
      const orderId = `ORD-${1000 + Math.floor(Math.random() * 9000)}`;
      recordMetric('/api/checkout', 200, latency);
      addInternalLog(
        'WARN',
        'shopdemo-checkout',
        'Worker CPU saturation causing checkout thread starvation'
      );
      res.status(200).json({
        ok: true,
        order_id: orderId,
        message: 'Order placed successfully!',
      });
      return;
    }

    if (APP_STATE.sync_agent_active && !APP_STATE.worker_saturated && APP_STATE.hidden_anomaly === 'stubborn_sync') {
      // Partial improvement after report-worker restart, but sync-agent contention remains
      await delay(1150);
      const latency = performance.now() - start;
      recordMetric('/api/checkout', 503, latency);
      addInternalLog(
        'ERROR',
        'shopdemo-checkout',
        'Order ledger lock contention from background sync-agent'
      );
      res.status(503).json({
        ok: false,
        message: 'Checkout is temporarily busy. Please try again.',
      });
      return;
    }

    await delay(1800);
    const latency = performance.now() - start;
    recordMetric('/api/checkout', 503, latency);
    addInternalLog(
      'ERROR',
      'shopdemo-checkout',
      APP_STATE.hidden_anomaly === 'memory_leak'
        ? 'Worker heap exhausted during checkout transaction commit'
        : 'SQLConnectionPoolTimeout: Checkout transaction could not acquire DB pool connection'
    );
    res.status(503).json({
      ok: false,
      message: 'Checkout is temporarily busy. Please try again.',
    });
  });

  app.post('/sentinel/connect', (req: Request, res: Response) => {
    APP_STATE.sentinel_connected = true;
    if (typeof req.body?.sentinel_url === 'string' && req.body.sentinel_url.trim()) {
      APP_STATE.sentinel_callback_url = req.body.sentinel_url.trim();
    }
    addInternalLog('INFO', 'sentinel-agent', 'SentinelAI monitoring agent connected');
    res.json({
      connected: true,
      service: 'shopdemo',
      worker_pid: APP_STATE.worker_pid,
    });
  });

  app.post('/sentinel/disconnect', (_req: Request, res: Response) => {
    APP_STATE.sentinel_connected = false;
    addInternalLog('INFO', 'sentinel-agent', 'SentinelAI monitoring agent disconnected');
    res.json({ connected: false });
  });

  app.get('/sentinel/telemetry', (_req: Request, res: Response) => {
    if (!APP_STATE.sentinel_connected) {
      res.status(403).json({ detail: 'SentinelAI not connected' });
      return;
    }

    const metrics = APP_STATE.recent_metrics;
    const avgLatency = metrics.length
      ? Number(
          (metrics.reduce((sum, item) => sum + item.latency_ms, 0) / metrics.length).toFixed(2)
        )
      : 0;
    const errorRate = metrics.length
      ? Number(
          (metrics.filter((item) => item.status_code >= 500).length / metrics.length).toFixed(4)
        )
      : 0;
    const rssMb = Number((process.memoryUsage().rss / (1024 * 1024)).toFixed(2));

    res.json({
      service: 'shopdemo',
      status: isSystemDegraded() ? 'DEGRADED' : 'HEALTHY',
      worker_pid: APP_STATE.worker_pid,
      cpu_percent: sampleCpuPercent(),
      memory_mb: rssMb,
      avg_latency_ms: avgLatency,
      error_rate: errorRate,
      processes: APP_STATE.processes,
      recent_metrics: metrics,
      internal_logs: APP_STATE.internal_logs.slice(-30),
    });
  });

  app.post('/sentinel/recover', (_req: Request, res: Response) => {
    if (!APP_STATE.sentinel_connected) {
      res.status(403).json({ detail: 'SentinelAI not connected' });
      return;
    }

    APP_STATE.worker_pid += 1;
    for (const proc of APP_STATE.processes) {
      if (proc.name === 'report-worker') {
        proc.pid = APP_STATE.worker_pid;
      }
    }
    stopAllFaults('SentinelAI executed full recovery; service restored');
    res.json({
      recovered: true,
      new_worker_pid: APP_STATE.worker_pid,
    });
  });

  app.post('/sentinel/inject/:anomalyType', (req: Request, res: Response) => {
    const rawType = req.params.anomalyType;
    const resolved: InternalFaultState | null =
      rawType === 'cpu_spike'
        ? 'cpu_spike'
        : rawType === 'memory_leak'
          ? 'memory_leak'
          : rawType === 'db_pool_lock'
            ? 'db_pool_lock'
            : rawType === 'stubborn_sync'
              ? 'stubborn_sync'
              : null;

    if (!resolved) {
      res.status(400).json({ detail: 'Unsupported anomaly mode' });
      return;
    }

    activateAnomaly(resolved);
    res.json({
      injected: true,
      status: 'DEGRADED',
    });
  });

  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req: Request, res: Response) => {
      const indexPath = path.join(distDir, 'index.html');
      if (fs.existsSync(indexPath)) {
        res.sendFile(indexPath);
      } else {
        res.status(404).send('Not found');
      }
    });
  }

  const port = Number(process.env.PORT) || 3000;
  app.listen(port, '0.0.0.0', () => {
    console.log(`ShopDemo preview server listening on http://0.0.0.0:${port}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
