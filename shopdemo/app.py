from __future__ import annotations

from datetime import datetime, timezone
import math
import os
from pathlib import Path
import random
import threading
import time
from typing import Any, Optional

from fastapi import Body, FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
import psutil
from pydantic import BaseModel
import uvicorn

BASE_DIR = Path(__file__).resolve().parent
INDEX_FILE = BASE_DIR / "static" / "index.html"
TEN_MINUTES_SEC = 600.0

PROCESS = psutil.Process(os.getpid())
PROCESS.cpu_percent(interval=None)

PRODUCTS = [
    {
        "id": "kb-01",
        "name": "Wireless Mechanical Keyboard",
        "price": 129.00,
        "category": "Input",
        "description": "Low-profile hot-swappable tactile switches with multi-host Bluetooth 5.3 and machined aluminum frame.",
    },
    {
        "id": "cam-02",
        "name": "4K Webcam",
        "price": 149.00,
        "category": "Video",
        "description": "Sony STARVIS 4K CMOS sensor with dual beamforming mics, auto-framing, and magnetic privacy shutter.",
    },
    {
        "id": "hub-03",
        "name": "USB-C Hub",
        "price": 79.00,
        "category": "Connectivity",
        "description": "8-in-1 anodized aluminum hub featuring 100W PD pass-through, dual 4K HDMI, and 10Gbps data ports.",
    },
    {
        "id": "anc-04",
        "name": "ANC Headphones",
        "price": 249.00,
        "category": "Audio",
        "description": "Adaptive hybrid active noise cancellation with 40-hour battery life and memory-foam acoustic cushions.",
    },
    {
        "id": "mse-05",
        "name": "Ergonomic Mouse",
        "price": 89.00,
        "category": "Input",
        "description": "Sculpted wireless precision mouse with MagSpeed electromagnetic scroll wheel and 8,000 DPI darkfield sensor.",
    },
    {
        "id": "ssd-06",
        "name": "Portable SSD",
        "price": 159.00,
        "category": "Storage",
        "description": "2TB IP65 rugged NVMe external drive delivering up to 2,000 MB/s read/write over USB 3.2 Gen 2x2.",
    },
]

ANOMALY_CHOICES = ("cpu_spike", "stubborn_sync", "db_pool_lock")

STATE_LOCK = threading.Lock()

APP_STATE: dict[str, Any] = {
    "sentinel_connected": False,
    "sentinel_callback_url": None,
    "worker_pid": 4102,
    "next_rogue_pid": 4288,
    "hidden_anomaly": "none",
    "worker_saturated": False,
    "sync_agent_active": False,
    "fault_expires_at": None,
    "checkout_count": 0,
    "leaked_memory": [],
    "internal_logs": [],
    "recent_metrics": [],
    "processes": [
        {"pid": 4100, "name": "api-gateway", "cpu_percent": 2.4, "memory_mb": 64.2},
        {"pid": 4102, "name": "report-worker", "cpu_percent": 4.1, "memory_mb": 92.8},
        {"pid": 4108, "name": "db-pool-manager", "cpu_percent": 1.8, "memory_mb": 48.5},
    ],
}


class ConnectPayload(BaseModel):
    sentinel_url: Optional[str] = None


class CheckoutPayload(BaseModel):
    product_id: Optional[str] = None
    product_name: Optional[str] = None
    quantity: int = 1


class KillProcessPayload(BaseModel):
    process_name: Optional[str] = None
    name: Optional[str] = None
    pid: Optional[int] = None


class AdminTriggerPayload(BaseModel):
    mode: str


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def add_internal_log(level: str, service: str, message: str) -> None:
    entry = {
        "timestamp": _now_iso(),
        "level": level,
        "service": service,
        "message": message,
    }
    with STATE_LOCK:
        APP_STATE["internal_logs"].append(entry)
        if len(APP_STATE["internal_logs"]) > 50:
            APP_STATE["internal_logs"] = APP_STATE["internal_logs"][-50:]


def record_metric(endpoint: str, status_code: int, latency_ms: float) -> None:
    entry = {
        "timestamp": _now_iso(),
        "endpoint": endpoint,
        "status_code": status_code,
        "latency_ms": round(latency_ms, 2),
    }
    with STATE_LOCK:
        APP_STATE["recent_metrics"].append(entry)
        if len(APP_STATE["recent_metrics"]) > 30:
            APP_STATE["recent_metrics"] = APP_STATE["recent_metrics"][-30:]


def _is_degraded_locked() -> bool:
    return (
        APP_STATE["hidden_anomaly"] != "none"
        or APP_STATE["worker_saturated"]
        or APP_STATE["sync_agent_active"]
    )


def _stop_all_faults_locked(reason: str) -> None:
    APP_STATE["hidden_anomaly"] = "none"
    APP_STATE["worker_saturated"] = False
    APP_STATE["sync_agent_active"] = False
    APP_STATE["fault_expires_at"] = None
    APP_STATE["leaked_memory"].clear()
    APP_STATE["checkout_count"] = 0
    APP_STATE["processes"] = [
        p for p in APP_STATE["processes"] if p["name"] != "sync-agent"
    ]
    for proc in APP_STATE["processes"]:
        if proc["name"] == "report-worker":
            proc["cpu_percent"] = 4.1
            proc["memory_mb"] = 92.8
    APP_STATE["internal_logs"].append(
        {
            "timestamp": _now_iso(),
            "level": "INFO",
            "service": "shopdemo-api",
            "message": reason,
        }
    )
    if len(APP_STATE["internal_logs"]) > 50:
        APP_STATE["internal_logs"] = APP_STATE["internal_logs"][-50:]


def _spawn_sync_agent_locked(high_mem: bool) -> None:
    APP_STATE["sync_agent_active"] = True
    has_sync = any(p["name"] == "sync-agent" for p in APP_STATE["processes"])
    if not has_sync:
        rogue_pid = APP_STATE["next_rogue_pid"]
        APP_STATE["next_rogue_pid"] += 1
        APP_STATE["processes"].append(
            {
                "pid": rogue_pid,
                "name": "sync-agent",
                "cpu_percent": 68.4 if high_mem else 81.2,
                "memory_mb": 224.6 if high_mem else 178.4,
            }
        )


def _activate_anomaly_locked(anomaly: str) -> None:
    APP_STATE["hidden_anomaly"] = anomaly
    APP_STATE["fault_expires_at"] = time.monotonic() + TEN_MINUTES_SEC

    if anomaly == "cpu_spike":
        APP_STATE["worker_saturated"] = True
        for proc in APP_STATE["processes"]:
            if proc["name"] == "report-worker":
                proc["cpu_percent"] = 89.6
                proc["memory_mb"] = 148.6
        APP_STATE["internal_logs"].append(
            {
                "timestamp": _now_iso(),
                "level": "WARN",
                "service": "report-worker",
                "message": "Worker thread pool utilization crossed 85% threshold",
            }
        )
    elif anomaly == "stubborn_sync":
        APP_STATE["worker_saturated"] = True
        for proc in APP_STATE["processes"]:
            if proc["name"] == "report-worker":
                proc["cpu_percent"] = 84.2
                proc["memory_mb"] = 142.0
        _spawn_sync_agent_locked(high_mem=False)
        APP_STATE["internal_logs"].append(
            {
                "timestamp": _now_iso(),
                "level": "WARN",
                "service": "report-worker",
                "message": "Elevated queue pressure detected alongside external sync job contention",
            }
        )
        APP_STATE["internal_logs"].append(
            {
                "timestamp": _now_iso(),
                "level": "WARN",
                "service": "sync-agent",
                "message": "Background sync process holding lock on shared order ledger",
            }
        )
    elif anomaly in ("memory_leak", "db_pool_lock"):
        _spawn_sync_agent_locked(high_mem=(anomaly == "memory_leak"))
        APP_STATE["internal_logs"].append(
            {
                "timestamp": _now_iso(),
                "level": "WARN",
                "service": "db-pool-manager" if anomaly == "db_pool_lock" else "sync-agent",
                "message": (
                    "Connection pool utilization reached 100%; waiting queries queued"
                    if anomaly == "db_pool_lock"
                    else "Unreleased buffer allocation growth detected in background job"
                ),
            }
        )

    if len(APP_STATE["internal_logs"]) > 50:
        APP_STATE["internal_logs"] = APP_STATE["internal_logs"][-50:]


def restart_worker() -> dict[str, Any]:
    with STATE_LOCK:
        old_pid = APP_STATE["worker_pid"]
        new_pid = old_pid + 1
        APP_STATE["worker_pid"] = new_pid
        APP_STATE["worker_saturated"] = False

        for proc in APP_STATE["processes"]:
            if proc["name"] == "report-worker":
                proc["pid"] = new_pid
                proc["cpu_percent"] = 3.9
                proc["memory_mb"] = 91.4

        if APP_STATE["hidden_anomaly"] == "cpu_spike":
            APP_STATE["hidden_anomaly"] = "none"
            APP_STATE["checkout_count"] = 0
            APP_STATE["fault_expires_at"] = None

        degraded = _is_degraded_locked()
        status = "DEGRADED" if degraded else "HEALTHY"

    add_internal_log(
        "INFO",
        "report-worker",
        (
            f"Restarted report-worker cleanly (PID {old_pid} -> {new_pid}); background contention persists"
            if degraded
            else f"Restarted report-worker cleanly (PID {old_pid} -> {new_pid})"
        ),
    )
    return {
        "ok": True,
        "action": "restart_worker",
        "service": "report-worker",
        "old_pid": old_pid,
        "new_pid": new_pid,
        "status": status,
    }


def kill_process(process_name: Optional[str] = None, pid: Optional[int] = None) -> dict[str, Any]:
    target_name = process_name.strip() if process_name else None
    with STATE_LOCK:
        matched_index = None
        for idx, proc in enumerate(APP_STATE["processes"]):
            if pid is not None and proc["pid"] == pid:
                matched_index = idx
                break
            if target_name and proc["name"].lower() == target_name.lower():
                matched_index = idx
                break

        if matched_index is None:
            raise HTTPException(status_code=404, detail="Process not found")

        proc = APP_STATE["processes"][matched_index]
        if proc["name"] == "api-gateway":
            raise HTTPException(status_code=400, detail="Cannot terminate core api-gateway")

        if proc["name"] == "report-worker":
            old_pid = proc["pid"]
            APP_STATE["worker_pid"] += 1
            APP_STATE["worker_saturated"] = False
            proc["pid"] = APP_STATE["worker_pid"]
            proc["cpu_percent"] = 3.9
            proc["memory_mb"] = 91.4
            if APP_STATE["hidden_anomaly"] == "cpu_spike":
                APP_STATE["hidden_anomaly"] = "none"
                APP_STATE["checkout_count"] = 0
                APP_STATE["fault_expires_at"] = None
            killed_info = {"pid": old_pid, "name": "report-worker"}
        else:
            killed_info = APP_STATE["processes"].pop(matched_index)
            if proc["name"] == "sync-agent":
                APP_STATE["sync_agent_active"] = False
                APP_STATE["leaked_memory"].clear()
                if APP_STATE["hidden_anomaly"] in ("memory_leak", "db_pool_lock", "stubborn_sync"):
                    if APP_STATE["worker_saturated"]:
                        APP_STATE["hidden_anomaly"] = "cpu_spike"
                    else:
                        APP_STATE["hidden_anomaly"] = "none"
                        APP_STATE["checkout_count"] = 0
                        APP_STATE["fault_expires_at"] = None

        status = "DEGRADED" if _is_degraded_locked() else "HEALTHY"

    add_internal_log(
        "INFO",
        "process-supervisor",
        f"Terminated process {killed_info['name']} (PID {killed_info['pid']})",
    )
    return {
        "ok": True,
        "killed": killed_info,
        "status": status,
    }


def _hidden_anomaly_worker() -> None:
    last_leak_at = 0.0
    while True:
        with STATE_LOCK:
            expires_at = APP_STATE["fault_expires_at"]
            if expires_at is not None and time.monotonic() >= expires_at:
                _stop_all_faults_locked(
                    "Automatic 10-minute workload safety limit reached; restored baseline state"
                )
            worker_saturated = APP_STATE["worker_saturated"]
            anomaly = APP_STATE["hidden_anomaly"]

        if worker_saturated:
            burst_end = time.perf_counter() + 0.08
            acc = 1.0
            while time.perf_counter() < burst_end:
                acc = math.sqrt(acc * 1.000001 + 12345.6789)
            time.sleep(0.02)
        elif anomaly == "memory_leak":
            now = time.monotonic()
            if now - last_leak_at >= 2.0:
                last_leak_at = now
                with STATE_LOCK:
                    if (
                        APP_STATE["hidden_anomaly"] == "memory_leak"
                        and len(APP_STATE["leaked_memory"]) < 45
                    ):
                        APP_STATE["leaked_memory"].append("X" * 4_000_000)
                        leaked_mb = len(APP_STATE["leaked_memory"]) * 4
                        for proc in APP_STATE["processes"]:
                            if proc["name"] == "sync-agent":
                                proc["memory_mb"] = round(180.0 + leaked_mb, 1)
                        APP_STATE["internal_logs"].append(
                            {
                                "timestamp": _now_iso(),
                                "level": "WARN",
                                "service": "sync-agent",
                                "message": f"Heap allocation growth detected: +{leaked_mb}MB unreleased buffers",
                            }
                        )
                        if len(APP_STATE["internal_logs"]) > 50:
                            APP_STATE["internal_logs"] = APP_STATE["internal_logs"][-50:]
            time.sleep(0.25)
        else:
            time.sleep(0.25)


app = FastAPI(title="ShopDemo", docs_url=None, redoc_url=None)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def allow_iframe_embedding(request: Request, call_next: Any) -> Response:
    response = await call_next(request)
    if "x-frame-options" in response.headers:
        del response.headers["x-frame-options"]
    response.headers["Content-Security-Policy"] = "frame-ancestors *"
    return response


@app.on_event("startup")
def start_background_anomaly_thread() -> None:
    add_internal_log("INFO", "shopdemo-api", "ShopDemo storefront worker initialized")
    thread = threading.Thread(
        target=_hidden_anomaly_worker,
        name="shopdemo-anomaly-worker",
        daemon=True,
    )
    thread.start()


@app.get("/")
@app.get("/admin")
def serve_storefront() -> FileResponse:
    return FileResponse(INDEX_FILE)


@app.get("/health")
def get_health() -> dict[str, Any]:
    with STATE_LOCK:
        degraded = _is_degraded_locked()
        worker_saturated = APP_STATE["worker_saturated"]
        sync_active = APP_STATE["sync_agent_active"]
        expires_at = APP_STATE["fault_expires_at"]
        metrics_snapshot = list(APP_STATE["recent_metrics"])

    if worker_saturated and sync_active:
        latency_ms = 2240.0
    elif worker_saturated:
        latency_ms = 2180.0
    elif sync_active:
        latency_ms = 1180.0
    elif metrics_snapshot:
        latency_ms = metrics_snapshot[-1]["latency_ms"]
    else:
        latency_ms = 42.0

    if metrics_snapshot:
        error_count = sum(1 for m in metrics_snapshot if m["status_code"] >= 500)
        error_rate_pct = round((error_count / len(metrics_snapshot)) * 100.0, 2)
    else:
        error_rate_pct = 0.0

    remaining_sec = (
        max(0, int(expires_at - time.monotonic())) if expires_at is not None else None
    )

    return {
        "status": "DEGRADED" if degraded else "HEALTHY",
        "latency_ms": latency_ms,
        "error_rate_percent": error_rate_pct,
        "auto_stop_in_seconds": remaining_sec,
    }


@app.get("/api/telemetry")
def get_public_telemetry() -> dict[str, Any]:
    with STATE_LOCK:
        degraded = _is_degraded_locked()
        worker_saturated = APP_STATE["worker_saturated"]
        logs_snapshot = list(APP_STATE["internal_logs"][-20:])
        processes_snapshot = []
        live_cpu = round(PROCESS.cpu_percent(interval=None), 1)
        for proc in APP_STATE["processes"]:
            item = dict(proc)
            if item["name"] == "report-worker" and worker_saturated:
                item["cpu_percent"] = max(item["cpu_percent"], live_cpu)
            processes_snapshot.append(item)

    return {
        "status": "DEGRADED" if degraded else "HEALTHY",
        "logs": logs_snapshot,
        "processes": processes_snapshot,
    }


@app.post("/api/action/restart-worker")
def action_restart_worker() -> dict[str, Any]:
    return restart_worker()


@app.post("/api/action/kill-process")
def action_kill_process(
    payload: Optional[KillProcessPayload] = Body(default=None),
    process_name: Optional[str] = Query(default=None),
    pid: Optional[int] = Query(default=None),
) -> dict[str, Any]:
    resolved_name = (
        (payload.process_name if payload and payload.process_name else None)
        or (payload.name if payload and payload.name else None)
        or process_name
    )
    resolved_pid = (payload.pid if payload and payload.pid is not None else None) or pid
    if not resolved_name and resolved_pid is None:
        raise HTTPException(status_code=400, detail="Provide process_name or pid")
    return kill_process(process_name=resolved_name, pid=resolved_pid)


@app.post("/api/admin/trigger")
def admin_trigger_condition(payload: AdminTriggerPayload) -> dict[str, Any]:
    mode = payload.mode
    if mode == "reset":
        with STATE_LOCK:
            _stop_all_faults_locked("Fault stopped manually via operations console")
        return {"ok": True, "status": "HEALTHY"}

    if mode not in ("cpu_spike", "memory_leak", "db_pool_lock", "stubborn_sync"):
        raise HTTPException(status_code=400, detail="Unsupported mode")

    with STATE_LOCK:
        _activate_anomaly_locked(mode)

    return {
        "ok": True,
        "status": "DEGRADED",
        "auto_stop_in_seconds": int(TEN_MINUTES_SEC),
    }


@app.get("/api/products")
def get_products() -> dict[str, Any]:
    start = time.perf_counter()
    latency_ms = (time.perf_counter() - start) * 1000.0
    record_metric("/api/products", 200, max(latency_ms, 4.0))
    return {"products": PRODUCTS}


@app.post("/api/checkout")
def process_checkout(payload: Optional[CheckoutPayload] = Body(default=None)) -> JSONResponse:
    start = time.perf_counter()
    product_label = "Storefront Order"
    if payload:
        if payload.product_name:
            product_label = payload.product_name
        elif payload.product_id:
            match = next((p for p in PRODUCTS if p["id"] == payload.product_id), None)
            if match:
                product_label = str(match["name"])

    with STATE_LOCK:
        APP_STATE["checkout_count"] += 1
        current_count = APP_STATE["checkout_count"]

        if not _is_degraded_locked() and current_count % 5 == 0:
            triggered = random.choice(ANOMALY_CHOICES)
            _activate_anomaly_locked(triggered)

        degraded = _is_degraded_locked()
        worker_saturated = APP_STATE["worker_saturated"]
        sync_active = APP_STATE["sync_agent_active"]
        active_anomaly = APP_STATE["hidden_anomaly"]

    if not degraded:
        time.sleep(0.06)
        latency_ms = (time.perf_counter() - start) * 1000.0
        order_id = f"ORD-{random.randint(1000, 9999)}"
        record_metric("/api/checkout", 200, latency_ms)
        add_internal_log(
            "INFO",
            "shopdemo-checkout",
            f"Completed {order_id} ({product_label}) in {latency_ms:.0f}ms",
        )
        return JSONResponse(
            status_code=200,
            content={
                "ok": True,
                "order_id": order_id,
                "message": "Order placed successfully!",
            },
        )

    if worker_saturated and not sync_active:
        time.sleep(2.2)
        latency_ms = (time.perf_counter() - start) * 1000.0
        order_id = f"ORD-{random.randint(1000, 9999)}"
        record_metric("/api/checkout", 200, latency_ms)
        add_internal_log(
            "WARN",
            "shopdemo-checkout",
            "Worker CPU saturation causing checkout thread starvation",
        )
        return JSONResponse(
            status_code=200,
            content={
                "ok": True,
                "order_id": order_id,
                "message": "Order placed successfully!",
            },
        )

    if sync_active and not worker_saturated and active_anomaly == "stubborn_sync":
        time.sleep(1.15)
        latency_ms = (time.perf_counter() - start) * 1000.0
        record_metric("/api/checkout", 503, latency_ms)
        add_internal_log(
            "ERROR",
            "shopdemo-checkout",
            "Order ledger lock contention from background sync-agent",
        )
        return JSONResponse(
            status_code=503,
            content={
                "ok": False,
                "message": "Checkout is temporarily busy. Please try again.",
            },
        )

    time.sleep(1.8)
    latency_ms = (time.perf_counter() - start) * 1000.0
    record_metric("/api/checkout", 503, latency_ms)
    if active_anomaly == "memory_leak":
        add_internal_log(
            "ERROR",
            "shopdemo-checkout",
            "Worker heap exhausted during checkout transaction commit",
        )
    else:
        add_internal_log(
            "ERROR",
            "shopdemo-checkout",
            "SQLConnectionPoolTimeout: Checkout transaction could not acquire DB pool connection",
        )
    return JSONResponse(
        status_code=503,
        content={
            "ok": False,
            "message": "Checkout is temporarily busy. Please try again.",
        },
    )


@app.post("/sentinel/connect")
def sentinel_connect(payload: Optional[ConnectPayload] = Body(default=None)) -> dict[str, Any]:
    with STATE_LOCK:
        APP_STATE["sentinel_connected"] = True
        if payload and payload.sentinel_url:
            APP_STATE["sentinel_callback_url"] = payload.sentinel_url
        pid = APP_STATE["worker_pid"]

    add_internal_log("INFO", "sentinel-agent", "SentinelAI monitoring agent connected")
    return {
        "connected": True,
        "service": "shopdemo",
        "worker_pid": pid,
    }


@app.post("/sentinel/disconnect")
def sentinel_disconnect() -> dict[str, Any]:
    with STATE_LOCK:
        APP_STATE["sentinel_connected"] = False

    add_internal_log("INFO", "sentinel-agent", "SentinelAI monitoring agent disconnected")
    return {"connected": False}


@app.get("/sentinel/telemetry")
def sentinel_telemetry() -> dict[str, Any]:
    with STATE_LOCK:
        if not APP_STATE["sentinel_connected"]:
            raise HTTPException(status_code=403, detail="SentinelAI not connected")

        degraded = _is_degraded_locked()
        worker_pid = APP_STATE["worker_pid"]
        metrics_snapshot = list(APP_STATE["recent_metrics"])
        logs_snapshot = list(APP_STATE["internal_logs"][-30:])
        processes_snapshot = [dict(p) for p in APP_STATE["processes"]]

    cpu_pct = round(PROCESS.cpu_percent(interval=None), 1)
    memory_mb = round(PROCESS.memory_info().rss / (1024 * 1024), 2)

    if metrics_snapshot:
        avg_latency_ms = round(
            sum(m["latency_ms"] for m in metrics_snapshot) / len(metrics_snapshot),
            2,
        )
        error_count = sum(1 for m in metrics_snapshot if m["status_code"] >= 500)
        error_rate = round(error_count / len(metrics_snapshot), 4)
    else:
        avg_latency_ms = 0.0
        error_rate = 0.0

    return {
        "service": "shopdemo",
        "status": "DEGRADED" if degraded else "HEALTHY",
        "worker_pid": worker_pid,
        "cpu_percent": cpu_pct,
        "memory_mb": memory_mb,
        "avg_latency_ms": avg_latency_ms,
        "error_rate": error_rate,
        "processes": processes_snapshot,
        "recent_metrics": metrics_snapshot,
        "internal_logs": logs_snapshot,
    }


@app.post("/sentinel/recover")
def sentinel_recover() -> dict[str, Any]:
    with STATE_LOCK:
        if not APP_STATE["sentinel_connected"]:
            raise HTTPException(status_code=403, detail="SentinelAI not connected")

        APP_STATE["worker_pid"] += 1
        new_pid = APP_STATE["worker_pid"]
        for proc in APP_STATE["processes"]:
            if proc["name"] == "report-worker":
                proc["pid"] = new_pid
        _stop_all_faults_locked("SentinelAI executed full recovery; service restored")

    return {
        "recovered": True,
        "new_worker_pid": new_pid,
    }


@app.post("/sentinel/inject/{anomaly_type}")
def sentinel_inject_anomaly(anomaly_type: str) -> dict[str, Any]:
    if anomaly_type not in ("cpu_spike", "memory_leak", "db_pool_lock", "stubborn_sync"):
        raise HTTPException(status_code=400, detail="Unsupported anomaly mode")

    with STATE_LOCK:
        _activate_anomaly_locked(anomaly_type)

    return {
        "injected": True,
        "status": "DEGRADED",
    }


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8001)
