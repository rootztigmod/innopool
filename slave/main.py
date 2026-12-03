#!/usr/bin/env python3
"""InnoPool custom slave — stock TIG slave + telemetry + fast poll.

Drop-in replacement for tig-benchmarker/slave/main.py.
"""

import errno
import io
import json
import mimetypes
import os
import platform
import logging
import randomname
import requests
import shutil
import subprocess
import sys
import tarfile
import time
import zlib
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from threading import Event, Lock, Thread
from urllib.parse import urlparse

from common.structs import OutputData, MerkleProof
from common.merkle_tree import MerkleTree, MerkleHash

logger = logging.getLogger(os.path.splitext(os.path.basename(__file__))[0])


class _NonceInterrupted(Exception):
    """docker exec pipe died under a still-live batch; requeue this nonce."""


def _is_closed_pipe_error(exc) -> bool:
    if exc is None:
        return False
    if isinstance(exc, OSError) and getattr(exc, "errno", None) == errno.EBADF:
        return True
    text = str(exc).lower()
    return "bad file descriptor" in text or "i/o operation on closed" in text

def _package_slave_version() -> str:
    """Version always comes from the packaged VERSION file (copied into the image)."""
    try:
        ver = (Path(__file__).resolve().parent / "VERSION").read_text().strip()
        if ver:
            return ver if ver.startswith("innopool-slave/") else f"innopool-slave/{ver}"
    except OSError:
        pass
    return "innopool-slave/0.0.0"


SLAVE_VERSION = _package_slave_version()
IDLE_POLL_SEC = float(os.getenv("INNOPOOL_IDLE_POLL_SEC", "5.0"))
BUSY_POLL_SEC = float(os.getenv("INNOPOOL_BUSY_POLL_SEC", "3.0"))
ERROR_POLL_SEC = float(os.getenv("INNOPOOL_ERROR_POLL_SEC", "5.0"))
# One empty get-batches used to drop PROCESSING and orphan tig-runtime inside
# the challenge container. Require this many empty polls before abandoning.
STOP_EMPTY_POLLS = max(1, int(os.getenv("INNOPOOL_STOP_EMPTY_POLLS", "2")))
_GPU_TELEM_LOCK = Lock()
_GPU_TELEM_CACHE = {"ts_ms": 0, "data": {}}
_GPU_TELEM_TTL_MS = 5000
_GPU_TELEM_REFRESHING = False
_GPU_RUNTIME_CONTAINERS = ("hypergraph", "vector_search", "neuralnet_optimizer")
_CPU_CHALLENGES = (
    "satisfiability",
    "vehicle_routing",
    "knapsack",
    "job_scheduling",
    "energy_arbitrage",
)
# Reboot/compose race: challenge containers come up after the slave.
# Wait this long before reporting a miss to master.
CONTAINER_WAIT_SEC = float(os.getenv("INNOPOOL_CONTAINER_WAIT_SEC", "120"))
_CONTAINER_MISS_SINCE = {}

PENDING_BATCH_IDS = set()
PROCESSING_BATCH_IDS = {}
READY_BATCH_IDS = set()
# Root and proof phases share the same batch id (benchmark_id_batch_idx).
# Track them separately or proof handoffs get treated as already-submitted roots.
FINISHED_ROOT_BATCH_IDS = {}
FINISHED_PROOF_BATCH_IDS = {}

# Quality audit. Every finished root batch is archived to
# AUDIT_DIR/<batch>/leaves.json.gz (all leaves + leaf hashes + merkle root)
# and kept AUDIT_TTL. Two things read it:
#   * the root ack's ``audit_nonces`` — the master's random sample, pushed to
#     /submit-batch-audit right away;
#   * ``X-Innopool-Audit-Fetch`` on a get-batches reply — the master asking
#     for specific nonces later (a TIG report). We answer with the leaf and
#     its merkle branch so the master can check it against the root we
#     committed at submit time.
AUDIT_DIR = os.getenv("AUDIT_DIR_IN_CONTAINER", "audit")
# Seconds to keep archived leaves. Default 14 days.
AUDIT_TTL = int(os.getenv("AUDIT_TTL", str(14 * 24 * 3600)))
# Give up pushing a *sample* after this long (master marks it 'missing' at ~30m).
AUDIT_PUSH_DEADLINE_MS = int(os.getenv("AUDIT_PUSH_DEADLINE_MS", str(45 * 60 * 1000)))
# Fetch requests are answered as long as we hold the archive.
AUDIT_FETCH_DEADLINE_MS = int(os.getenv("AUDIT_FETCH_DEADLINE_MS", str(AUDIT_TTL * 1000)))
AUDIT_ARCHIVE = "leaves.json.gz"
# key -> {"batch_id", "audit_id", "nonces", "requested_at", "deadline_ms", "attempts"}
PENDING_AUDITS = {}
_AUDIT_FETCH_SEEN = set()  # audit_ids already queued/answered this process
_AUDIT_LOCK = Lock()

_STATE_LOCK = Lock()
_DOWNLOADING = 0
_LAST_IDLE_GAP_MS = 0
_IDLE_SINCE_MS = None
_POLL_WAKE = Event()
_RUNTIME_LOCK = Lock()
_RUNTIME_PROCS = {}  # batch_id -> [Popen, ...]
_PAUSED = False
_STOPPED_BATCH_IDS = {}  # batch_id -> stopped_ms
_DRAINING = {}  # challenge -> drain_started_ms
_EMPTY_REVOKE_STREAK = 0

DASHBOARD_HOST = os.getenv("DASHBOARD_HOST", "0.0.0.0")
DASHBOARD_PORT = int(os.getenv("DASHBOARD_PORT", "8787"))
DASHBOARD_DIR = Path(os.getenv("DASHBOARD_DIR") or Path(__file__).resolve().parent / "dashboard")
RECENT_LIMIT = 40

# Dashboard identity (set in main)
_SLAVE_NAME = ""
_MASTER_LABEL = ""
_NUM_WORKERS = 1
_STATUS_LOCK = Lock()
_CURRENT = None  # active batch card
_RECENT = deque(maxlen=RECENT_LIMIT)

if (CPU_ARCH := platform.machine().lower()) in ["x86_64", "amd64"]:
    CPU_ARCH = "amd64"
elif CPU_ARCH in ["arm64", "aarch64"]:
    CPU_ARCH = "arm64"
else:
    print(f"Unsupported CPU architecture: {CPU_ARCH}")
    sys.exit(1)


def now():
    return int(time.time() * 1000)


def _batch_meta(batch: dict) -> dict:
    settings = batch.get("settings") or {}
    is_proof = batch.get("sampled_nonces") is not None
    return {
        "batch_id": batch.get("id"),
        "challenge": batch.get("challenge"),
        "challenge_id": settings.get("challenge_id"),
        "algorithm": batch.get("algorithm"),
        "algorithm_id": settings.get("algorithm_id"),
        "track_id": settings.get("track_id"),
        "phase": "proof" if is_proof else "root",
        "nonces_total": int(batch.get("num_nonces") or 0),
    }


def _status_set_current(batch: dict, nonces_done: int = 0, started_ms=None):
    global _CURRENT
    meta = _batch_meta(batch)
    with _STATUS_LOCK:
        prev = _CURRENT or {}
        start = started_ms or prev.get("started_ms") or now()
        _CURRENT = {
            **meta,
            "nonces_done": int(nonces_done),
            "nonces_running": 0,
            "started_ms": start,
        }


def _status_update_progress(
    batch_id: str,
    nonces_done: int,
    nonces_total=None,
    nonces_running=None,
    batch=None,
):
    """Update Current work. Follow the batch that is actively computing.

    With multiple PROCESSING batches, Current can be a different id than the
    nonce just started/finished — retarget so the dashboard does not stick at 0/N.
    """
    global _CURRENT
    with _STATUS_LOCK:
        if not _CURRENT or _CURRENT.get("batch_id") != batch_id:
            if batch is None:
                return
            meta = _batch_meta(batch)
            job = PROCESSING_BATCH_IDS.get(batch_id) or {}
            _CURRENT = {
                **meta,
                "nonces_done": int(nonces_done),
                "nonces_running": max(0, int(nonces_running or 0)),
                "started_ms": int(job.get("start") or now()),
            }
            return
        _CURRENT["nonces_done"] = int(nonces_done)
        if nonces_total is not None:
            _CURRENT["nonces_total"] = int(nonces_total)
        if nonces_running is not None:
            _CURRENT["nonces_running"] = max(0, int(nonces_running))


def _status_current_from_jobs():
    """Build Current card from live PROCESSING jobs (source of truth)."""
    best = None
    for batch_id, job in list(PROCESSING_BATCH_IDS.items()):
        batch = job.get("batch") or {}
        finished = len(job.get("finished") or ())
        try:
            queued = job["q"].qsize()
        except Exception:
            queued = 0
        total = int(batch.get("num_nonces") or 0)
        running = max(0, total - finished - queued) if total else 0
        candidate = {
            **_batch_meta(batch),
            "nonces_done": finished,
            "nonces_running": running,
            "started_ms": int(job.get("start") or now()),
            "_rank_running": running,
            "_rank_start": int(job.get("start") or 0),
        }
        if best is None:
            best = candidate
            continue
        # Prefer the batch that currently has in-flight nonces; else newest.
        if candidate["_rank_running"] > best["_rank_running"] or (
            candidate["_rank_running"] == best["_rank_running"]
            and candidate["_rank_start"] >= best["_rank_start"]
        ):
            best = candidate
    if not best:
        return None
    best.pop("_rank_running", None)
    best.pop("_rank_start", None)
    return best


def _status_clear_current(batch_id=None):
    global _CURRENT
    with _STATUS_LOCK:
        if batch_id is None or (_CURRENT and _CURRENT.get("batch_id") == batch_id):
            _CURRENT = None


def _status_push_recent(batch: dict, status: str, error=None):
    global _CURRENT
    meta = _batch_meta(batch)
    item = {
        **meta,
        "status": status,
        "error": (error or "")[:180] or None,
        "ts_ms": now(),
    }
    with _STATUS_LOCK:
        _RECENT.appendleft(item)
        if _CURRENT and _CURRENT.get("batch_id") == meta.get("batch_id"):
            _CURRENT = None


def _display_state(current) -> str:
    """User-facing state for the dashboard (not the master telemetry state).

    Prefer what the operator sees in Current work: active compute beats a
    leftover READY submit queue from a previous batch.
    """
    with _STATE_LOCK:
        downloading = _DOWNLOADING > 0
        processing = bool(PROCESSING_BATCH_IDS)
        pending = bool(PENDING_BATCH_IDS)
        ready = bool(READY_BATCH_IDS)
    if downloading:
        return "downloading"
    if processing:
        return "running"
    if current:
        done = int(current.get("nonces_done") or 0)
        total = int(current.get("nonces_total") or 0)
        if total > 0 and done < total:
            return "running"
        # Current batch finished compute — waiting on submit path.
        if ready:
            return "submitting"
    if ready:
        return "submitting"
    if pending:
        return "running"
    return "idle"


def _status_snapshot(num_workers: int) -> dict:
    # Cache-only GPU stats — never stall the HTTP handler on nvidia-smi.
    telem = _collect_host_telemetry(num_workers, query_gpu=False)
    cores = int(telem.get("cores") or 1)
    load = telem.get("load_1m")
    from_jobs = _status_current_from_jobs()
    with _STATUS_LOCK:
        current = from_jobs or (dict(_CURRENT) if _CURRENT else None)
        recent = list(_RECENT)
    if current and current.get("started_ms"):
        current["elapsed_ms"] = max(0, now() - int(current["started_ms"]))
    display = _display_state(current)
    return {
        "slave_name": _SLAVE_NAME,
        "version": SLAVE_VERSION,
        "master": _MASTER_LABEL,
        "state": display,
        "runtime_state": telem.get("state"),
        "cores": cores,
        "gpu_model": telem.get("gpu_model"),
        "gpu_util": telem.get("gpu_util"),
        "gpu_vram_total_mb": telem.get("gpu_vram_total_mb"),
        "gpu_vram_used_mb": telem.get("gpu_vram_used_mb"),
        "gpu_vram_free_mb": telem.get("gpu_vram_free_mb"),
        "num_workers": int(telem.get("num_workers") or num_workers),
        "load_1m": load,
        "load_per_core": (float(load) / cores) if load is not None else None,
        "ram_gb": telem.get("ram_gb"),
        "free_ram_gb": telem.get("free_ram_gb"),
        "last_idle_ms": telem.get("last_idle_ms"),
        "active_batches": telem.get("active_batches"),
        "pending_batches": telem.get("pending_batches"),
        "current": current,
        "recent": recent,
        "ts_ms": now(),
    }


def _start_dashboard_server(num_workers: int):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            logger.debug("dashboard: " + fmt, *args)

        def _send(self, code: int, body: bytes, content_type: str):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = urlparse(self.path).path
            if path == "/api/status":
                payload = json.dumps(_status_snapshot(num_workers)).encode()
                self._send(200, payload, "application/json; charset=utf-8")
                return
            rel = "index.html" if path in ("/", "") else path.lstrip("/")
            if ".." in rel or rel.startswith("/"):
                self._send(404, b"not found", "text/plain; charset=utf-8")
                return
            file_path = DASHBOARD_DIR / rel
            if not file_path.is_file():
                self._send(404, b"not found", "text/plain; charset=utf-8")
                return
            data = file_path.read_bytes()
            ctype = mimetypes.guess_type(str(file_path))[0] or "application/octet-stream"
            self._send(200, data, ctype)

    try:
        server = ThreadingHTTPServer((DASHBOARD_HOST, DASHBOARD_PORT), Handler)
    except OSError as exc:
        logger.error("dashboard server failed to bind %s:%s: %s", DASHBOARD_HOST, DASHBOARD_PORT, exc)
        return
    thread = Thread(target=server.serve_forever, name="dashboard", daemon=True)
    thread.start()
    logger.info(
        "dashboard listening on http://%s:%s (dir=%s)",
        DASHBOARD_HOST,
        DASHBOARD_PORT,
        DASHBOARD_DIR,
    )


def _mark_busy():
    global _IDLE_SINCE_MS, _LAST_IDLE_GAP_MS
    with _STATE_LOCK:
        if _IDLE_SINCE_MS is not None:
            _LAST_IDLE_GAP_MS = max(0, now() - _IDLE_SINCE_MS)
            _IDLE_SINCE_MS = None


def _mark_idle_if_quiet():
    global _IDLE_SINCE_MS
    with _STATE_LOCK:
        busy = bool(
            PENDING_BATCH_IDS
            or PROCESSING_BATCH_IDS
            or READY_BATCH_IDS
            or _DOWNLOADING
        )
        if busy:
            return
        if _IDLE_SINCE_MS is None:
            _IDLE_SINCE_MS = now()


def _runtime_state() -> str:
    with _STATE_LOCK:
        if _PAUSED and not _RUNTIME_PROCS:
            return "paused"
        if _DOWNLOADING > 0:
            return "downloading"
        if READY_BATCH_IDS:
            return "submitting"
        if PROCESSING_BATCH_IDS or PENDING_BATCH_IDS:
            return "running"
        if _PAUSED:
            return "paused"
        return "idle"


def _apply_master_control(value) -> None:
    global _PAUSED
    command = str(value or "").strip().lower()
    if command not in {"pause", "resume"}:
        return
    want = command == "pause"
    if want == _PAUSED:
        return
    _PAUSED = want
    logger.info("master control %s", command)


def _work_report(num_workers: int) -> dict:
    """Live nonce processes and how many nonces each batch still has queued."""
    parts = []
    running = 0
    with _RUNTIME_LOCK:
        for batch_id, procs in list(_RUNTIME_PROCS.items()):
            live = [proc for proc in procs if proc.poll() is None]
            job = PROCESSING_BATCH_IDS.get(batch_id) or {}
            batch = job.get("batch") or {}
            queued = 0
            q = job.get("q")
            if q is not None:
                try:
                    queued = int(q.qsize())
                except Exception:
                    queued = 0
            running += len(live)
            parts.append(
                f"{batch_id}:{len(live)}:{queued}:{int(batch.get('num_nonces') or 0)}"
            )
    workers = max(1, int(num_workers))
    return {
        "workers_running": running,
        "workers_idle": max(0, workers - running),
        "paused": 1 if _PAUSED else 0,
        "batches": ";".join(parts),
    }


def _last_idle_ms() -> int:
    with _STATE_LOCK:
        if _IDLE_SINCE_MS is not None:
            return max(0, now() - _IDLE_SINCE_MS)
        return int(_LAST_IDLE_GAP_MS or 0)


def _wake_poll():
    _POLL_WAKE.set()


def _parse_nvidia_smi_csv(text: str) -> dict:
    """Parse first GPU row from nvidia-smi csv query output."""
    line = (text or "").strip().splitlines()
    if not line:
        return {}
    parts = [p.strip() for p in line[0].split(",")]
    if len(parts) < 4:
        return {}
    out = {"gpu_model": parts[0]}
    try:
        out["gpu_util"] = float(parts[1])
    except ValueError:
        pass
    try:
        total_mb = int(float(parts[2]))
        used_mb = int(float(parts[3]))
        out["gpu_vram_total_mb"] = total_mb
        out["gpu_vram_used_mb"] = used_mb
        out["gpu_vram_free_mb"] = max(0, total_mb - used_mb)
    except ValueError:
        pass
    return out


def _nvidia_smi_query(cmd: list) -> dict:
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError):
        return {}
    if proc.returncode != 0:
        return {}
    return _parse_nvidia_smi_csv(proc.stdout)


def _is_gpu_slave() -> bool:
    slave_name = (_SLAVE_NAME or os.getenv("SLAVE_NAME") or "").lower()
    return slave_name.startswith("pool-gpu") or "gpu" in slave_name


def _gpu_telem_cached() -> dict:
    with _GPU_TELEM_LOCK:
        return dict(_GPU_TELEM_CACHE.get("data") or {})


def _collect_gpu_telemetry(*, force: bool = False) -> dict:
    """Best-effort GPU stats for dashboard + master telemetry.

    Avoid overlapping nvidia-smi / docker-exec queries — those can stall the
    dashboard /api/status handler and show "Failed to fetch".
    """
    global _GPU_TELEM_REFRESHING
    now_ms = now()
    with _GPU_TELEM_LOCK:
        age = now_ms - int(_GPU_TELEM_CACHE.get("ts_ms") or 0)
        if not force and age < _GPU_TELEM_TTL_MS:
            return dict(_GPU_TELEM_CACHE.get("data") or {})
        if _GPU_TELEM_REFRESHING:
            return dict(_GPU_TELEM_CACHE.get("data") or {})
        _GPU_TELEM_REFRESHING = True

    query = [
        "--query-gpu=name,utilization.gpu,memory.total,memory.used",
        "--format=csv,noheader,nounits",
    ]
    data = {}
    try:
        data = _nvidia_smi_query(["nvidia-smi", *query])
        if not data:
            # Slave container usually has no GPU runtime; query via challenge containers.
            for container in _GPU_RUNTIME_CONTAINERS:
                data = _nvidia_smi_query(
                    ["docker", "exec", container, "nvidia-smi", *query]
                )
                if data:
                    break
    finally:
        with _GPU_TELEM_LOCK:
            _GPU_TELEM_REFRESHING = False
            if data:
                _GPU_TELEM_CACHE["ts_ms"] = now_ms
                _GPU_TELEM_CACHE["data"] = data
            elif not _GPU_TELEM_CACHE.get("data"):
                _GPU_TELEM_CACHE["ts_ms"] = now_ms
                _GPU_TELEM_CACHE["data"] = {}
            out = dict(_GPU_TELEM_CACHE.get("data") or {})
    return out


def _gpu_telem_loop():
    while True:
        try:
            if _is_gpu_slave():
                _collect_gpu_telemetry(force=True)
        except Exception as exc:
            logger.debug("gpu telemetry refresh failed: %s", exc)
        time.sleep(2.0)


def _collect_host_telemetry(num_workers: int, *, query_gpu: bool = True) -> dict:
    cores = os.cpu_count() or 1
    telem = {
        "cores": cores,
        "num_workers": max(1, int(num_workers)),
        "slave_version": SLAVE_VERSION,
        "state": _runtime_state(),
        "active_batches": len(PROCESSING_BATCH_IDS),
        "pending_batches": len(PENDING_BATCH_IDS),
        "last_idle_ms": _last_idle_ms(),
    }
    telem.update(_work_report(num_workers))
    try:
        telem["load_1m"] = float(os.getloadavg()[0])
    except (AttributeError, OSError):
        pass
    try:
        # Prefer /proc so we do not require psutil in the image.
        page_size = os.sysconf("SC_PAGE_SIZE")
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            info = {}
            for line in f:
                parts = line.split()
                if len(parts) >= 2 and parts[0].endswith(":"):
                    info[parts[0][:-1]] = int(parts[1])
        mem_total_kb = info.get("MemTotal")
        mem_avail_kb = info.get("MemAvailable") or info.get("MemFree")
        if mem_total_kb:
            telem["ram_gb"] = max(1, mem_total_kb // (1024 * 1024))
        if mem_avail_kb is not None:
            telem["free_ram_gb"] = round(mem_avail_kb / (1024 * 1024), 1)
        _ = page_size  # quiet linters; kept for future RSS sampling
    except Exception:
        pass
    if _is_gpu_slave():
        # Dashboard must never block on nvidia-smi/docker exec.
        telem.update(_collect_gpu_telemetry() if query_gpu else _gpu_telem_cached())
    return telem


def _telemetry_headers(telem: dict) -> dict:
    mapping = {
        "cores": "X-InnoPool-Cores",
        "num_workers": "X-InnoPool-Num-Workers",
        "load_1m": "X-InnoPool-Load-1m",
        "ram_gb": "X-InnoPool-Ram-Gb",
        "free_ram_gb": "X-InnoPool-Free-Ram-Gb",
        "gpu_model": "X-InnoPool-Gpu-Model",
        "gpu_util": "X-InnoPool-Gpu-Util",
        "gpu_vram_free_mb": "X-InnoPool-Gpu-Vram-Free-Mb",
        "state": "X-InnoPool-State",
        "active_batches": "X-InnoPool-Active-Batches",
        "pending_batches": "X-InnoPool-Pending-Batches",
        "last_idle_ms": "X-InnoPool-Last-Idle-Ms",
        "slave_version": "X-InnoPool-Slave-Version",
        "workers_running": "X-InnoPool-Workers-Running",
        "workers_idle": "X-InnoPool-Workers-Idle",
        "paused": "X-InnoPool-Paused",
        "batches": "X-InnoPool-Batches",
    }
    headers = {}
    for key, header in mapping.items():
        if key in telem and telem[key] is not None:
            headers[header] = str(telem[key])
    return headers


def _managed_challenges():
    """Challenge containers this slave is allowed to reap.

    CPU and GPU slaves can share a host (and docker.sock). Never pkill the
    other profile's leftover runtimes.
    """
    return _GPU_RUNTIME_CONTAINERS if _is_gpu_slave() else _CPU_CHALLENGES


def _running_container_names():
    try:
        out = subprocess.check_output(
            ["docker", "ps", "--format", "{{.Names}}"],
            text=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError, OSError):
        return set()
    return {line.strip() for line in out.splitlines() if line.strip()}


def _challenge_container_up(name: str) -> bool:
    return str(name or "") in _running_container_names()


def _wait_for_managed_containers(timeout=None) -> bool:
    """Block startup until this profile's challenge containers exist."""
    needed = _managed_challenges()
    limit = CONTAINER_WAIT_SEC if timeout is None else float(timeout)
    deadline = time.time() + max(0.0, limit)
    while time.time() < deadline:
        have = _running_container_names()
        missing = [n for n in needed if n not in have]
        if not missing:
            return True
        logger.info("waiting for challenge containers: %s", ",".join(missing))
        time.sleep(2)
    have = _running_container_names()
    missing = [n for n in needed if n not in have]
    if missing:
        logger.warning("starting with missing challenge containers: %s", ",".join(missing))
        return False
    return True


def _should_fail_missing_container(batch_id: str, challenge: str) -> bool:
    """True only after a bounded wait. Instant fail quarantines a rebooting box."""
    if _challenge_container_up(challenge):
        _CONTAINER_MISS_SINCE.pop(batch_id, None)
        return False
    started = _CONTAINER_MISS_SINCE.get(batch_id)
    if started is None:
        _CONTAINER_MISS_SINCE[batch_id] = time.time()
        return False
    return (time.time() - started) >= CONTAINER_WAIT_SEC


def _cmdline_is_runtime(cmd: str, rand_hash=None) -> bool:
    """True only when argv0 is tig-runtime / tig-verifier.

    Substring match is wrong: the leftover inspector is
    `sh -c '... tig-runtime ...'`, so it matched itself on empty boxes.
    """
    exe = (cmd or "").split(None, 1)[0] if cmd else ""
    exe = exe.rsplit("/", 1)[-1]
    if exe not in ("tig-runtime", "tig-verifier"):
        return False
    if rand_hash and rand_hash not in cmd:
        return False
    return True


def _is_stopped_batch(batch_id) -> bool:
    with _RUNTIME_LOCK:
        return batch_id in _STOPPED_BATCH_IDS


def _prune_stopped_batches(max_age_ms=600000):
    cutoff = now() - max_age_ms
    with _RUNTIME_LOCK:
        stale = [bid for bid, ts in _STOPPED_BATCH_IDS.items() if ts < cutoff]
        for bid in stale:
            _STOPPED_BATCH_IDS.pop(bid, None)


def _mark_draining(challenge):
    if not challenge:
        return
    with _RUNTIME_LOCK:
        _DRAINING.setdefault(challenge, now())


def _register_runtime_proc(batch_id, process):
    with _RUNTIME_LOCK:
        _RUNTIME_PROCS.setdefault(batch_id, []).append(process)


def _forget_runtime_proc(batch_id, process):
    with _RUNTIME_LOCK:
        procs = _RUNTIME_PROCS.get(batch_id)
        if not procs:
            return
        try:
            procs.remove(process)
        except ValueError:
            pass
        if not procs:
            _RUNTIME_PROCS.pop(batch_id, None)


def _kill_popen(process):
    """Kill the host docker-exec client. Do not close pipes here.

    Closing stdout/stderr from the stop thread races the nonce worker's
    communicate() and surfaces as [Errno 9] Bad file descriptor, which
    used to fail the whole batch.
    """
    if process is None:
        return
    if process.poll() is None:
        try:
            process.kill()
        except OSError:
            pass


def _docker_exec_sh(challenge, script, env=None, timeout=5):
    cmd = ["docker", "exec"]
    for key, value in (env or {}).items():
        cmd.extend(["-e", f"{key}={value}"])
    cmd.extend([challenge, "sh", "-c", script])
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


_CONTAINER_RUNTIME_SCRIPT = r"""
sig="${KILL_SIG:-}"
hash="${KILL_HASH:-}"
self=$$
for d in /proc/[0-9]*; do
  pid=${d#/proc/}
  [ "$pid" = "$self" ] && continue
  [ -r "$d/cmdline" ] || continue
  cmd=$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null) || continue
  exe=${cmd%% *}
  exe=${exe##*/}
  case "$exe" in
    tig-runtime|tig-verifier) ;;
    *) continue ;;
  esac
  if [ -n "$hash" ]; then
    case "$cmd" in *"$hash"*) ;; *) continue ;; esac
  fi
  if [ -n "$sig" ]; then
    kill -s "$sig" "$pid" 2>/dev/null || true
  fi
  echo "$pid"
done
"""


def _signal_container_runtimes(challenge, sig=None, rand_hash=None, batch_id=None) -> list:
    """TERM/KILL tig-runtime and tig-verifier inside a challenge container.

    Killing the host-side `docker exec` client leaves the container process
    running. Walk /proc so we do not depend on pkill being installed.
    Prefer batch_id (output dir) over rand_hash: one job's roots share a
    hash, so a hash kill on an EPYC wipes every sibling root with 143.
    """
    if not challenge:
        return []
    mark = batch_id or rand_hash or ""
    env = {
        "KILL_SIG": sig or "",
        "KILL_HASH": mark,
    }
    try:
        proc = _docker_exec_sh(challenge, _CONTAINER_RUNTIME_SCRIPT, env=env)
    except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
        logger.debug("container runtime signal %s failed: %s", challenge, exc)
        return []
    pids = [line.strip() for line in (proc.stdout or "").splitlines() if line.strip()]
    if pids and sig:
        logger.info(
            "signaled %s in %s (%s pid%s)%s",
            sig,
            challenge,
            len(pids),
            "s" if len(pids) != 1 else "",
            f" mark={(batch_id or rand_hash or '')[:24]}" if (batch_id or rand_hash) else "",
        )
    return pids


def _challenge_has_runtimes(challenge, rand_hash=None) -> bool:
    return bool(_signal_container_runtimes(challenge, sig=None, rand_hash=rand_hash))


def _challenge_has_live_batch(challenge) -> bool:
    return any(
        ((job.get("batch") or {}).get("challenge") == challenge)
        for job in PROCESSING_BATCH_IDS.values()
    )


def _reap_draining() -> bool:
    """Finish leftover container runtimes; return True if any are still alive.

    Do not signal a container that still has a live batch. Broadcast TERM/KILL
    was exiting new nonces with 137 while leftovers from a previous job lingered.
    """
    with _RUNTIME_LOCK:
        items = list(_DRAINING.items())
    still = {}
    for challenge, started in items:
        if _challenge_has_live_batch(challenge):
            still[challenge] = started
            continue
        age = now() - started
        sig = "KILL" if age >= 400 else "TERM"
        _signal_container_runtimes(challenge, sig)
        if _challenge_has_runtimes(challenge):
            still[challenge] = started
            if age >= 30000:
                logger.warning(
                    "leftover tig-runtime still in %s after %sms",
                    challenge,
                    age,
                )
        else:
            logger.info("drained leftover runtimes in %s", challenge)
    with _RUNTIME_LOCK:
        for challenge, _started in items:
            if challenge not in still:
                _DRAINING.pop(challenge, None)
        _DRAINING.update(still)
    return bool(still)


def _reap_orphan_runtimes(reason="startup"):
    """Kill leftover tig-runtime from a previous slave process in our containers."""
    for challenge in _managed_challenges():
        if not _challenge_has_runtimes(challenge):
            continue
        logger.warning("reaping leftover tig-runtime in %s (%s)", challenge, reason)
        _signal_container_runtimes(challenge, "TERM")
        _mark_draining(challenge)


def _stop_batch(batch_id, reason):
    """Drop a batch and kill its container-side runtimes. Do not report idle yet."""
    job = PROCESSING_BATCH_IDS.pop(batch_id, None)
    batch = (job or {}).get("batch") or {}
    challenge = batch.get("challenge")
    logger.info("stopping batch %s (%s)", batch_id, reason)
    with _RUNTIME_LOCK:
        _STOPPED_BATCH_IDS[batch_id] = now()
        procs = list(_RUNTIME_PROCS.pop(batch_id, []))
    for process in procs:
        _kill_popen(process)
    if challenge:
        still_needed = any(
            ((other.get("batch") or {}).get("challenge") == challenge)
            for other in PROCESSING_BATCH_IDS.values()
        )
        if still_needed:
            _signal_container_runtimes(challenge, "TERM", batch_id=batch_id)
            _signal_container_runtimes(challenge, "KILL", batch_id=batch_id)
        else:
            _signal_container_runtimes(challenge, "TERM")
            _mark_draining(challenge)
    if batch.get("id"):
        _status_push_recent(batch, "stopped")


def _apply_master_assignment(live_ids, *, stale_only=False):
    """Reconcile local PROCESSING with this poll's live IDs.

    Empty polls are not a revoke (cap slice / already-submitted ghosts) —
    keep everything. A non-empty list means master shed the rest: stop
    leftover ROOTS so they stop starving the live job. Proofs stay (local
    artifacts, not stealable). Same-challenge stop kills by batch id.
    """
    global _EMPTY_REVOKE_STREAK
    live_ids = set(live_ids or ())
    _EMPTY_REVOKE_STREAK = 0
    omitted = sorted(set(PROCESSING_BATCH_IDS) - live_ids)
    if not live_ids:
        if PROCESSING_BATCH_IDS:
            logger.warning(
                "master returned no live batches%s; keeping in-flight %s",
                " (already-submitted ghosts)" if stale_only else "",
                sorted(PROCESSING_BATCH_IDS),
            )
        return
    stopped = []
    kept_proofs = []
    for batch_id in omitted:
        job = PROCESSING_BATCH_IDS.get(batch_id) or {}
        batch = job.get("batch") or {}
        if batch.get("sampled_nonces") is not None:
            kept_proofs.append(batch_id)
            continue
        _stop_batch(batch_id, "master shed leftover root")
        stopped.append(batch_id)
    if stopped or kept_proofs:
        logger.info(
            "master listed %s live; stopped leftover roots %s kept proofs %s",
            sorted(live_ids),
            stopped,
            kept_proofs,
        )


def download_library(algorithms_dir, batch):
    global _DOWNLOADING
    challenge_folder = f"{algorithms_dir}/{batch['challenge']}"
    so_path = f"{challenge_folder}/{CPU_ARCH}/{batch['algorithm']}.so"
    ptx_path = f"{challenge_folder}/ptx/{batch['algorithm']}.ptx"
    if not os.path.exists(so_path):
        start = now()
        logger.info(f"downloading {batch['algorithm']}.tar.gz from {batch['download_url']}")
        with _STATE_LOCK:
            _DOWNLOADING += 1
        try:
            resp = requests.get(batch["download_url"], stream=True)
            if resp.status_code != 200:
                raise Exception(f"status {resp.status_code} when downloading algorithm library: {resp.text}")
            with tarfile.open(fileobj=io.BytesIO(resp.content), mode="r:gz") as tar:
                # Python 3.12+ / 3.14: pass filter to avoid DeprecationWarning
                # and upcoming default data-filter behavior.
                try:
                    tar.extractall(path=challenge_folder, filter="data")
                except TypeError:
                    tar.extractall(path=challenge_folder)
            logger.debug(f"downloading {batch['algorithm']}.tar.gz took {now() - start}ms")
        finally:
            with _STATE_LOCK:
                _DOWNLOADING = max(0, _DOWNLOADING - 1)

    if not os.path.exists(ptx_path):
        return so_path, None
    return so_path, ptx_path


def _batch_is_live(batch_id) -> bool:
    # PROCESSING membership is the only live signal. A leftover stop used to
    # tombstone the id in _STOPPED_BATCH_IDS for 10 minutes; if master
    # re-handed the same root, every nonce returned False and was dropped,
    # so merkle waited forever (COMPUTING ROOT, load ~0).
    return batch_id in PROCESSING_BATCH_IDS


def run_tig_runtime(nonce, batch, so_path, ptx_path, results_dir) -> bool:
    """Run one nonce. True if a result file was written; False if the batch was stopped."""
    output_dir = f"{results_dir}/{batch['id']}"
    output_file = f"{output_dir}/{nonce}.json"
    settings = json.dumps(batch["settings"], separators=(",", ":"))
    start = now()
    cmd = [
        "docker", "exec", batch["challenge"], "tig-runtime",
        settings,
        batch["rand_hash"],
        str(nonce),
        so_path,
        "--fuel", str(batch["fuel_budget"]),
        "--output", output_dir,
    ]
    if batch["hyperparameters"] is not None:
        cmd += [
            "--hyperparameters", json.dumps(batch["hyperparameters"], separators=(",", ":")),
        ]
    if ptx_path is not None:
        cmd += ["--ptx", ptx_path]
    logger.debug("computing nonce: %s", " ".join(cmd[:4] + [f"'{cmd[4]}'"] + cmd[5:]))
    if not _batch_is_live(batch["id"]):
        logger.debug("skip nonce %s; batch %s already stopped", nonce, batch["id"])
        return False
    process = subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    _register_runtime_proc(batch["id"], process)
    completed = False
    try:
        while True:
            try:
                _, stderr = process.communicate(timeout=0.1)
                ret = process.returncode
                if not _batch_is_live(batch["id"]):
                    logger.info("stopped container runtime batch %s nonce %s", batch["id"], nonce)
                    return False
                if not os.path.exists(output_file):
                    # Sibling leftover stop used to TERM this live root (143).
                    # Requeue the nonce; do not fail the whole batch.
                    if ret in (143, 137):
                        raise _NonceInterrupted(f"exit {ret}")
                    if ret == 0:
                        raise Exception("no output")
                    raise Exception(f"failed with exit code {ret}: {stderr}")

                start = now()
                cmd = [
                    "docker", "exec", batch["challenge"], "tig-verifier",
                    settings,
                    batch["rand_hash"],
                    str(nonce),
                    output_file,
                ]
                if ptx_path is not None:
                    cmd += ["--ptx", ptx_path]
                logger.debug("verifying nonce: %s", " ".join(cmd[:4] + [f"'{cmd[4]}'"] + cmd[5:]))
                ret = subprocess.run(cmd, capture_output=True, text=True)
                if not _batch_is_live(batch["id"]):
                    return False
                if ret.returncode != 0:
                    raise Exception(
                        f"invalid solution (exit code: {ret.returncode}, stderr: {ret.stderr.strip()})"
                    )

                last_line = (ret.stdout or "").strip().splitlines()
                if not last_line or not last_line[-1].startswith("quality: "):
                    raise Exception("failed to find quality in tig-verifier output")
                try:
                    quality = int(last_line[-1][len("quality: "):])
                except Exception:
                    raise Exception("failed to parse quality from tig-verifier output")
                logger.debug(f"batch {batch['id']}, nonce {nonce} valid solution with quality {quality}")
                with open(output_file, "r") as f:
                    d = json.load(f)
                    d["quality"] = quality
                with open(output_file, "w") as f:
                    json.dump(d, f)
                completed = True
                break
            except subprocess.TimeoutExpired:
                if not _batch_is_live(batch["id"]):
                    _kill_popen(process)
                    _signal_container_runtimes(
                        batch.get("challenge"),
                        "TERM",
                        batch_id=batch.get("id"),
                    )
                    logger.info("stopped container runtime batch %s nonce %s", batch["id"], nonce)
                    return False
            except (OSError, ValueError) as exc:
                if not _is_closed_pipe_error(exc):
                    raise
                if not _batch_is_live(batch["id"]):
                    logger.info(
                        "stopped container runtime batch %s nonce %s (closed pipe)",
                        batch["id"],
                        nonce,
                    )
                    return False
                raise _NonceInterrupted(str(exc)) from exc
    finally:
        _forget_runtime_proc(batch["id"], process)

    logger.debug(f"batch {batch['id']}, nonce {nonce} finished, took {now() - start}ms")
    return completed


def compute_merkle_roots(results_dir):
    for batch_id in list(PROCESSING_BATCH_IDS):
        job = PROCESSING_BATCH_IDS[batch_id]
        batch = job["batch"]
        start = job["start"]
        num_processing = batch["num_nonces"] - len(job["finished"])
        if num_processing > 0:
            try:
                queued = job["q"].qsize()
            except Exception:
                queued = -1
            with _RUNTIME_LOCK:
                inflight_procs = len(_RUNTIME_PROCS.get(batch_id) or ())
            if queued == 0 and inflight_procs == 0:
                start_n = int(batch.get("start_nonce") or 0)
                expected = range(start_n, start_n + int(batch["num_nonces"]))
                missing = [n for n in expected if n not in job["finished"]]
                if missing:
                    logger.warning(
                        "batch %s orphaned %s nonce(s); requeued",
                        batch_id,
                        len(missing),
                    )
                    for n in missing:
                        try:
                            job["q"].put(n)
                        except Exception:
                            pass
            logger.debug(f"batch {batch['id']} still processing {num_processing} nonces")
            time.sleep(1.5)
            continue

        try:
            solution_quality = []
            hashes = []
            leaves_by_nonce = {}
            for n in range(batch["start_nonce"], batch["start_nonce"] + batch["num_nonces"]):
                with open(f"{results_dir}/{batch['id']}/{n}.json", "r") as f:
                    d = json.load(f)
                    solution_quality.append(d.pop("quality"))
                    # from_dict pops keys from its input; hash a copy so the
                    # archived leaf keeps its fields.
                    leaves_by_nonce[n] = dict(d)
                    hashes.append(OutputData.from_dict(d).to_merkle_hash())

            merkle_tree = MerkleTree(hashes, batch["batch_size"])
            merkle_root = merkle_tree.calc_merkle_root().to_str()
            with open(f"{results_dir}/{batch['id']}/hashes.zlib", "wb") as f:
                hashes = [h.to_str() for h in hashes]
                f.write(zlib.compress(json.dumps(hashes).encode()))
            with open(f"{results_dir}/{batch['id']}/result.json", "w") as f:
                result = {
                    "solution_quality": solution_quality,
                    "merkle_root": merkle_root,
                }
                json.dump(result, f)
            try:
                archive_batch_leaves(batch, leaves_by_nonce, solution_quality, hashes, merkle_root)
            except Exception as exc:
                logger.warning("audit: archiving leaves for %s failed: %s", batch["id"], exc)
            logger.info(f"batch {batch['id']} done, took: {now() - start}ms")
            _status_update_progress(batch["id"], batch["num_nonces"], batch["num_nonces"])
            READY_BATCH_IDS.add(batch["id"])
            _wake_poll()
        except Exception as e:
            logger.error(f"batch {batch['id']}, error computing merkle root : {e}")
            _status_push_recent(batch, "error", error=str(e))
        finally:
            PROCESSING_BATCH_IDS.pop(batch["id"], None)
            _mark_idle_if_quiet()
            return

    _mark_idle_if_quiet()
    time.sleep(1)


def purge_folders(output_path, ttl):
    n = now()
    # Only purge once both phases (if any) are past TTL.
    candidates = set(FINISHED_ROOT_BATCH_IDS) | set(FINISHED_PROOF_BATCH_IDS)
    purge_batch_ids = []
    for batch_id in candidates:
        root_t = FINISHED_ROOT_BATCH_IDS.get(batch_id)
        proof_t = FINISHED_PROOF_BATCH_IDS.get(batch_id)
        latest = max(t for t in (root_t, proof_t) if t is not None)
        if n >= latest + (ttl * 1000):
            purge_batch_ids.append(batch_id)
    if len(purge_batch_ids) == 0:
        time.sleep(5)
        return

    for batch_id in purge_batch_ids:
        if os.path.exists(f"{output_path}/{batch_id}"):
            logger.info(f"purging batch {batch_id}")
            shutil.rmtree(f"{output_path}/{batch_id}", ignore_errors=True)
        FINISHED_ROOT_BATCH_IDS.pop(batch_id, None)
        FINISHED_PROOF_BATCH_IDS.pop(batch_id, None)


def _audit_batch_dir(batch_id):
    return os.path.join(AUDIT_DIR, batch_id)


def _audit_archive_path(batch_id):
    return os.path.join(_audit_batch_dir(batch_id), AUDIT_ARCHIVE)


def archive_batch_leaves(batch, leaves_by_nonce, qualities, hashes, merkle_root):
    """Keep every leaf of a finished root batch, gzipped, for AUDIT_TTL.

    Written once, right after the merkle root, while all {nonce}.json still
    exist. The leaf hashes let us rebuild any merkle branch later, so a leaf
    handed to the master days after the fact can be checked against the root
    we committed at submit time.
    """
    import gzip

    batch_id = batch["id"]
    d = _audit_batch_dir(batch_id)
    os.makedirs(d, exist_ok=True)
    start = int(batch["start_nonce"])
    payload = {
        "batch_id": batch_id,
        "start_nonce": start,
        "batch_size": int(batch["batch_size"]),
        "num_nonces": int(batch["num_nonces"]),
        "merkle_root": merkle_root,
        "hashes": list(hashes),
        "qualities": list(qualities),
        "leaves": {str(n): leaf for n, leaf in leaves_by_nonce.items()},
        "archived_at": now(),
    }
    tmp = _audit_archive_path(batch_id) + ".tmp"
    with gzip.open(tmp, "wt", compresslevel=6) as f:
        json.dump(payload, f, separators=(",", ":"))
    os.replace(tmp, _audit_archive_path(batch_id))
    logger.debug("audit: archived %s leaves of batch %s", len(leaves_by_nonce), batch_id)


def _load_archive(batch_id):
    import gzip

    path = _audit_archive_path(batch_id)
    if not os.path.exists(path):
        return None
    with gzip.open(path, "rt") as f:
        return json.load(f)


def has_audit_archive(batch_id):
    return os.path.exists(_audit_archive_path(batch_id))


def stage_audit_leaves(batch_id, nonces, results_dir):
    """Make sure the requested leaves survive the results TTL.

    Normally the whole batch is already archived by compute_merkle_roots and
    this is a no-op. If the archive is missing (older slave, archive failure)
    fall back to per-nonce copies so at least the sample is kept.
    Returns the nonces we can serve.
    """
    if not nonces:
        return []
    wanted = []
    for n in nonces:
        try:
            wanted.append(int(n))
        except Exception:
            continue
    archive = _load_archive(batch_id)
    if archive is not None:
        have = set(int(k) for k in archive.get("leaves", {}))
        staged = [n for n in wanted if n in have]
        for n in wanted:
            if n not in have:
                logger.warning("audit: batch %s nonce %s not in archive", batch_id, n)
        return staged
    src_dir = f"{results_dir}/{batch_id}"
    dst_dir = _audit_batch_dir(batch_id)
    os.makedirs(dst_dir, exist_ok=True)
    staged = []
    for n in wanted:
        src = f"{src_dir}/{n}.json"
        if not os.path.exists(src):
            logger.warning("audit: batch %s nonce %s file missing; cannot stage", batch_id, n)
            continue
        shutil.copyfile(src, f"{dst_dir}/{n}.json")
        staged.append(n)
    return staged


def load_audit_leaves(batch_id, nonces):
    """Leaves for the master, each with its merkle branch when the archive is
    available. Our own 'quality' key is stripped; the master recomputes it."""
    leaves = []
    archive = _load_archive(batch_id)
    if archive is not None:
        try:
            tree = MerkleTree([MerkleHash.from_str(h) for h in archive["hashes"]], int(archive["batch_size"]))
        except Exception as exc:
            logger.warning("audit: cannot rebuild merkle tree for %s: %s", batch_id, exc)
            tree = None
        start = int(archive["start_nonce"])
        for n in nonces:
            n = int(n)
            d = archive.get("leaves", {}).get(str(n))
            if d is None:
                continue
            d = dict(d)
            d.pop("quality", None)
            d["nonce"] = n
            if tree is not None:
                try:
                    d["branch"] = tree.calc_merkle_branch(branch_idx=n - start).to_str()
                except Exception as exc:
                    logger.warning("audit: branch for %s nonce %s failed: %s", batch_id, n, exc)
            leaves.append(d)
        return leaves
    dst_dir = _audit_batch_dir(batch_id)
    for n in nonces:
        path = f"{dst_dir}/{int(n)}.json"
        if not os.path.exists(path):
            continue
        with open(path, "r") as f:
            d = json.load(f)
        d.pop("quality", None)
        d["nonce"] = int(n)
        leaves.append(d)
    return leaves


def _write_audit_request(batch_id, key, entry):
    """Persist a pending push so a restart can resume it."""
    d = _audit_batch_dir(batch_id)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, f"request-{key.replace('#', '-')}.json"), "w") as f:
        json.dump(dict(entry, key=key, sent=False), f)


def _mark_audit_sent(batch_id, key):
    path = os.path.join(_audit_batch_dir(batch_id), f"request-{key.replace('#', '-')}.json")
    try:
        with open(path, "r") as f:
            d = json.load(f)
        d["sent"] = True
        d["sent_at"] = now()
        with open(path, "w") as f:
            json.dump(d, f)
    except Exception:
        pass


def _queue_audit_entry(batch_id, nonces, *, audit_id=None, deadline_ms=AUDIT_PUSH_DEADLINE_MS, results_dir=None):
    staged = stage_audit_leaves(batch_id, nonces, results_dir or "results")
    key = f"{batch_id}#{audit_id}" if audit_id is not None else batch_id
    entry = {
        "batch_id": batch_id,
        "audit_id": audit_id,
        "nonces": staged,
        "missing": [int(n) for n in nonces if int(n) not in set(staged)],
        "requested_at": now(),
        "deadline_ms": int(deadline_ms),
        "attempts": 0,
    }
    with _AUDIT_LOCK:
        PENDING_AUDITS[key] = entry
    _write_audit_request(batch_id, key, entry)
    return staged


def queue_audit(batch_id, nonces, results_dir):
    """Root ack sample: the master picked these nonces after seeing our qualities."""
    staged = _queue_audit_entry(batch_id, nonces, results_dir=results_dir)
    logger.info("audit: master asked for %s leaf(s) of batch %s: %s", len(staged), batch_id, staged)


def queue_audit_fetches(items):
    """``X-Innopool-Audit-Fetch`` from a get-batches reply: the master wants
    specific archived nonces (usually because someone reported one)."""
    if not isinstance(items, list):
        return
    for item in items:
        try:
            audit_id = int(item["audit_id"])
            batch_id = str(item["batch_id"])
            nonces = [int(n) for n in item.get("nonces") or []]
        except Exception:
            continue
        with _AUDIT_LOCK:
            if audit_id in _AUDIT_FETCH_SEEN:
                continue
            _AUDIT_FETCH_SEEN.add(audit_id)
        staged = _queue_audit_entry(batch_id, nonces, audit_id=audit_id, deadline_ms=AUDIT_FETCH_DEADLINE_MS)
        if staged:
            logger.info("audit: master fetch #%s for batch %s nonces %s", audit_id, batch_id, staged)
        else:
            logger.warning("audit: master fetch #%s for batch %s but no archive; reporting unavailable", audit_id, batch_id)


def _parse_audit_fetch_header(value):
    if not value:
        return []
    try:
        items = json.loads(value)
    except Exception:
        logger.warning("audit: bad X-Innopool-Audit-Fetch header")
        return []
    return items if isinstance(items, list) else []


def requeue_unsent_audits():
    """On restart, re-queue persisted-but-unsent pushes that are still fresh."""
    if not os.path.isdir(AUDIT_DIR):
        return
    for batch_id in os.listdir(AUDIT_DIR):
        d = _audit_batch_dir(batch_id)
        if not os.path.isdir(d):
            continue
        for name in os.listdir(d):
            if not (name.startswith("request") and name.endswith(".json")):
                continue
            try:
                with open(os.path.join(d, name), "r") as f:
                    r = json.load(f)
            except Exception:
                continue
            if r.get("sent"):
                continue
            requested_at = int(r.get("requested_at") or 0)
            deadline = int(r.get("deadline_ms") or AUDIT_PUSH_DEADLINE_MS)
            if now() - requested_at > deadline:
                continue
            key = r.get("key") or batch_id
            audit_id = r.get("audit_id")
            entry = {
                "batch_id": batch_id,
                "audit_id": audit_id,
                "nonces": [int(n) for n in r.get("nonces") or r.get("staged") or []],
                "missing": [int(n) for n in r.get("missing") or []],
                "requested_at": requested_at,
                "deadline_ms": deadline,
                "attempts": 0,
            }
            with _AUDIT_LOCK:
                PENDING_AUDITS[key] = entry
                if audit_id is not None:
                    _AUDIT_FETCH_SEEN.add(int(audit_id))
            logger.info("audit: re-queued unsent leaves for %s", key)


def send_audit_leaves(headers, master_ip, master_port):
    """Push leaves for every pending audit. Separate thread so a slow master
    never delays the next root submit."""
    with _AUDIT_LOCK:
        keys = list(PENDING_AUDITS.keys())
    if not keys:
        time.sleep(1)
        return
    for key in keys:
        with _AUDIT_LOCK:
            entry = PENDING_AUDITS.get(key)
        if entry is None:
            continue
        batch_id = entry["batch_id"]
        if now() - entry["requested_at"] > entry.get("deadline_ms", AUDIT_PUSH_DEADLINE_MS):
            logger.warning("audit: giving up pushing leaves for %s (deadline); archive kept in %s", key, AUDIT_DIR)
            with _AUDIT_LOCK:
                PENDING_AUDITS.pop(key, None)
            continue
        leaves = load_audit_leaves(batch_id, entry["nonces"])
        body = {"leaves": leaves}
        if entry.get("audit_id") is not None:
            body["audit_id"] = int(entry["audit_id"])
        if not leaves:
            if entry.get("audit_id") is None:
                with _AUDIT_LOCK:
                    PENDING_AUDITS.pop(key, None)
                continue
            # A fetch we cannot serve: say so, so the master does not wait 24h.
            body["unavailable"] = f"no archived leaves for nonces {entry.get('missing') or entry['nonces']}"
        submit_url = f"http://{master_ip}:{master_port}/submit-batch-audit/{batch_id}"
        try:
            resp = requests.post(submit_url, headers=headers, json=body, timeout=60)
        except Exception as exc:
            logger.warning("audit: post for %s failed: %s", key, exc)
            with _AUDIT_LOCK:
                if key in PENDING_AUDITS:
                    PENDING_AUDITS[key]["attempts"] += 1
            time.sleep(2)
            continue
        if resp.status_code == 200:
            logger.info("audit: delivered %s leaf(s) for %s", len(leaves), key)
            _mark_audit_sent(batch_id, key)
            with _AUDIT_LOCK:
                PENDING_AUDITS.pop(key, None)
        elif resp.status_code in (400, 403, 413):
            # Malformed, not ours, or too big for the pool's proxy — retrying
            # will not help. Keep the archive; the master can still fetch it.
            detail = resp.text if resp.status_code != 413 else f"payload {len(json.dumps(body))} bytes over the pool's upload limit"
            logger.error("audit: master rejected leaves for %s: %s %s", key, resp.status_code, detail)
            _mark_audit_sent(batch_id, key)
            with _AUDIT_LOCK:
                PENDING_AUDITS.pop(key, None)
        else:
            logger.warning("audit: status %s posting leaves for %s: %s", resp.status_code, key, resp.text)
            with _AUDIT_LOCK:
                if key in PENDING_AUDITS:
                    PENDING_AUDITS[key]["attempts"] += 1
            time.sleep(2)
    time.sleep(1)


def purge_audit_folders(ttl):
    """Drop archives older than AUDIT_TTL. Runs rarely; nothing hot here."""
    if not os.path.isdir(AUDIT_DIR):
        time.sleep(60)
        return
    cutoff = now() - ttl * 1000
    for batch_id in os.listdir(AUDIT_DIR):
        d = _audit_batch_dir(batch_id)
        if not os.path.isdir(d):
            continue
        try:
            archive = _audit_archive_path(batch_id)
            if os.path.exists(archive):
                created = int(os.path.getmtime(archive) * 1000)
            else:
                created = int(os.path.getmtime(d) * 1000)
        except Exception:
            created = 0
        if created and created < cutoff:
            logger.info("audit: purging archive for batch %s", batch_id)
            shutil.rmtree(d, ignore_errors=True)
    time.sleep(300)


def send_results(headers, master_ip, master_port, results_dir):
    try:
        batch_id = READY_BATCH_IDS.pop()
    except KeyError:
        logger.debug("no batches to send")
        _mark_idle_if_quiet()
        time.sleep(1)
        return

    output_folder = f"{results_dir}/{batch_id}"
    with open(f"{output_folder}/batch.json") as f:
        batch = json.load(f)
    with open(f"{output_folder}/result.json") as f:
        result = json.load(f)

    is_proof = batch.get("sampled_nonces") is not None
    finished_map = FINISHED_PROOF_BATCH_IDS if is_proof else FINISHED_ROOT_BATCH_IDS
    # Still inside post-submit cooldown: do not busy-spin re-queueing READY.
    if now() - finished_map.get(batch_id, 0) < 10000:
        READY_BATCH_IDS.add(batch_id)
        time.sleep(1)
        return

    def _on_submit_ok():
        # Only successful root/proof submits mark the phase finished.
        finished_map[batch_id] = now()
        _mark_idle_if_quiet()
        _wake_poll()

    if result.get("error") is not None:
        submit_url = f"http://{master_ip}:{master_port}/submit-batch-error/{batch_id}"
        logger.info(f"posting error for failed batch to {submit_url}")
        resp = requests.post(submit_url, headers=headers, json={"error": result["error"]}, timeout=60)
        if resp.status_code == 200:
            os.remove(f"{output_folder}/result.json")
            logger.info(f"successfully posted error for batch {batch_id}")
            # Do NOT mark phase finished — master tyboxlly clears slave and may
            # reassign the same batch for retry. Treating errors as finished left
            # max_concurrent=1 stuck with unpaid ready=NULL work.
            _status_clear_current(batch_id)
            _mark_idle_if_quiet()
            _wake_poll()
        elif resp.status_code == 408:
            logger.error(
                f"status {resp.status_code} when posting error for batch {batch_id} to master: {resp.text}"
            )
            # Keep result.json and retry; do not mark finished.
            READY_BATCH_IDS.add(batch_id)
            time.sleep(2)
        else:
            logger.error(f"status {resp.status_code} when posting error for batch {batch_id} to master: {resp.text}")
            READY_BATCH_IDS.add(batch_id)
            time.sleep(2)

    elif batch["sampled_nonces"] is None:
        submit_url = f"http://{master_ip}:{master_port}/submit-batch-root/{batch_id}"
        logger.info(f"posting root to {submit_url}")
        resp = requests.post(submit_url, headers=headers, json=result, timeout=60)
        if resp.status_code == 200:
            logger.info(f"successfully posted root for batch {batch_id}")
            _status_push_recent(batch, "submitted")
            _on_submit_ok()
            # Master picked its audit sample after seeing our qualities.
            # Stage now, while the {nonce}.json files still exist.
            try:
                audit_nonces = (resp.json() or {}).get("audit_nonces")
            except Exception:
                audit_nonces = None
            if isinstance(audit_nonces, list) and audit_nonces:
                try:
                    queue_audit(batch_id, audit_nonces, results_dir)
                except Exception as exc:
                    logger.warning("audit: staging leaves for %s failed: %s", batch_id, exc)
        elif resp.status_code == 408:
            # Master raced the assignment away — keep result and retry. Do NOT
            # mark finished or we permanently drop unpaid work.
            logger.error(f"status {resp.status_code} when posting root for batch {batch_id} to master: {resp.text}")
            READY_BATCH_IDS.add(batch_id)
            time.sleep(2)
        else:
            logger.error(f"status {resp.status_code} when posting root for batch {batch_id} to master: {resp.text}")
            READY_BATCH_IDS.add(batch_id)
            time.sleep(2)

    else:
        with open(f"{output_folder}/hashes.zlib", "rb") as f:
            hashes = json.loads(zlib.decompress(f.read()).decode())
        leafs = []
        for n in batch["sampled_nonces"]:
            with open(f"{output_folder}/{n}.json", "r") as f:
                leafs.append(json.load(f))

        merkle_tree = MerkleTree(
            [MerkleHash.from_str(x) for x in hashes],
            batch["batch_size"],
        )
        proofs_to_submit = [
            dict(
                leaf=leaf,
                branch=merkle_tree.calc_merkle_branch(branch_idx=n - batch["start_nonce"]).to_str(),
            )
            for n, leaf in zip(batch["sampled_nonces"], leafs)
        ]

        submit_url = f"http://{master_ip}:{master_port}/submit-batch-proofs/{batch_id}"
        logger.info(f"posting proofs to {submit_url}")
        resp = requests.post(submit_url, headers=headers, json={"merkle_proofs": proofs_to_submit}, timeout=60)
        if resp.status_code == 200:
            logger.info(f"successfully posted proofs for batch {batch_id}")
            _status_push_recent(batch, "completed")
            _on_submit_ok()
        elif resp.status_code == 408:
            logger.error(f"status {resp.status_code} when posting proofs for batch {batch_id} to master: {resp.text}")
            READY_BATCH_IDS.add(batch_id)
            time.sleep(2)
        else:
            logger.error(f"status {resp.status_code} when posting proofs for batch {batch_id} to master: {resp.text}")
            READY_BATCH_IDS.add(batch_id)
            time.sleep(2)


def process_batch(algorithms_dir, results_dir):
    try:
        batch_id = PENDING_BATCH_IDS.pop()
    except KeyError:
        logger.debug("no pending batches")
        _mark_idle_if_quiet()
        time.sleep(1)
        return

    if _PAUSED:
        PENDING_BATCH_IDS.add(batch_id)
        time.sleep(1)
        return

    if batch_id in PROCESSING_BATCH_IDS or batch_id in READY_BATCH_IDS:
        return

    # One GPU — do not interleave hypergraph / vector_search / neuralnet batches.
    # That also broke the dashboard (Current = batch A, progress updates for B).
    if _is_gpu_slave() and PROCESSING_BATCH_IDS:
        PENDING_BATCH_IDS.add(batch_id)
        time.sleep(0.5)
        return

    if os.path.exists(f"{results_dir}/{batch_id}/result.json"):
        logger.info(f"batch {batch_id} already processed")
        READY_BATCH_IDS.add(batch_id)
        _wake_poll()
        return

    with open(f"{results_dir}/{batch_id}/batch.json") as f:
        batch = json.load(f)

    if not _challenge_container_up(batch["challenge"]):
        if not _should_fail_missing_container(batch_id, batch["challenge"]):
            logger.warning(
                "challenge container %s not up yet; waiting up to %.0fs for %s",
                batch["challenge"],
                CONTAINER_WAIT_SEC,
                batch_id,
            )
            PENDING_BATCH_IDS.add(batch_id)
            time.sleep(2)
            return
        msg = (
            f"Challenge container {batch['challenge']} not found. "
            f"Did you start it with 'docker-compose up {batch['challenge']}'?"
        )
        logger.error(f"Error processing batch {batch_id}: {msg}")
        _CONTAINER_MISS_SINCE.pop(batch_id, None)
        # After the wait, report so the assignment is released. Master must
        # not quarantine this — a reboot race is not a dead box.
        with open(f"{results_dir}/{batch_id}/result.json", "w") as f:
            json.dump({"error": msg}, f)
        READY_BATCH_IDS.add(batch_id)
        _status_push_recent(batch, "error", error=msg)
        _wake_poll()
        return

    q = Queue()
    for n in range(batch["start_nonce"], batch["start_nonce"] + batch["num_nonces"]):
        q.put(n)
    _mark_busy()
    so_path, ptx_path = download_library(algorithms_dir, batch)
    started_ms = now()
    logger.info(f"batch {batch['id']} started")
    with _RUNTIME_LOCK:
        _STOPPED_BATCH_IDS.pop(batch_id, None)
    PROCESSING_BATCH_IDS[batch_id] = {
        "batch": batch,
        "so_path": so_path,
        "ptx_path": ptx_path,
        "q": q,
        "finished": set(),
        "start": started_ms,
    }
    _status_set_current(batch, nonces_done=0, started_ms=started_ms)


def process_nonces(results_dir):
    if _PAUSED:
        time.sleep(0.5)
        return
    for batch_id in list(PROCESSING_BATCH_IDS):
        job = PROCESSING_BATCH_IDS[batch_id]
        q = job["q"]
        batch = job["batch"]
        so_path = job["so_path"]
        ptx_path = job["ptx_path"]
        try:
            nonce = q.get_nowait()
            break
        except Exception:
            continue
    else:
        time.sleep(1)
        return

    logger.debug(f"batch {batch_id}, nonce {nonce} started")
    # Nonces already taken from the queue but not finished yet (this worker + peers).
    in_flight = batch["num_nonces"] - len(job["finished"]) - q.qsize()
    _status_update_progress(
        batch_id,
        len(job["finished"]),
        batch.get("num_nonces"),
        nonces_running=max(1, in_flight),
        batch=batch,
    )
    try:
        completed = run_tig_runtime(nonce, batch, so_path, ptx_path, results_dir)
        if not completed:
            # Stopped leftovers pop PROCESSING first. If this id is still
            # here, the nonce was taken off the queue and must go back or
            # merkle waits forever on a hole.
            if batch_id in PROCESSING_BATCH_IDS:
                try:
                    q.put(nonce)
                except Exception:
                    pass
                logger.warning(
                    "nonce %s on %s incomplete; requeued",
                    nonce,
                    batch_id,
                )
            return
        job["finished"].add(nonce)
        in_flight = batch["num_nonces"] - len(job["finished"]) - q.qsize()
        _status_update_progress(
            batch_id,
            len(job["finished"]),
            batch.get("num_nonces"),
            nonces_running=max(0, in_flight),
            batch=batch,
        )
    except _NonceInterrupted as exc:
        if batch_id in PROCESSING_BATCH_IDS:
            try:
                q.put(nonce)
            except Exception:
                pass
            logger.warning(
                "nonce %s on %s interrupted (%s); requeued",
                nonce,
                batch_id,
                exc,
            )
        return
    except Exception as e:
        if _is_closed_pipe_error(e):
            if batch_id in PROCESSING_BATCH_IDS:
                try:
                    q.put(nonce)
                except Exception:
                    pass
                logger.warning(
                    "nonce %s on %s hit closed pipe (%s); requeued",
                    nonce,
                    batch_id,
                    e,
                )
                return
            logger.info(
                "nonce %s dropped; batch %s already stopped (%s)",
                nonce,
                batch_id,
                e,
            )
            return
        msg = f"batch {batch_id}, nonce {nonce}, runtime error: {e}"
        logger.error(msg)
        with open(f"{results_dir}/{batch['id']}/result.json", "w") as f:
            json.dump({"error": msg}, f)
        READY_BATCH_IDS.add(batch["id"])
        PROCESSING_BATCH_IDS.pop(batch["id"], None)
        _status_push_recent(batch, "error", error=str(e))
        _wake_poll()


def poll_batches(headers, master_ip, master_port, results_dir, num_workers):
    _reap_draining()
    _prune_stopped_batches()
    get_batches_url = f"http://{master_ip}:{master_port}/get-batches"
    telem = _collect_host_telemetry(num_workers)
    req_headers = dict(headers)
    req_headers.update(_telemetry_headers(telem))
    logger.debug(
        "fetching batches from %s state=%s active=%s pending=%s last_idle_ms=%s version=%s",
        get_batches_url,
        telem.get("state"),
        telem.get("active_batches"),
        telem.get("pending_batches"),
        telem.get("last_idle_ms"),
        telem.get("slave_version"),
    )
    resp = requests.get(get_batches_url, headers=req_headers, params=telem, timeout=60)

    if resp.status_code == 200:
        batches = resp.json()
        _apply_master_control(resp.headers.get("X-InnoPool-Control"))
        # Master may ask for archived leaves (TIG report). Header so that
        # older slaves, which only read the body, are unaffected.
        try:
            queue_audit_fetches(_parse_audit_fetch_header(resp.headers.get("X-Innopool-Audit-Fetch")))
        except Exception as exc:
            logger.warning("audit: fetch header handling failed: %s", exc)
        root_batch_ids = [batch["id"] for batch in batches if batch["sampled_nonces"] is None]
        proofs_batch_ids = [batch["id"] for batch in batches if batch["sampled_nonces"] is not None]
        # Master can re-hand already-submitted batches while a concurrent slot is
        # stuck. Skip compute for those; re-queue submit after cooldown.
        # IMPORTANT: root and proof share the same id — only treat as stale when
        # that *phase* was already submitted.
        def _submitable_root_result(bid: str):
            result_path = f"{results_dir}/{bid}/result.json"
            if not os.path.exists(result_path):
                return False
            try:
                with open(result_path) as f:
                    result = json.load(f)
            except Exception:
                return False
            if result.get("error") is not None:
                return False
            return bool(result.get("merkle_root") and result.get("solution_quality") is not None)

        def _submitable_proof_result(bid: str):
            # Proofs are rebuilt from hashes.zlib + sampled nonce files.
            return os.path.exists(f"{results_dir}/{bid}/hashes.zlib")

        stale_roots = []
        for bid in root_batch_ids:
            if bid not in FINISHED_ROOT_BATCH_IDS:
                continue
            if _submitable_root_result(bid):
                stale_roots.append(bid)
            else:
                logger.warning(
                    "clearing finished root %s (no submitable result); will recompute",
                    bid,
                )
                FINISHED_ROOT_BATCH_IDS.pop(bid, None)

        stale_proofs = []
        for bid in proofs_batch_ids:
            if bid not in FINISHED_PROOF_BATCH_IDS:
                continue
            if _submitable_proof_result(bid):
                stale_proofs.append(bid)
            else:
                logger.warning(
                    "clearing finished proof %s (no hashes.zlib); will recompute",
                    bid,
                )
                FINISHED_PROOF_BATCH_IDS.pop(bid, None)

        stale = stale_roots + stale_proofs
        if stale:
            logger.debug(
                "master re-handed already-submitted batches: roots=%s proofs=%s",
                stale_roots,
                stale_proofs,
            )
            n = now()
            for bid in stale_roots:
                finished_at = FINISHED_ROOT_BATCH_IDS.get(bid, 0)
                if n - finished_at >= 10000:
                    READY_BATCH_IDS.add(bid)
            for bid in stale_proofs:
                # Ensure batch.json reflects proof phase before resubmit.
                finished_at = FINISHED_PROOF_BATCH_IDS.get(bid, 0)
                if n - finished_at >= 10000:
                    READY_BATCH_IDS.add(bid)
            root_batch_ids = [bid for bid in root_batch_ids if bid not in FINISHED_ROOT_BATCH_IDS]
            proofs_batch_ids = [bid for bid in proofs_batch_ids if bid not in FINISHED_PROOF_BATCH_IDS]
        if root_batch_ids or proofs_batch_ids:
            logger.info(f"root batches: {root_batch_ids}")
            logger.info(f"proofs batches: {proofs_batch_ids}")
        else:
            logger.debug(f"root batches: {root_batch_ids}")
            logger.debug(f"proofs batches: {proofs_batch_ids}")
        for batch in batches:
            bid = batch["id"]
            is_proof = batch.get("sampled_nonces") is not None
            if (is_proof and bid in FINISHED_PROOF_BATCH_IDS) or (
                (not is_proof) and bid in FINISHED_ROOT_BATCH_IDS
            ):
                continue
            output_folder = f"{results_dir}/{bid}"
            os.makedirs(output_folder, exist_ok=True)
            with open(f"{output_folder}/batch.json", "w") as f:
                json.dump(batch, f)
        PENDING_BATCH_IDS.clear()
        PENDING_BATCH_IDS.update(root_batch_ids + proofs_batch_ids)
        if PENDING_BATCH_IDS:
            _mark_busy()
        # If master only returned already-submitted ghosts, do NOT revoke real
        # in-flight work (that was killing live batches mid-nonce).
        _apply_master_assignment(
            root_batch_ids + proofs_batch_ids,
            stale_only=bool(stale) and not (root_batch_ids or proofs_batch_ids),
        )
        _mark_idle_if_quiet()
        local_busy = bool(
            PENDING_BATCH_IDS or PROCESSING_BATCH_IDS or READY_BATCH_IDS or _DRAINING
        )
        sleep_s = BUSY_POLL_SEC if local_busy else IDLE_POLL_SEC
    else:
        logger.error(f"status {resp.status_code} when fetching batch: {resp.text}")
        sleep_s = ERROR_POLL_SEC

    _POLL_WAKE.clear()
    if _POLL_WAKE.wait(timeout=max(0.05, sleep_s)):
        _POLL_WAKE.clear()
        logger.debug("poll woken early (submit/finish)")


def wrap_thread(func, *args):
    logger.info(f"Starting thread for {func.__name__}")
    while True:
        try:
            func(*args)
        except Exception as e:
            logger.error(f"Error in {func.__name__}: {e}")
            time.sleep(5)


def main():
    global _SLAVE_NAME, _MASTER_LABEL, _NUM_WORKERS
    slave_name = os.getenv("SLAVE_NAME") or randomname.get_name()
    master_ip = os.getenv("MASTER_IP") or "0.0.0.0"
    if (master_port := os.getenv("MASTER_PORT")) is None:
        logger.error("MASTER_PORT environment variable not set")
        sys.exit(1)
    master_port = int(master_port)

    algorithms_dir = "algorithms"
    results_dir = "results"
    ttl = int(os.getenv("TTL"))
    num_workers = int(os.getenv("NUM_WORKERS"))
    _SLAVE_NAME = slave_name
    _MASTER_LABEL = f"{master_ip}:{master_port}"
    _NUM_WORKERS = num_workers

    print("Starting InnoPool slave with config:")
    print(f"  Slave Name: {slave_name}")
    print(f"  Slave Version: {SLAVE_VERSION}")
    print(f"  Master: {master_ip}:{master_port}")
    print(f"  CPU Architecture: {CPU_ARCH}")
    print(f"  Algorithms Dir: {algorithms_dir}")
    print(f"  Results Dir: {results_dir}")
    print(f"  TTL: {ttl}")
    print(f"  Audit Dir: {AUDIT_DIR} (ttl {AUDIT_TTL}s)")
    print(f"  Workers: {num_workers}")
    print(f"  Idle poll: {IDLE_POLL_SEC}s  Busy poll: {BUSY_POLL_SEC}s")
    print(f"  Stop empty polls: {STOP_EMPTY_POLLS}")
    print(f"  Dashboard: http://{DASHBOARD_HOST}:{DASHBOARD_PORT}")

    os.makedirs(algorithms_dir, exist_ok=True)
    os.makedirs(AUDIT_DIR, exist_ok=True)
    requeue_unsent_audits()
    _wait_for_managed_containers()
    _reap_orphan_runtimes("startup")
    _start_dashboard_server(num_workers)
    if _is_gpu_slave():
        Thread(target=_gpu_telem_loop, name="gpu-telem", daemon=True).start()

    headers = {"User-Agent": slave_name}

    Thread(target=wrap_thread, args=(process_batch, algorithms_dir, results_dir)).start()
    for _ in range(num_workers):
        Thread(target=wrap_thread, args=(process_nonces, results_dir)).start()
    Thread(target=wrap_thread, args=(compute_merkle_roots, results_dir)).start()
    Thread(target=wrap_thread, args=(send_results, headers, master_ip, master_port, results_dir)).start()
    Thread(target=wrap_thread, args=(purge_folders, results_dir, ttl)).start()
    Thread(target=wrap_thread, args=(send_audit_leaves, headers, master_ip, master_port), name="audit-push").start()
    Thread(target=wrap_thread, args=(purge_audit_folders, AUDIT_TTL), name="audit-purge", daemon=True).start()
    wrap_thread(poll_batches, headers, master_ip, master_port, results_dir, num_workers)


if __name__ == "__main__":
    logging.basicConfig(
        format="%(levelname)s - [%(name)s] - %(message)s",
        level=logging.DEBUG if os.getenv("VERBOSE") else logging.INFO,
    )
    main()
