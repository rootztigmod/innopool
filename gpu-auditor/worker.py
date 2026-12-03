"""InnoPool GPU audit worker.

Runs on any box with an NVIDIA GPU (not the VPS). Loop:

  1. POST {POOL_API_URL}/audit-worker/claim      -> pending GPU-challenge audits + leaves
  2. make sure the algorithm's PTX is on disk     (download_url tarball, ptx/<algo>.ptx)
  3. docker exec <challenge> tig-verifier <settings> <rand_hash> <nonce> <leaf> --ptx <ptx> [--gpu N]
  4. compare `quality: N` with what the slave posted; merkle_ok=false is a fail
  5. POST {POOL_API_URL}/audit-worker/verdict/<id>

Nothing inbound: the worker only polls the pool over HTTPS. Which challenges
it may verify is decided server-side (AUDIT_GPU_CHALLENGES on the pool);
asking for more here changes nothing. Only tig-verifier is ever run — this
box never re-solves a nonce.

Reuses auditor/audit_core.py (copied in by the Dockerfile) so the verdict
logic is byte-for-byte the CPU auditor's.
"""

from __future__ import annotations

import io
import json
import logging
import os
import subprocess
import sys
import tarfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional

import requests

from audit_core import (
    AuditOutcome,
    LeafVerdict,
    build_verifier_cmd,
    classify_verifier_failure,
    judge,
    parse_verifier_quality,
)

logging.basicConfig(
    format="%(asctime)s %(levelname)s - [gpu-auditor] - %(message)s",
    level=logging.DEBUG if os.environ.get("VERBOSE") else logging.INFO,
)
logger = logging.getLogger("gpu-auditor")

DEFAULT_CHALLENGES = ("vector_search", "hypergraph")


def _env(key: str, default: str) -> str:
    raw = os.environ.get(key)
    return default if raw is None or str(raw).strip() == "" else str(raw).strip()


class Settings:
    def __init__(self) -> None:
        self.api_url = _env("POOL_API_URL", "https://pool.example.com/api").rstrip("/")
        self.name = _env("AUDIT_WORKER_NAME", "")
        self.token = _env("AUDIT_WORKER_TOKEN", "")
        self.challenges = tuple(c.strip() for c in _env("AUDIT_CHALLENGES", ",".join(DEFAULT_CHALLENGES)).split(",") if c.strip())
        self.poll_interval_s = max(2.0, float(_env("AUDIT_POLL_INTERVAL_S", "10")))
        self.claim_limit = max(1, int(_env("AUDIT_CLAIM_LIMIT", "4")))
        # One card. Two verifiers at once is the useful step; more than that
        # just fights for the GPU.
        self.parallel = min(2, max(1, int(_env("AUDIT_PARALLEL", "2"))))
        if self.claim_limit < self.parallel:
            self.claim_limit = self.parallel
        self.verifier_timeout_s = max(30, int(_env("AUDIT_VERIFIER_TIMEOUT_S", "600")))
        self.http_timeout_s = max(5, int(_env("AUDIT_HTTP_TIMEOUT_S", "60")))
        gpu = _env("GPU_DEVICE", "")
        self.gpu: Optional[int] = int(gpu) if gpu.isdigit() else None
        # Same host directories mounted into this container and every runtime container.
        self.audit_dir = _env("AUDIT_DIR_IN_CONTAINER", "/app/audit")
        self.algorithms_dir = _env("ALGORITHMS_DIR_IN_CONTAINER", "/app/algorithms")
        # Paths as the runtime containers see them (compose mounts them at the same place).
        self.audit_dir_runtime = _env("AUDIT_DIR_IN_RUNTIME", "/app/audit")
        self.algorithms_dir_runtime = _env("ALGORITHMS_DIR_IN_RUNTIME", "/app/algorithms")
        self.info = {"gpu_device": str(self.gpu) if self.gpu is not None else "auto", "version": "0.1.0"}

    def validate(self) -> None:
        if not self.name or not self.token:
            raise SystemExit("AUDIT_WORKER_NAME and AUDIT_WORKER_TOKEN are required (see .env.example)")


def now_ms() -> int:
    return int(time.time() * 1000)


# ── pool API ─────────────────────────────────────────────────────────────────

class PoolApi:
    def __init__(self, s: Settings) -> None:
        self.s = s
        self._http_lock = threading.Lock()
        self.session = requests.Session()
        self.session.headers.update(
            {
                "X-Audit-Worker": s.name,
                "X-Audit-Worker-Token": s.token,
                "User-Agent": f"innopool-gpu-auditor/{s.info['version']} ({s.name})",
                "Content-Type": "application/json",
            }
        )

    def claim(self) -> dict:
        with self._http_lock:
            return self._claim()

    def _claim(self) -> dict:
        r = self.session.post(
            f"{self.s.api_url}/audit-worker/claim",
            data=json.dumps({"challenges": list(self.s.challenges), "limit": self.s.claim_limit, "info": self.s.info}),
            timeout=self.s.http_timeout_s,
        )
        if r.status_code == 401:
            raise PermissionError("pool rejected worker credentials (AUDIT_WORKER_NAME / AUDIT_WORKER_TOKEN)")
        r.raise_for_status()
        return r.json()

    def verdict(self, audit_id: int, outcome: AuditOutcome) -> Optional[dict]:
        with self._http_lock:
            return self._verdict(audit_id, outcome)

    def _verdict(self, audit_id: int, outcome: AuditOutcome) -> Optional[dict]:
        body = {"status": outcome.status, "result": outcome.result_json(), "error": outcome.error}
        r = self.session.post(
            f"{self.s.api_url}/audit-worker/verdict/{int(audit_id)}",
            data=json.dumps(body),
            timeout=self.s.http_timeout_s,
        )
        if r.status_code == 409:
            # Claim expired and someone else has it, or it was closed meanwhile. Not ours any more.
            logger.warning("verdict for audit %s rejected: %s", audit_id, r.text[:200])
            return None
        r.raise_for_status()
        return r.json()


# ── algorithm PTX cache ───────────────────────────────────────────────────────

_DL_LOCK = threading.Lock()


def ptx_path_for(s: Settings, challenge: str, algorithm: str) -> str:
    return os.path.join(s.algorithms_dir, challenge, "ptx", f"{algorithm}.ptx")


def ptx_path_runtime(s: Settings, challenge: str, algorithm: str) -> str:
    return f"{s.algorithms_dir_runtime}/{challenge}/ptx/{algorithm}.ptx"


def ensure_ptx(s: Settings, challenge: str, algorithm: Optional[str], download_url: Optional[str]) -> Optional[str]:
    """Return the runtime-container path of the algorithm PTX, downloading the
    tarball (same layout the slave uses: <arch>/<algo>.so + ptx/<algo>.ptx) if
    needed. None with a logged reason when it cannot be obtained."""
    if not algorithm:
        logger.error("audit row has no algorithm name; cannot pick a PTX")
        return None
    local = ptx_path_for(s, challenge, algorithm)
    if os.path.exists(local):
        return ptx_path_runtime(s, challenge, algorithm)
    if not download_url:
        logger.error("%s/%s: PTX missing and pool gave no download_url (job pruned?)", challenge, algorithm)
        return None
    with _DL_LOCK:
        if os.path.exists(local):
            return ptx_path_runtime(s, challenge, algorithm)
        folder = os.path.join(s.algorithms_dir, challenge)
        os.makedirs(folder, exist_ok=True)
        logger.info("downloading %s from %s", algorithm, download_url)
        resp = requests.get(download_url, timeout=120)
        if resp.status_code != 200:
            logger.error("download %s -> HTTP %s", download_url, resp.status_code)
            return None
        with tarfile.open(fileobj=io.BytesIO(resp.content), mode="r:gz") as tar:
            try:
                tar.extractall(path=folder, filter="data")
            except TypeError:
                tar.extractall(path=folder)
    if not os.path.exists(local):
        logger.error("%s/%s: tarball had no ptx/%s.ptx", challenge, algorithm, algorithm)
        return None
    return ptx_path_runtime(s, challenge, algorithm)


# ── verification ─────────────────────────────────────────────────────────────

def _container_running(name: str) -> bool:
    try:
        out = subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", name], capture_output=True, text=True, timeout=15)
        return out.returncode == 0 and out.stdout.strip() == "true"
    except Exception:
        return False


def verify_leaf(s: Settings, row: dict, nonce: int, leaf: dict, expected: Optional[int], ptx_runtime: str) -> LeafVerdict:
    scratch = os.path.join(s.audit_dir, "scratch")
    os.makedirs(scratch, exist_ok=True)
    fname = f"{row['benchmark_id']}_{row['batch_idx']}_{nonce}.json"
    host_path = os.path.join(scratch, fname)
    runtime_path = f"{s.audit_dir_runtime}/scratch/{fname}"
    try:
        with open(host_path, "w") as f:
            json.dump(leaf, f, separators=(",", ":"))
        cmd = build_verifier_cmd(row["challenge"], row["settings"], row["rand_hash"], nonce, runtime_path, ptx_path=ptx_runtime, gpu=s.gpu)
        logger.debug("verifying %s nonce %s: %s", row["benchmark_id"], nonce, " ".join(cmd[:4]))
        t0 = time.time()
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=s.verifier_timeout_s)
        except subprocess.TimeoutExpired:
            return LeafVerdict(nonce, expected, None, False, error="infra: verifier timeout")
        dt = time.time() - t0
        if proc.returncode != 0:
            kind = classify_verifier_failure(proc.returncode, proc.stderr)
            msg = (proc.stderr or proc.stdout or "").strip()[-400:]
            low = msg.lower()
            # Verifier panics that mean *this box* is broken, not the leaf.
            if "no cuda devices" in low or "cuda_error" in low or "ptx file is required" in low or "failed to read ptx" in low:
                kind = "infra"
            if kind == "infra":
                return LeafVerdict(nonce, expected, None, False, error=f"infra: {msg}")
            return LeafVerdict(nonce, expected, None, False, error=f"invalid solution: {msg}")
        actual = parse_verifier_quality(proc.stdout)
        if actual is None:
            return LeafVerdict(nonce, expected, None, False, error="no quality line in verifier output")
        logger.debug("nonce %s verifier=%s posted=%s in %.1fs", nonce, actual, expected, dt)
        return LeafVerdict(nonce, expected, actual, actual == expected)
    finally:
        try:
            os.remove(host_path)
        except OSError:
            pass


def verify_row(s: Settings, row: dict) -> AuditOutcome:
    nonces = [int(n) for n in row["requested_nonces"]]
    expected = [int(q) for q in row["expected_qualities"]]
    exp_by_nonce = dict(zip(nonces, expected))
    leaves = row.get("leaves") or []
    delivered = [int(l["nonce"]) for l in leaves]
    challenge = row["challenge"]
    if challenge not in s.challenges:
        return AuditOutcome("error", {}, error=f"infra: worker not configured for {challenge}")
    if not _container_running(challenge):
        return AuditOutcome("error", {}, error=f"infra: container {challenge} not running on audit box")
    ptx_runtime = ensure_ptx(s, challenge, row.get("algorithm"), row.get("download_url"))
    if ptx_runtime is None:
        return AuditOutcome("error", {}, error=f"infra: no PTX for {challenge}/{row.get('algorithm')}")
    verdicts: Dict[int, LeafVerdict] = {}
    for l in leaves:
        nonce = int(l["nonce"])
        if l.get("merkle_ok") is False:
            verdicts[nonce] = LeafVerdict(nonce, exp_by_nonce.get(nonce), None, False, error="merkle: leaf does not match the root committed at submit")
            continue
        verdicts[nonce] = verify_leaf(s, row, nonce, l["leaf"], exp_by_nonce.get(nonce), ptx_runtime)
    return judge(expected, nonces, verdicts, delivered=delivered)


# ── main loop ────────────────────────────────────────────────────────────────

def gpu_check(s: Settings) -> None:
    for c in s.challenges:
        if not _container_running(c):
            logger.warning("runtime container %s is not running (docker compose up -d?)", c)
            continue
        try:
            out = subprocess.run(["docker", "exec", c, "nvidia-smi", "-L"], capture_output=True, text=True, timeout=30)
            if out.returncode == 0 and out.stdout.strip():
                logger.info("%s sees: %s", c, out.stdout.strip().splitlines()[0])
            else:
                logger.warning("%s: nvidia-smi failed (%s) — is the NVIDIA container toolkit installed?", c, (out.stderr or out.stdout).strip()[:200])
        except Exception as exc:
            logger.warning("%s: nvidia-smi check failed: %s", c, exc)


def run_once(s: Settings, api: PoolApi) -> int:
    claimed = api.claim()
    rows: List[dict] = claimed.get("rows") or []
    allowed = claimed.get("challenges") or []
    if not rows:
        logger.debug("nothing pending (pool allows %s)", ",".join(allowed))
        return 0
    logger.info("claimed %d audit(s): %s", len(rows), ", ".join(f"#{r['id']} {r['challenge']}/{r.get('algorithm')}" for r in rows))

    def _finish(row: dict) -> int:
        t0 = time.time()
        try:
            outcome = verify_row(s, row)
        except Exception as exc:
            logger.exception("audit %s crashed", row.get("id"))
            outcome = AuditOutcome("error", {}, error=f"infra: {exc}")
        try:
            ack = api.verdict(int(row["id"]), outcome)
        except Exception as exc:
            logger.error("could not post verdict for audit %s: %s", row.get("id"), exc)
            return 0
        tag = f"fetch #{row['id']}" if row.get("kind") == "fetch" else f"audit #{row['id']}"
        line = f"{tag} {row['benchmark_id']}_{row['batch_idx']} slave={row['slave']} {row['challenge']} -> {outcome.status} ({len(outcome.verdicts)} leaves, {time.time() - t0:.1f}s)"
        if outcome.status == "failed":
            logger.error("AUDIT FAILED %s result=%s", line, json.dumps(outcome.result_json()))
        elif outcome.status == "error":
            logger.warning("%s: %s (pool: %s)", line, outcome.error, ack)
        else:
            logger.info(line)
        return 1

    width = min(s.parallel, len(rows))
    if width <= 1:
        return sum(_finish(row) for row in rows)
    with ThreadPoolExecutor(max_workers=width) as pool:
        return sum(pool.map(_finish, rows))


def main() -> None:
    s = Settings()
    s.validate()
    logger.info(
        "gpu-auditor %s start: pool=%s challenges=%s gpu=%s parallel=%d",
        s.name, s.api_url, ",".join(s.challenges), s.gpu if s.gpu is not None else "auto", s.parallel,
    )
    gpu_check(s)
    api = PoolApi(s)
    backoff = s.poll_interval_s
    while True:
        t0 = time.time()
        try:
            n = run_once(s, api)
            backoff = s.poll_interval_s if n == 0 else 1.0
        except PermissionError as exc:
            logger.error("%s — retrying in 60s", exc)
            backoff = 60.0
        except requests.RequestException as exc:
            logger.warning("pool unreachable: %s — retrying in %.0fs", exc, min(120.0, backoff * 2))
            backoff = min(120.0, max(s.poll_interval_s, backoff * 2))
        except Exception as exc:
            logger.exception("loop error: %s", exc)
            backoff = max(5.0, s.poll_interval_s)
        time.sleep(max(0.5, backoff - (time.time() - t0)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
