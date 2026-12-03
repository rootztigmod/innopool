"""Remote audit workers: claim pending GPU-challenge audits, post verdicts.

The VPS auditor container verifies CPU challenges with ``docker exec
<challenge> tig-verifier``. GPU challenges need a card and the algorithm's
PTX, which the VPS does not have, so their leaves used to be stored as
evidence and marked ``skipped``. A remote worker (``gpu-auditor/``) running on
a box with an NVIDIA GPU polls this API instead:

    POST /audit-worker/claim            -> rows + leaves to verify
    POST /audit-worker/verdict/{id}     -> passed | failed | error

Everything trust-related stays server-side: the worker never sees the
sampling decision, never picks which rows it gets, and cannot touch rows it
did not claim. Strikes / quarantine / promotion keep running in the VPS
auditor off the same ``batch_audit`` statuses, so a GPU verdict has exactly
the same consequences as a CPU one.

Challenge allowlist is enforced here (``AUDIT_GPU_CHALLENGES``). The default
deliberately leaves out ``neuralnet_optimizer`` (c006): its verifier is not
deterministic across GPU architectures, so a leaf computed on one card can
legitimately re-score differently on another. Auditing it remotely would
produce false ``failed`` verdicts and quarantine honest members.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import random
import threading
import time
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Sequence

logger = logging.getLogger("pool.audit_worker")

# c004 + c005. c006 (neuralnet_optimizer) is excluded on purpose — see module doc.
DEFAULT_GPU_CHALLENGES = ("vector_search", "hypergraph")

TERMINAL_STATUSES = ("passed", "failed", "error")


def _now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class WorkerSettings:
    tokens: Dict[str, str]
    challenges: tuple = DEFAULT_GPU_CHALLENGES
    trusted_sample_rate: float = 0.10
    always_verify_states: tuple = ("probation", "unknown", "quarantined", "blocked", "disabled")
    max_attempts: int = 3
    # A claim older than this is up for grabs again (worker died mid-verify).
    claim_ttl_ms: int = 15 * 60 * 1000
    claim_limit_max: int = 16

    @classmethod
    def from_env(cls, env: Optional[Dict[str, str]] = None) -> "WorkerSettings":
        env = os.environ if env is None else env

        def _f(key, default, cast):
            raw = env.get(key)
            if raw is None or str(raw).strip() == "":
                return default
            try:
                return cast(raw)
            except Exception:
                return default

        challenges = parse_challenges(env.get("AUDIT_GPU_CHALLENGES"))
        return cls(
            tokens=parse_worker_tokens(env.get("AUDIT_WORKER_TOKENS", "")),
            challenges=challenges or DEFAULT_GPU_CHALLENGES,
            trusted_sample_rate=min(1.0, max(0.0, _f("AUDIT_TRUSTED_SAMPLE_RATE", 0.10, float))),
            max_attempts=max(1, _f("AUDIT_MAX_ATTEMPTS", 3, int)),
            claim_ttl_ms=max(60_000, int(_f("AUDIT_WORKER_CLAIM_TTL_S", 900, float) * 1000)),
            claim_limit_max=max(1, _f("AUDIT_WORKER_CLAIM_LIMIT_MAX", 16, int)),
        )


def parse_challenges(raw: Optional[str]) -> tuple:
    if raw is None:
        return tuple()
    return tuple(c.strip() for c in str(raw).split(",") if c.strip())


def parse_worker_tokens(raw: Optional[str]) -> Dict[str, str]:
    """``name:token,name2:token2`` -> {name: token}. Blank / malformed entries are dropped."""
    out: Dict[str, str] = {}
    for part in str(raw or "").split(","):
        part = part.strip()
        if not part or ":" not in part:
            continue
        name, token = part.split(":", 1)
        name, token = name.strip(), token.strip()
        if name and token:
            out[name] = token
    return out


def authenticate(name: Optional[str], token: Optional[str], tokens: Dict[str, str]) -> bool:
    if not name or not token:
        return False
    expected = tokens.get(str(name))
    if not expected:
        return False
    return hmac.compare_digest(str(expected), str(token))


def allowed_challenges(requested: Optional[Iterable[str]], server_allowed: Sequence[str]) -> List[str]:
    """Intersection of what the worker offers and what the server permits.

    An empty / missing request means "whatever you allow". Anything outside
    the server list (notably neuralnet_optimizer) is silently dropped.
    """
    allowed = [str(c) for c in server_allowed]
    if not requested:
        return allowed
    wanted = {str(c).strip() for c in requested if str(c).strip()}
    return [c for c in allowed if c in wanted]


def should_verify(trust_state: Optional[str], settings: WorkerSettings, rng: Optional[random.Random] = None) -> bool:
    """Same rule as auditor/audit_core.py::should_verify. Kept in step by test."""
    state = str(trust_state or "unknown").lower()
    if state in settings.always_verify_states:
        return True
    rate = float(settings.trusted_sample_rate)
    if rate >= 1.0:
        return True
    if rate <= 0.0:
        return False
    return (rng or random.SystemRandom()).random() < rate


def validate_verdict(body: dict, *, max_result_bytes: int = 65536) -> tuple:
    """Return (status, result_dict, error_str) or raise ValueError."""
    if not isinstance(body, dict):
        raise ValueError("body must be an object")
    status = str(body.get("status") or "").strip().lower()
    if status not in TERMINAL_STATUSES:
        raise ValueError(f"status must be one of {TERMINAL_STATUSES}")
    result = body.get("result")
    if result is None:
        result = {}
    if not isinstance(result, dict):
        raise ValueError("result must be an object keyed by nonce")
    if len(json.dumps(result)) > max_result_bytes:
        raise ValueError("result too large")
    error = body.get("error")
    error = None if error is None else str(error)[:1000]
    if status == "error" and not error:
        error = "infra: worker reported error without detail"
    return status, result, error


def next_state(status: str, attempts_before: int, max_attempts: int) -> dict:
    """What the row becomes after a verdict. Mirrors auditor/main.py::process_pending.

    error with attempts left -> stays pending (claim released) so it is retried;
    otherwise the status is final.
    """
    attempts = int(attempts_before or 0) + 1
    if status == "error" and attempts < int(max_attempts):
        return {"status": "pending", "attempts": attempts, "final": False}
    return {"status": status, "attempts": attempts, "final": True}


# ── DB-backed operations (pool_manager process) ──────────────────────────────

_settings: Optional[WorkerSettings] = None
_settings_lock = threading.Lock()

# Last claim per worker, for /admin/ops/audit visibility. In-process only.
_last_seen: Dict[str, dict] = {}


def settings() -> WorkerSettings:
    global _settings
    with _settings_lock:
        if _settings is None:
            _settings = WorkerSettings.from_env()
        return _settings


def reset_settings() -> None:
    global _settings
    with _settings_lock:
        _settings = None


def note_seen(worker: str, challenges: Sequence[str], info: Optional[dict], claimed: int) -> None:
    entry = _last_seen.setdefault(worker, {"claims": 0, "rows": 0})
    entry["last_claim_at"] = _now_ms()
    entry["challenges"] = list(challenges)
    entry["claims"] = int(entry.get("claims") or 0) + 1
    entry["rows"] = int(entry.get("rows") or 0) + int(claimed)
    if isinstance(info, dict):
        entry["info"] = {str(k): str(v)[:120] for k, v in list(info.items())[:8]}


def claim(worker: str, requested_challenges: Optional[Iterable[str]], limit: int, info: Optional[dict] = None) -> dict:
    """Check out up to ``limit`` pending rows for ``worker`` and return them with leaves.

    Server-side sampling: rows from trusted members that lose the sample
    draw are marked 'skipped' here and never sent. Fetches (operator asked)
    are always sent.
    """
    from . import database as db

    s = settings()
    chals = allowed_challenges(requested_challenges, s.challenges)
    limit = max(1, min(int(limit or 1), s.claim_limit_max))
    now = _now_ms()
    if not chals or not db.table_exists("batch_audit"):
        note_seen(worker, chals, info, 0)
        return {"challenges": chals, "rows": [], "claim_ttl_ms": s.claim_ttl_ms}

    # Over-claim a little so sampling skips do not leave the worker idle.
    rows = db.fetch_all(
        """
        WITH cand AS (
            SELECT id
            FROM batch_audit
            WHERE status = 'pending'
              AND attempts < %s
              AND challenge = ANY(%s)
              AND (claimed_at IS NULL OR claimed_at < %s)
            ORDER BY (kind = 'fetch') DESC, leaves_received_at ASC NULLS LAST, id ASC
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        )
        UPDATE batch_audit a
        SET claimed_by = %s, claimed_at = %s
        FROM cand
        WHERE a.id = cand.id
        RETURNING a.id, a.benchmark_id, a.batch_idx, a.slave, a.challenge, a.algorithm,
                  a.settings, a.rand_hash, a.requested_nonces, a.expected_qualities,
                  a.attempts, a.kind, a.leaves_received_at
        """,
        (int(s.max_attempts), list(chals), now - int(s.claim_ttl_ms), limit * 2, worker, now),
    )

    out: List[dict] = []
    skipped = 0
    for row in rows:
        row = dict(row)
        if len(out) >= limit:
            # Release what we over-claimed.
            db.execute(
                "UPDATE batch_audit SET claimed_by = NULL, claimed_at = NULL WHERE id = %s AND claimed_by = %s",
                (int(row["id"]), worker),
            )
            continue
        if row.get("kind") != "fetch":
            trust_row = db.fetch_one(
                "SELECT trust_state FROM pool_members WHERE slave_name = %s", (row["slave"],)
            )
            trust = str((trust_row or {}).get("trust_state") or ("probation" if trust_row else "unknown")).lower()
            if not should_verify(trust, s):
                db.execute(
                    """
                    UPDATE batch_audit
                    SET status = 'skipped', verified_at = %s, error = %s,
                        claimed_by = NULL, claimed_at = NULL
                    WHERE id = %s AND status = 'pending'
                    """,
                    (now, f"not sampled (trust_state={trust})", int(row["id"])),
                )
                skipped += 1
                continue
        leaves = db.fetch_all(
            "SELECT nonce, leaf, merkle_ok FROM batch_audit_leaf WHERE audit_id = %s ORDER BY nonce",
            (int(row["id"]),),
        )
        job = db.fetch_one(
            "SELECT download_url FROM job WHERE benchmark_id = %s", (row["benchmark_id"],)
        ) if db.table_exists("job") else None
        out.append(
            {
                "id": int(row["id"]),
                "benchmark_id": row["benchmark_id"],
                "batch_idx": int(row["batch_idx"]),
                "slave": row["slave"],
                "challenge": row["challenge"],
                "algorithm": row.get("algorithm"),
                "settings": row["settings"],
                "rand_hash": row["rand_hash"],
                "requested_nonces": row["requested_nonces"],
                "expected_qualities": row["expected_qualities"],
                "attempts": int(row.get("attempts") or 0),
                "kind": row.get("kind") or "sample",
                "download_url": (job or {}).get("download_url"),
                "leaves": [
                    {"nonce": int(l["nonce"]), "leaf": l["leaf"], "merkle_ok": l.get("merkle_ok")}
                    for l in leaves
                ],
            }
        )
    note_seen(worker, chals, info, len(out))
    if out or skipped:
        logger.info("audit worker %s claimed %d row(s), %d skipped by sampling (%s)", worker, len(out), skipped, ",".join(chals))
    return {"challenges": chals, "rows": out, "claim_ttl_ms": s.claim_ttl_ms}


def record_verdict(audit_id: int, worker: str, body: dict) -> dict:
    """Apply a worker's verdict. Raises LookupError (no row), PermissionError (not its claim), ValueError (bad body)."""
    from . import database as db

    s = settings()
    status, result, error = validate_verdict(body)
    row = db.fetch_one(
        "SELECT id, status, attempts, claimed_by, slave, challenge, benchmark_id, batch_idx, kind FROM batch_audit WHERE id = %s",
        (int(audit_id),),
    )
    if row is None:
        raise LookupError("audit not found")
    if row["status"] != "pending":
        raise PermissionError(f"audit is {row['status']}, not pending")
    if (row.get("claimed_by") or "") != worker:
        raise PermissionError("audit is not claimed by this worker")

    nxt = next_state(status, int(row.get("attempts") or 0), s.max_attempts)
    if not nxt["final"]:
        db.execute(
            """
            UPDATE batch_audit
            SET attempts = %s, error = %s, claimed_by = NULL, claimed_at = NULL
            WHERE id = %s AND status = 'pending' AND claimed_by = %s
            """,
            (nxt["attempts"], (error or "")[:1000], int(audit_id), worker),
        )
        logger.warning(
            "audit %s (%s_%s from %s) infra error from worker %s, attempt %s/%s: %s",
            audit_id, row["benchmark_id"], row["batch_idx"], row["slave"], worker, nxt["attempts"], s.max_attempts, error,
        )
    else:
        db.execute(
            """
            UPDATE batch_audit
            SET status = %s, attempts = %s, verified_at = %s, result = %s, error = %s,
                verified_by = %s, claimed_by = NULL, claimed_at = NULL
            WHERE id = %s AND status = 'pending' AND claimed_by = %s
            """,
            (nxt["status"], nxt["attempts"], _now_ms(), json.dumps(result), error, worker, int(audit_id), worker),
        )
        tag = f"fetch #{audit_id}" if row.get("kind") == "fetch" else f"audit #{audit_id}"
        if nxt["status"] == "failed":
            logger.error(
                "AUDIT FAILED (gpu worker %s) %s %s_%s slave=%s challenge=%s result=%s",
                worker, tag, row["benchmark_id"], row["batch_idx"], row["slave"], row["challenge"], json.dumps(result),
            )
        else:
            logger.info(
                "%s %s_%s slave=%s %s via worker %s (%s leaves)",
                tag, row["benchmark_id"], row["batch_idx"], row["slave"], nxt["status"], worker, len(result),
            )
    return {"id": int(audit_id), **nxt}


def worker_status(window_ms: int = 24 * 3600 * 1000) -> dict:
    """For /admin/ops/audit: is anyone verifying GPU challenges, and what is waiting."""
    from . import database as db

    s = settings()
    now = _now_ms()
    out: dict = {
        "challenges": list(s.challenges),
        "tokens_configured": len(s.tokens),
        "workers": [],
        "backlog": [],
    }
    if not db.table_exists("batch_audit"):
        return out
    verified = db.fetch_all(
        """
        SELECT verified_by AS worker,
               COUNT(*) AS verified,
               COUNT(*) FILTER (WHERE status = 'passed') AS passed,
               COUNT(*) FILTER (WHERE status = 'failed') AS failed,
               COUNT(*) FILTER (WHERE status = 'error')  AS error,
               MAX(verified_at) AS last_verified_at
        FROM batch_audit
        WHERE verified_by IS NOT NULL AND verified_by <> 'auditor' AND verified_at >= %s
        GROUP BY verified_by
        """,
        (now - int(window_ms),),
    )
    by_name = {str(r["worker"]): dict(r) for r in verified}
    for name, seen in _last_seen.items():
        by_name.setdefault(name, {"worker": name})
        by_name[name].update({k: v for k, v in seen.items()})
    for name, token in s.tokens.items():
        by_name.setdefault(name, {"worker": name, "note": "token configured, never seen"})
    out["workers"] = [
        {k: (int(v) if k in ("verified", "passed", "failed", "error", "last_verified_at") and v is not None else v)
         for k, v in row.items()}
        for row in sorted(by_name.values(), key=lambda r: str(r.get("worker")))
    ]
    backlog = db.fetch_all(
        """
        SELECT challenge,
               COUNT(*) FILTER (WHERE status = 'pending') AS pending,
               COUNT(*) FILTER (WHERE status = 'pending' AND claimed_at IS NOT NULL AND claimed_at >= %s) AS claimed,
               COUNT(*) FILTER (WHERE status = 'requested') AS awaiting_leaves,
               MIN(leaves_received_at) FILTER (WHERE status = 'pending') AS oldest_pending_at
        FROM batch_audit
        WHERE challenge = ANY(%s) AND status IN ('pending', 'requested')
        GROUP BY challenge
        ORDER BY challenge
        """,
        (now - int(s.claim_ttl_ms), list(s.challenges)),
    )
    out["backlog"] = [
        {k: (int(v) if v is not None and k != "challenge" else v) for k, v in dict(r).items()} for r in backlog
    ]
    return out
