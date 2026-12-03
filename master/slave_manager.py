import asyncio
import os
import json
import logging
import re
import time
import random
import math
from concurrent.futures import ThreadPoolExecutor
from queue import Empty, SimpleQueue
from threading import Thread, Lock, Semaphore
from dataclasses import dataclass
from fastapi import FastAPI, Request, HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
import uvicorn
from common.structs import *
from common.utils import *
from typing import Dict, List, Optional, Set
from master.sql import get_db_conn
from master.client_manager import CONFIG
from master.capability_scheduler import (
    SCHEDULER as CAPABILITY_SCHEDULER,
    assign_rank_tuple,
    capability_settings,
    prefer_shorter_rank_key,
    should_skip_hard_for_weak,
    update_slave_track_ema,
)
from master.assign_views import AssignViews
from master.batch_audit import (
    AUDIT_FETCH_HEADER,
    AUDIT_FETCH_MAX_PER_POLL,
    audit_settings,
    choose_audit_nonces,
    ensure_audit_schema,
    fetch_audit_request,
    fetch_batch_root,
    fetch_header_value,
    mark_audit_unavailable,
    pending_fetch_requests,
    record_audit_request,
    slave_audit_exempt,
    store_audit_leaves,
    validate_audit_leaves,
    verify_leaf_branch,
)
from master.cpu_tier_caps import (
    cpu_assign_inflight_cap,
    cpu_earnable_from_live,
    cpu_tier_cap_settings,
    effective_cpu_adaptive_max_cap,
    parse_slave_telemetry,
    telem_slave_is_working,
    telemetry_load_over_shed,
    telemetry_ram_critical,
    telemetry_requires_load_shed,
)
from master.proof_affinity import (

    SAMPLING_GAP_RESERVE_MS,
    STICKY_ROOTS_ENABLED,
    canonicalize_pool_slave_name,
    ensure_slave_seen_table,
    fetch_online_slaves,
    preferred_root_slave,
    sampling_gap_root_intake_cap,
    should_hold_unowned_gpu_for_idle,
    should_sticky_leftover_fanout,
    should_skip_root_for_slave,
    should_sticky_idle_overflow,
    touch_slave_seen,
)
from master.job_manager import (
    OVERLOAD_SLAVE_SHED_MIN_AGE_MS,
    STUCK_SLAVE_SHED_ENABLED,
    STUCK_SLAVE_SHED_WINDOW_MS,
    assemble_ready_proofs,
    register_new_root_batch_sink,
    shed_sibling_stalled_roots,
    should_shed_slave_roots,
)


logger = logging.getLogger(os.path.splitext(os.path.basename(__file__))[0])

# Sticky lifecycle: while a slave owes proofs (local artifacts), take no new
# roots so proof/root work do not fight on the same box. Default 0 = proof-only.
PROOF_PRIORITY_ENABLED = os.environ.get("SLAVE_PROOF_PRIORITY_ENABLED", "true").lower() in (
    "1",
    "true",
    "yes",
    "on",
)
PROOF_PRIORITY_MAX_ROOTS = max(
    0, int(os.environ.get("SLAVE_PROOF_PRIORITY_MAX_ROOTS", "0"))
)
# Sampling-gap proof-only lock is OFF by default (0). When proofs_batch rows do
# not exist yet, zeroing root_cap fleet-wide left 200+ unassigned roots stranded
# while every CPU logged awaiting_proofs=1 / own_proof_work=0. Only real open
# proofs_batch rows should proof-only lock. Set >0 only as an emergency brake.
SAMPLING_GAP_LOCK_MS = max(
    0, int(os.environ.get("SLAVE_SAMPLING_GAP_LOCK_MS", "0"))
)

# Permanent scalable path: get-batches is memory-only; smart policy lives in
# background AssignViews (refreshed from slave_manager.run). FAST defaults ON.
# GET_BATCHES_LIGHT is kept as a legacy alias for FAST.
GET_BATCHES_FAST = os.environ.get(
    "GET_BATCHES_FAST",
    os.environ.get("GET_BATCHES_LIGHT", "1"),
).lower() in ("1", "true", "yes", "on")
GET_BATCHES_LIGHT = GET_BATCHES_FAST  # legacy alias
# Max concurrent assign handlers. Excess busy polls get memory-only
# assignments. Idle slaves get a few extra slots so ownerless roots
# still get claimed without opening the whole fleet onto Postgres.
GET_BATCHES_MAX_INFLIGHT = max(
    1, int(os.environ.get("GET_BATCHES_MAX_INFLIGHT", "8"))
)
# Extra concurrent assign slots for idle slaves only. Unbounded idle-through
# exhausted the Postgres pool (affinity SQL + execute_many on every poll).
GET_BATCHES_IDLE_EXTRA = max(
    0, int(os.environ.get("GET_BATCHES_IDLE_EXTRA", "4"))
)
# Absolute ceiling, idle included. 40 idle 1Hz polls all entering assign
# serialized on self.lock + Postgres and wedged the fleet past 60s.
GET_BATCHES_HARD_INFLIGHT = max(
    0, int(os.environ.get("GET_BATCHES_HARD_INFLIGHT", "16"))
)
# Fail-fast assign. Slaves time out at 60s; nginx fails at 8s. Stay well under.
GET_BATCHES_ASSIGN_DEADLINE_MS = max(
    0, int(os.environ.get("GET_BATCHES_ASSIGN_DEADLINE_MS", "1500"))
)
GET_BATCHES_LOCK_WAIT_MS = max(
    50, int(os.environ.get("GET_BATCHES_LOCK_WAIT_MS", "750"))
)
GET_BATCHES_SLOW_ASSIGN_MS = max(
    0, int(os.environ.get("GET_BATCHES_SLOW_ASSIGN_MS", "1500"))
)
# Wedged handler older than this → process exit so Docker restarts master.
GET_BATCHES_WATCHDOG_MS = max(
    0, int(os.environ.get("GET_BATCHES_WATCHDOG_MS", "25000"))
)
# Mailbox HTTP must finish well under nginx's 8s / slave 60s.
GET_BATCHES_HANDLER_DEADLINE_MS = max(
    0, int(os.environ.get("GET_BATCHES_HANDLER_DEADLINE_MS", "2000"))
)
# Dedicated threads for /get-batches. Starlette's shared pool also runs
# submit-batch-*; when that pool is full, nginx cuts the poll at 8s before
# the handler starts, and the slave sees a Cloudflare 504 page.
GET_BATCHES_POLL_THREADS = max(
    4, int(os.environ.get("GET_BATCHES_POLL_THREADS", "16"))
)
# Fleet stall: no successful mailbox poll, or live last_seen all went stale.
GET_BATCHES_STALL_MS = max(
    0, int(os.environ.get("GET_BATCHES_STALL_MS", "30000"))
)
GET_BATCHES_LIVE_POLL_STALE_MS = max(
    0, int(os.environ.get("GET_BATCHES_LIVE_POLL_STALE_MS", "30000"))
)
# Background leftover feeder. get-batches only peeks the mailbox;
# this thread claims leftovers so idle pollers do not stampede the lock.
GET_BATCHES_FEEDER_MS = max(
    50, int(os.environ.get("GET_BATCHES_FEEDER_MS", "250"))
)
GET_BATCHES_FEEDER_HUNGRY_MS = max(
    1_000, int(os.environ.get("GET_BATCHES_FEEDER_HUNGRY_MS", "15000"))
)


def should_shed_get_batches_poll(
    *,
    inflight: int,
    max_inflight: int,
    assigned_count: int,
    idle_extra: int | None = None,
    hard_inflight: int | None = None,
    last_assign_ms: int | None = None,
    slow_assign_ms: int | None = None,
) -> bool:
    """True when this poll may skip new assignment and return current work only.

    Busy slaves shed at max_inflight. Idle slaves keep assign slots so
    leftovers still get claimed — unless inflight hits hard_inflight, or the
    last assign was already slow. Those two are the hang circuit breaker.
    """
    del idle_extra
    hard = int(hard_inflight or 0)
    if hard > 0 and int(inflight or 0) >= hard:
        return True
    slow = int(slow_assign_ms or 0)
    if slow > 0 and int(last_assign_ms or 0) >= slow:
        return int(inflight or 0) >= max(1, int(max_inflight or 1))
    if int(assigned_count or 0) <= 0:
        return False
    return int(inflight or 0) >= max(1, int(max_inflight or 1))


def get_batches_assign_over_deadline(
    *,
    started_mono: float,
    now_mono: float,
    deadline_ms: int,
) -> bool:
    if int(deadline_ms or 0) <= 0:
        return False
    return (float(now_mono) - float(started_mono)) * 1000.0 >= float(deadline_ms)


def get_batches_watchdog_should_exit(
    *,
    oldest_start_mono: float | None,
    now_mono: float,
    watchdog_ms: int,
    inflight: int,
) -> bool:
    if int(watchdog_ms or 0) <= 0:
        return False
    if int(inflight or 0) <= 0 or oldest_start_mono is None:
        return False
    return (float(now_mono) - float(oldest_start_mono)) * 1000.0 >= float(
        watchdog_ms
    )


def get_batches_stall_should_exit(
    *,
    last_mailbox_ok_mono: float | None,
    now_mono: float,
    stall_ms: int,
    inflight: int,
    newest_poll_seen_ms: int | None = None,
    now_ms: int = 0,
    live_poll_stale_ms: int = 0,
    had_live_pollers: bool = False,
    last_assign_ms: int | None = None,
    slow_assign_ms: int | None = None,
) -> bool:
    """True when the fleet looks wedged without a single 25s held poll.

    last_assign high + no fresh mailbox, or every previously-live poller
    went stale while handlers are still inflight.
    """
    if int(stall_ms or 0) <= 0:
        return False
    inflight_n = int(inflight or 0)
    assign_slow = (
        int(slow_assign_ms or 0) > 0
        and int(last_assign_ms or 0) >= int(slow_assign_ms or 0)
    )
    mailbox_stale = False
    if last_mailbox_ok_mono is not None:
        mailbox_age_ms = (float(now_mono) - float(last_mailbox_ok_mono)) * 1000.0
        mailbox_stale = mailbox_age_ms >= float(stall_ms) and (
            inflight_n > 0 or assign_slow
        )
    pollers_stale = (
        bool(had_live_pollers)
        and newest_poll_seen_ms is not None
        and int(live_poll_stale_ms or 0) > 0
        and (int(now_ms) - int(newest_poll_seen_ms)) >= int(live_poll_stale_ms)
        and inflight_n > 0
    )
    return mailbox_stale or pollers_stale


def note_poll_seen(seen: Dict[str, int], slave_name: str, now_ms: int) -> None:
    if not slave_name:
        return
    seen[str(slave_name)] = int(now_ms)


def newest_poll_seen_ms(seen: Optional[Dict[str, int]]) -> Optional[int]:
    if not seen:
        return None
    return max(int(v) for v in seen.values())


def feed_leftovers_one_pass(
    rows,
    hungry: List[dict],
    *,
    now: float,
    takeable_bids_by_slave: Optional[Dict[str, Set[str]]] = None,
    proofs: bool = False,
    may_take_proof=None,
) -> List[dict]:
    """Claim unassigned batches into empty seats with one leftover pass.

    hungry items: {name, seats, algo_re, workers, booked}. Mutates claimed rows.
    """
    waiting = [
        {
            "name": str(item.get("name") or ""),
            "seats": max(0, int(item.get("seats") or 0)),
            "algo_re": item.get("algo_re") or "",
            "workers": int(item.get("workers") or 0),
            "booked": int(item.get("booked") or 0),
        }
        for item in (hungry or [])
        if str(item.get("name") or "") and int(item.get("seats") or 0) > 0
    ]
    if not waiting or not rows:
        return []
    claimed: List[dict] = []
    cursor = 0
    for row in rows:
        if row.get("end_time") is not None or row.get("slave"):
            continue
        batch = row.get("batch") or {}
        is_proof = batch.get("sampled_nonces") is not None
        if bool(proofs) != bool(is_proof):
            continue
        bid = str(batch.get("benchmark_id") or "")
        settings = batch.get("settings") or {}
        algo = settings.get("algorithm_id") or ""
        if not bid or not algo:
            continue
        n = len(waiting)
        picked = None
        for offset in range(n):
            item = waiting[(cursor + offset) % n]
            if item["seats"] <= 0:
                continue
            if item["algo_re"] and not re.match(item["algo_re"], algo):
                continue
            allowed = takeable_bids_by_slave.get(item["name"]) if takeable_bids_by_slave else None
            if allowed is not None and bid not in allowed:
                continue
            if proofs and may_take_proof is not None:
                try:
                    batch_idx = int(batch.get("batch_idx"))
                except (TypeError, ValueError):
                    continue
                if not may_take_proof(item["name"], bid, batch_idx):
                    continue
            if int(item.get("workers") or 0) > 0 and not is_proof:
                rem = batch_remaining_nonces(batch)
                booked = int(item.get("booked") or 0)
                n_workers = int(item.get("workers") or 0)
                hole = cpu_worker_hole(n_workers, booked)
                if rem <= 0:
                    rem = hole + 1 if booked > 0 else 0
                if rem > 0 and cpu_batch_lanes(rem, n_workers) > hole:
                    continue
            picked = item
            cursor = (cursor + offset + 1) % n
            break
        if picked is None:
            continue
        picked["seats"] -= 1
        if int(picked.get("workers") or 0) > 0 and not is_proof:
            picked["booked"] = int(picked.get("booked") or 0) + cpu_batch_lanes(
                batch_remaining_nonces(batch),
                int(picked.get("workers") or 0),
            )
        row["slave"] = picked["name"]
        row["start_time"] = now
        row["num_attempts"] = int(row.get("num_attempts") or 0) + 1
        claimed.append(
            {
                "slave": picked["name"],
                "benchmark_id": bid,
                "batch_idx": batch.get("batch_idx"),
                "num_attempts": row["num_attempts"],
                "is_proof": is_proof,
                "start_time": now,
            }
        )
        waiting = [item for item in waiting if item["seats"] > 0]
        if not waiting:
            break
    return claimed


def owner_idle_unlocks_sticky(
    active_count: int | None,
    owner_working: bool | None = None,
) -> bool:
    """Preferred owners who are not actually working must not warehouse leftovers.

    Master assigned-count alone is not enough: telem-idle boxes still hold
    leftover rows in memory, look 'busy', and lock the rest of the fleet out.
    """
    if owner_working is False:
        return True
    return int(active_count or 0) <= 0


def seat_per_bench_cap(*, max_concurrent: int = 1, configured: int = 0) -> int:
    """How many roots of one job this box may hold. Empty seats, not spray=1."""
    seats = max(1, int(max_concurrent or 1))
    if int(configured or 0) >= 1:
        return max(1, min(int(configured), seats))
    return seats


def ready_phase_key(batch_id, *, is_proof: bool) -> str:
    """Root and proof share benchmark_id_idx. Ready must be per phase."""
    return f"{'proof' if is_proof else 'root'}:{batch_id}"


def drop_ready_ghost_rows(batches, ready_ids, *, now_ms):
    """Drop in-memory rows for the same phase already submitted.

    Fast get-batches is memory-only. A finished *root* can sit assigned here
    while SQL/ops shows a different live root. A finished root must not drop
    the proof that reuses the same id — that parked the fleet in COMPUTING PROOF.

    Unassigned pending rows are not ghosts. A failed submit used to retire
    the id, then this drop hid the last leftover forever (job 92f771d1 batch 106).
    """
    ready = set(ready_ids or ())
    if not ready:
        return list(batches), []
    keep = []
    dropped = []
    for row in batches:
        batch = row.get("batch") or {}
        batch_id = str(batch.get("id") or "")
        is_proof = batch.get("sampled_nonces") is not None
        key = ready_phase_key(batch_id, is_proof=is_proof) if batch_id else ""
        if key and key in ready:
            if not row.get("slave"):
                keep.append(row)
                continue
            row["end_time"] = now_ms
            row["slave"] = None
            dropped.append(key)
            continue
        keep.append(row)
    return keep, dropped


def forget_ready_marks_for_pending(ready_ids, batches):
    """SQL-pending rows are not ready. Drop stale retire marks.

    Error retry releases the row in SQL then used to add the id to the ready
    set. run() reloads the leftover, ghost-drop removes it, and no slave
    ever sees it again.
    """
    ready = set(ready_ids or ())
    forgotten = []
    for row in batches or ():
        batch = row.get("batch") or {}
        batch_id = str(batch.get("id") or "")
        if not batch_id:
            continue
        is_proof = batch.get("sampled_nonces") is not None
        key = ready_phase_key(batch_id, is_proof=is_proof)
        if key in ready:
            ready.discard(key)
            forgotten.append(key)
    return ready, forgotten


def assigned_root_reclaimable(
    *,
    is_proof: bool = False,
    owner_active: int | None = None,
    owner_working: bool | None = None,
    unassigned_on_job: int = 0,
    assigned_age_ms: int = 0,
    owner_other_roots: int = 0,
    last_leftover_steal_ms: int = 10 * 60 * 1000,
    remaining_nonces: int = 0,
    fat_min_nonces: int = 16,
    fat_reclaim_ms: int = 180_000,
) -> bool:
    """True when an assigned root should be leftover for the next empty seat.

    Proofs stay with the artifact owner. Telem-idle is not a steal signal
    while this owner still has assigned roots. 32-thread box and packer boxes report
    idle (Last Idle 1s) at ~0.95 load while tig-runtime is mid-nonce.
    Stealing those roots makes the slave STOP the batch and waste the hour.

    A last leftover may be stolen after grace only when the owner is empty
    or telem-idle with only this leftover. Do not steal from a working box
    that is packing other live roots. Dark reclaim still frees abandoned
    work when the owner is offline.
    """
    if is_proof:
        return False
    booked = None
    if owner_active is not None:
        try:
            booked = int(owner_active)
        except (TypeError, ValueError):
            booked = None
    if leftover_finishes_job(unassigned_on_job, already_assigned=True):
        steal_after = max(0, int(last_leftover_steal_ms or 0))
        if steal_after <= 0 or int(assigned_age_ms or 0) < steal_after:
            return False
        # Working packers/32-thread boxes keep live leftovers. The old "warehousing"
        # steal stopped 32-nonce SAT mid-run after 10 minutes.
        if owner_working is True:
            return False
        if booked is not None and booked > 1:
            return False
        if booked is not None and booked <= 0:
            return True
        if owner_working is False:
            return True
        return False
    # Telem-idle steal only when our books show no assigned work.
    idle = False
    if booked is not None and booked <= 0:
        idle = True
    elif booked is None and owner_working is False:
        idle = True
    if not idle:
        return False
    try:
        rem = int(remaining_nonces or 0)
    except (TypeError, ValueError):
        rem = 0
    try:
        fat_floor = max(1, int(fat_min_nonces or 16))
    except (TypeError, ValueError):
        fat_floor = 16
    try:
        grace = max(0, int(fat_reclaim_ms or 0))
    except (TypeError, ValueError):
        grace = 180_000
    fat = rem <= 0 or rem >= fat_floor
    if fat and int(assigned_age_ms or 0) < grace:
        return False
    return True


def reclaim_idle_assigned_roots(
    rows,
    *,
    now_ms: int,
    working_by_slave=None,
    unassigned_by_bid=None,
):
    """Unassign roots whose owner is telem-idle so the leftover pass can take them.

    Mutates ``rows`` in place (clears slave/start_time). Proofs stay. The last
    leftover keeps the 10-minute steal grace from assigned_root_reclaimable.
    Returns dicts with the previous owner for SQL.
    """
    working = working_by_slave or {}
    unassigned = dict(unassigned_by_bid or {})
    active: Dict[str, int] = {}
    for row in rows or []:
        if row.get("end_time") is not None:
            continue
        owner = row.get("slave")
        if not owner:
            continue
        batch = row.get("batch") or {}
        if batch.get("sampled_nonces") is not None:
            continue
        key = str(owner)
        active[key] = active.get(key, 0) + 1
    released = []
    for row in rows or []:
        if row.get("end_time") is not None or not row.get("slave"):
            continue
        batch = row.get("batch") or {}
        if batch.get("sampled_nonces") is not None:
            continue
        bid = str(batch.get("benchmark_id") or "")
        owner = str(row.get("slave"))
        try:
            age = int(now_ms) - int(row.get("start_time") or 0)
        except (TypeError, ValueError):
            age = 0
        owner_n = int(active.get(owner) or 0)
        try:
            rem = int(batch.get("num_nonces") or 0)
        except (TypeError, ValueError):
            rem = 0
        if not assigned_root_reclaimable(
            is_proof=False,
            owner_active=owner_n,
            owner_working=working.get(owner),
            unassigned_on_job=int(unassigned.get(bid) or 0),
            assigned_age_ms=age,
            owner_other_roots=max(0, owner_n - 1),
            remaining_nonces=rem,
        ):
            continue
        released.append({
            "slave": owner,
            "benchmark_id": batch.get("benchmark_id"),
            "batch_idx": batch.get("batch_idx"),
        })
        row["slave"] = None
        row["start_time"] = None
        active[owner] = max(0, owner_n - 1)
        if bid:
            unassigned[bid] = int(unassigned.get(bid) or 0) + 1
    return released


def batch_remaining_nonces(batch: Optional[dict] = None) -> int:
    try:
        return max(0, int((batch or {}).get("num_nonces") or 0))
    except (TypeError, ValueError):
        return 0


def poller_worker_count(telemetry: Optional[dict] = None, *, is_gpu: bool = False) -> int:
    try:
        n = int((telemetry or {}).get("num_workers") or 0)
    except (TypeError, ValueError):
        n = 0
    if n >= 1:
        return n
    return 1 if is_gpu else 25


def cpu_lane_count(telemetry: Optional[dict] = None) -> int:
    """Runnable CPU lanes for pack-fit. Prefer telem cores, then workers.

    32 cores may hold 32, 16+16, 24+8, 8+8+16 — any mix that sums to
    cores. Missing telem is 0 so hole-fit does not invent a 25-lane box.
    """
    telem = telemetry or {}
    for key in ("cores", "num_workers"):
        try:
            n = int(telem.get(key) or 0)
        except (TypeError, ValueError):
            n = 0
        if n >= 1:
            return n
    return 0


def booked_cpu_nonces(rows) -> int:
    """Sum remaining nonces on assigned batches (roots and proofs)."""
    total = 0
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        batch = row.get("batch") if "batch" in row else row
        if not isinstance(batch, dict):
            continue
        total += batch_remaining_nonces(batch)
    return total


def _batch_row(row) -> dict:
    if not isinstance(row, dict):
        return {}
    batch = row.get("batch") if "batch" in row else row
    return batch if isinstance(batch, dict) else {}


def _batch_report_id(batch: dict) -> str:
    key = str(batch.get("id") or "")
    if key:
        return key
    benchmark_id = str(batch.get("benchmark_id") or "")
    idx = batch.get("batch_idx")
    if benchmark_id and idx is not None:
        return f"{benchmark_id}_{idx}"
    return ""


def _parse_cpu_batch_report(raw) -> Dict[str, Dict[str, int]]:
    """Slave batches field: id:live:queued:num_nonces joined by ';'."""
    out: Dict[str, Dict[str, int]] = {}
    for part in str(raw or "").split(";"):
        piece = part.strip()
        if not piece:
            continue
        fields = piece.rsplit(":", 3)
        if len(fields) != 4 or not fields[0]:
            continue
        try:
            live = int(fields[1])
            queued = int(fields[2])
            num_nonces = int(fields[3])
        except (TypeError, ValueError):
            continue
        out[fields[0]] = {
            "live": max(0, live),
            "queued": max(0, queued),
            "num_nonces": max(0, num_nonces),
        }
    return out


def cpu_pack_booked(rows, telemetry=None, workers: int = 0) -> int:
    """Lanes already taken, from live slave telemetry when the slave sent it.

    A 32-nonce batch with 15 nonces still running books 15, so a 16-nonce
    batch can use the idle threads. Queued nonces count: they take the next
    free worker. Assigned batches missing from the report have not started
    and book a full set of lanes on top. No report keeps the original nonce
    total, which treats the box as full for the whole life of the batch.
    """
    nominal = booked_cpu_nonces(rows)
    report = _parse_cpu_batch_report((telemetry or {}).get("batches"))
    if not report:
        return nominal
    running = (telemetry or {}).get("workers_running")
    try:
        running_n = int(running) if running is not None else None
    except (TypeError, ValueError):
        running_n = None
    live_sum = 0
    queued = 0
    for row in report.values():
        live_sum += int(row["live"])
        queued += int(row["queued"])
    if running_n is None:
        occupied = live_sum + queued
    else:
        occupied = max(0, running_n, live_sum) + queued
    try:
        n_workers = int(workers or 0)
    except (TypeError, ValueError):
        n_workers = 0
    extra = 0
    for row in rows or []:
        batch = _batch_row(row)
        if not batch:
            continue
        if _batch_report_id(batch) in report:
            continue
        rem = batch_remaining_nonces(batch)
        extra += cpu_batch_lanes(rem, n_workers) if n_workers > 0 else rem
    return occupied + extra


def cpu_worker_hole(workers: int = 0, booked: int = 0) -> int:
    return max(0, int(workers or 0) - int(booked or 0))


def cpu_batch_lanes(remaining_nonces: int = 0, workers: int = 0) -> int:
    """Concurrent CPU lanes a leftover occupies right now.

    Knapsack@256 is eight waves of 32 on a 32-core box, not 256 processes.
    Pack-fit must use this or empty 32-thread boxes refuse every 256-nonce root.
    """
    rem = max(0, int(remaining_nonces or 0))
    n = max(0, int(workers or 0))
    if rem <= 0:
        return 0
    if n <= 0:
        return rem
    return min(rem, n)


def cpu_pack_candidate_ok(
    *,
    is_proof: bool = False,
    is_gpu: bool = False,
    remaining_nonces: int = 0,
    workers: int = 0,
    booked: int = 0,
) -> bool:
    """True when this root still fits unused CPU lanes (telem cores).

    Concurrent demand is min(nonces, cores): 256 on an empty 32-core is
    32 lanes. 32+0, 16+16, 24+8 are fine. 32+8 and 256+16 are not.
    GPU and proofs skip. workers<=0 means no telem — do not block a first batch.
    """
    if is_gpu or is_proof:
        return True
    try:
        n_workers = int(workers or 0)
    except (TypeError, ValueError):
        n_workers = 0
    if n_workers <= 0:
        return True
    rem = int(remaining_nonces or 0)
    hole = cpu_worker_hole(n_workers, booked)
    if rem <= 0:
        # Missing nonce count: only allow on an empty box.
        return int(booked or 0) <= 0
    return cpu_batch_lanes(rem, n_workers) <= hole


def leftover_feeds_box(
    *,
    remaining_nonces: int = 0,
    unassigned_on_job: int = 0,
    workers: int = 1,
    empty_seats: int = 1,
) -> bool:
    """True when this leftover can keep the box's workers busy.

    One fat batch is enough. A pile of sibling leftovers can feed an XL
    even when each batch is smaller than 190 workers.
    """
    if int(remaining_nonces or 0) >= max(1, int(workers or 1)):
        return True
    seats = max(1, int(empty_seats or 1))
    if seats <= 1:
        return False
    return int(unassigned_on_job or 0) >= seats


def leftover_is_crumb(
    *,
    remaining_nonces: int = 0,
    unassigned_on_job: int = 0,
    workers: int = 1,
    empty_seats: int = 1,
) -> bool:
    return not leftover_feeds_box(
        remaining_nonces=remaining_nonces,
        unassigned_on_job=unassigned_on_job,
        workers=workers,
        empty_seats=empty_seats,
    )


def slave_holds_last_leftover(assigned, last_leftover_bids) -> bool:
    """True when this box already owns the last root of some job."""
    bids = last_leftover_bids or set()
    if not bids:
        return False
    for row in assigned or []:
        if not isinstance(row, dict):
            continue
        batch = row.get("batch") if "batch" in row else row
        if not isinstance(batch, dict):
            continue
        if batch.get("sampled_nonces") is not None:
            continue
        bid = str(batch.get("benchmark_id") or "")
        if bid and bid in bids:
            return True
    return False


def cpu_pack_seats_open(
    *,
    poller_is_gpu: bool = False,
    empty_seats: int = 0,
    max_concurrent: int = 1,
) -> bool:
    """True when a multi-seat CPU box still has room to pack leftovers.

    S/M with a pack seat (max_concurrent=2) are True so a 16-nonce 32-thread box
    can take another leftover. GPU stays False so leftover-hold / prefetch
    seats are unchanged.
    """
    if poller_is_gpu:
        return False
    try:
        return int(max_concurrent or 1) > 1 and int(empty_seats or 0) > 0
    except (TypeError, ValueError):
        return False


def should_skip_foreign_root_for_last_leftover(
    *,
    holds_last_leftover: bool = False,
    candidate_is_last_leftover: bool = False,
    is_proof: bool = False,
    empty_seats: int = 0,
    max_concurrent: int = 1,
    poller_is_gpu: bool = False,
) -> bool:
    """Finish the last leftover before taking knapsack / other mid-job roots.

    1-seat boxes stay parked on that crumb. Pack-seat S/M and L/XL with
    spare seats may take another leftover. Proofs and another job's last
    leftover may still join.
    """
    if is_proof or candidate_is_last_leftover:
        return False
    if cpu_pack_seats_open(
        poller_is_gpu=poller_is_gpu,
        empty_seats=empty_seats,
        max_concurrent=max_concurrent,
    ):
        return False
    return bool(holds_last_leftover)


def leftover_finishes_job(unassigned_on_job: int, already_assigned: bool = False) -> bool:
    """True when this leftover is the last root that can finish the job.

    Unassigned last leftover: unassigned root count is 1.
    Already-assigned last leftover: unassigned root count is 0.
    """
    leftover = max(0, int(unassigned_on_job or 0))
    if already_assigned:
        return leftover <= 0
    return leftover == 1


def leftover_finish_bids(
    unassigned_by_bid: Optional[dict] = None,
    unfinished_by_bid: Optional[dict] = None,
) -> set:
    """Jobs whose last leftover must stay assigned until the root is ready.

    Unassigned last leftover: unassigned count is 1.
    Assigned last leftover: unfinished count is 1 (unassigned is 0).
    """
    bids = {
        str(bid)
        for bid, n_unassigned in (unassigned_by_bid or {}).items()
        if leftover_finishes_job(n_unassigned, already_assigned=False)
    }
    for bid, n_unfinished in (unfinished_by_bid or {}).items():
        if int(n_unfinished or 0) == 1:
            bids.add(str(bid))
    return bids


def leftover_takeable_by_poller(
    bid: str,
    *,
    slave_name: str = "",
    root_affinity: Optional[dict] = None,
    overflow_benchmark_ids: Optional[set] = None,
    unassigned_on_job: int = 0,
    preferred_online: bool | None = None,
    preferred_releases: bool | None = None,
    preferred_at_cap: bool = False,
    poller_idle: bool = False,
    poller_is_gpu: bool = False,
    poller_empty_seats: int = 0,
    poller_max_concurrent: int = 1,
) -> bool:
    """CPU leftovers are takeable whenever this poller has a free seat.

    GPU still stays sticky unless the card is idle, the owner is dark, or
    the owner is at cap. Last leftover on GPU stays takeable so a job can
    finish.
    """
    if leftover_finishes_job(unassigned_on_job, already_assigned=False):
        return True
    if poller_idle:
        return True
    if not poller_is_gpu and int(poller_empty_seats or 0) > 0:
        return True
    if cpu_pack_seats_open(
        poller_is_gpu=poller_is_gpu,
        empty_seats=poller_empty_seats,
        max_concurrent=poller_max_concurrent,
    ):
        return True
    if preferred_at_cap:
        return True
    key = str(bid or "")
    if not key:
        return False
    preferred = (root_affinity or {}).get(key)
    if not preferred or preferred == slave_name:
        return True
    if preferred_online is False or preferred_releases is True:
        return True
    overflow = overflow_benchmark_ids or set()
    return key in overflow or bid in overflow


def leftover_job_profile(batch: Optional[dict] = None) -> str:
    """cpu or gpu from leftover batch metadata. Missing algo defaults cpu."""
    batch = batch or {}
    chal = str(batch.get("challenge") or "")
    if chal in {"vector_search", "hypergraph", "neuralnet_optimizer"}:
        return "gpu"
    algo = str((batch.get("settings") or {}).get("algorithm_id") or "")
    if str(algo)[:4] in ("c004", "c005", "c006"):
        return "gpu"
    return "cpu"


def leftover_profiles_by_bid(rows) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for row in rows or []:
        batch = (row or {}).get("batch") or {}
        bid = str(batch.get("benchmark_id") or "")
        if bid:
            out[bid] = leftover_job_profile(batch)
    return out


def should_skip_crumb_for_empty_seat(
    *,
    is_proof: bool = False,
    remaining_nonces: int = 0,
    unassigned_on_job: int = 0,
    workers: int = 1,
    empty_seats: int = 1,
    poller_assigned: int = 0,
    taking_this_poll: int = 0,
    has_fat_claimable: bool = False,
    sticky_own: bool = False,
) -> bool:
    """Crumbs must not take the only seat when fat leftovers exist.

    Sticky finish of scraps is only allowed when the box has more than
    one seat. A 32-thread box's only seat must not stay on 12 nonces — unless
    that crumb is the last leftover and finishes the job.
    """
    if is_proof:
        return False
    if leftover_finishes_job(unassigned_on_job, already_assigned=False):
        return False
    if sticky_own and int(empty_seats or 1) > 1:
        return False
    if int(poller_assigned or 0) + int(taking_this_poll or 0) > 0:
        return False
    if not has_fat_claimable:
        return False
    return leftover_is_crumb(
        remaining_nonces=remaining_nonces,
        unassigned_on_job=unassigned_on_job,
        workers=workers,
        empty_seats=empty_seats,
    )


def assigned_crumb_should_release(
    *,
    is_proof: bool = False,
    remaining_nonces: int = 0,
    unassigned_on_job: int = 0,
    workers: int = 1,
    empty_seats: int = 1,
    has_fat_claimable: bool = False,
) -> bool:
    """Drop an already-assigned crumb so this poll can take fat work.

    Never drop the last leftover — that is the root that finishes the job.
    """
    if is_proof or not has_fat_claimable:
        return False
    if int(empty_seats or 1) > 1:
        return False
    if leftover_finishes_job(unassigned_on_job, already_assigned=True):
        return False
    return leftover_is_crumb(
        remaining_nonces=remaining_nonces,
        unassigned_on_job=unassigned_on_job,
        workers=workers,
        empty_seats=empty_seats,
    )


def split_assigned_crumbs(
    kept,
    *,
    workers: int = 1,
    max_concurrent: int = 1,
    unassigned_by_bid: Optional[dict] = None,
    leftover_nonces_by_bid: Optional[dict] = None,
    has_fat_claimable: bool = False,
) -> tuple:
    """Move assigned crumbs out of kept when fat leftovers exist."""
    keep = []
    drop = []
    leftovers = leftover_nonces_by_bid or {}
    unassigned = unassigned_by_bid or {}
    seats = max(1, int(max_concurrent or 1))
    for row in kept or []:
        batch = (row or {}).get("batch") or {}
        bid = str(batch.get("benchmark_id") or "")
        if assigned_crumb_should_release(
            is_proof=batch.get("sampled_nonces") is not None,
            remaining_nonces=batch_remaining_nonces(batch),
            unassigned_on_job=int(unassigned.get(bid) or 0),
            workers=workers,
            empty_seats=seats,
            has_fat_claimable=has_fat_claimable,
        ):
            drop.append(row)
        else:
            keep.append(row)
    return keep, drop


def takeable_unassigned_by_bid(
    unassigned_by_bid: Optional[dict] = None,
    *,
    slave_name: str = "",
    root_affinity: Optional[dict] = None,
    overflow_benchmark_ids: Optional[set] = None,
    online_slaves: Optional[set] = None,
    active_by_slave: Optional[dict] = None,
    working_by_slave: Optional[dict] = None,
    preferred_at_cap: Optional[set] = None,
    poller_idle: bool = False,
    poller_is_gpu: bool = False,
    poller_empty_seats: int = 0,
    poller_max_concurrent: int = 1,
    bid_profile: Optional[dict] = None,
    poller_profile: str = "",
) -> Dict[str, int]:
    out: Dict[str, int] = {}
    at_cap_owners = preferred_at_cap or set()
    want_profile = str(poller_profile or "").strip()
    profiles = bid_profile or {}
    for bid, n_unassigned in (unassigned_by_bid or {}).items():
        if want_profile:
            profile = profiles.get(str(bid))
            if profile and profile != want_profile:
                continue
        preferred = (root_affinity or {}).get(str(bid))
        preferred_online = None
        preferred_releases = None
        if preferred and online_slaves is not None:
            preferred_online = preferred in online_slaves
        if preferred and (
            active_by_slave is not None or working_by_slave is not None
        ):
            preferred_releases = owner_idle_unlocks_sticky(
                (active_by_slave or {}).get(preferred),
                (working_by_slave or {}).get(preferred),
            )
        if leftover_takeable_by_poller(
            str(bid),
            slave_name=slave_name,
            root_affinity=root_affinity,
            overflow_benchmark_ids=overflow_benchmark_ids,
            unassigned_on_job=int(n_unassigned or 0),
            preferred_online=preferred_online,
            preferred_releases=preferred_releases,
            preferred_at_cap=bool(preferred and preferred in at_cap_owners),
            poller_idle=poller_idle,
            poller_is_gpu=poller_is_gpu,
            poller_empty_seats=poller_empty_seats,
            poller_max_concurrent=poller_max_concurrent,
        ):
            out[str(bid)] = int(n_unassigned or 0)
    return out


def claimable_has_fat_leftover(
    *,
    unassigned_by_bid: Optional[dict] = None,
    leftover_nonces_by_bid: Optional[dict] = None,
    workers: int = 1,
    empty_seats: int = 1,
) -> bool:
    leftovers = leftover_nonces_by_bid or {}
    for bid, n_unassigned in (unassigned_by_bid or {}).items():
        if leftover_feeds_box(
            remaining_nonces=int(leftovers.get(bid) or leftovers.get(str(bid)) or 0),
            unassigned_on_job=int(n_unassigned or 0),
            workers=workers,
            empty_seats=empty_seats,
        ):
            return True
    return False


def feed_leftover_rank(
    *,
    unassigned_on_job: int = 0,
    remaining_nonces: int = 0,
    original_idx: int = 0,
    sticky_own: bool = False,
    is_proof: bool = False,
) -> tuple:
    """Lower is better. Finish last leftovers first, then proofs, then own, then fattest."""
    if leftover_finishes_job(unassigned_on_job, already_assigned=False):
        return (0, 0 if sticky_own else 1, 0, int(original_idx))
    if is_proof:
        return (1, 0, 0, int(original_idx))
    if sticky_own:
        return (2, 0, 0, int(original_idx))
    return (
        3,
        -max(0, int(unassigned_on_job or 0)),
        -max(0, int(remaining_nonces or 0)),
        int(original_idx),
    )


def same_job_fill_allows(
    *,
    fill_bid: str = "",
    bid: str = "",
    sticky_own: bool = False,
    is_proof: bool = False,
    unassigned_on_job: int = 0,
    pack_cross_job: bool = False,
) -> bool:
    """Once this poll starts a fat job, stay on it.

    Last leftovers may still join so a finishing job is not left sitting.
    Packing a worker hole (16+16) may take a different job.
    """
    if is_proof or sticky_own or not fill_bid or pack_cross_job:
        return True
    if leftover_finishes_job(unassigned_on_job, already_assigned=False):
        return True
    return str(bid or "") == str(fill_bid or "")


def leftover_nonces_by_job(rows) -> Dict[str, int]:
    """Max remaining nonces among unassigned unfinished roots, per job."""
    out: Dict[str, int] = {}
    for row in rows or []:
        batch = (row or {}).get("batch") or {}
        if batch.get("sampled_nonces") is not None:
            continue
        if (row or {}).get("end_time") is not None:
            continue
        if (row or {}).get("slave") is not None:
            continue
        bid = str(batch.get("benchmark_id") or "")
        if not bid:
            continue
        n = batch_remaining_nonces(batch)
        if n > out.get(bid, 0):
            out[bid] = n
    return out


def unassigned_roots_by_job(rows) -> Dict[str, int]:
    """Unassigned unfinished root count per job."""
    out: Dict[str, int] = {}
    for row in rows or []:
        batch = (row or {}).get("batch") or {}
        if batch.get("sampled_nonces") is not None:
            continue
        if (row or {}).get("end_time") is not None:
            continue
        if (row or {}).get("slave") is not None:
            continue
        bid = str(batch.get("benchmark_id") or "")
        if bid:
            out[bid] = out.get(bid, 0) + 1
    return out


def unfinished_roots_by_job(rows) -> Dict[str, int]:
    """Unfinished root count per job, assigned or not."""
    out: Dict[str, int] = {}
    for row in rows or []:
        batch = (row or {}).get("batch") or {}
        if batch.get("sampled_nonces") is not None:
            continue
        if (row or {}).get("end_time") is not None:
            continue
        bid = str(batch.get("benchmark_id") or "")
        if bid:
            out[bid] = out.get(bid, 0) + 1
    return out


def pick_fill_bid(
    held_root_bids,
    unassigned_by_bid=None,
    leftover_nonces_by_bid=None,
    *,
    workers: int = 1,
    empty_seats: int = 1,
    has_fat_claimable: bool = False,
) -> str:
    """Stay on the held job that still has the most leftover work.

    Do not lock remaining empty seats onto a crumb when a fat leftover exists.
    """
    bids = [str(b) for b in (held_root_bids or []) if b]
    if not bids:
        return ""
    unassigned = unassigned_by_bid or {}
    nonces = leftover_nonces_by_bid or {}
    best = max(
        bids,
        key=lambda bid: (
            int(unassigned.get(bid) or 0),
            int(nonces.get(bid) or 0),
        ),
    )
    if leftover_finishes_job(int(unassigned.get(best) or 0), already_assigned=False):
        return best
    if has_fat_claimable and leftover_is_crumb(
        remaining_nonces=int(nonces.get(best) or 0),
        unassigned_on_job=int(unassigned.get(best) or 0),
        workers=workers,
        empty_seats=empty_seats,
    ):
        return ""
    return best


# When the sticky preferred owner is online but already at its adaptive cap,
# allow other live CPUs to take unassigned roots. Without this, pending root
# batches sit locked to a full owner while the rest of the fleet idles.
# (Proofs still require local artifacts — only roots overflow.)
STICKY_OVERFLOW_AT_CAP = os.environ.get("SLAVE_STICKY_OVERFLOW_AT_CAP", "true").lower() in (
    "1",
    "true",
    "yes",
    "on",
)
# If the sticky preferred owner is online but not working that job, unassigned
# leftovers can sit forever while they take other work (or sit idle). After this
# job age, allow other live CPUs to take those roots (proofs stay sticky).
# Independent of SLAVE_STICKY_OVERFLOW_AT_CAP — idle reclaim must still run when
# at-cap overflow is disabled.
STICKY_OVERFLOW_IDLE_MS = max(
    0, int(os.environ.get("SLAVE_STICKY_OVERFLOW_IDLE_MS", str(3 * 60 * 1000)))
)
# Faster unlock when the preferred owner has zero inflight batches anywhere
# (fully idle / between jobs). 0 disables the fast path.
STICKY_OVERFLOW_OWNER_IDLE_MS = max(
    0, int(os.environ.get("SLAVE_STICKY_OVERFLOW_OWNER_IDLE_MS", str(60 * 1000)))
)
# Roots kept exclusive to the sticky owner. Anything above this that the
# owner cannot absorb into remaining cap fans out to idle machines.
STICKY_LEFTOVER_KEEP = max(0, int(os.environ.get("SLAVE_STICKY_LEFTOVER_KEEP", "0")))


def _slave_work_profile(slave_name: str) -> str:
    name = str(slave_name or "")
    if name.startswith("pool-gpu-"):
        return "gpu"
    if name:
        return "cpu"
    return ""


def _is_c3_dispatcher_slave(slave_name: str) -> bool:
    """C3 is N cloud GPUs behind one name, not one local card."""
    name = str(slave_name or "")
    return "-c3-" in name or name.startswith("c3-slave-")


def gpu_assign_inflight_cap(
    proposed: int,
    *,
    workers=None,
    route_cap: int = 0,
    cfg=None,
    dispatcher: bool = False,
) -> int:
    """Hard ceiling for a local GPU: one running batch plus one prefetch.

    On a home card, ``workers`` / ``NUM_WORKERS`` are local nonce threads,
    not assign width. Advertising 4 workers used to warehouse 4 jobs on
    that serialized card.

    C3 is different: each worker is a separate cloud GPU job. Pass
    ``dispatcher=True`` so advertised workers are the assign width.

    Adaptive throughput/runtime caps used to warehouse 8-13 jobs.
    Callers must only apply this to ``pool-gpu-*``.
    """
    try:
        want = int(proposed or 0)
    except (TypeError, ValueError):
        want = 0
    if want <= 0:
        return 0
    if dispatcher:
        try:
            hard = int(workers or 0)
        except (TypeError, ValueError):
            hard = 0
        if hard < 1:
            hard = 2
        elif hard > 16:
            hard = 16
        return hard
    cfg = cfg or {}
    try:
        # Default 2 = one running + one prefetch so the card does not
        # go idle between batches. Cap at 2 regardless of advertised
        # worker count.
        per_card = int(cfg.get("gpu_inflight_per_worker", 2) or 2)
    except (TypeError, ValueError):
        per_card = 2
    if per_card < 1:
        per_card = 1
    elif per_card > 2:
        per_card = 2
    hard = per_card
    try:
        route = int(route_cap or 0)
    except (TypeError, ValueError):
        route = 0
    ceiling = hard if route <= 0 else min(hard, route)
    return min(want, ceiling)


def submit_ack(outcome: str, *, note: str | None = None) -> dict:
    """HTTP 200 body for root / proof / error submits.

    Slaves only check ``status_code == 200``. ``outcome`` lets monitors
    separate a new accept from an idempotent duplicate or stale ACK.
    """
    body = {"status": "OK", "outcome": outcome}
    if note:
        body["note"] = note
    return body


def _algorithm_is_cpu(algorithm_id: str) -> bool:
    return str(algorithm_id or "")[:4] not in ("c004", "c005", "c006")


def _is_proof_batch_row(row: dict) -> bool:
    batch = row.get("batch") or {}
    return batch.get("sampled_nonces") is not None


def select_kept_assigned_batches(
    assigned: list,
    max_concurrent: int,
    *,
    proof_priority: bool,
    max_roots_while_proofs: int,
    always_keep_root_benchmarks: Optional[Set[str]] = None,
) -> tuple[list, list]:
    """Prefer keeping proof batches when over capacity / proof-priority mode.

    Last leftovers / always_keep roots take seats first so a 1-seat box
    cannot drop the last root of a job to keep a proof.

    Returns (kept, excess).
    """
    if max_concurrent < 0:
        max_concurrent = 0
    keep_bids = always_keep_root_benchmarks or set()
    proofs = [b for b in assigned if _is_proof_batch_row(b)]
    roots = [b for b in assigned if not _is_proof_batch_row(b)]
    finish_roots = [b for b in roots if b["batch"]["benchmark_id"] in keep_bids]
    other_roots = [b for b in roots if b["batch"]["benchmark_id"] not in keep_bids]
    kept_finish = finish_roots[:max_concurrent]
    room = max(0, max_concurrent - len(kept_finish))
    kept_proofs = proofs[:room]
    room_after_proofs = max(0, room - len(kept_proofs))
    # Apply even with no proof batches yet (awaiting sampling / merkle ready).
    if proof_priority:
        root_budget = min(room_after_proofs, max(0, int(max_roots_while_proofs)))
    else:
        root_budget = room_after_proofs
    kept_roots = kept_finish + other_roots[:root_budget]
    kept = kept_proofs + kept_roots
    kept_ids = {
        (
            b["batch"]["benchmark_id"],
            b["batch"]["batch_idx"],
            "proof" if _is_proof_batch_row(b) else "root",
        )
        for b in kept
    }
    excess = [
        b
        for b in assigned
        if (
            b["batch"]["benchmark_id"],
            b["batch"]["batch_idx"],
            "proof" if _is_proof_batch_row(b) else "root",
        )
        not in kept_ids
    ]
    return kept, excess


def retain_started_cpu_excess(excess: list, *, is_cpu: bool) -> tuple[list, list]:
    """Keep already-started CPU batches; only requeue ones that never ran.

    Releasing in-flight S/M work dumped hundreds of leftover roots, froze
    CPU creates, and left slaves busy on jobs the master no longer owned.
    """
    if not is_cpu:
        return [], list(excess or [])
    keep = []
    drop = []
    for row in excess or []:
        if not isinstance(row, dict):
            drop.append(row)
            continue
        if row.get("start_time") is not None:
            keep.append(row)
        else:
            drop.append(row)
    return keep, drop


def select_gpu_kept_assigned(assigned: list, cap: int) -> tuple[list, list]:
    """Keep at most ``cap`` GPU mailbox rows. Running work stays.

    get-batches is mailbox-only, so the leftover feeder must shed extras
    that the clamp no longer wants. Prefer proofs and already-started
    roots; release not-started prefetch first.
    """
    try:
        keep_n = int(cap or 0)
    except (TypeError, ValueError):
        keep_n = 0
    rows = [row for row in (assigned or []) if isinstance(row, dict)]
    if keep_n <= 0:
        return [], rows
    if len(rows) <= keep_n:
        return rows, []
    proofs = [row for row in rows if _is_proof_batch_row(row)]
    roots = [row for row in rows if not _is_proof_batch_row(row)]
    started_proofs = [row for row in proofs if row.get("start_time") is not None]
    pending_proofs = [row for row in proofs if row.get("start_time") is None]
    started_roots = [row for row in roots if row.get("start_time") is not None]
    pending_roots = [row for row in roots if row.get("start_time") is None]
    ordered = started_proofs + started_roots + pending_proofs + pending_roots
    return ordered[:keep_n], ordered[keep_n:]


def _batch_retry_time(algorithm_id: str) -> int:
    """Return the retry timeout (ms) for a given algorithm_id.

    Falls back to the global time_before_batch_retry if no per-challenge
    override is set.  per_challenge_time_before_batch_retry is keyed by
    challenge prefix, e.g. {"c005": 2400000, "c004": 600000}.
    """
    challenge_id = algorithm_id.split("_")[0] if "_" in algorithm_id else algorithm_id
    overrides = CONFIG.get("per_challenge_time_before_batch_retry", {})
    return overrides.get(challenge_id, CONFIG["time_before_batch_retry"])


# Challenge retry stays long so slow-but-alive workers are not stolen mid-job.
# Dark reclaim separately frees root batches when the assignee stops heartbeating.
DARK_OWNER_RECLAIM_MS = max(
    0, int(os.environ.get("SLAVE_DARK_OWNER_RECLAIM_MS", str(3 * 60 * 1000)))
)
FAT_ROOT_MIN_NONCES = max(1, int(os.environ.get("SLAVE_FAT_ROOT_MIN_NONCES", "16")))
FAT_ROOT_RECLAIM_MS = max(0, int(os.environ.get("SLAVE_FAT_ROOT_RECLAIM_MS", "180000")))


def batch_owner_stealable(
    *,
    now_ms: int,
    slave: Optional[str],
    start_time: Optional[int],
    algorithm_id: str,
    online_slaves: Set[str],
    is_proof: bool,
    dark_reclaim_ms: int = DARK_OWNER_RECLAIM_MS,
    retry_ms: Optional[int] = None,
    owner_active: int | None = None,
    owner_working: bool | None = None,
    unassigned_on_job: int = 0,
    remaining_nonces: int = 0,
) -> bool:
    """True when an assigned batch may be given to another polling slave.

    Proofs are never dark-stolen (local artifacts). Roots may be reclaimed
    from a dark owner after dark_reclaim_ms even if challenge retry is hours.
    Online owners keep assigned roots even when telem says idle. Fat-root
    grace still applies when books show no assigned work.
    """
    if slave is None or start_time is None:
        return True
    age = int(now_ms) - int(start_time)
    other = 0
    if owner_active is not None:
        other = max(0, int(owner_active or 0) - 1)
    if assigned_root_reclaimable(
        is_proof=is_proof,
        owner_active=owner_active,
        owner_working=owner_working,
        unassigned_on_job=unassigned_on_job,
        assigned_age_ms=age,
        owner_other_roots=other,
        remaining_nonces=remaining_nonces,
        fat_min_nonces=FAT_ROOT_MIN_NONCES,
        fat_reclaim_ms=FAT_ROOT_RECLAIM_MS,
    ):
        return True
    effective_retry = (
        int(retry_ms)
        if retry_ms is not None
        else _batch_retry_time(algorithm_id)
    )
    if age > effective_retry:
        return True
    if is_proof or dark_reclaim_ms <= 0:
        return False
    if slave in (online_slaves or set()):
        return False
    return age > int(dark_reclaim_ms)


INFRASTRUCTURE_ERROR_PATTERNS = [
    "cannot open shared object file",
    "no such file or directory",
    "algorithm library",
    "downloading algorithm",
    "challenge container",
    "container not found",
    "permission denied",
    "docker",
    "mount",
]


def _is_container_missing_error(error: str) -> bool:
    """Reboot/compose race: challenge container is not in docker ps yet.

    The slave error text also contains 'docker-compose', so the generic
    'docker' infrastructure pattern must not win here.
    """
    text = (error or "").lower()
    return "challenge container" in text or "container not found" in text


def _is_infrastructure_error(error: str) -> bool:
    if _is_container_missing_error(error):
        return False
    text = (error or "").lower()
    return any(pattern in text for pattern in INFRASTRUCTURE_ERROR_PATTERNS)


def _is_cuda_driver_error(error: str) -> bool:
    """True for a GPU driver fault, not a bad solution."""
    text = (error or "").lower()
    return "cuda_error" in text or "drivererror" in text


def _batch_failure_stops_benchmark(error: str, num_attempts: int, max_attempts: int) -> bool:
    """CUDA faults must not stop the benchmark.

    A stopped benchmark with no proof still occupies a TIG unresolved slot
    for ~120 blocks. Enough of those freeze every new precommit, and the
    GPUs go idle because the stopped work is no longer claimable.
    """
    if _is_cuda_driver_error(error):
        return False
    return int(num_attempts or 0) >= int(max_attempts or 0)


def _slave_profile(slave_name: str) -> str:
    if slave_name.startswith("pool-gpu-") or slave_name.startswith("c3-slave-"):
        return "gpu"
    return "cpu"


def _slave_gpu_inflight(
    slave_name: str,
    active_by_slave: Dict[str, int],
    slaves_with_proof_work: Set[str],
) -> int:
    n = int((active_by_slave or {}).get(slave_name) or 0)
    if slave_name in (slaves_with_proof_work or set()):
        return max(n, 1)
    return n


class SlaveManager:
    def __init__(self):
        self.batches = []
        self.lock = Lock()
        self._slot_table_ready = False
        self._slave_seen_ready = False
        # Short TTL cache so sticky-overflow preferred-cap checks do not spam
        # adaptive-cap DEBUG logs / DB queries on every get-batches poll.
        self._adaptive_cap_cache: Dict[str, tuple[int, int]] = {}
        self._adaptive_cap_cache_ms = max(
            1_000,
            int(os.environ.get("SLAVE_ADAPTIVE_CAP_CACHE_MS", "15000")),
        )
        # Optional get-batches telemetry (Phase C) + load-shed cooldown per slave.
        self._slave_telemetry: Dict[str, dict] = {}
        self._telem_log_until: Dict[str, int] = {}
        self._cpu_load_shed_until: Dict[str, int] = {}
        # When idle+hot but last_idle_ms missing, track local idle-hot start.
        self._cpu_idle_hot_since: Dict[str, int] = {}
        # Idle+hot slaves that already used the cool-off escape this idle episode.
        self._cpu_idle_cool_escaped: Set[str] = set()
        # get-batches was running full slot sync/release/assign + affinity SQL on
        # EVERY poll. With dozens of idle slaves at 1Hz that saturates Postgres
        # and drives 40-60s latency / slave timeouts. Throttle + short TTL caches.
        self._slot_maint_lock = Lock()
        self._slot_maint_next_ms = 0
        self._slot_maint_interval_ms = max(
            250,
            int(os.environ.get("SLAVE_SLOT_MAINT_INTERVAL_MS", "5000")),
        )
        self._affinity_cache: Optional[tuple[Dict[str, str], int]] = None
        self._affinity_cache_ms = max(
            250,
            int(os.environ.get("SLAVE_AFFINITY_CACHE_MS", "5000")),
        )
        self._online_cache: Optional[tuple[Set[str], int]] = None
        self._online_cache_ms = max(
            250,
            int(os.environ.get("SLAVE_ONLINE_CACHE_MS", "5000")),
        )
        self._auth_cache: Dict[str, tuple[bool, int]] = {}
        self._auth_cache_ms = max(
            1_000,
            int(os.environ.get("SLAVE_AUTH_CACHE_MS", "30000")),
        )
        self._awaiting_proofs_cache: Dict[str, tuple[bool, int]] = {}
        self._awaiting_proofs_cache_ms = max(
            250,
            int(os.environ.get("SLAVE_AWAITING_PROOFS_CACHE_MS", "10000")),
        )
        self._finish_root_cache: Dict[str, tuple[Set[str], int]] = {}
        self._finish_root_cache_ms = max(
            250,
            int(os.environ.get("SLAVE_FINISH_ROOT_CACHE_MS", "15000")),
        )
        self._purge_touch_until: Dict[str, int] = {}
        self._purge_interval_ms = max(
            250,
            int(os.environ.get("SLAVE_PURGE_INTERVAL_MS", "10000")),
        )
        # Batch ids submitted this process. Fast get-batches never hits ready=
        # in Postgres, so these must not be re-listed as live work.
        self._ready_batch_ids: Set[str] = set()
        # Audit fetch requests (batch_audit kind='fetch', status='requested')
        # cached per slave so get-batches never queries for them per poll.
        self._audit_fetch_lock = Lock()
        self._audit_fetch_by_slave: Dict[str, List[dict]] = {}
        self._audit_fetch_refreshed_mono = 0.0
        self._get_batches_inflight = 0
        self._get_batches_inflight_lock = Lock()
        self._get_batches_max_inflight = GET_BATCHES_MAX_INFLIGHT
        self._get_batches_hard_inflight = GET_BATCHES_HARD_INFLIGHT
        self._get_batches_assign_deadline_ms = GET_BATCHES_ASSIGN_DEADLINE_MS
        self._get_batches_lock_wait_sec = GET_BATCHES_LOCK_WAIT_MS / 1000.0
        self._get_batches_slow_assign_ms = GET_BATCHES_SLOW_ASSIGN_MS
        self._get_batches_watchdog_ms = GET_BATCHES_WATCHDOG_MS
        self._get_batches_handler_deadline_ms = GET_BATCHES_HANDLER_DEADLINE_MS
        self._get_batches_stall_ms = GET_BATCHES_STALL_MS
        self._get_batches_live_poll_stale_ms = GET_BATCHES_LIVE_POLL_STALE_MS
        self._get_batches_feeder_sec = GET_BATCHES_FEEDER_MS / 1000.0
        self._get_batches_feeder_hungry_ms = GET_BATCHES_FEEDER_HUNGRY_MS
        self._get_batches_last_assign_ms = 0
        self._get_batches_last_mailbox_ok_mono: Optional[float] = None
        self._get_batches_had_live_pollers = False
        self._get_batches_start_seq = 0
        self._get_batches_starts: Dict[int, float] = {}
        self._poll_seen: Dict[str, int] = {}
        self._poll_seen_lock = Lock()
        self._fanout_cache: tuple[Set[str], float] | None = None
        self._fanout_log_until: Dict[str, float] = {}
        self._assign_sql_q: SimpleQueue = SimpleQueue()
        self._assign_sql_thread = Thread(
            target=self._assign_sql_loop,
            name="assign-sql",
            daemon=True,
        )
        self._assign_sql_thread.start()
        self._seen_sql_q: SimpleQueue = SimpleQueue()
        self._seen_sql_thread = Thread(
            target=self._seen_sql_loop,
            name="slave-seen-sql",
            daemon=True,
        )
        self._seen_sql_thread.start()
        self._get_batches_watchdog_thread = Thread(
            target=self._get_batches_watchdog_loop,
            name="get-batches-watchdog",
            daemon=True,
        )
        self._get_batches_watchdog_thread.start()
        self._leftover_feeder_thread = Thread(
            target=self._leftover_feeder_loop,
            name="leftover-feeder",
            daemon=True,
        )
        self._leftover_feeder_thread.start()
        self._assign_views_lock = Lock()
        self._assign_views = AssignViews()
        # Slot ID / starvation views — refreshed with slot maintenance only.
        self._slot_view_lock = Lock()
        self._slot_benchmark_ids_cache: Set[str] = set()
        self._starved_slot_benchmarks_cache: Dict[str, float] = {}
        self._slot_view_until_ms = 0
        self._slave_seen_touch_until: Dict[str, int] = {}
        self._slave_seen_touch_interval_ms = max(
            1_000,
            int(os.environ.get("SLAVE_SEEN_TOUCH_INTERVAL_MS", "10000")),
        )
        # Zombie/stuck root shed using live get-batches telemetry (throttled).
        self._zombie_shed_next_ms = 0
        self._zombie_shed_interval_ms = max(
            1_000,
            int(os.environ.get("SLAVE_ZOMBIE_SHED_INTERVAL_MS", "15000")),
        )
        self._zombie_telem_max_age_ms = max(
            5_000,
            int(os.environ.get("SLAVE_ZOMBIE_TELEM_MAX_AGE_MS", "120000")),
        )
        # Capability / job-meta used to refresh INSIDE self.lock on every
        # get-batches call — that serialized the whole fleet behind one heavy
        # GROUP BY. Cache fleet-wide and refresh outside the lock.
        self._cap_view_lock = Lock()
        self._cap_views_cache = {}
        self._job_meta_cache: Dict[str, dict] = {}
        self._cap_enabled_cache = False
        self._cap_view_until_ms = 0
        self._cap_view_cache_ms = max(
            500,
            int(os.environ.get("SLAVE_CAP_VIEW_CACHE_MS", "5000")),
        )
        self._artifact_cache: Dict[tuple, tuple[bool, int]] = {}
        self._artifact_cache_ms = max(
            500,
            int(os.environ.get("SLAVE_ARTIFACT_CACHE_MS", "15000")),
        )
        register_new_root_batch_sink(self.ingest_new_root_rows)

    def ingest_new_root_rows(self, rows) -> int:
        """Add newly created unassigned roots so the feeder sees them before run()."""
        incoming = list(rows or [])
        if not incoming:
            return 0
        acquired = self.lock.acquire(timeout=self._get_batches_lock_wait_sec)
        if not acquired:
            return 0
        added = 0
        try:
            have = set()
            for row in self.batches:
                batch = row.get("batch") or {}
                bid = batch.get("benchmark_id")
                bidx = batch.get("batch_idx")
                if bid is None or bidx is None:
                    continue
                if batch.get("sampled_nonces") is not None:
                    continue
                have.add((str(bid), int(bidx)))
            for row in incoming:
                batch = (row or {}).get("batch") or {}
                bid = batch.get("benchmark_id")
                bidx = batch.get("batch_idx")
                if bid is None or bidx is None:
                    continue
                key = (str(bid), int(bidx))
                if key in have:
                    continue
                self.batches.append(row)
                have.add(key)
                added += 1
        finally:
            self.lock.release()
        if added:
            logger.info("ingested %s new root row(s) into feeder memory", added)
        return added

    def _ensure_slave_seen_table(self):
        if self._slave_seen_ready:
            return
        ensure_slave_seen_table(get_db_conn().execute)
        self._slave_seen_ready = True

    def _touch_slave_seen(self, slave_name: str, now_ms: int, num_workers=None):
        # Heartbeats at 1Hz were a major write storm. Touch at most every N ms/slave.
        # Never SQL on the poll thread: a wedged pool used to hold every slave
        # for POSTGRES_POOL_WAIT_SEC and look like a dead fleet.
        until = int(self._slave_seen_touch_until.get(slave_name) or 0)
        if now_ms < until:
            return
        telem = self._slave_telemetry.get(slave_name) or {}
        if num_workers is None:
            try:
                num_workers = int(telem.get("num_workers") or 0) or None
            except (TypeError, ValueError):
                num_workers = None
        self._slave_seen_touch_until[slave_name] = now_ms + self._slave_seen_touch_interval_ms
        self._seen_sql_q.put(
            (
                slave_name,
                now_ms,
                num_workers,
                telem.get("state"),
                telem.get("active_batches"),
                telem.get("cores"),
            )
        )

    def _enqueue_assign_sql(self, updates) -> None:
        if not updates:
            return
        self._assign_sql_q.put(("assign", list(updates)))

    def _assign_sql_loop(self) -> None:
        while True:
            kind, *payload = self._assign_sql_q.get()
            batch = [(kind, payload)]
            while True:
                try:
                    nxt_kind, *nxt = self._assign_sql_q.get_nowait()
                    batch.append((nxt_kind, nxt))
                except Empty:
                    break
            assigns = []
            for item_kind, item in batch:
                if item_kind == "assign":
                    assigns.extend(item[0] or [])
            if assigns:
                try:
                    get_db_conn().execute_many(*assigns)
                except Exception:
                    logger.exception(
                        "background assign SQL failed (%s statements)",
                        len(assigns),
                    )

    def _seen_sql_loop(self) -> None:
        """Flush in-memory get-batches heartbeats. Never shares the assign queue."""
        while True:
            first = self._seen_sql_q.get()
            batch = [first]
            while True:
                try:
                    batch.append(self._seen_sql_q.get_nowait())
                except Empty:
                    break
            for touch in batch:
                try:
                    slave_name, now_ms, num_workers, state, active, cores = touch
                    self._ensure_slave_seen_table()
                    touch_slave_seen(
                        get_db_conn().execute,
                        slave_name,
                        now_ms,
                        num_workers=num_workers,
                        telem_state=state,
                        telem_active=active,
                        telem_cores=cores,
                    )
                except Exception as exc:
                    logger.warning(
                        "background slave-seen touch failed: %s", exc
                    )

    def _get_batches_watchdog_loop(self) -> None:
        while True:
            time.sleep(2.0)
            if int(self._get_batches_watchdog_ms or 0) <= 0:
                continue
            now_mono = time.monotonic()
            now_ms = int(time.time() * 1000)
            with self._get_batches_inflight_lock:
                starts = list(self._get_batches_starts.values())
                inflight = int(self._get_batches_inflight or 0)
                last_assign_ms = int(self._get_batches_last_assign_ms or 0)
                last_mailbox_ok = self._get_batches_last_mailbox_ok_mono
                had_live = bool(self._get_batches_had_live_pollers)
            oldest = min(starts) if starts else None
            with self._poll_seen_lock:
                newest_seen = newest_poll_seen_ms(self._poll_seen)
            if get_batches_watchdog_should_exit(
                oldest_start_mono=oldest,
                now_mono=now_mono,
                watchdog_ms=self._get_batches_watchdog_ms,
                inflight=inflight,
            ) or get_batches_stall_should_exit(
                last_mailbox_ok_mono=last_mailbox_ok,
                now_mono=now_mono,
                stall_ms=self._get_batches_stall_ms,
                inflight=inflight,
                newest_poll_seen_ms=newest_seen,
                now_ms=now_ms,
                live_poll_stale_ms=self._get_batches_live_poll_stale_ms,
                had_live_pollers=had_live,
                last_assign_ms=last_assign_ms,
                slow_assign_ms=self._get_batches_slow_assign_ms,
            ):
                age_ms = int((now_mono - oldest) * 1000) if oldest is not None else 0
                logger.critical(
                    "get-batches wedged inflight=%s oldest=%sms mailbox_age=%s "
                    "last_assign=%sms — exiting for docker restart",
                    inflight,
                    age_ms,
                    None
                    if last_mailbox_ok is None
                    else int((now_mono - last_mailbox_ok) * 1000),
                    last_assign_ms,
                )
                os._exit(1)

    def _online_slaves(self, now_ms: int, *, refresh: bool = False) -> Set[str]:
        cached = self._online_cache
        if not refresh:
            # Hot path: never block on SQL. Stale / empty online set is fine.
            return set(cached[0]) if cached is not None else set()
        try:
            self._ensure_slave_seen_table()
            slaves = fetch_online_slaves(get_db_conn().fetch_all, now_ms)
            self._online_cache = (set(slaves), now_ms + self._online_cache_ms)
            return set(slaves)
        except Exception as exc:
            logger.warning("online-slave refresh failed: %s", exc)
            if cached is not None:
                return set(cached[0])
            return set()

    def _affinity_from_memory(self) -> Dict[str, str]:
        scores: Dict[str, Dict[str, int]] = {}
        for row in self.batches:
            batch = row.get("batch") or {}
            slave = row.get("slave")
            bid = batch.get("benchmark_id")
            if not slave or not bid or row.get("end_time") is not None:
                continue
            if batch.get("sampled_nonces") is not None:
                continue
            scores.setdefault(str(bid), {})[str(slave)] = (
                scores.get(str(bid), {}).get(str(slave), 0) + 1
            )
        return {
            bid: owner
            for bid, slave_scores in scores.items()
            if (owner := preferred_root_slave(slave_scores))
        }

    def _root_affinity_map(self, *, refresh: bool = False) -> Dict[str, str]:
        """benchmark_id -> preferred root slave for sticky assignment.

        get-batches must pass refresh=False (cache / memory only). SQL refresh
        belongs in run() — a cache-miss stampede exhausted the Postgres pool.
        """
        if not STICKY_ROOTS_ENABLED:
            return {}
        now_ms = int(time.time() * 1000)
        cached = self._affinity_cache
        if cached is not None and not refresh:
            return dict(cached[0])
        if not refresh:
            return self._affinity_from_memory()
        try:
            rows = get_db_conn().fetch_all(
                """
                SELECT
                    benchmark_id,
                    slave,
                    COUNT(*) FILTER (WHERE ready = true) AS ready_n,
                    COUNT(*) FILTER (WHERE ready IS NULL AND slave IS NOT NULL) AS inflight_n
                FROM root_batch
                WHERE slave IS NOT NULL
                  AND (ready = true OR ready IS NULL)
                GROUP BY benchmark_id, slave
                """
            ) or []
        except Exception as exc:
            logger.warning("root-affinity refresh failed: %s", exc)
            if cached is not None:
                return dict(cached[0])
            return self._affinity_from_memory()
        scores: Dict[str, Dict[str, int]] = {}
        for row in rows:
            bid = row.get("benchmark_id")
            slave = row.get("slave")
            if not bid or not slave:
                continue
            # Prefer slaves that already finished roots for this job.
            score = int(row.get("ready_n") or 0) * 100 + int(row.get("inflight_n") or 0)
            scores.setdefault(str(bid), {})[str(slave)] = score
        mapping = {
            bid: owner
            for bid, slave_scores in scores.items()
            if (owner := preferred_root_slave(slave_scores))
        }
        self._affinity_cache = (dict(mapping), now_ms + self._affinity_cache_ms)
        return mapping

    def _is_trusted_slave(self, slave_name: str) -> bool:
        if slave_name in set(CONFIG.get("trusted_slave_names", [])):
            return True
        return any(re.match(pattern, slave_name) for pattern in CONFIG.get("trusted_slave_regexes", []))

    def _is_authorized_slave(self, slave_name: str) -> bool:
        """Return True when a slave name is allowed to use the master.

        Regex routing decides what a slave can work on, but it is not an
        authorization boundary. Pool slave names must be registered and active
        unless the operator has explicitly trusted the exact name or regex.
        """
        if not slave_name.startswith("pool-"):
            return True

        if self._is_trusted_slave(slave_name):
            return True

        now_ms = int(time.time() * 1000)
        views = self._get_assign_views()
        if slave_name in views.authorized_slaves:
            return True
        cached = self._auth_cache.get(slave_name)
        if cached is not None:
            ok, until_ms = cached
            if now_ms < until_ms:
                return bool(ok)

        try:
            row = get_db_conn().fetch_one(
                """
                SELECT 1
                FROM pool_members
                WHERE slave_name = %s
                  AND active = true
                LIMIT 1
                """,
                (slave_name,)
            )
            ok = row is not None
            self._auth_cache[slave_name] = (ok, now_ms + self._auth_cache_ms)
            return ok
        except Exception as exc:
            logger.warning("auth lookup failed for %s: %s", slave_name, exc)
            if cached is not None:
                return bool(cached[0])
            # Regex already matched a configured slave route.
            return True

    def _require_authorized_slave(self, slave_name: str):
        if not self._is_authorized_slave(slave_name):
            logger.warning(f"slave {slave_name} is not registered or trusted. rejecting request")
            raise HTTPException(status_code=403, detail="Unregistered slave")

    # ── audit fetch queue (operator asks a slave for archived leaves) ─────────

    _AUDIT_FETCH_REFRESH_SEC = 10.0

    def _refresh_audit_fetches(self, *, force: bool = False) -> None:
        """Reload outstanding fetch rows at most every 10s, across all polls."""
        mono = time.monotonic()
        with self._audit_fetch_lock:
            if not force and mono - self._audit_fetch_refreshed_mono < self._AUDIT_FETCH_REFRESH_SEC:
                return
            self._audit_fetch_refreshed_mono = mono
        try:
            rows = pending_fetch_requests(get_db_conn())
        except Exception as exc:
            logger.debug("audit fetch refresh failed: %s", exc)
            return
        by_slave: Dict[str, List[dict]] = {}
        for row in rows:
            by_slave.setdefault(str(row["slave"]), []).append(dict(row))
        with self._audit_fetch_lock:
            self._audit_fetch_by_slave = by_slave

    def _forget_audit_fetch(self, audit_id: int) -> None:
        """Drop a fetch from the cache as soon as it is answered."""
        with self._audit_fetch_lock:
            for slave, items in list(self._audit_fetch_by_slave.items()):
                kept = [i for i in items if int(i["id"]) != int(audit_id)]
                if kept:
                    self._audit_fetch_by_slave[slave] = kept
                else:
                    self._audit_fetch_by_slave.pop(slave, None)

    def _slave_control_path(self) -> str:
        raw = os.environ.get("SLAVE_CONTROL_FILE")
        if raw:
            return raw
        return os.path.join(os.path.dirname(os.path.dirname(__file__)), "slave_control.json")

    def _reload_slave_control(self) -> None:
        path = self._slave_control_path()
        try:
            mtime = os.path.getmtime(path)
        except OSError:
            self._slave_control = {}
            self._slave_control_mtime = None
            return
        if mtime == getattr(self, "_slave_control_mtime", None):
            return
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception as exc:
            logger.warning("slave control file unreadable: %s", exc)
            return
        out = {}
        if isinstance(data, dict):
            for name, action in data.items():
                command = str(action or "").strip().lower()
                if command in {"pause", "resume"}:
                    out[str(name)] = command
        self._slave_control = out
        self._slave_control_mtime = mtime
        logger.info("slave control loaded %s", out)

    def _control_headers(self, slave_name: str) -> Dict[str, str]:
        self._reload_slave_control()
        action = (getattr(self, "_slave_control", {}) or {}).get(slave_name)
        if action not in {"pause", "resume"}:
            return {}
        return {"X-InnoPool-Control": action}

    def _audit_fetch_headers(self, slave_name: str) -> Dict[str, str]:
        """Header for this slave's get-batches reply; empty dict when idle."""
        try:
            self._refresh_audit_fetches()
            with self._audit_fetch_lock:
                items = list(self._audit_fetch_by_slave.get(slave_name) or ())
            if not items:
                return {}
            value = fetch_header_value(items[:AUDIT_FETCH_MAX_PER_POLL])
            return {AUDIT_FETCH_HEADER: value} if value else {}
        except Exception as exc:
            logger.debug("audit fetch header for %s failed: %s", slave_name, exc)
            return {}

    def _quarantine_slave(self, slave_name: str, reason: str):
        """Deactivate a misconfigured public slave and release its unfinished work."""
        if not slave_name.startswith("pool-") or self._is_trusted_slave(slave_name):
            return

        note = f"auto-quarantined: {reason[:500]}"
        logger.warning(f"quarantining slave {slave_name}: {reason}")
        queries = [
            (
                """
                UPDATE pool_members
                SET active = false,
                    notes = CONCAT_WS(E'\n', NULLIF(notes, ''), %s)
                WHERE slave_name = %s
                """,
                (note, slave_name)
            ),
            (
                """
                UPDATE root_batch
                SET slave = NULL,
                    start_time = NULL,
                    end_time = NULL,
                    num_attempts = 0
                WHERE slave = %s
                  AND ready IS NULL
                """,
                (slave_name,)
            ),
            (
                """
                UPDATE proofs_batch
                SET slave = NULL,
                    start_time = NULL,
                    end_time = NULL,
                    num_attempts = 0
                WHERE slave = %s
                  AND ready IS NULL
                """,
                (slave_name,)
            ),
        ]
        get_db_conn().execute_many(*queries)

    def _ensure_slot_table(self):
        if self._slot_table_ready:
            return
        get_db_conn().execute(
            """
            CREATE TABLE IF NOT EXISTS benchmark_slot (
                slot_id TEXT PRIMARY KEY,
                slot_type TEXT NOT NULL,
                benchmark_id TEXT REFERENCES job(benchmark_id),
                challenge TEXT,
                algorithm_id TEXT,
                track_id TEXT,
                assigned_at BIGINT,
                last_activity_at BIGINT,
                state TEXT NOT NULL DEFAULT 'idle'
            )
            """
        )
        get_db_conn().execute(
            "CREATE INDEX IF NOT EXISTS idx_benchmark_slot_type ON benchmark_slot(slot_type)"
        )
        get_db_conn().execute(
            "CREATE INDEX IF NOT EXISTS idx_benchmark_slot_benchmark_id ON benchmark_slot(benchmark_id)"
        )
        get_db_conn().execute(
            "CREATE INDEX IF NOT EXISTS idx_benchmark_slot_state ON benchmark_slot(state)"
        )
        self._slot_table_ready = True

    def _resource_slot_counts(self) -> Dict[str, int]:
        cfg = CONFIG.get("resource_slots", {})
        if not cfg:
            return {}
        if cfg.get("enabled") is False:
            return {}
        counts = cfg.get("slots", cfg)
        return {
            str(k): int(v)
            for k, v in counts.items()
            if k != "enabled" and isinstance(v, int) and v > 0
        }

    def _unlock_sticky_leftover_jobs(
        self,
        unassigned_by_bid: Dict[str, int],
        root_affinity: Dict[str, str],
        online_slaves: Set[str],
        active_by_slave: Dict[str, int],
        adaptive_caps: Dict[str, int],
        overflow_benchmark_ids: Set[str],
        preferred_at_cap: Set[str],
    ) -> None:
        """Fan out leftover roots when same-profile peers are sitting idle."""
        del adaptive_caps
        if not unassigned_by_bid:
            return
        now_mono = time.monotonic()
        cached = self._fanout_cache
        if cached is not None and now_mono < cached[1]:
            overflow_benchmark_ids.update(cached[0])
            for bid in unassigned_by_bid:
                preferred = root_affinity.get(bid)
                if preferred and preferred in preferred_at_cap:
                    overflow_benchmark_ids.add(bid)
            return
        idle_by_profile = {"cpu": 0, "gpu": 0}
        for name in online_slaves or set():
            profile = _slave_work_profile(name)
            if not profile:
                continue
            working = telem_slave_is_working(self._slave_telemetry.get(name) or {})
            if owner_idle_unlocks_sticky(active_by_slave.get(name), working):
                idle_by_profile[profile] = idle_by_profile.get(profile, 0) + 1
        for bid, n_unassigned in unassigned_by_bid.items():
            preferred = root_affinity.get(bid)
            if not preferred or preferred not in online_slaves:
                continue
            profile = _slave_work_profile(preferred)
            idle_peers = max(0, int(idle_by_profile.get(profile) or 0))
            pref_working = telem_slave_is_working(
                self._slave_telemetry.get(preferred) or {}
            )
            if profile and owner_idle_unlocks_sticky(
                active_by_slave.get(preferred), pref_working
            ):
                idle_peers = max(0, idle_peers - 1)
            if preferred in preferred_at_cap:
                overflow_benchmark_ids.add(bid)
                continue
            if not should_sticky_leftover_fanout(
                unassigned_on_job=n_unassigned,
                leftover_keep=STICKY_LEFTOVER_KEEP,
                idle_peers=idle_peers,
            ):
                continue
            overflow_benchmark_ids.add(bid)
            if now_mono >= float(self._fanout_log_until.get(bid) or 0):
                self._fanout_log_until[bid] = now_mono + 10.0
                logger.debug(
                    "sticky leftover fanout preferred=%s bid=%s unassigned=%s "
                    "idle_peers=%s keep=%s",
                    preferred,
                    bid[:8],
                    n_unassigned,
                    idle_peers,
                    STICKY_LEFTOVER_KEEP,
                )
        self._fanout_cache = (set(overflow_benchmark_ids), now_mono + 2.0)

    def _slot_types_for_slave(self, slave_name: str) -> List[str]:
        counts = self._resource_slot_counts()
        if not counts:
            return []
        if slave_name.startswith("pool-cpu-") or slave_name.startswith("aws-cpu-slave-"):
            return ["cpu"] if "cpu" in counts else []
        if slave_name.startswith("pool-gpu-") or slave_name.startswith("c3-slave-"):
            return [t for t in ("vector_search", "hypergraph", "neuralnet_optimizer") if t in counts]
        return []

    def _sync_slots(self):
        counts = self._resource_slot_counts()
        if not counts:
            return
        self._ensure_slot_table()
        queries = []
        for slot_type, count in counts.items():
            for i in range(1, count + 1):
                queries.append((
                    """
                    INSERT INTO benchmark_slot (slot_id, slot_type)
                    VALUES (%s, %s)
                    ON CONFLICT (slot_id) DO NOTHING
                    """,
                    (f"{slot_type}_{i:03d}", slot_type)
                ))
        if queries:
            get_db_conn().execute_many(*queries)

    def _release_slots(self):
        """Free slots whose benchmark has finished, stopped, expired, or disappeared."""
        if not self._resource_slot_counts():
            return
        self._ensure_slot_table()
        get_db_conn().execute(
            """
            UPDATE benchmark_slot S
            SET benchmark_id = NULL,
                challenge = NULL,
                algorithm_id = NULL,
                track_id = NULL,
                assigned_at = NULL,
                last_activity_at = NULL,
                state = 'idle'
            FROM job J
            WHERE S.benchmark_id = J.benchmark_id
              AND (
                J.stopped IS NOT NULL
                OR J.end_time IS NOT NULL
                OR J.merkle_proofs_ready IS NOT NULL
              )
            """
        )
        get_db_conn().execute(
            """
            UPDATE benchmark_slot S
            SET benchmark_id = NULL,
                challenge = NULL,
                algorithm_id = NULL,
                track_id = NULL,
                assigned_at = NULL,
                last_activity_at = NULL,
                state = 'idle'
            WHERE S.benchmark_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM job J WHERE J.benchmark_id = S.benchmark_id
              )
            """
        )

    def _challenge_matches_slot(self, slot_type: str) -> str:
        if slot_type == "cpu":
            return "J.challenge NOT IN ('vector_search', 'hypergraph', 'neuralnet_optimizer')"
        return "J.challenge = %s"

    def _maybe_maintain_slots(self, slot_types: List[str], now_ms: int):
        """Run slot sync/release/assign at most once per interval fleet-wide.

        Idle slaves poll get-batches ~1Hz. Re-running full slot maintenance on
        every poll was the main latency cliff (40-60s) after the AWS fleet joined.
        """
        if not slot_types:
            return
        if now_ms < self._slot_maint_next_ms:
            return
        with self._slot_maint_lock:
            if now_ms < self._slot_maint_next_ms:
                return
            self._sync_slots()
            self._release_slots()
            # Empty regex = any algorithm; periodic maint must not be biased to
            # whichever slave happened to win the throttle race.
            self._assign_idle_slots(slot_types, "")
            # Refresh read-only slot views here so get-batches does not query them.
            ids = self._slot_benchmark_ids(slot_types)
            starved = self._starved_slot_benchmarks(slot_types, now_ms)
            with self._slot_view_lock:
                self._slot_benchmark_ids_cache = set(ids)
                self._starved_slot_benchmarks_cache = dict(starved)
                self._slot_view_until_ms = now_ms + self._slot_maint_interval_ms
            self._slot_maint_next_ms = now_ms + self._slot_maint_interval_ms

    def _cached_root_artifacts(self, slave_name: str, benchmark_id: str, batch_idx: int, now_ms: int) -> bool:
        key = (slave_name, str(benchmark_id), int(batch_idx))
        cached = self._artifact_cache.get(key)
        if cached is not None:
            ok, until_ms = cached
            if now_ms < until_ms:
                return bool(ok)
        ok = self._slave_has_root_artifacts(slave_name, benchmark_id, int(batch_idx))
        self._artifact_cache[key] = (ok, now_ms + self._artifact_cache_ms)
        return ok

    def _cached_capability_views(self, now_ms: int) -> tuple[bool, dict, Dict[str, dict]]:
        """Return (enabled, cap_views, job_meta) without holding self.lock."""
        with self._cap_view_lock:
            if now_ms < self._cap_view_until_ms:
                return (
                    bool(self._cap_enabled_cache),
                    dict(self._cap_views_cache),
                    dict(self._job_meta_cache),
                )
            # Single-flight: only one thread refreshes; others use stale/empty
            # briefly rather than N× GROUP BY stampedes.
            if getattr(self, "_cap_view_refreshing", False):
                return (
                    bool(self._cap_enabled_cache),
                    dict(self._cap_views_cache),
                    dict(self._job_meta_cache),
                )
            self._cap_view_refreshing = True
        try:
            return self._refresh_capability_views(now_ms)
        finally:
            with self._cap_view_lock:
                self._cap_view_refreshing = False

    def _refresh_capability_views(self, now_ms: int) -> tuple[bool, dict, Dict[str, dict]]:
        cap_settings = capability_settings(CONFIG)
        if not bool(cap_settings.get("enabled")):
            with self._cap_view_lock:
                self._cap_enabled_cache = False
                self._cap_views_cache = {}
                self._job_meta_cache = {}
                self._cap_view_until_ms = now_ms + self._cap_view_cache_ms
            return False, {}, {}
        try:
            cap_views = CAPABILITY_SCHEDULER.refresh_runtime_views(
                fetch_all=get_db_conn().fetch_all,
                execute=get_db_conn().execute,
                config=CONFIG,
                now_ms=int(now_ms),
            )
            meta_rows = get_db_conn().fetch_all(
                """
                SELECT
                    J.benchmark_id,
                    J.challenge,
                    COALESCE(J.settings->>'track_id', '') AS track_id,
                    J.start_time,
                    COUNT(*) FILTER (WHERE R.ready = true) AS roots_ready
                FROM job J
                LEFT JOIN root_batch R ON R.benchmark_id = J.benchmark_id
                WHERE J.stopped IS NULL
                  AND J.end_time IS NULL
                GROUP BY J.benchmark_id, J.challenge, J.settings, J.start_time
                """
            ) or []
            job_meta = {str(row["benchmark_id"]): row for row in meta_rows}
            with self._cap_view_lock:
                self._cap_enabled_cache = True
                self._cap_views_cache = dict(cap_views or {})
                self._job_meta_cache = dict(job_meta)
                self._cap_view_until_ms = now_ms + self._cap_view_cache_ms
                return True, dict(self._cap_views_cache), dict(self._job_meta_cache)
        except Exception as exc:
            logger.warning(
                "capability scheduler refresh failed; using FIFO assign: %s",
                exc,
            )
            with self._cap_view_lock:
                self._cap_enabled_cache = False
                self._cap_views_cache = {}
                self._job_meta_cache = {}
                self._cap_view_until_ms = now_ms + self._cap_view_cache_ms
            return False, {}, {}

    def _cached_slot_views(self, slot_types: List[str], now_ms: int) -> tuple[Set[str], Dict[str, float]]:
        """Return cached slot benchmark ids / starvation map (no DB on hit)."""
        if not slot_types:
            return set(), {}
        with self._slot_view_lock:
            if now_ms < self._slot_view_until_ms:
                return set(self._slot_benchmark_ids_cache), dict(self._starved_slot_benchmarks_cache)
        # Prefer refreshing via throttled maintenance (also assigns idle slots).
        self._maybe_maintain_slots(slot_types, now_ms)
        with self._slot_view_lock:
            if now_ms < self._slot_view_until_ms:
                return set(self._slot_benchmark_ids_cache), dict(self._starved_slot_benchmarks_cache)
        # Maint was throttled but views stale — one light read-only refresh.
        ids = self._slot_benchmark_ids(slot_types)
        starved = self._starved_slot_benchmarks(slot_types, now_ms)
        with self._slot_view_lock:
            self._slot_benchmark_ids_cache = set(ids)
            self._starved_slot_benchmarks_cache = dict(starved)
            self._slot_view_until_ms = now_ms + self._slot_maint_interval_ms
            return set(self._slot_benchmark_ids_cache), dict(self._starved_slot_benchmarks_cache)

    def _assign_idle_slots(self, slot_types: List[str], algorithm_id_regex: str = ""):
        if not slot_types:
            return
        now_ms = int(time.time() * 1000)
        for slot_type in slot_types:
            idle_slots = get_db_conn().fetch_all(
                """
                SELECT slot_id
                FROM benchmark_slot
                WHERE slot_type = %s
                  AND benchmark_id IS NULL
                ORDER BY slot_id
                """,
                (slot_type,)
            ) or []
            if not idle_slots:
                continue
            limit = len(idle_slots)
            if slot_type == "cpu":
                jobs = get_db_conn().fetch_all(
                    """
                    SELECT J.benchmark_id, J.challenge, J.settings
                    FROM job J
                    WHERE J.stopped IS NULL
                      AND J.end_time IS NULL
                      AND J.challenge NOT IN ('vector_search', 'hypergraph', 'neuralnet_optimizer')
                      AND (%s = '' OR J.settings->>'algorithm_id' ~ %s)
                      AND NOT EXISTS (
                        SELECT 1 FROM benchmark_slot S WHERE S.benchmark_id = J.benchmark_id
                      )
                      AND (
                        EXISTS (
                          SELECT 1 FROM root_batch R
                          WHERE R.benchmark_id = J.benchmark_id AND R.ready IS NULL
                        )
                        OR EXISTS (
                          SELECT 1 FROM proofs_batch P
                          WHERE P.benchmark_id = J.benchmark_id AND P.ready IS NULL
                        )
                      )
                    ORDER BY
                      CASE WHEN EXISTS (
                        SELECT 1 FROM root_batch R
                        WHERE R.benchmark_id = J.benchmark_id
                          AND R.ready IS NULL
                          AND R.slave IS NULL
                      ) AND NOT EXISTS (
                        SELECT 1 FROM root_batch R2
                        WHERE R2.benchmark_id = J.benchmark_id
                          AND R2.ready IS NULL
                          AND R2.slave IS NOT NULL
                      ) THEN 0 ELSE 1 END,
                      J.block_started, J.start_time, J.benchmark_id
                    LIMIT %s
                    """,
                    (algorithm_id_regex, algorithm_id_regex, limit),
                ) or []
            else:
                jobs = get_db_conn().fetch_all(
                    """
                    SELECT J.benchmark_id, J.challenge, J.settings
                    FROM job J
                    WHERE J.stopped IS NULL
                      AND J.end_time IS NULL
                      AND J.challenge = %s
                      AND NOT EXISTS (
                        SELECT 1 FROM benchmark_slot S WHERE S.benchmark_id = J.benchmark_id
                      )
                      AND (
                        EXISTS (
                          SELECT 1 FROM root_batch R
                          WHERE R.benchmark_id = J.benchmark_id AND R.ready IS NULL
                        )
                        OR EXISTS (
                          SELECT 1 FROM proofs_batch P
                          WHERE P.benchmark_id = J.benchmark_id AND P.ready IS NULL
                        )
                      )
                    ORDER BY
                      CASE WHEN EXISTS (
                        SELECT 1 FROM root_batch R
                        WHERE R.benchmark_id = J.benchmark_id
                          AND R.ready IS NULL
                          AND R.slave IS NULL
                      ) AND NOT EXISTS (
                        SELECT 1 FROM root_batch R2
                        WHERE R2.benchmark_id = J.benchmark_id
                          AND R2.ready IS NULL
                          AND R2.slave IS NOT NULL
                      ) THEN 0 ELSE 1 END,
                      J.block_started, J.start_time, J.benchmark_id
                    LIMIT %s
                    """,
                    (slot_type, limit),
                ) or []
            for slot, job in zip(idle_slots, jobs):
                settings = job["settings"] or {}
                get_db_conn().execute(
                    """
                    UPDATE benchmark_slot
                    SET benchmark_id = %s,
                        challenge = %s,
                        algorithm_id = %s,
                        track_id = %s,
                        assigned_at = %s,
                        last_activity_at = %s,
                        state = 'root'
                    WHERE slot_id = %s
                      AND benchmark_id IS NULL
                    """,
                    (
                        job["benchmark_id"],
                        job["challenge"],
                        settings.get("algorithm_id"),
                        settings.get("track_id"),
                        now_ms,
                        now_ms,
                        slot["slot_id"],
                    )
                )
                logger.info(
                    f"slot {slot['slot_id']} ({slot_type}) assigned benchmark "
                    f"{job['benchmark_id']} ({job['challenge']}, {settings.get('track_id')})"
                )

    def _slot_benchmark_ids(self, slot_types: List[str]) -> Set[str]:
        if not slot_types:
            return set()
        rows = get_db_conn().fetch_all(
            """
            SELECT benchmark_id
            FROM benchmark_slot
            WHERE slot_type IN %s
              AND benchmark_id IS NOT NULL
            """,
            (tuple(slot_types),)
        )
        return {r["benchmark_id"] for r in rows}

    def _starved_slot_benchmarks(self, slot_types: List[str], now_ms: int) -> Dict[str, float]:
        """Return slotted benchmarks that should be prioritized for root assignment.

        A slot can be occupied by an active benchmark but make no progress if all
        matching slaves stay full on other work. Once the slot has pending roots,
        no assigned roots, and has been idle for long enough, move its root
        batches to the front of the candidate order instead of churning the slot.
        """
        if not slot_types:
            return {}
        threshold_ms = int(CONFIG.get("slot_starvation_priority_ms", 20 * 60 * 1000))
        if threshold_ms <= 0:
            return {}
        rows = get_db_conn().fetch_all(
            """
            SELECT
                S.benchmark_id,
                COALESCE(S.last_activity_at, S.assigned_at, J.start_time, 0) AS last_activity_at,
                COUNT(R.*) FILTER (WHERE R.ready IS NULL) AS pending_roots,
                COUNT(R.*) FILTER (
                    WHERE R.ready IS NULL
                      AND R.slave IS NOT NULL
                      AND R.start_time IS NOT NULL
                ) AS assigned_roots
            FROM benchmark_slot S
            JOIN job J ON J.benchmark_id = S.benchmark_id
            JOIN root_batch R ON R.benchmark_id = S.benchmark_id
            WHERE S.slot_type IN %s
              AND S.benchmark_id IS NOT NULL
              AND S.state = 'root'
              AND J.stopped IS NULL
              AND J.end_time IS NULL
              AND J.merkle_root_ready IS NULL
            GROUP BY S.benchmark_id, S.last_activity_at, S.assigned_at, J.start_time
            HAVING COUNT(R.*) FILTER (WHERE R.ready IS NULL) > 0
               AND COUNT(R.*) FILTER (
                    WHERE R.ready IS NULL
                      AND R.slave IS NOT NULL
                      AND R.start_time IS NOT NULL
               ) = 0
            """,
            (tuple(slot_types),)
        )
        out = {}
        for row in rows:
            last_activity_at = int(row.get("last_activity_at") or 0)
            idle_ms = now_ms - last_activity_at
            if idle_ms >= threshold_ms:
                out[row["benchmark_id"]] = idle_ms
        return out

    def _mark_slot_activity(self, benchmark_id: str, state: str):
        if not self._resource_slot_counts():
            return
        get_db_conn().execute(
            """
            UPDATE benchmark_slot
            SET last_activity_at = (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT,
                state = %s
            WHERE benchmark_id = %s
            """,
            (state, benchmark_id)
        )

    def _preferred_assign_cap(self, slave_name: str, views=None) -> int:
        """Seats sticky must treat as full. GPU clamp is 2, not route 4–12."""
        route = self._route_cap_for_slave(slave_name)
        if route <= 0:
            return 0
        adaptive = None
        if views is not None:
            caps = getattr(views, "adaptive_caps", None) or {}
            if slave_name in caps:
                try:
                    adaptive = int(caps[slave_name])
                except (TypeError, ValueError):
                    adaptive = None
        want = route if adaptive is None else max(0, min(route, adaptive))
        return self._clamp_assign_cap(slave_name, want)

    def _clamp_gpu_assign_cap(self, slave_name: str, proposed: int) -> int:
        """Local GPU: run + prefetch. C3: one inflight batch per worker."""
        try:
            want = int(proposed or 0)
        except (TypeError, ValueError):
            want = 0
        if _slave_work_profile(slave_name) != "gpu":
            return want
        telem = self._slave_telemetry.get(slave_name) or {}
        try:
            workers = int(telem.get("num_workers") or 0) or None
        except (TypeError, ValueError):
            workers = None
        return gpu_assign_inflight_cap(
            want,
            workers=workers,
            route_cap=want,
            cfg=CONFIG.get("adaptive_slave_caps") or {},
            dispatcher=_is_c3_dispatcher_slave(slave_name),
        )

    def _clamp_cpu_assign_cap(self, slave_name: str, proposed: int) -> int:
        """CPU: S/M at most the pack-seat cap; L/XL keep earnable seats."""
        try:
            want = int(proposed or 0)
        except (TypeError, ValueError):
            want = 0
        if _slave_work_profile(slave_name) != "cpu":
            return want
        if want <= 0:
            return 0
        telem = self._slave_telemetry.get(slave_name) or {}
        has_size = False
        for key in ("cores", "num_workers"):
            if telem.get(key) not in (None, ""):
                has_size = True
                break
        trusted_without_telem = (not has_size) and self._is_trusted_slave(slave_name)
        now_ms = int(time.time() * 1000)
        return cpu_assign_inflight_cap(
            want,
            cores=telem.get("cores"),
            workers=telem.get("num_workers"),
            load_1m=telem.get("load_1m"),
            route_cap=want,
            settings=cpu_tier_cap_settings(CONFIG),
            load_shed_active=now_ms < int(
                self._cpu_load_shed_until.get(slave_name) or 0
            ),
            trusted_without_telem=trusted_without_telem,
        )

    def _clamp_assign_cap(self, slave_name: str, proposed: int) -> int:
        """Apply the GPU or CPU in-flight warehouse ceiling."""
        if _slave_work_profile(slave_name) == "gpu":
            return self._clamp_gpu_assign_cap(slave_name, proposed)
        return self._clamp_cpu_assign_cap(slave_name, proposed)

    def _route_cap_for_slave(self, slave_name: str) -> int:
        """Configured max_concurrent_batches for the slave route matching name."""
        matched = next(
            (
                row
                for row in (CONFIG.get("slaves") or [])
                if re.match(row.get("name_regex") or r"$^", slave_name)
            ),
            None,
        )
        if not matched:
            return 0
        try:
            cap = max(0, int(matched.get("max_concurrent_batches") or 0))
        except (TypeError, ValueError):
            return 0
        return self._clamp_assign_cap(slave_name, cap)

    def _remember_slave_telemetry(self, slave_name: str, telemetry: dict, now_ms: int) -> None:
        """Store optional get-batches telemetry and arm CPU load-shed cooldown."""
        if not telemetry:
            return
        prev = self._slave_telemetry.get(slave_name) or {}
        stored = dict(telemetry)
        stored["received_at_ms"] = int(now_ms)
        self._slave_telemetry[slave_name] = stored
        if stored.get("slave_version") or stored.get("state") is not None:
            state_changed = str(prev.get("state")) != str(stored.get("state"))
            if state_changed or int(now_ms) >= int(self._telem_log_until.get(slave_name) or 0):
                logger.debug(
                    "slave telemetry %s version=%s state=%s active=%s pending=%s last_idle_ms=%s "
                    "cores=%s workers=%s running=%s idle=%s paused=%s load_1m=%s batches=%s",
                    slave_name,
                    stored.get("slave_version"),
                    stored.get("state"),
                    stored.get("active_batches"),
                    stored.get("pending_batches"),
                    stored.get("last_idle_ms"),
                    stored.get("cores"),
                    stored.get("num_workers"),
                    stored.get("workers_running"),
                    stored.get("workers_idle"),
                    stored.get("paused"),
                    stored.get("load_1m"),
                    stored.get("batches"),
                )
                self._telem_log_until[slave_name] = int(now_ms) + 60_000
        tier_settings = cpu_tier_cap_settings(CONFIG)
        if not tier_settings.get("live_telemetry_enabled", True):
            return
        if _slave_profile(slave_name) != "cpu":
            return
        prev = int(self._cpu_load_shed_until.get(slave_name) or 0)
        if telem_slave_is_working(telemetry) is True:
            # New work episode — cool-off escape applies only while idle.
            self._cpu_idle_cool_escaped.discard(slave_name)
            self._cpu_idle_hot_since.pop(slave_name, None)
        if telemetry_requires_load_shed(telemetry, tier_settings):
            # Arm once per overload episode — do not reset the 10m clock on every
            # poll while still hot (that permanently extended shed before).
            if prev <= int(now_ms):
                cool = int(tier_settings.get("load_shed_cooldown_ms") or 0)
                self._cpu_load_shed_until[slave_name] = int(now_ms) + cool
                logger.info(
                    "cpu load-shed armed slave=%s state=%s active=%s cores=%s "
                    "load_1m=%s free_ram_gb=%s until_in_ms=%s",
                    slave_name,
                    telemetry.get("state"),
                    telemetry.get("active_batches"),
                    telemetry.get("cores"),
                    telemetry.get("load_1m"),
                    telemetry.get("free_ram_gb"),
                    cool,
                )
            return
        # Idle (or not working): never keep a full 10m residual lock, but also
        # do not re-feed a melting box while load_1m is still over threshold.
        if (
            telem_slave_is_working(telemetry) is False
            and not telemetry_ram_critical(telemetry, tier_settings)
        ):
            if telemetry_load_over_shed(telemetry, tier_settings):
                cool_ms = int(tier_settings.get("load_shed_idle_cool_ms") or 0)
                max_idle_ms = int(tier_settings.get("load_shed_idle_max_ms") or 0)
                idle_age_ms = self._telem_idle_age_ms(
                    slave_name, telemetry, int(now_ms)
                )
                # Already escaped this idle episode — stay assignable, no re-cool.
                if slave_name in self._cpu_idle_cool_escaped:
                    if prev > int(now_ms):
                        del self._cpu_load_shed_until[slave_name]
                    return
                # Escape hatch: load can stick >shed for many minutes after
                # InnoPool work ends. After max idle age, allow the next assign.
                if max_idle_ms > 0 and idle_age_ms >= max_idle_ms:
                    if prev > int(now_ms):
                        del self._cpu_load_shed_until[slave_name]
                    self._cpu_idle_cool_escaped.add(slave_name)
                    logger.info(
                        "cpu load-shed cleared slave=%s reason=idle_cool_escape "
                        "state=%s active=%s load_1m=%s idle_age_ms=%s max_ms=%s",
                        slave_name,
                        telemetry.get("state"),
                        telemetry.get("active_batches"),
                        telemetry.get("load_1m"),
                        idle_age_ms,
                        max_idle_ms,
                    )
                    return
                if cool_ms <= 0:
                    if prev > int(now_ms):
                        del self._cpu_load_shed_until[slave_name]
                        logger.info(
                            "cpu load-shed cleared slave=%s reason=idle_telemetry "
                            "state=%s active=%s load_1m=%s",
                            slave_name,
                            telemetry.get("state"),
                            telemetry.get("active_batches"),
                            telemetry.get("load_1m"),
                        )
                    return
                until = int(now_ms) + cool_ms
                # Shorten a hard shed to the idle cool-off; arm cool-off if none.
                if prev <= int(now_ms) or prev > until:
                    self._cpu_load_shed_until[slave_name] = until
                    logger.info(
                        "cpu load-shed cool-off slave=%s state=%s active=%s "
                        "load_1m=%s idle_age_ms=%s until_in_ms=%s "
                        "(load still hot while idle)",
                        slave_name,
                        telemetry.get("state"),
                        telemetry.get("active_batches"),
                        telemetry.get("load_1m"),
                        idle_age_ms,
                        cool_ms,
                    )
                return
            self._cpu_idle_cool_escaped.discard(slave_name)
            self._cpu_idle_hot_since.pop(slave_name, None)
            if prev > int(now_ms):
                remaining = prev - int(now_ms)
                del self._cpu_load_shed_until[slave_name]
                logger.info(
                    "cpu load-shed cleared slave=%s reason=idle_load_ok "
                    "state=%s active=%s load_1m=%s remaining_ms_was=%s",
                    slave_name,
                    telemetry.get("state"),
                    telemetry.get("active_batches"),
                    telemetry.get("load_1m"),
                    remaining,
                )

    def _telem_idle_age_ms(
        self, slave_name: str, telemetry: dict, now_ms: int
    ) -> int:
        """Best-effort current idle age for cool-off escape.

        Prefers telem ``last_idle_ms`` while idle; otherwise accumulates local
        time since we first observed idle+hot on this slave.
        """
        working = telem_slave_is_working(telemetry)
        if working is not False:
            self._cpu_idle_hot_since.pop(slave_name, None)
            return 0
        try:
            last_idle = telemetry.get("last_idle_ms")
            if last_idle is not None and str(telemetry.get("state") or "").lower() == "idle":
                age = int(last_idle)
                if age >= 0:
                    return age
        except (TypeError, ValueError):
            pass
        since = int(self._cpu_idle_hot_since.get(slave_name) or 0)
        if since <= 0:
            self._cpu_idle_hot_since[slave_name] = int(now_ms)
            return 0
        return max(0, int(now_ms) - since)

    def _telem_active_batches(self, slave_name: str, now_ms: int) -> Optional[int]:
        """Fresh get-batches active_batches, or None if telem missing/stale."""
        telem = self._slave_telemetry.get(slave_name) or {}
        received = int(telem.get("received_at_ms") or 0)
        if received <= 0 or (int(now_ms) - received) > int(self._zombie_telem_max_age_ms):
            return None
        if telem.get("active_batches") is None:
            return None
        try:
            return int(telem.get("active_batches"))
        except (TypeError, ValueError):
            return None

    def _maybe_shed_zombie_owners(self, now_ms: int) -> None:
        """Unassign roots from heartbeating slaves that are not actually working.

        Uses live get-batches telemetry (active_batches=0) plus the shared shed
        rules in job_manager.should_shed_slave_roots. Runs from slave_manager.run()
        only — never on the get-batches poll path. Proofs are never touched.
        """
        if not STUCK_SLAVE_SHED_ENABLED:
            return
        now_i = int(now_ms)
        if now_i < int(self._zombie_shed_next_ms):
            return
        self._zombie_shed_next_ms = now_i + int(self._zombie_shed_interval_ms)

        ensure_slave_seen_table(get_db_conn().execute)
        online = fetch_online_slaves(get_db_conn().fetch_all, now_i)
        since_ms = now_i - STUCK_SLAVE_SHED_WINDOW_MS
        rows = get_db_conn().fetch_all(
            """
            SELECT
                r.slave AS slave_name,
                COUNT(*) FILTER (
                    WHERE r.ready IS NULL
                      AND r.end_time IS NULL
                      AND r.start_time IS NOT NULL
                ) AS inflight,
                COALESCE(
                    MAX(
                        CASE
                            WHEN r.ready IS NULL
                             AND r.end_time IS NULL
                             AND r.start_time IS NOT NULL
                            THEN %s - r.start_time
                            ELSE NULL
                        END
                    ),
                    0
                ) AS oldest_age_ms,
                COUNT(*) FILTER (
                    WHERE r.ready = true
                      AND r.end_time IS NOT NULL
                      AND r.end_time >= %s
                ) AS completes_in_window
            FROM root_batch r
            WHERE r.slave IS NOT NULL
            GROUP BY r.slave
            """,
            (now_i, since_ms),
        ) or []
        to_shed = []
        for row in rows:
            slave = str(row.get("slave_name") or "")
            if not slave:
                continue
            reason = should_shed_slave_roots(
                inflight=int(row.get("inflight") or 0),
                oldest_age_ms=int(row.get("oldest_age_ms") or 0),
                completes_in_window=int(row.get("completes_in_window") or 0),
                owner_online=slave in online,
                telem_active_batches=self._telem_active_batches(slave, now_i),
            )
            if reason:
                to_shed.append((slave, reason, int(row.get("inflight") or 0)))
        queries = []
        for slave, reason, inflight in to_shed:
            if reason == "overloaded_slow":
                logger.warning(
                    "shedding aged unfinished root batch(es) from %s "
                    "(reason=%s, inflight=%s, min_age_ms=%s)",
                    slave,
                    reason,
                    inflight,
                    OVERLOAD_SLAVE_SHED_MIN_AGE_MS,
                )
                queries.append((
                    """
                    UPDATE root_batch
                    SET slave = NULL,
                        start_time = NULL,
                        end_time = NULL
                    WHERE slave = %s
                      AND ready IS NULL
                      AND start_time IS NOT NULL
                      AND (%s - start_time) >= %s
                    """,
                    (slave, now_i, OVERLOAD_SLAVE_SHED_MIN_AGE_MS),
                ))
            else:
                logger.warning(
                    "shedding %s unfinished root batch(es) from %s (reason=%s)",
                    inflight,
                    slave,
                    reason,
                )
                queries.append((
                    """
                    UPDATE root_batch
                    SET slave = NULL,
                        start_time = NULL,
                        end_time = NULL
                    WHERE slave = %s
                      AND ready IS NULL
                    """,
                    (slave,),
                ))
        if queries:
            get_db_conn().execute_many(*queries)
        self._apply_sibling_stall_shed(now_i)

    def _apply_sibling_stall_shed(self, now_ms: int) -> None:
        released = shed_sibling_stalled_roots(now_ms)
        if not released:
            return
        keys = {
            (str(row.get("benchmark_id")), int(row.get("batch_idx")))
            for row in released
            if row.get("benchmark_id") is not None and row.get("batch_idx") is not None
        }
        acquired = self.lock.acquire(timeout=self._get_batches_lock_wait_sec)
        if not acquired:
            return
        try:
            for row in self.batches:
                batch = row.get("batch") or {}
                if batch.get("sampled_nonces") is not None:
                    continue
                bid = batch.get("benchmark_id")
                bidx = batch.get("batch_idx")
                if bid is None or bidx is None:
                    continue
                if (str(bid), int(bidx)) not in keys:
                    continue
                row["slave"] = None
                row["start_time"] = None
        finally:
            self.lock.release()

    def _adaptive_max_concurrent(
        self,
        slave_name: str,
        route_cap: int,
        *,
        log: bool = True,
        use_cache: bool = True,
    ) -> int:
        """Return a measured per-slave cap, bounded by the route cap.

        New public miners start with a small cap. As they complete batches in
        the recent window, they earn more in-flight work. Trusted/operator
        slaves keep the route cap so local AWS/C3 tuning remains explicit.

        Public CPU members: S/M may earn a pack seat (2) when worker
        telem exists. L/XL scale with live NUM_WORKERS (one job per 32
        workers; see master.cpu_tier_caps).

        Sticky-overflow preferred-owner checks should pass log=False so every
        get-batches poll does not multiply adaptive-cap DEBUG spam.
        """
        now_ms = int(time.time() * 1000)
        cache_key = f"{slave_name}:{int(route_cap)}"
        if use_cache:
            cached = self._adaptive_cap_cache.get(cache_key)
            if cached is not None:
                cached_cap, cached_until = cached
                if now_ms < cached_until:
                    return int(cached_cap)

        cfg = CONFIG.get("adaptive_slave_caps", {})
        if not cfg or cfg.get("enabled") is False:
            return self._clamp_assign_cap(slave_name, route_cap)
        if not slave_name.startswith("pool-") or self._is_trusted_slave(slave_name):
            return self._clamp_assign_cap(slave_name, route_cap)

        profile = _slave_profile(slave_name)
        default_min = 1 if profile == "gpu" else 4
        default_max = route_cap
        min_cap = int(cfg.get(f"{profile}_min_cap", cfg.get("min_cap", default_min)))
        max_cap = int(cfg.get(f"{profile}_max_cap", cfg.get("max_cap", default_max)))
        max_cap = min(route_cap, max(min_cap, max_cap))

        telemetry = self._slave_telemetry.get(slave_name) or {}
        if profile == "cpu":
            tier_settings = cpu_tier_cap_settings(CONFIG)
            load_shed_active = now_ms < int(self._cpu_load_shed_until.get(slave_name) or 0)
            try:
                slave_tier = CAPABILITY_SCHEDULER.slave_tier(
                    slave_name,
                    fetch_one=get_db_conn().fetch_one,
                    config=CONFIG,
                    now_ms=now_ms,
                    live_cores=telemetry.get("cores"),
                    live_ram_gb=telemetry.get("ram_gb"),
                    skip_cache=bool(telemetry.get("cores")),
                )
            except Exception:
                slave_tier = capability_settings(CONFIG).get("default_tier", 1)
            max_cap = effective_cpu_adaptive_max_cap(
                route_cap=route_cap,
                fleet_cpu_max_cap=int(cfg.get("cpu_max_cap", cfg.get("max_cap", 1))),
                tier=int(slave_tier),
                telemetry=telemetry,
                settings=tier_settings,
                load_shed_active=load_shed_active,
            )
            max_cap = max(min_cap, max_cap) if max_cap >= min_cap else max_cap
            # Never let min_cap pull a telemetry-locked CPU above its ceiling.
            min_cap = min(min_cap, max_cap) if max_cap > 0 else min_cap

        window_ms = int(cfg.get("window_ms", 30 * 60 * 1000))
        target_buffer_ms = int(cfg.get("target_buffer_ms", 10 * 60 * 1000))
        warmup_completed = int(cfg.get("warmup_completed_batches", 3))
        since_ms = now_ms - window_ms

        per_family = capability_settings(CONFIG).get("per_family_adaptive_caps", True)
        if per_family:
            stats = get_db_conn().fetch_one(
                """
                WITH recent_roots AS (
                    SELECT
                        R.start_time,
                        R.end_time,
                        R.ready,
                        J.challenge,
                        LEAST(J.batch_size, J.num_nonces - R.batch_idx * J.batch_size) AS nonces,
                        (R.end_time - R.start_time) AS runtime_ms
                    FROM root_batch R
                    JOIN job J ON J.benchmark_id = R.benchmark_id
                    WHERE R.slave = %s
                      AND R.start_time IS NOT NULL
                      AND R.start_time >= %s
                ),
                per_challenge AS (
                    SELECT
                        challenge,
                        AVG(runtime_ms) FILTER (
                            WHERE ready = true AND end_time IS NOT NULL AND start_time IS NOT NULL
                        ) AS avg_runtime_ms
                    FROM recent_roots
                    GROUP BY challenge
                )
                SELECT
                    (SELECT COUNT(*) FROM recent_roots) AS assigned_recent,
                    (SELECT COUNT(*) FROM recent_roots WHERE ready = true) AS completed_recent,
                    (SELECT COUNT(*) FROM recent_roots WHERE ready IS NULL) AS active_unfinished,
                    (SELECT COALESCE(SUM(nonces), 0) FROM recent_roots WHERE ready = true) AS completed_nonces,
                    (SELECT MAX(avg_runtime_ms) FROM per_challenge) AS avg_runtime_ms
                """,
                (slave_name, since_ms)
            ) or {}
        else:
            stats = get_db_conn().fetch_one(
                """
                WITH recent_roots AS (
                    SELECT
                        R.start_time,
                        R.end_time,
                        R.ready,
                        LEAST(J.batch_size, J.num_nonces - R.batch_idx * J.batch_size) AS nonces
                    FROM root_batch R
                    JOIN job J ON J.benchmark_id = R.benchmark_id
                    WHERE R.slave = %s
                      AND R.start_time IS NOT NULL
                      AND R.start_time >= %s
                )
                SELECT
                    COUNT(*) AS assigned_recent,
                    COUNT(*) FILTER (WHERE ready = true) AS completed_recent,
                    COUNT(*) FILTER (WHERE ready IS NULL) AS active_unfinished,
                    COALESCE(SUM(nonces) FILTER (WHERE ready = true), 0) AS completed_nonces,
                    AVG(end_time - start_time) FILTER (WHERE ready = true AND end_time IS NOT NULL) AS avg_runtime_ms
                FROM recent_roots
                """,
                (slave_name, since_ms)
            ) or {}

        completed = int(stats.get("completed_recent") or 0)
        active = int(stats.get("active_unfinished") or 0)
        avg_runtime_ms = float(stats.get("avg_runtime_ms") or 0)

        if completed < warmup_completed:
            cap = min_cap
        elif avg_runtime_ms > 0:
            # Keep roughly target_buffer_ms worth of work in flight. The
            # throughput estimate lets multi-worker machines earn more slots,
            # while runtime keeps very fast single batches from being underfed.
            throughput_cap = math.ceil(completed * target_buffer_ms / window_ms)
            runtime_cap = math.ceil(target_buffer_ms / avg_runtime_ms)
            cap = max(min_cap, throughput_cap, runtime_cap)
        else:
            cap = min_cap

        # Local GPUs run one batch at a time. C3 workers are cloud jobs.
        if _slave_work_profile(slave_name) == "gpu":
            cap = self._clamp_gpu_assign_cap(slave_name, cap)
        if profile == "cpu" and max_cap > 1:
            # L/XL worker scale is the cap now, not a warmup target. Adaptive
            # ramp from 1 would keep an EPYC on one batch-32 job like a 7950X.
            cap = max(int(cap or 0), int(max_cap))

        if max_cap <= 0:
            cap = 0
        else:
            cap = max(1, min(max_cap, cap))
        cap = self._clamp_assign_cap(slave_name, cap)
        if use_cache:
            self._adaptive_cap_cache[cache_key] = (
                cap,
                now_ms + self._adaptive_cap_cache_ms,
            )
        if log:
            logger.debug(
                f"adaptive cap for {slave_name}: cap={cap}, route_cap={route_cap}, "
                f"completed_recent={completed}, active={active}, avg_runtime_ms={avg_runtime_ms:.0f}"
            )
        return cap

    def _cpu_live_earnable(self, slave_name: str, now_ms: int) -> int:
        """Concurrent jobs this CPU poller may run from live telem."""
        if not str(slave_name or "").startswith("pool-cpu-"):
            return 1
        telem = self._slave_telemetry.get(slave_name) or {}
        return cpu_earnable_from_live(
            cores=telem.get("cores"),
            workers=telem.get("num_workers"),
            load_1m=telem.get("load_1m"),
            settings=cpu_tier_cap_settings(CONFIG),
            load_shed_active=int(now_ms) < int(
                self._cpu_load_shed_until.get(slave_name) or 0
            ),
        )

    def _cached_finish_root_benchmarks(self, slave_name: str, now_ms: int) -> Set[str]:
        cached = self._finish_root_cache.get(slave_name)
        if cached is not None:
            bids, until_ms = cached
            if now_ms < until_ms:
                return set(bids)
        bids = self._slave_finish_root_benchmarks(slave_name)
        self._finish_root_cache[slave_name] = (set(bids), now_ms + self._finish_root_cache_ms)
        return set(bids)

    def _slave_finish_root_benchmarks(self, slave_name: str) -> Set[str]:
        """Jobs this slave should still root even while proof-only.

        If the slave already completed some roots on a job that still has
        unfinished root batches, it must be allowed to finish them — otherwise
        sticky + proof-only strands the leftover unassigned batches forever.
        """
        rows = get_db_conn().fetch_all(
            """
            SELECT DISTINCT r.benchmark_id
            FROM root_batch r
            INNER JOIN job j ON j.benchmark_id = r.benchmark_id
            WHERE j.stopped IS NULL
              AND j.end_time IS NULL
              AND j.merkle_root_ready IS NULL
              AND r.slave = %s
              AND r.ready = true
              AND EXISTS (
                SELECT 1
                FROM root_batch u
                WHERE u.benchmark_id = r.benchmark_id
                  AND u.ready IS NULL
              )
            """,
            (slave_name,),
        )
        return {str(r["benchmark_id"]) for r in (rows or []) if r.get("benchmark_id")}

    def _slave_awaiting_proofs(self, slave_name: str, now_ms: Optional[int] = None) -> bool:
        """True when this slave still owes unfinished proofs_batch work.

        Optional SAMPLING_GAP_LOCK_MS>0 also locks during the pre-sample gap after
        this slave's latest ready root. Default is 0 (disabled): that gap must not
        set root_cap=0 or sticky-unassigned roots stay stranded on idle CPUs.
        """
        now_ms = int(now_ms if now_ms is not None else time.time() * 1000)
        cached = self._awaiting_proofs_cache.get(slave_name)
        if cached is not None:
            ok, until_ms = cached
            if now_ms < until_ms:
                return bool(ok)
        gap_ms = int(SAMPLING_GAP_LOCK_MS)
        gap_cutoff = now_ms - gap_ms if gap_ms > 0 else None
        row = get_db_conn().fetch_one(
            """
            SELECT 1 AS ok
            FROM job j
            WHERE j.stopped IS NULL
              AND j.end_time IS NULL
              AND j.merkle_root_ready = true
              AND j.merkle_proofs_ready IS NULL
              AND EXISTS (
                SELECT 1
                FROM root_batch r
                WHERE r.benchmark_id = j.benchmark_id
                  AND r.slave = %s
                  AND r.ready = true
              )
              AND (
                (
                  %s
                  AND NOT EXISTS (
                    SELECT 1
                    FROM proofs_batch p
                    WHERE p.benchmark_id = j.benchmark_id
                  )
                  AND EXISTS (
                    SELECT 1
                    FROM root_batch r
                    WHERE r.benchmark_id = j.benchmark_id
                      AND r.slave = %s
                      AND r.ready = true
                      AND r.end_time IS NOT NULL
                      AND r.end_time >= %s
                  )
                )
                OR EXISTS (
                  SELECT 1
                  FROM proofs_batch p
                  INNER JOIN root_batch r
                    ON r.benchmark_id = p.benchmark_id
                   AND r.batch_idx = p.batch_idx
                  WHERE p.benchmark_id = j.benchmark_id
                    AND p.ready IS NULL
                    AND r.slave = %s
                )
              )
            LIMIT 1
            """,
            (
                slave_name,
                bool(gap_ms > 0),
                slave_name,
                int(gap_cutoff if gap_cutoff is not None else 0),
                slave_name,
            ),
        )
        ok = bool(row)
        self._awaiting_proofs_cache[slave_name] = (ok, now_ms + self._awaiting_proofs_cache_ms)
        return ok

    def _sampling_gap_jobs_by_slave(
        self, slave_names: List[str], now_ms: int
    ) -> Dict[str, int]:
        """Owned jobs with all roots in, no proofs_batch yet, still inside reserve."""
        names = [str(n) for n in slave_names if n]
        if not names or int(SAMPLING_GAP_RESERVE_MS) <= 0:
            return {}
        cutoff = int(now_ms) - int(SAMPLING_GAP_RESERVE_MS)
        rows = get_db_conn().fetch_all(
            """
            SELECT r.slave AS slave_name, COUNT(DISTINCT j.benchmark_id) AS n
            FROM job j
            INNER JOIN root_batch r
              ON r.benchmark_id = j.benchmark_id
             AND r.slave IN %s
             AND r.ready = true
             AND r.end_time IS NOT NULL
             AND r.end_time >= %s
            WHERE j.stopped IS NULL
              AND j.end_time IS NULL
              AND j.merkle_proofs_ready IS NULL
              AND NOT EXISTS (
                SELECT 1 FROM root_batch u
                WHERE u.benchmark_id = j.benchmark_id
                  AND u.ready IS NULL
              )
              AND NOT EXISTS (
                SELECT 1 FROM proofs_batch p
                WHERE p.benchmark_id = j.benchmark_id
              )
            GROUP BY r.slave
            """,
            (tuple(names), cutoff),
        ) or []
        return {
            str(row["slave_name"]): int(row.get("n") or 0)
            for row in rows
            if row.get("slave_name")
        }

    def _slave_has_root_artifacts(self, slave_name: str, benchmark_id: str, batch_idx: int) -> bool:
        """Proofs must be built by the slave that produced that exact root batch.

        The slave stores root artifacts locally under its cache/results directory.
        Assigning proofs to a different slave burns attempts and can stall a
        benchmark because that slave cannot build Merkle proofs from missing
        local artifacts.
        """
        row = get_db_conn().fetch_one(
            """
            SELECT 1
            FROM root_batch
            WHERE benchmark_id = %s
              AND batch_idx = %s
              AND slave = %s
              AND ready = true
            LIMIT 1
            """,
            (benchmark_id, batch_idx, slave_name)
        )
        return row is not None

    def _purge_ready_assigned(self, slave_name: Optional[str] = None) -> int:
        """Drop in-memory rows that are already ready=true in the DB.

        Submit can race with run() reloading self.batches, leaving end_time=None
        ghosts for completed work. Those fill max_concurrent=1 and get-batches
        keeps re-handing them instead of assigning new roots.
        """
        with self.lock:
            candidates = []
            for row in self.batches:
                if row.get("end_time") is not None:
                    continue
                if slave_name is not None and row.get("slave") != slave_name:
                    continue
                batch = row.get("batch") or {}
                bid = batch.get("benchmark_id")
                bidx = batch.get("batch_idx")
                if bid is None or bidx is None:
                    continue
                batch_id = str(batch.get("id") or f"{bid}_{bidx}")
                is_proof = batch.get("sampled_nonces") is not None
                candidates.append((batch_id, str(bid), int(bidx), is_proof))

        if not candidates:
            return 0

        ready_ids = set()
        for batch_id, bid, bidx, is_proof in candidates:
            table = "proofs_batch" if is_proof else "root_batch"  # nosec B608 — hardcoded table names
            row = get_db_conn().fetch_one(
                f"""
                SELECT 1 AS ok
                FROM {table}
                WHERE benchmark_id = %s
                  AND batch_idx = %s
                  AND ready = true
                LIMIT 1
                """,
                (bid, bidx),
            )
            if row is not None:
                ready_ids.add(ready_phase_key(batch_id, is_proof=is_proof))

        if not ready_ids:
            return 0
        self._ready_batch_ids.update(ready_ids)

        end_ms = int(time.time() * 1000)
        with self.lock:
            keep = []
            for row in self.batches:
                batch = row.get("batch") or {}
                batch_id = str(batch.get("id") or "")
                is_proof = batch.get("sampled_nonces") is not None
                key = ready_phase_key(batch_id, is_proof=is_proof) if batch_id else ""
                if key and key in ready_ids:
                    row["end_time"] = end_ms
                    continue
                keep.append(row)
            self.batches = keep

        logger.info(
            "purged %s already-ready in-memory batch(es)%s: %s",
            len(ready_ids),
            f" for {slave_name}" if slave_name else "",
            sorted(ready_ids)[:8],
        )
        return len(ready_ids)

    def run(self):
        get_db_conn().execute(
            """
            UPDATE proofs_batch P
            SET slave = NULL,
                start_time = NULL,
                end_time = NULL
            WHERE P.ready IS NULL
              AND P.slave IS NOT NULL
              AND NOT EXISTS (
                SELECT 1
                FROM root_batch R
                WHERE R.benchmark_id = P.benchmark_id
                  AND R.batch_idx = P.batch_idx
                  AND R.slave = P.slave
                  AND R.ready = true
              )
            """
        )
        # Fetch outside the assign lock. Holding the lock across this query
        # kept get-batches inflight slots occupied and shed idle slaves.
        pending_batches = get_db_conn().fetch_all(
                """
                SELECT * FROM (
                    SELECT
                        A.slave,
                        A.start_time,
                        A.end_time,
                        A.num_attempts,
                        JSONB_BUILD_OBJECT(
                            'id', A.benchmark_id || '_' || A.batch_idx,
                            'benchmark_id', A.benchmark_id,
                            'start_nonce', A.batch_idx * B.batch_size,
                            'num_nonces', LEAST(B.batch_size, B.num_nonces - A.batch_idx * B.batch_size),
                            'settings', B.settings,
                            'hyperparameters', B.hyperparameters,
                            'sampled_nonces', A.sampled_nonces,
                            'fuel_budget', B.fuel_budget,
                            'download_url', B.download_url,
                            'rand_hash', B.rand_hash,
                            'batch_size', B.batch_size,
                            'batch_idx', A.batch_idx,
                            'challenge', B.challenge,
                            'algorithm', B.algorithm,
                            'job_start_time', B.start_time
                        ) AS batch
                    FROM proofs_batch A
                    INNER JOIN job B
                        ON A.ready IS NULL
                        AND B.merkle_root_ready
                        AND B.stopped IS NULL
                        AND A.benchmark_id = B.benchmark_id
                    ORDER BY B.block_started, A.benchmark_id, A.batch_idx
                )
                
                UNION ALL
                
                SELECT * FROM (
                    SELECT
                        A.slave,
                        A.start_time,
                        A.end_time,
                        A.num_attempts,
                        JSONB_BUILD_OBJECT(
                            'id', A.benchmark_id || '_' || A.batch_idx,
                            'benchmark_id', A.benchmark_id,
                            'start_nonce', A.batch_idx * B.batch_size,
                            'num_nonces', LEAST(B.batch_size, B.num_nonces - A.batch_idx * B.batch_size),
                            'settings', B.settings,
                            'hyperparameters', B.hyperparameters,
                            'sampled_nonces', NULL,
                            'fuel_budget', B.fuel_budget,
                            'download_url', B.download_url,
                            'rand_hash', B.rand_hash,
                            'batch_size', B.batch_size,
                            'batch_idx', A.batch_idx,
                            'challenge', B.challenge,
                            'algorithm', B.algorithm,
                            'job_start_time', B.start_time
                        ) AS batch
                    FROM root_batch A
                    INNER JOIN job B
                        ON A.ready IS NULL
                        AND B.stopped IS NULL
                        AND A.benchmark_id = B.benchmark_id
                    ORDER BY B.block_started, A.benchmark_id, A.batch_idx
                )
                """
        )
        with self.lock:
            self.batches = pending_batches
            self._ready_batch_ids, forgotten = forget_ready_marks_for_pending(
                self._ready_batch_ids, pending_batches
            )
        if forgotten:
            logger.info(
                "forgot %s stale ready mark(s) for SQL-pending work: %s",
                len(forgotten),
                forgotten[:8],
            )
            logger.debug(f"Refreshed pending batches. Got {len(self.batches)}")
        now_ms = int(time.time() * 1000)
        try:
            self._root_affinity_map(refresh=True)
        except Exception as exc:
            logger.warning("affinity refresh failed: %s", exc)
        try:
            self._maybe_shed_zombie_owners(now_ms)
        except Exception as exc:
            logger.warning("zombie root shed failed: %s", exc)
        # Smart policy for get-batches — NEVER on the poll path.
        try:
            self._refresh_assign_views()
        except Exception as exc:
            logger.warning("assign views refresh failed: %s", exc)

    def _get_assign_views(self) -> AssignViews:
        with self._assign_views_lock:
            return self._assign_views

    def _refresh_assign_views(self) -> None:
        """Fleet-wide SQL snapshot used by fast get-batches."""
        now_ms = int(time.time() * 1000)
        views = AssignViews(updated_ms=now_ms)
        db = get_db_conn()

        auth_rows = db.fetch_all(
            """
            SELECT slave_name
            FROM pool_members
            WHERE active = true
            """
        ) or []
        views.authorized_slaves = {
            str(r["slave_name"]) for r in auth_rows if r.get("slave_name")
        }
        for name in views.authorized_slaves:
            self._auth_cache[name] = (True, now_ms + self._auth_cache_ms)

        art_rows = db.fetch_all(
            """
            SELECT r.slave, r.benchmark_id, r.batch_idx
            FROM root_batch r
            INNER JOIN job j ON j.benchmark_id = r.benchmark_id
            INNER JOIN proofs_batch p
              ON p.benchmark_id = r.benchmark_id
             AND p.batch_idx = r.batch_idx
            WHERE r.ready = true
              AND r.slave IS NOT NULL
              AND p.ready IS NULL
              AND j.stopped IS NULL
              AND j.end_time IS NULL
              AND j.merkle_root_ready = true
              AND j.merkle_proofs_ready IS NULL
            """
        ) or []
        views.proof_artifacts = {
            (str(r["slave"]), str(r["benchmark_id"]), int(r["batch_idx"]))
            for r in art_rows
            if r.get("slave") is not None
        }

        finish_rows = db.fetch_all(
            """
            SELECT DISTINCT r.slave, r.benchmark_id
            FROM root_batch r
            INNER JOIN job j ON j.benchmark_id = r.benchmark_id
            WHERE j.stopped IS NULL
              AND j.end_time IS NULL
              AND j.merkle_root_ready IS NULL
              AND r.slave IS NOT NULL
              AND r.ready = true
              AND EXISTS (
                SELECT 1
                FROM root_batch u
                WHERE u.benchmark_id = r.benchmark_id
                  AND u.ready IS NULL
              )
            """
        ) or []
        finish_map: Dict[str, Set[str]] = {}
        for r in finish_rows:
            slave = r.get("slave")
            bid = r.get("benchmark_id")
            if not slave or not bid:
                continue
            finish_map.setdefault(str(slave), set()).add(str(bid))
        views.finish_root_by_slave = finish_map

        await_rows = db.fetch_all(
            """
            SELECT DISTINCT r.slave AS slave
            FROM proofs_batch p
            INNER JOIN root_batch r
              ON r.benchmark_id = p.benchmark_id
             AND r.batch_idx = p.batch_idx
            INNER JOIN job j ON j.benchmark_id = p.benchmark_id
            WHERE p.ready IS NULL
              AND r.ready = true
              AND r.slave IS NOT NULL
              AND j.stopped IS NULL
              AND j.end_time IS NULL
              AND j.merkle_proofs_ready IS NULL
            """
        ) or []
        views.awaiting_proofs = {
            str(r["slave"]) for r in await_rows if r.get("slave")
        }

        try:
            cap_enabled, cap_views, job_meta = self._refresh_capability_views(now_ms)
            views.cap_enabled = bool(cap_enabled)
            views.cap_views = dict(cap_views or {})
            views.job_meta = dict(job_meta or {})
        except Exception as exc:
            logger.warning("capability views in assign refresh failed: %s", exc)

        online = self._online_slaves(now_ms, refresh=True)
        # Bound work: adaptive SQL is cached; only touch currently-online slaves.
        for slave_name in list(online)[:250]:
            route = self._route_cap_for_slave(slave_name)
            if route <= 0:
                continue
            try:
                views.adaptive_caps[str(slave_name)] = int(
                    self._adaptive_max_concurrent(
                        slave_name, route, log=False, use_cache=True
                    )
                )
            except Exception:
                views.adaptive_caps[str(slave_name)] = int(route)

        with self._assign_views_lock:
            self._assign_views = views
        logger.debug(
            "assign views refreshed artifacts=%s finish_slaves=%s "
            "awaiting=%s caps=%s auth=%s",
            len(views.proof_artifacts),
            len(views.finish_root_by_slave),
            len(views.awaiting_proofs),
            len(views.adaptive_caps),
            len(views.authorized_slaves),
        )

    def _peek_assigned_batches(self, slave_name: str) -> list:
        """Best-effort assigned work without waiting on self.lock."""
        try:
            rows = self.batches
            return [
                b["batch"]
                for b in rows
                if b.get("slave") == slave_name and b.get("end_time") is None
            ]
        except Exception:
            return []

    def _note_mailbox_poll(self, slave_name: str, now_ms: int) -> None:
        with self._poll_seen_lock:
            note_poll_seen(self._poll_seen, slave_name, now_ms)
        self._get_batches_had_live_pollers = True

    def _slave_route(self, slave_name: str) -> Optional[dict]:
        return next(
            (
                row
                for row in (CONFIG.get("slaves") or [])
                if re.match(row.get("name_regex") or r"$^", slave_name)
            ),
            None,
        )

    def _leftover_feeder_loop(self) -> None:
        while True:
            time.sleep(self._get_batches_feeder_sec)
            try:
                self._feed_hungry_slaves()
            except Exception:
                logger.exception("leftover feeder failed")

    def _hungry_slave_items(
        self, now_ms: int, views, only_slave: str | None = None
    ) -> List[dict]:
        if only_slave:
            names = [only_slave]
        else:
            cutoff = int(now_ms) - int(self._get_batches_feeder_hungry_ms)
            with self._poll_seen_lock:
                names = [
                    name
                    for name, seen in self._poll_seen.items()
                    if int(seen or 0) >= cutoff
                ]
        hungry = []
        for slave_name in names:
            telem = self._slave_telemetry.get(slave_name) or {}
            if int(telem.get("paused") or 0) or str(telem.get("state") or "") == "paused":
                continue
            route = self._slave_route(slave_name)
            if not route:
                continue
            route_cap = self._route_cap_for_slave(slave_name)
            if slave_name in views.adaptive_caps:
                max_concurrent = max(0, min(route_cap, int(views.adaptive_caps[slave_name])))
            else:
                max_concurrent = route_cap
            max_concurrent = self._clamp_assign_cap(slave_name, max_concurrent)
            if max_concurrent <= 0:
                continue
            assigned = self._peek_assigned_batches(slave_name)
            seats = max(0, int(max_concurrent) - len(assigned))
            if seats <= 0:
                continue
            hungry.append(
                {
                    "name": slave_name,
                    "seats": seats,
                    "max_concurrent": int(max_concurrent),
                    "assigned": len(assigned),
                    "algo_re": route.get("algorithm_id_regex") or "",
                    "assigned_rows": assigned,
                }
            )
        if hungry:
            gap_by_slave = self._sampling_gap_jobs_by_slave(
                [item["name"] for item in hungry], now_ms
            )
            kept = []
            for item in hungry:
                is_gpu = _slave_work_profile(item["name"]) == "gpu"
                root_cap = sampling_gap_root_intake_cap(
                    max_concurrent=item["max_concurrent"],
                    assigned=item["assigned"],
                    gap_jobs=int(gap_by_slave.get(item["name"]) or 0),
                    keep_last_seat=is_gpu,
                )
                seats = max(0, int(root_cap) - int(item["assigned"]))
                if seats <= 0:
                    continue
                assigned_rows = item.pop("assigned_rows", None) or []
                if is_gpu:
                    item["workers"] = 0
                    item["booked"] = 0
                else:
                    telem = self._slave_telemetry.get(item["name"]) or {}
                    item["workers"] = cpu_lane_count(telem)
                    item["booked"] = cpu_pack_booked(
                        assigned_rows,
                        telem,
                        workers=int(item["workers"] or 0),
                    )
                    if (
                        assigned_rows
                        and int(item["booked"] or 0) <= 0
                        and not _parse_cpu_batch_report(telem.get("batches"))
                    ):
                        # Already running work we cannot size: treat the box as full.
                        item["booked"] = int(item["workers"] or 0)
                item["seats"] = seats
                kept.append(item)
            hungry = kept
        return hungry

    def _leftover_takeable_maps(self, now: float):
        views = self._get_assign_views()
        root_affinity = self._root_affinity_map()
        online_slaves = self._online_slaves(int(now))
        preferred_at_cap: Set[str] = set()
        overflow_benchmark_ids: Set[str] = set()
        active_by_slave: Dict[str, int] = {}
        slaves_with_proof_work: Set[str] = set()
        preferreds_with_unassigned: Set[str] = set()
        unassigned_by_bid: Dict[str, int] = {}
        if STICKY_ROOTS_ENABLED:
            for row in self.batches:
                if row.get("end_time") is not None:
                    continue
                owner = row.get("slave")
                batch = row.get("batch") or {}
                if owner:
                    active_by_slave[str(owner)] = active_by_slave.get(str(owner), 0) + 1
                    if batch.get("sampled_nonces") is not None:
                        slaves_with_proof_work.add(str(owner))
                elif batch.get("sampled_nonces") is None:
                    bid = str(batch.get("benchmark_id") or "")
                    if bid:
                        unassigned_by_bid[bid] = unassigned_by_bid.get(bid, 0) + 1
                    pref = root_affinity.get(bid) if bid else None
                    if pref:
                        preferreds_with_unassigned.add(str(pref))
            if STICKY_OVERFLOW_AT_CAP:
                for preferred in preferreds_with_unassigned:
                    if not preferred or preferred not in online_slaves:
                        continue
                    pref_cap = self._preferred_assign_cap(preferred, views)
                    if pref_cap <= 0:
                        continue
                    if int(active_by_slave.get(preferred) or 0) >= pref_cap:
                        preferred_at_cap.add(preferred)
                        continue
                    if PROOF_PRIORITY_ENABLED and (
                        preferred in slaves_with_proof_work
                        or preferred in views.awaiting_proofs
                    ):
                        preferred_at_cap.add(preferred)
            self._unlock_sticky_leftover_jobs(
                unassigned_by_bid,
                root_affinity,
                online_slaves,
                active_by_slave,
                views.adaptive_caps if views is not None else {},
                overflow_benchmark_ids,
                preferred_at_cap,
            )
            if STICKY_OVERFLOW_IDLE_MS > 0:
                inflight_pref_bids: Set[str] = set()
                unassigned_job_age: Dict[str, int] = {}
                unassigned_pref: Dict[str, str] = {}
                for row in self.batches:
                    batch = row.get("batch") or {}
                    if batch.get("sampled_nonces") is not None:
                        continue
                    if row.get("end_time") is not None:
                        continue
                    bid = str(batch.get("benchmark_id") or "")
                    preferred = root_affinity.get(bid)
                    if not preferred or preferred not in online_slaves:
                        continue
                    if row.get("slave") == preferred:
                        inflight_pref_bids.add(bid)
                        continue
                    if row.get("slave") is not None:
                        continue
                    job_start = batch.get("job_start_time")
                    try:
                        job_age = int(now) - int(job_start)
                    except (TypeError, ValueError):
                        continue
                    prev = unassigned_job_age.get(bid)
                    if prev is None or job_age > prev:
                        unassigned_job_age[bid] = job_age
                        unassigned_pref[bid] = preferred
                for bid, preferred in unassigned_pref.items():
                    pref_working = telem_slave_is_working(
                        self._slave_telemetry.get(str(preferred)) or {}
                    )
                    if owner_idle_unlocks_sticky(
                        active_by_slave.get(preferred), pref_working
                    ):
                        overflow_benchmark_ids.add(bid)
                        preferred_at_cap.add(preferred)
                        continue
                    eff_idle_ms = int(STICKY_OVERFLOW_IDLE_MS)
                    if (
                        STICKY_OVERFLOW_OWNER_IDLE_MS > 0
                        and owner_idle_unlocks_sticky(
                            active_by_slave.get(preferred), pref_working
                        )
                    ):
                        eff_idle_ms = min(eff_idle_ms, int(STICKY_OVERFLOW_OWNER_IDLE_MS))
                    if not should_sticky_idle_overflow(
                        preferred_slave=preferred,
                        preferred_inflight_on_job=bid in inflight_pref_bids,
                        has_unassigned=True,
                        job_age_ms=unassigned_job_age[bid],
                        idle_ms=eff_idle_ms,
                        preferred_online=True,
                        cpu_shared_queue=_slave_work_profile(preferred) != "gpu",
                    ):
                        continue
                    overflow_benchmark_ids.add(bid)
                    preferred_at_cap.add(preferred)
        working_by_slave = {
            name: telem_slave_is_working(self._slave_telemetry.get(name) or {})
            for name in set(active_by_slave) | set(online_slaves)
        }
        return (
            views,
            root_affinity,
            online_slaves,
            overflow_benchmark_ids,
            unassigned_by_bid,
            active_by_slave,
            working_by_slave,
            preferred_at_cap,
        )

    def _takeable_bids_for_hungry(
        self,
        hungry: List[dict],
        *,
        unassigned_by_bid: Dict[str, int],
        root_affinity: Dict[str, str],
        overflow_benchmark_ids: Set[str],
        online_slaves: Set[str],
        active_by_slave: Dict[str, int],
        working_by_slave: Dict[str, bool],
        preferred_at_cap: Optional[Set[str]] = None,
    ) -> Dict[str, Set[str]]:
        out: Dict[str, Set[str]] = {}
        profiles = leftover_profiles_by_bid(self.batches)
        for item in hungry:
            name = item["name"]
            poller_is_gpu = _slave_work_profile(name) == "gpu"
            takeable = takeable_unassigned_by_bid(
                unassigned_by_bid,
                slave_name=name,
                root_affinity=root_affinity,
                overflow_benchmark_ids=overflow_benchmark_ids,
                online_slaves=online_slaves,
                active_by_slave=active_by_slave,
                working_by_slave=working_by_slave,
                preferred_at_cap=preferred_at_cap,
                poller_idle=int(active_by_slave.get(name) or 0) <= 0,
                poller_is_gpu=poller_is_gpu,
                poller_empty_seats=int(item.get("seats") or 0),
                poller_max_concurrent=int(item.get("max_concurrent") or 1),
                bid_profile=profiles,
                poller_profile="gpu" if poller_is_gpu else "cpu",
            )
            out[name] = set(takeable)
        return out

    def _feed_claim_sql(self, claimed: List[dict]) -> list:
        updates = []
        for item in claimed:
            table = "proofs_batch" if item.get("is_proof") else "root_batch"
            updates.append((
                f"""
                UPDATE {table}
                SET slave = %s,
                    start_time = %s,
                    num_attempts = %s
                WHERE benchmark_id = %s
                    AND batch_idx = %s
                    AND ready IS NULL
                    AND slave IS NULL
                """,
                (
                    item["slave"],
                    item.get("start_time"),
                    item["num_attempts"],
                    item["benchmark_id"],
                    item["batch_idx"],
                ),
            ))
        return updates

    def _gpu_release_excess_sql(self, excess: list, slave_name: str) -> list:
        updates = []
        for row in excess:
            batch = (row or {}).get("batch") or {}
            table = (
                "root_batch"
                if batch.get("sampled_nonces") is None
                else "proofs_batch"
            )
            updates.append((
                f"""
                UPDATE {table}
                SET slave = NULL,
                    start_time = NULL,
                    end_time = NULL,
                    num_attempts = GREATEST(num_attempts - 1, 0)
                WHERE benchmark_id = %s
                  AND batch_idx = %s
                  AND slave = %s
                  AND ready IS NULL
                """,
                (batch.get("benchmark_id"), batch.get("batch_idx"), slave_name),
            ))
            row["slave"] = None
            row["start_time"] = None
            row["end_time"] = None
            try:
                row["num_attempts"] = max(0, int(row.get("num_attempts") or 1) - 1)
            except (TypeError, ValueError):
                row["num_attempts"] = 0
        return updates

    def _shed_gpu_over_cap(self) -> int:
        """Drop GPU mailbox rows above the 1+1 clamp so empty cards can take them.

        get-batches never releases excess. Without this, a card that still
        holds 3–4 assigned jobs has zero hungry seats and locks leftovers.
        """
        now_ms = int(time.time() * 1000)
        cutoff = now_ms - int(self._get_batches_feeder_hungry_ms)
        with self._poll_seen_lock:
            names = [
                name
                for name, seen in self._poll_seen.items()
                if int(seen or 0) >= cutoff
                and _slave_work_profile(name) == "gpu"
            ]
        if not names:
            return 0
        wait = min(self._get_batches_lock_wait_sec, 0.2)
        acquired = self.lock.acquire(timeout=wait)
        if not acquired:
            return 0
        released = 0
        updates = []
        try:
            for slave_name in names:
                cap = self._clamp_assign_cap(
                    slave_name, self._route_cap_for_slave(slave_name)
                )
                assigned = [
                    row
                    for row in self.batches
                    if row.get("slave") == slave_name and row.get("end_time") is None
                ]
                if len(assigned) <= cap:
                    continue
                _kept, excess = select_gpu_kept_assigned(assigned, cap)
                if not excess:
                    continue
                updates.extend(self._gpu_release_excess_sql(excess, slave_name))
                released += len(excess)
                logger.info(
                    "gpu clamp shed %s excess batches from %s (cap=%s held=%s)",
                    len(excess),
                    slave_name,
                    cap,
                    len(assigned) - len(excess),
                )
        finally:
            self.lock.release()
        if updates:
            self._enqueue_assign_sql(updates)
        return released

    def _reclaim_assigned_sql(self, released: List[dict]) -> list:
        updates = []
        for item in released or []:
            updates.append((
                """
                UPDATE root_batch
                SET slave = NULL,
                    start_time = NULL,
                    end_time = NULL
                WHERE benchmark_id = %s
                  AND batch_idx = %s
                  AND slave = %s
                  AND ready IS NULL
                """,
                (
                    item.get("benchmark_id"),
                    item.get("batch_idx"),
                    item.get("slave"),
                ),
            ))
        return updates

    def _feed_hungry_slaves(self, only_slave: str | None = None) -> int:
        self._shed_gpu_over_cap()
        now = time.time() * 1000
        views = self._get_assign_views()
        (
            views,
            root_affinity,
            online_slaves,
            overflow_benchmark_ids,
            unassigned_by_bid,
            active_by_slave,
            working_by_slave,
            preferred_at_cap,
        ) = self._leftover_takeable_maps(now)
        wait = min(self._get_batches_lock_wait_sec, 0.2)
        released: List[dict] = []
        acquired = self.lock.acquire(timeout=wait)
        if acquired:
            try:
                released = reclaim_idle_assigned_roots(
                    self.batches,
                    now_ms=int(now),
                    working_by_slave=working_by_slave,
                    unassigned_by_bid=unassigned_by_bid,
                )
            finally:
                self.lock.release()
        elif only_slave is None:
            logger.warning("leftover feeder reclaim lock timeout")
        hungry = self._hungry_slave_items(int(now), views, only_slave=only_slave)
        if not hungry:
            if released:
                self._enqueue_assign_sql(self._reclaim_assigned_sql(released))
                logger.info("leftover feeder reclaimed=%s (no hungry seats)", len(released))
            return 0
        if released:
            (
                views,
                root_affinity,
                online_slaves,
                overflow_benchmark_ids,
                unassigned_by_bid,
                active_by_slave,
                working_by_slave,
                preferred_at_cap,
            ) = self._leftover_takeable_maps(now)
        takeable_by_slave = self._takeable_bids_for_hungry(
            hungry,
            unassigned_by_bid=unassigned_by_bid,
            root_affinity=root_affinity,
            overflow_benchmark_ids=overflow_benchmark_ids,
            online_slaves=online_slaves,
            active_by_slave=active_by_slave,
            working_by_slave=working_by_slave,
            preferred_at_cap=preferred_at_cap,
        )
        acquired = self.lock.acquire(timeout=wait)
        if not acquired:
            logger.warning("leftover feeder lock timeout")
            if released:
                self._enqueue_assign_sql(self._reclaim_assigned_sql(released))
            return 0
        claimed: List[dict] = []
        try:
            proof_claimed = feed_leftovers_one_pass(
                self.batches,
                hungry,
                now=now,
                proofs=True,
                may_take_proof=views.may_take_proof,
            )
            seats_left = {item["name"]: item["seats"] for item in hungry}
            for row in proof_claimed:
                name = row["slave"]
                seats_left[name] = max(0, int(seats_left.get(name) or 0) - 1)
            root_hungry = [
                {
                    "name": item["name"],
                    "seats": seats_left.get(item["name"], item["seats"]),
                    "algo_re": item["algo_re"],
                    "workers": int(item.get("workers") or 0),
                    "booked": int(item.get("booked") or 0),
                }
                for item in hungry
                if seats_left.get(item["name"], item["seats"]) > 0
            ]
            root_claimed = feed_leftovers_one_pass(
                self.batches,
                root_hungry,
                now=now,
                takeable_bids_by_slave=takeable_by_slave,
                proofs=False,
            )
            claimed = proof_claimed + root_claimed
            for row in claimed:
                row["start_time"] = now
        finally:
            self.lock.release()
        updates = []
        if released:
            updates.extend(self._reclaim_assigned_sql(released))
        if claimed:
            updates.extend(self._feed_claim_sql(claimed))
        if updates:
            self._enqueue_assign_sql(updates)
        if claimed or released:
            by_slave: Dict[str, int] = {}
            for row in claimed:
                by_slave[row["slave"]] = by_slave.get(row["slave"], 0) + 1
            logger.info(
                "leftover feeder claimed=%s reclaimed=%s slaves=%s",
                len(claimed),
                len(released),
                len(by_slave),
            )
        return len(claimed)

    def _memory_assigned_batches(self, slave_name: str) -> list:
        self._drop_ready_ghosts()
        acquired = self.lock.acquire(timeout=self._get_batches_lock_wait_sec)
        if not acquired:
            return self._peek_assigned_batches(slave_name)
        try:
            return [
                b["batch"]
                for b in self.batches
                if b.get("slave") == slave_name and b.get("end_time") is None
            ]
        finally:
            self.lock.release()

    def _drop_ready_ghosts(self) -> list:
        """Free seats held by already-submitted ids (no DB)."""
        now_ms = int(time.time() * 1000)
        acquired = self.lock.acquire(timeout=self._get_batches_lock_wait_sec)
        if not acquired:
            return []
        try:
            keep, dropped = drop_ready_ghost_rows(
                self.batches, self._ready_batch_ids, now_ms=now_ms
            )
            if dropped:
                self.batches = keep
        finally:
            self.lock.release()
        if dropped:
            logger.info(
                "dropped %s ready ghost(s) from memory: %s",
                len(dropped),
                dropped[:8],
            )
        return dropped

    def _fill_idle_from_leftovers(
        self,
        slave_name: str,
        slave: dict,
        now: float,
        *,
        max_concurrent: int,
        deadline_mono: float | None,
        root_affinity: dict,
    ):
        """Idle poller grabs matching unassigned leftovers. No ranking.

        Returns None if this slave should use the normal path.
        Returns (batches, sql_updates) when the idle fill ran.
        """
        if int(max_concurrent or 0) <= 0:
            return None
        telem = self._slave_telemetry.get(slave_name) or {}
        if telem_slave_is_working(telem) is True:
            return None
        if self._peek_assigned_batches(slave_name):
            return None
        wait = min(self._get_batches_lock_wait_sec, 0.4)
        if deadline_mono is not None:
            remain = deadline_mono - time.monotonic()
            if remain <= 0:
                return self._peek_assigned_batches(slave_name), []
            wait = min(wait, max(0.05, remain))
        acquired = self.lock.acquire(timeout=wait)
        if not acquired:
            logger.warning("get-batches idle-fill lock timeout slave=%s", slave_name)
            return self._peek_assigned_batches(slave_name), []
        try:
            already = [
                b
                for b in self.batches
                if b.get("slave") == slave_name and b.get("end_time") is None
            ]
            if already:
                return [b["batch"] for b in already], []
            concurrent = []
            updates = []
            algo_re = slave.get("algorithm_id_regex") or ""
            scanned = 0
            idle_is_gpu = _slave_work_profile(slave_name) == "gpu"
            idle_lanes = cpu_lane_count(telem)
            idle_workers = (
                idle_lanes
                if (not idle_is_gpu and idle_lanes > 0)
                else poller_worker_count(telem, is_gpu=idle_is_gpu)
            )
            idle_booked = 0
            for b in self.batches:
                if deadline_mono is not None and time.monotonic() >= deadline_mono:
                    break
                if len(concurrent) >= max_concurrent:
                    break
                scanned += 1
                if b.get("end_time") is not None or b.get("slave"):
                    continue
                batch = b.get("batch") or {}
                if batch.get("sampled_nonces") is not None:
                    continue
                settings = batch.get("settings") or {}
                algo = settings.get("algorithm_id") or ""
                if not algo or not re.match(algo_re, algo):
                    continue
                rem = batch_remaining_nonces(batch)
                if not cpu_pack_candidate_ok(
                    is_proof=False,
                    is_gpu=idle_is_gpu,
                    remaining_nonces=rem,
                    workers=idle_workers,
                    booked=idle_booked,
                ):
                    continue
                b["slave"] = slave_name
                b["start_time"] = now
                b["num_attempts"] = int(b.get("num_attempts") or 0) + 1
                updates.append((
                    """
                    UPDATE root_batch
                    SET slave = %s,
                        start_time = %s,
                        num_attempts = %s
                    WHERE benchmark_id = %s
                        AND batch_idx = %s
                        AND ready IS NULL
                        AND slave IS NULL
                    """,
                    (
                        slave_name,
                        now,
                        b["num_attempts"],
                        batch.get("benchmark_id"),
                        batch.get("batch_idx"),
                    ),
                ))
                concurrent.append(batch)
                idle_booked += rem
            if concurrent:
                logger.info(
                    "idle leftover fill slave=%s claimed=%s scanned=%s",
                    slave_name,
                    len(concurrent),
                    scanned,
                )
            return concurrent, updates
        finally:
            self.lock.release()

    def _get_batches_fast(
        self,
        slave_name: str,
        slave: dict,
        now: float,
        deadline_mono: float | None = None,
    ):
        """Permanent hot path: memory assign + background AssignViews only.

        No adaptive/capability/artifact/finish-root SQL on the request path.
        Roots are ranked from cached hardness/speed (no skip): slow slaves
        see easier tracks first; fast slaves see hard tracks first.
        """
        self._drop_ready_ghosts()
        if deadline_mono is not None and time.monotonic() >= deadline_mono:
            return self._peek_assigned_batches(slave_name), []
        views = self._get_assign_views()
        route_cap = int(slave["max_concurrent_batches"])
        # Honor adaptive cap 0 (load-shed). `dict.get(k) or route` treats 0 as missing.
        if slave_name in views.adaptive_caps:
            max_concurrent = max(0, min(route_cap, int(views.adaptive_caps[slave_name])))
        else:
            max_concurrent = route_cap
        max_concurrent = self._clamp_assign_cap(slave_name, max_concurrent)
        root_affinity = self._root_affinity_map()
        online_slaves = self._online_slaves(int(now))
        preferred_at_cap: Set[str] = set()
        overflow_benchmark_ids: Set[str] = set()
        active_by_slave: Dict[str, int] = {}
        slaves_with_proof_work: Set[str] = set()
        preferreds_with_unassigned: Set[str] = set()
        unassigned_by_bid: Dict[str, int] = {}
        if STICKY_ROOTS_ENABLED:
            for row in self.batches:
                if row.get("end_time") is not None:
                    continue
                owner = row.get("slave")
                batch = row.get("batch") or {}
                if owner:
                    active_by_slave[str(owner)] = active_by_slave.get(str(owner), 0) + 1
                    if batch.get("sampled_nonces") is not None:
                        slaves_with_proof_work.add(str(owner))
                elif batch.get("sampled_nonces") is None:
                    bid = str(batch.get("benchmark_id") or "")
                    if bid:
                        unassigned_by_bid[bid] = unassigned_by_bid.get(bid, 0) + 1
                    pref = root_affinity.get(bid) if bid else None
                    if pref:
                        preferreds_with_unassigned.add(str(pref))
        if STICKY_ROOTS_ENABLED and STICKY_OVERFLOW_AT_CAP:
            for preferred in preferreds_with_unassigned:
                if not preferred or preferred not in online_slaves:
                    continue
                pref_cap = self._preferred_assign_cap(preferred, views)
                if pref_cap <= 0:
                    continue
                if int(active_by_slave.get(preferred) or 0) >= pref_cap:
                    preferred_at_cap.add(preferred)
                    continue
                # Unlock sticky when preferred can take proofs OR is awaiting proofs.
                # Awaiting-only used to warehouse roots: preferred got root_cap=0 on
                # the FAST path while other CPUs still skipped sticky leftovers.
                if PROOF_PRIORITY_ENABLED and (
                    preferred in slaves_with_proof_work
                    or preferred in views.awaiting_proofs
                ):
                    preferred_at_cap.add(preferred)
        if STICKY_ROOTS_ENABLED:
            self._unlock_sticky_leftover_jobs(
                unassigned_by_bid,
                root_affinity,
                online_slaves,
                active_by_slave,
                views.adaptive_caps if views is not None else {},
                overflow_benchmark_ids,
                preferred_at_cap,
            )
        if STICKY_ROOTS_ENABLED and STICKY_OVERFLOW_IDLE_MS > 0:
            inflight_pref_bids: Set[str] = set()
            unassigned_job_age: Dict[str, int] = {}
            unassigned_pref: Dict[str, str] = {}
            for row in self.batches:
                batch = row.get("batch") or {}
                if batch.get("sampled_nonces") is not None:
                    continue
                if row.get("end_time") is not None:
                    continue
                bid = str(batch.get("benchmark_id") or "")
                preferred = root_affinity.get(bid)
                if not preferred or preferred not in online_slaves:
                    continue
                if row.get("slave") == preferred:
                    inflight_pref_bids.add(bid)
                    continue
                if row.get("slave") is not None:
                    continue
                job_start = batch.get("job_start_time")
                try:
                    job_age = int(now) - int(job_start)
                except (TypeError, ValueError):
                    continue
                prev = unassigned_job_age.get(bid)
                if prev is None or job_age > prev:
                    unassigned_job_age[bid] = job_age
                    unassigned_pref[bid] = preferred
            for bid, preferred in unassigned_pref.items():
                pref_working = telem_slave_is_working(
                    self._slave_telemetry.get(str(preferred)) or {}
                )
                if owner_idle_unlocks_sticky(
                    active_by_slave.get(preferred), pref_working
                ):
                    overflow_benchmark_ids.add(bid)
                    preferred_at_cap.add(preferred)
                    continue
                eff_idle_ms = int(STICKY_OVERFLOW_IDLE_MS)
                if (
                    STICKY_OVERFLOW_OWNER_IDLE_MS > 0
                    and owner_idle_unlocks_sticky(
                        active_by_slave.get(preferred), pref_working
                    )
                ):
                    eff_idle_ms = min(eff_idle_ms, int(STICKY_OVERFLOW_OWNER_IDLE_MS))
                if not should_sticky_idle_overflow(
                    preferred_slave=preferred,
                    preferred_inflight_on_job=bid in inflight_pref_bids,
                    has_unassigned=True,
                    job_age_ms=unassigned_job_age[bid],
                    idle_ms=eff_idle_ms,
                    preferred_online=True,
                    cpu_shared_queue=_slave_work_profile(preferred) != "gpu",
                ):
                    continue
                overflow_benchmark_ids.add(bid)
                preferred_at_cap.add(preferred)

        finish_root_bids = views.finish_roots(slave_name)
        if PROOF_PRIORITY_ENABLED and STICKY_ROOTS_ENABLED:
            pending_unfinished_roots = {
                b["batch"]["benchmark_id"]
                for b in self.batches
                if b.get("end_time") is None
                and (b.get("batch") or {}).get("sampled_nonces") is None
            }
            for bid, preferred in root_affinity.items():
                if preferred == slave_name and bid in pending_unfinished_roots:
                    finish_root_bids.add(bid)
        updates = []
        concurrent = []
        last_leftover_bids = leftover_finish_bids(
            unassigned_roots_by_job(self.batches),
            unfinished_roots_by_job(self.batches),
        )
        finish_root_bids.update(last_leftover_bids)
        overflow_benchmark_ids.update(last_leftover_bids)
        if not unassigned_by_bid:
            unassigned_by_bid = unassigned_roots_by_job(self.batches)
        leftover_nonces = leftover_nonces_by_job(self.batches)
        working_by_slave = {
            name: telem_slave_is_working(self._slave_telemetry.get(name) or {})
            for name in set(active_by_slave) | set(online_slaves) | {slave_name}
        }
        poller_is_gpu = _slave_work_profile(slave_name) == "gpu"
        poller_assigned = int(active_by_slave.get(slave_name) or 0)
        takeable_unassigned = takeable_unassigned_by_bid(
            unassigned_by_bid,
            slave_name=slave_name,
            root_affinity=root_affinity,
            overflow_benchmark_ids=overflow_benchmark_ids,
            online_slaves=online_slaves,
            active_by_slave=active_by_slave,
            working_by_slave=working_by_slave,
            poller_idle=poller_assigned <= 0,
            poller_is_gpu=poller_is_gpu,
            poller_empty_seats=max(0, int(max_concurrent) - poller_assigned),
            poller_max_concurrent=int(max_concurrent),
            bid_profile=leftover_profiles_by_bid(self.batches),
            poller_profile="gpu" if poller_is_gpu else "cpu",
        )
        telem = self._slave_telemetry.get(slave_name) or {}
        lanes = cpu_lane_count(telem)
        poller_workers = (
            lanes
            if (not poller_is_gpu and lanes > 0)
            else poller_worker_count(telem, is_gpu=poller_is_gpu)
        )
        has_fat_claimable = claimable_has_fat_leftover(
            unassigned_by_bid=takeable_unassigned,
            leftover_nonces_by_bid=leftover_nonces,
            workers=poller_workers,
            empty_seats=max(1, int(max_concurrent or 1)),
        )
        cap_enabled = bool(views.cap_enabled)
        cap_views = views.cap_views or {}
        job_meta = views.job_meta or {}

        def _fast_root_key(item):
            idx, row = item
            batch = row.get("batch") or {}
            bid = str(batch.get("benchmark_id") or "")
            sticky_own = (
                row.get("end_time") is None
                and (
                    bid in finish_root_bids
                    or root_affinity.get(bid) == slave_name
                )
            )
            feed = feed_leftover_rank(
                unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                remaining_nonces=batch_remaining_nonces(batch),
                original_idx=idx,
                sticky_own=sticky_own,
                is_proof=batch.get("sampled_nonces") is not None,
            )
            if not cap_enabled or batch.get("sampled_nonces") is not None:
                return feed
            meta = job_meta.get(bid) or {}
            challenge = batch.get("challenge") or meta.get("challenge") or ""
            settings = batch.get("settings") or {}
            track_id = settings.get("track_id") or meta.get("track_id") or ""
            hardness = CAPABILITY_SCHEDULER.track_hardness(
                challenge, track_id, views=cap_views
            )
            speed = CAPABILITY_SCHEDULER.slave_speed_ratio(
                slave_name, challenge, track_id, views=cap_views
            )
            start_time = meta.get("start_time")
            try:
                job_age_ms = int(now) - int(start_time) if start_time is not None else 0
            except (TypeError, ValueError):
                job_age_ms = 0
            rest = prefer_shorter_rank_key(
                hardness=hardness,
                slave_speed_ratio=speed,
                job_age_ms=job_age_ms,
                original_idx=idx,
                sticky_own=sticky_own,
                overflow=bid in overflow_benchmark_ids,
            )
            return feed + rest

        root_rows = [
            row for _, row in sorted(enumerate(self.batches), key=_fast_root_key)
        ]
        if deadline_mono is not None and time.monotonic() >= deadline_mono:
            return self._peek_assigned_batches(slave_name), []
        acquired = self.lock.acquire(timeout=self._get_batches_lock_wait_sec)
        if not acquired:
            logger.warning("get-batches assign lock timeout slave=%s", slave_name)
            return self._peek_assigned_batches(slave_name), []
        try:
            assigned = [
                b for b in self.batches
                if b.get("slave") == slave_name and b.get("end_time") is None
            ]
            assigned_proofs = [b for b in assigned if _is_proof_batch_row(b)]
            own_proof_work = False
            for b in self.batches:
                batch = b.get("batch") or {}
                if batch.get("sampled_nonces") is None:
                    continue
                if b.get("end_time") is not None:
                    continue
                if b.get("slave") not in (None, slave_name):
                    continue
                if views.may_take_proof(
                    slave_name, batch["benchmark_id"], int(batch["batch_idx"])
                ):
                    own_proof_work = True
                    break
            # Match slow path: root_cap=0 only when this slave can actually run
            # proof batches now. awaiting_proofs alone idled CPUs while claimable
            # roots sat behind sticky / unfinished jobs.
            has_proof_work = bool(assigned_proofs or own_proof_work)
            kept_assigned, excess_assigned = select_kept_assigned_batches(
                assigned,
                max_concurrent,
                proof_priority=PROOF_PRIORITY_ENABLED and has_proof_work,
                max_roots_while_proofs=PROOF_PRIORITY_MAX_ROOTS,
                always_keep_root_benchmarks=finish_root_bids,
            )
            kept_assigned, crumb_assigned = split_assigned_crumbs(
                kept_assigned,
                workers=poller_workers,
                max_concurrent=max_concurrent,
                unassigned_by_bid=unassigned_by_bid,
                leftover_nonces_by_bid=leftover_nonces,
                has_fat_claimable=has_fat_claimable,
            )
            if crumb_assigned:
                excess_assigned = list(excess_assigned) + list(crumb_assigned)
            kept_started, excess_assigned = retain_started_cpu_excess(
                excess_assigned,
                is_cpu=_slave_work_profile(slave_name) == "cpu",
            )
            if kept_started:
                kept_assigned = list(kept_assigned) + list(kept_started)
            for b in excess_assigned:
                batch = b["batch"]
                table = (
                    "root_batch"
                    if batch.get("sampled_nonces") is None
                    else "proofs_batch"
                )
                updates.append((
                    f"""
                    UPDATE {table}
                    SET slave = NULL,
                        start_time = NULL,
                        end_time = NULL,
                        num_attempts = GREATEST(num_attempts - 1, 0)
                    WHERE benchmark_id = %s
                      AND batch_idx = %s
                      AND slave = %s
                      AND ready IS NULL
                    """,
                    (batch["benchmark_id"], batch["batch_idx"], slave_name),
                ))
                b["slave"] = None
                b["start_time"] = None
                b["end_time"] = None
                b["num_attempts"] = max(0, int(b.get("num_attempts") or 0) - 1)

            concurrent = [b["batch"] for b in kept_assigned]
            for b in kept_assigned:
                if b.get("start_time") is None:
                    b["start_time"] = now
                    batch = b.get("batch") or {}
                    table = (
                        "proofs_batch"
                        if batch.get("sampled_nonces") is not None
                        else "root_batch"
                    )
                    updates.append((
                        f"""
                        UPDATE {table}
                        SET start_time = %s
                        WHERE benchmark_id = %s
                          AND batch_idx = %s
                          AND slave = %s
                          AND start_time IS NULL
                        """,
                        (now, batch.get("benchmark_id"), batch.get("batch_idx"), slave_name),
                    ))
            concurrent_by_bench: Dict[str, int] = {}
            concurrent_roots = sum(
                1 for batch in concurrent if batch.get("sampled_nonces") is None
            )
            for b in kept_assigned:
                bid = b["batch"]["benchmark_id"]
                concurrent_by_bench[bid] = concurrent_by_bench.get(bid, 0) + 1

            root_cap_while_proofs = (
                PROOF_PRIORITY_MAX_ROOTS if has_proof_work else max_concurrent
            )
            per_bench_cap = seat_per_bench_cap(
                max_concurrent=max_concurrent,
                configured=int(CONFIG.get("max_batches_per_benchmark") or 0),
            )
            empty_seats = max(0, int(max_concurrent) - len(kept_assigned))
            gap_jobs = int(
                (
                    self._sampling_gap_jobs_by_slave([slave_name], int(now)) or {}
                ).get(slave_name, 0)
            )
            root_intake_cap = sampling_gap_root_intake_cap(
                max_concurrent=max_concurrent,
                assigned=len(kept_assigned),
                gap_jobs=gap_jobs,
                keep_last_seat=_slave_work_profile(slave_name) == "gpu",
            )
            feed_empty_seats = max(1, empty_seats or int(max_concurrent or 1))
            held_root_bids = [
                str((b.get("batch") or {}).get("benchmark_id") or "")
                for b in kept_assigned
                if not _is_proof_batch_row(b)
            ]
            fill_bid = pick_fill_bid(
                held_root_bids,
                takeable_unassigned,
                leftover_nonces,
                workers=poller_workers,
                empty_seats=feed_empty_seats,
                has_fat_claimable=has_fat_claimable,
            )
            poller_assigned_roots = sum(
                1 for b in kept_assigned if not _is_proof_batch_row(b)
            )
            taking_roots = 0
            held_last_leftover = slave_holds_last_leftover(
                kept_assigned, last_leftover_bids
            )

            # Last leftover first so a 1-seat box does not take a proof while
            # the only remaining root of another job sits unassigned.
            deadline_hit = False
            for phase, rows in (
                ("finish", root_rows),
                ("proof", self.batches),
                ("root", root_rows),
            ):
                if deadline_hit:
                    break
                for b in rows:
                    if deadline_mono is not None and time.monotonic() >= deadline_mono:
                        logger.warning(
                            "get-batches assign deadline slave=%s", slave_name
                        )
                        deadline_hit = True
                        break
                    if len(concurrent) >= max_concurrent:
                        break
                    if b.get("end_time") is not None:
                        continue
                    batch = b.get("batch") or {}
                    bid = str(batch.get("benchmark_id") or "")
                    is_proof = batch.get("sampled_nonces") is not None
                    if (
                        b.get("slave")
                        and ready_phase_key(str(batch.get("id") or ""), is_proof=is_proof)
                        in self._ready_batch_ids
                    ):
                        continue
                    finishes = bid in last_leftover_bids
                    if should_skip_foreign_root_for_last_leftover(
                        holds_last_leftover=held_last_leftover,
                        candidate_is_last_leftover=finishes,
                        is_proof=is_proof,
                        empty_seats=empty_seats,
                        max_concurrent=max_concurrent,
                        poller_is_gpu=poller_is_gpu,
                    ):
                        continue
                    if (
                        not is_proof
                        and (poller_assigned_roots + taking_roots) >= root_intake_cap
                    ):
                        continue
                    if phase == "finish":
                        if is_proof or not finishes:
                            continue
                    elif phase == "proof":
                        if not is_proof:
                            continue
                    elif is_proof or finishes:
                        continue
                    if b.get("slave") == slave_name:
                        continue
                    if not re.match(
                        slave["algorithm_id_regex"],
                        batch["settings"]["algorithm_id"],
                    ):
                        continue
                    if is_proof:
                        if not views.may_take_proof(
                            slave_name, bid, int(batch["batch_idx"])
                        ):
                            continue
                    else:
                        if (
                            not finishes
                            and PROOF_PRIORITY_ENABLED
                            and has_proof_work
                            and bid not in finish_root_bids
                            and concurrent_roots >= root_cap_while_proofs
                        ):
                            continue
                        preferred = root_affinity.get(bid)
                        if (
                            not finishes
                            and should_skip_root_for_slave(
                            slave_name,
                            preferred,
                            online_slaves,
                            preferred_at_cap=bool(
                                preferred and preferred in preferred_at_cap
                            ),
                            poller_idle=owner_idle_unlocks_sticky(
                                active_by_slave.get(slave_name),
                                working_by_slave.get(slave_name),
                            ),
                            preferred_working=working_by_slave.get(preferred)
                            if preferred
                            else None,
                            poller_is_gpu=poller_is_gpu,
                        )
                            and bid not in overflow_benchmark_ids
                        ):
                            continue
                        if should_hold_unowned_gpu_for_idle(
                            algorithm_id=batch["settings"]["algorithm_id"],
                            preferred_slave=preferred,
                            slave_inflight=_slave_gpu_inflight(
                                slave_name, active_by_slave, slaves_with_proof_work
                            ),
                        ):
                            continue
                        if concurrent_by_bench.get(bid, 0) >= per_bench_cap:
                            continue
                        sticky_own = (
                            finishes
                            or bid in finish_root_bids
                            or root_affinity.get(bid) == slave_name
                        )
                        pack_booked = cpu_pack_booked(
                            concurrent,
                            self._slave_telemetry.get(slave_name) or {},
                            workers=poller_workers,
                        )
                        pack_hole = cpu_worker_hole(poller_workers, pack_booked)
                        if not cpu_pack_candidate_ok(
                            is_proof=False,
                            is_gpu=poller_is_gpu,
                            remaining_nonces=batch_remaining_nonces(batch),
                            workers=poller_workers,
                            booked=pack_booked,
                        ):
                            continue
                        if not same_job_fill_allows(
                            fill_bid=fill_bid,
                            bid=bid,
                            sticky_own=sticky_own,
                            unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                            pack_cross_job=(
                                not poller_is_gpu
                                and pack_booked > 0
                                and pack_hole > 0
                            ),
                        ):
                            continue
                        if (not finishes) and should_skip_crumb_for_empty_seat(
                            remaining_nonces=batch_remaining_nonces(batch),
                            unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                            workers=poller_workers,
                            empty_seats=max(1, empty_seats or int(max_concurrent or 1)),
                            poller_assigned=poller_assigned_roots,
                            taking_this_poll=taking_roots,
                            has_fat_claimable=has_fat_claimable,
                            sticky_own=sticky_own,
                        ):
                            continue
                    owner = b.get("slave")
                    if not batch_owner_stealable(
                        now_ms=int(now),
                        slave=owner,
                        start_time=b.get("start_time"),
                        algorithm_id=batch["settings"]["algorithm_id"],
                        online_slaves=online_slaves,
                        is_proof=is_proof,
                        owner_active=active_by_slave.get(str(owner)) if owner else None,
                        owner_working=telem_slave_is_working(
                            self._slave_telemetry.get(str(owner)) or {}
                        )
                        if owner
                        else None,
                        unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                        remaining_nonces=batch_remaining_nonces(batch),
                    ):
                        continue
                    b["slave"] = slave_name
                    b["start_time"] = now
                    b["num_attempts"] = int(b.get("num_attempts") or 0) + 1
                    table = "proofs_batch" if is_proof else "root_batch"
                    updates.append((
                        f"""
                        UPDATE {table}
                        SET slave = %s,
                            start_time = %s,
                            num_attempts = %s
                        WHERE benchmark_id = %s
                            AND batch_idx = %s
                            AND ready IS NULL
                            AND (slave IS NULL OR slave = %s OR slave = %s)
                        """,
                        (
                            slave_name,
                            now,
                            b["num_attempts"],
                            batch["benchmark_id"],
                            batch["batch_idx"],
                            slave_name,
                            owner,
                        ),
                    ))
                    concurrent.append(batch)
                    concurrent_by_bench[bid] = concurrent_by_bench.get(bid, 0) + 1
                    if not is_proof:
                        concurrent_roots += 1
                        taking_roots += 1
                        if not fill_bid:
                            fill_bid = str(bid)
        finally:
            self.lock.release()
        if not concurrent:
            logger.debug("no batches available for %s (fast)", slave_name)
        return concurrent, updates

    def _get_batches_light(self, slave_name: str, slave: dict, now: float):
        """Legacy name — delegates to permanent fast path."""
        return self._get_batches_fast(slave_name, slave, now)


    def start(self):
        app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

        allowed_exact_paths = {"/get-batches"}
        allowed_prefixes = (
            "/submit-batch-root/",
            "/submit-batch-proofs/",
            "/submit-batch-error/",
            "/submit-batch-audit/",
        )

        @app.middleware("http")
        async def block_unexpected_paths(request: Request, call_next):
            path = request.url.path
            if path not in allowed_exact_paths and not path.startswith(allowed_prefixes):
                return JSONResponse(status_code=404, content={"detail": "Not Found"})
            return await call_next(request)

        poll_executor = ThreadPoolExecutor(
            max_workers=GET_BATCHES_POLL_THREADS,
            thread_name_prefix="get-batches",
        )

        def _get_batch_worker(request: Request):
            if (slave_name := canonicalize_pool_slave_name(request.headers.get('User-Agent', None))) is None:
                return "User-Agent header is required", 403
            if not any(re.match(slave["name_regex"], slave_name) for slave in CONFIG["slaves"]):
                logger.warning(f"slave {slave_name} does not match any regex. rejecting get-batch request")
                raise HTTPException(status_code=403, detail="Unregistered slave")
            self._require_authorized_slave(slave_name)

            slave = next((slave for slave in CONFIG["slaves"] if re.match(slave["name_regex"], slave_name)), None)

            concurrent = []
            updates = []
            now = time.time() * 1000

            # Optional Phase C telemetry (query params and/or X-InnoPool-* headers).
            # Stock slaves that omit fields keep concurrent CPU cap at the fleet default.
            try:
                telemetry = parse_slave_telemetry(
                    query_params=dict(request.query_params),
                    headers=request.headers,
                )
            except Exception:
                telemetry = {}
            if telemetry:
                self._remember_slave_telemetry(slave_name, telemetry, int(now))
            self._note_mailbox_poll(slave_name, int(now))
            self._touch_slave_seen(slave_name, int(now))

            # Mailbox peek only. Leftover assign is the feeder thread so a
            # wave of empty CPUs cannot all take the leftover lock.
            started_mono = time.monotonic()
            poll_token = None
            with self._get_batches_inflight_lock:
                self._get_batches_inflight += 1
                self._get_batches_start_seq += 1
                poll_token = self._get_batches_start_seq
                self._get_batches_starts[poll_token] = started_mono
            try:
                mailbox = self._peek_assigned_batches(slave_name)
                headers = self._audit_fetch_headers(slave_name)
                headers.update(self._control_headers(slave_name))
                return JSONResponse(
                    content=jsonable_encoder(mailbox),
                    headers=headers,
                )
            except Exception as exc:
                logger.warning("get-batches mailbox failed for %s: %s", slave_name, exc)
                return JSONResponse(content=jsonable_encoder([]))
            finally:
                elapsed_ms = int((time.monotonic() - started_mono) * 1000)
                with self._get_batches_inflight_lock:
                    self._get_batches_inflight = max(0, self._get_batches_inflight - 1)
                    if poll_token is not None:
                        self._get_batches_starts.pop(poll_token, None)
                    self._get_batches_last_assign_ms = elapsed_ms
                    self._get_batches_last_mailbox_ok_mono = time.monotonic()
                if (
                    self._get_batches_handler_deadline_ms > 0
                    and elapsed_ms >= self._get_batches_handler_deadline_ms
                ):
                    logger.warning(
                        "get-batches mailbox slow slave=%s elapsed=%sms",
                        slave_name,
                        elapsed_ms,
                    )
            slot_types = self._slot_types_for_slave(slave_name)
            slot_benchmark_ids = set()
            starved_slot_benchmarks = {}
            if slot_types:
                # Maint is throttled; slot views come from cache (no per-poll SQL).
                self._maybe_maintain_slots(slot_types, int(now))
                slot_benchmark_ids, starved_slot_benchmarks = self._cached_slot_views(
                    slot_types, int(now)
                )
            root_affinity = self._root_affinity_map()
            # Always load heartbeats: sticky affinity + dark-owner root reclaim.
            online_slaves = self._online_slaves(int(now))
            # preferred_at_cap is a misnomer retained for callers: members of this
            # set lose exclusive sticky lock so other live CPUs may take roots.
            preferred_at_cap: Set[str] = set()
            # Specific benchmarks unlocked by idle reclaim — prioritized for pickup.
            overflow_benchmark_ids: Set[str] = set()
            active_by_slave: Dict[str, int] = {}
            slaves_with_proof_work: Set[str] = set()
            preferreds_with_unassigned: Set[str] = set()
            unassigned_by_bid: Dict[str, int] = {}
            if STICKY_ROOTS_ENABLED:
                for row in self.batches:
                    if row.get("end_time") is not None:
                        continue
                    owner = row.get("slave")
                    batch = row.get("batch") or {}
                    if owner:
                        active_by_slave[str(owner)] = active_by_slave.get(str(owner), 0) + 1
                        if batch.get("sampled_nonces") is not None:
                            slaves_with_proof_work.add(str(owner))
                    elif batch.get("sampled_nonces") is None:
                        bid = str(batch.get("benchmark_id") or "")
                        if bid:
                            unassigned_by_bid[bid] = unassigned_by_bid.get(bid, 0) + 1
                        pref = root_affinity.get(bid) if bid else None
                        if pref:
                            preferreds_with_unassigned.add(str(pref))
            if STICKY_ROOTS_ENABLED and STICKY_OVERFLOW_AT_CAP:
                # Only evaluate preferreds that currently have unassigned roots.
                # Use in-memory active/proof signals — avoid N adaptive/awaiting
                # DB queries across the whole affinity map on every poll.
                for preferred in preferreds_with_unassigned:
                    if not preferred or preferred not in online_slaves:
                        continue
                    pref_cap = self._preferred_assign_cap(preferred, views)
                    if pref_cap <= 0:
                        continue
                    if int(active_by_slave.get(preferred) or 0) >= pref_cap:
                        preferred_at_cap.add(preferred)
                        continue
                    if PROOF_PRIORITY_ENABLED and preferred in slaves_with_proof_work:
                        preferred_at_cap.add(preferred)
            if STICKY_ROOTS_ENABLED:
                self._unlock_sticky_leftover_jobs(
                    unassigned_by_bid,
                    root_affinity,
                    online_slaves,
                    active_by_slave,
                    {},
                    overflow_benchmark_ids,
                    preferred_at_cap,
                )

            # Idle reclaim is independent of AT_CAP overflow. With
            # SLAVE_STICKY_OVERFLOW_AT_CAP=false the fleet still must release
            # aged leftovers when the preferred owner is online but not working
            # that job (otherwise roots warehouse forever while CPUs idle).
            if STICKY_ROOTS_ENABLED and STICKY_OVERFLOW_IDLE_MS > 0:
                inflight_pref_bids: Set[str] = set()
                unassigned_job_age: Dict[str, int] = {}
                unassigned_pref: Dict[str, str] = {}
                for row in self.batches:
                    batch = row.get("batch") or {}
                    if batch.get("sampled_nonces") is not None:
                        continue
                    if row.get("end_time") is not None:
                        continue
                    bid = str(batch.get("benchmark_id") or "")
                    preferred = root_affinity.get(bid)
                    if not preferred or preferred not in online_slaves:
                        continue
                    if row.get("slave") == preferred:
                        inflight_pref_bids.add(bid)
                        continue
                    if row.get("slave") is not None:
                        continue
                    job_start = batch.get("job_start_time")
                    try:
                        job_age = int(now) - int(job_start)
                    except (TypeError, ValueError):
                        continue
                    prev = unassigned_job_age.get(bid)
                    if prev is None or job_age > prev:
                        unassigned_job_age[bid] = job_age
                        unassigned_pref[bid] = preferred
                for bid, preferred in unassigned_pref.items():
                    # Fully-idle preferred → unlock immediately so between-job
                    # gaps do not warehouse leftovers while the fleet sits empty.
                    pref_working = telem_slave_is_working(
                        self._slave_telemetry.get(str(preferred)) or {}
                    )
                    if owner_idle_unlocks_sticky(
                        active_by_slave.get(preferred), pref_working
                    ):
                        overflow_benchmark_ids.add(bid)
                        if preferred not in preferred_at_cap:
                            preferred_at_cap.add(preferred)
                        continue
                    eff_idle_ms = int(STICKY_OVERFLOW_IDLE_MS)
                    if (
                        STICKY_OVERFLOW_OWNER_IDLE_MS > 0
                        and owner_idle_unlocks_sticky(
                            active_by_slave.get(preferred), pref_working
                        )
                    ):
                        eff_idle_ms = min(eff_idle_ms, int(STICKY_OVERFLOW_OWNER_IDLE_MS))
                    if not should_sticky_idle_overflow(
                        preferred_slave=preferred,
                        preferred_inflight_on_job=bid in inflight_pref_bids,
                        has_unassigned=True,
                        job_age_ms=unassigned_job_age[bid],
                        idle_ms=eff_idle_ms,
                        preferred_online=True,
                    ):
                        continue
                    overflow_benchmark_ids.add(bid)
                    if preferred not in preferred_at_cap:
                        preferred_at_cap.add(preferred)
                    logger.debug(
                        "sticky idle overflow preferred=%s bid=%s "
                        "(unassigned leftovers, owner not inflight on job, idle_ms=%s)",
                        preferred,
                        bid[:8],
                        eff_idle_ms,
                    )

            # Free concurrent slots held by completed batches before assign.
            # Skip the DB round-trip when this slave has no in-memory assignments.
            # Throttle: per-poll N× ready probes was a major DB stampede.
            now_i_pre = int(now)
            if (
                now_i_pre >= int(self._purge_touch_until.get(slave_name) or 0)
                and any(
                    row.get("slave") == slave_name and row.get("end_time") is None
                    for row in self.batches
                )
            ):
                self._purge_ready_assigned(slave_name)
                self._purge_touch_until[slave_name] = now_i_pre + self._purge_interval_ms

            # ALL DB / heavy shared reads happen OUTSIDE self.lock. Holding the
            # lock across capability refresh + job meta GROUP BY was serializing
            # every slave poll behind one Postgres round-trip.
            route_cap = int(slave["max_concurrent_batches"])
            max_concurrent = self._adaptive_max_concurrent(slave_name, route_cap)
            per_bench_cap = seat_per_bench_cap(
                max_concurrent=max_concurrent,
                configured=int(CONFIG.get("max_batches_per_benchmark") or 0),
            )
            leftover_nonces = leftover_nonces_by_job(self.batches)
            if not unassigned_by_bid:
                unassigned_by_bid = unassigned_roots_by_job(self.batches)
            poller_is_gpu = _slave_work_profile(slave_name) == "gpu"
            slow_telem = self._slave_telemetry.get(slave_name) or {}
            slow_lanes = cpu_lane_count(slow_telem)
            poller_workers = (
                slow_lanes
                if (not poller_is_gpu and slow_lanes > 0)
                else poller_worker_count(slow_telem, is_gpu=poller_is_gpu)
            )

            now_i = int(now)
            proof_candidates = []
            if PROOF_PRIORITY_ENABLED:
                for b in self.batches:
                    batch = b["batch"]
                    if batch.get("sampled_nonces") is None or b["end_time"] is not None:
                        continue
                    if b["slave"] not in (None, slave_name):
                        continue
                    proof_candidates.append(b)
            artifact_hits = {}
            for b in proof_candidates:
                batch = b["batch"]
                key = (str(batch["benchmark_id"]), int(batch["batch_idx"]))
                if key not in artifact_hits:
                    artifact_hits[key] = self._cached_root_artifacts(
                        slave_name, batch["benchmark_id"], batch["batch_idx"], now_i
                    )
            own_proof_work = [
                b for b in proof_candidates
                if artifact_hits.get(
                    (str(b["batch"]["benchmark_id"]), int(b["batch"]["batch_idx"])),
                    False,
                )
            ]
            awaiting_proofs = (
                PROOF_PRIORITY_ENABLED and self._slave_awaiting_proofs(slave_name, now_i)
            )
            cap_enabled, cap_views, job_meta = self._cached_capability_views(now_i)
            cap_settings = capability_settings(CONFIG)
            live_telem = self._slave_telemetry.get(slave_name) or {}
            slave_tier = CAPABILITY_SCHEDULER.settings(CONFIG)["default_tier"]
            if cap_enabled:
                try:
                    # Never skip_cache here — live cores already feed the tier helper;
                    # skip_cache forced a DB round-trip on every poll per slave.
                    slave_tier = CAPABILITY_SCHEDULER.slave_tier(
                        slave_name,
                        fetch_one=get_db_conn().fetch_one,
                        config=CONFIG,
                        now_ms=now_i,
                        live_cores=live_telem.get("cores"),
                        live_ram_gb=live_telem.get("ram_gb"),
                        skip_cache=False,
                    )
                except Exception:
                    pass

            finish_root_bids: Set[str] = set()
            if PROOF_PRIORITY_ENABLED:
                # MUST stay outside self.lock — this hits Postgres.
                finish_root_bids = self._cached_finish_root_benchmarks(slave_name, now_i)
                if STICKY_ROOTS_ENABLED:
                    pending_unfinished_roots = {
                        b["batch"]["benchmark_id"]
                        for b in self.batches
                        if b.get("end_time") is None
                        and (b.get("batch") or {}).get("sampled_nonces") is None
                    }
                    for bid, preferred in root_affinity.items():
                        if preferred == slave_name and bid in pending_unfinished_roots:
                            finish_root_bids.add(bid)
            def has_artifacts(bid: str, batch_idx: int) -> bool:
                return bool(artifact_hits.get((str(bid), int(batch_idx)), False))

            with self.lock:
                last_leftover_bids = leftover_finish_bids(
                    unassigned_roots_by_job(self.batches),
                    unfinished_roots_by_job(self.batches),
                )
                finish_root_bids.update(last_leftover_bids)
                overflow_benchmark_ids.update(last_leftover_bids)
                # Fair-share: cap how many concurrent batches any single benchmark may hold
                # on this slave, so one benchmark can't drain every slot and starve the other
                # challenges (the batches are ordered oldest-precommit-first). Default to a
                # quarter of the slave's capacity when not explicitly configured.

                assigned = [
                    b for b in self.batches
                    if b["slave"] == slave_name and b["end_time"] is None
                ]
                assigned_proofs = [b for b in assigned if _is_proof_batch_row(b)]
                # root_cap=0 only when this slave can actually run proof batches now.
                # awaiting_proofs alone (esp. sampling gap) was idling CPUs with
                # "no batches available" while hundreds of root batches were pending.
                has_proof_work = bool(assigned_proofs or own_proof_work)
                root_cap_while_proofs = (
                    PROOF_PRIORITY_MAX_ROOTS if has_proof_work else max_concurrent
                )
                kept_assigned, excess_assigned = select_kept_assigned_batches(
                    assigned,
                    max_concurrent,
                    proof_priority=PROOF_PRIORITY_ENABLED and has_proof_work,
                    max_roots_while_proofs=PROOF_PRIORITY_MAX_ROOTS,
                    always_keep_root_benchmarks=finish_root_bids,
                )
                working_by_slave = {
                    name: telem_slave_is_working(self._slave_telemetry.get(name) or {})
                    for name in set(active_by_slave) | set(online_slaves) | {slave_name}
                }
                takeable_unassigned = takeable_unassigned_by_bid(
                    unassigned_by_bid,
                    slave_name=slave_name,
                    root_affinity=root_affinity,
                    overflow_benchmark_ids=overflow_benchmark_ids,
                    online_slaves=online_slaves,
                    active_by_slave=active_by_slave,
                    working_by_slave=working_by_slave,
                    poller_idle=len(assigned) <= 0,
                    poller_is_gpu=poller_is_gpu,
                    poller_empty_seats=max(0, int(max_concurrent) - len(assigned)),
                    poller_max_concurrent=int(max_concurrent),
                    bid_profile=leftover_profiles_by_bid(self.batches),
                    poller_profile="gpu" if poller_is_gpu else "cpu",
                )
                has_fat_claimable = claimable_has_fat_leftover(
                    unassigned_by_bid=takeable_unassigned,
                    leftover_nonces_by_bid=leftover_nonces,
                    workers=poller_workers,
                    empty_seats=max(1, int(max_concurrent or 1)),
                )
                kept_assigned, crumb_assigned = split_assigned_crumbs(
                    kept_assigned,
                    workers=poller_workers,
                    max_concurrent=max_concurrent,
                    unassigned_by_bid=unassigned_by_bid,
                    leftover_nonces_by_bid=leftover_nonces,
                    has_fat_claimable=has_fat_claimable,
                )
                if crumb_assigned:
                    excess_assigned = list(excess_assigned) + list(crumb_assigned)
                kept_started, excess_assigned = retain_started_cpu_excess(
                    excess_assigned,
                    is_cpu=_slave_work_profile(slave_name) == "cpu",
                )
                if kept_started:
                    kept_assigned = list(kept_assigned) + list(kept_started)
                if excess_assigned:
                    logger.info(
                        f"releasing {len(excess_assigned)} excess batches from {slave_name} "
                        f"(adaptive cap={max_concurrent}"
                        f"{', proof_only_root_cap=' + str(PROOF_PRIORITY_MAX_ROOTS) if (PROOF_PRIORITY_ENABLED and has_proof_work) else ''}"
                        f"{', awaiting_proofs=1' if awaiting_proofs else ''})"
                    )
                    for b in excess_assigned:
                        batch = b["batch"]
                        table = "root_batch" if batch["sampled_nonces"] is None else "proofs_batch"  # nosec B608 — two hardcoded table names, no user input
                        updates.append((
                            f"""
                            UPDATE {table}
                            SET slave = NULL,
                                start_time = NULL,
                                end_time = NULL,
                                num_attempts = GREATEST(num_attempts - 1, 0)
                            WHERE benchmark_id = %s
                              AND batch_idx = %s
                              AND slave = %s
                              AND ready IS NULL
                            """,
                            (batch["benchmark_id"], batch["batch_idx"], slave_name)
                        ))
                        b["slave"] = None
                        b["start_time"] = None
                        b["end_time"] = None
                        b["num_attempts"] = max(0, b["num_attempts"] - 1)

                concurrent = [b["batch"] for b in kept_assigned]
                held_last_leftover = slave_holds_last_leftover(
                    kept_assigned, last_leftover_bids
                )
                concurrent_by_bench = {}
                concurrent_roots = sum(
                    1 for batch in concurrent if batch.get("sampled_nonces") is None
                )
                for b in kept_assigned:
                        bid = b["batch"]["benchmark_id"]
                        concurrent_by_bench[bid] = concurrent_by_bench.get(bid, 0) + 1

                empty_seats = max(0, int(max_concurrent) - len(kept_assigned))
                gap_jobs = int(
                    (
                        self._sampling_gap_jobs_by_slave([slave_name], int(now)) or {}
                    ).get(slave_name, 0)
                )
                root_intake_cap = sampling_gap_root_intake_cap(
                    max_concurrent=max_concurrent,
                    assigned=len(kept_assigned),
                    gap_jobs=gap_jobs,
                    keep_last_seat=_slave_work_profile(slave_name) == "gpu",
                )
                feed_empty_seats = max(1, empty_seats or int(max_concurrent or 1))
                held_root_bids = [
                    str((b.get("batch") or {}).get("benchmark_id") or "")
                    for b in kept_assigned
                    if not _is_proof_batch_row(b)
                ]
                fill_bid = pick_fill_bid(
                    held_root_bids,
                    takeable_unassigned,
                    leftover_nonces,
                    workers=poller_workers,
                    empty_seats=feed_empty_seats,
                    has_fat_claimable=has_fat_claimable,
                )
                poller_assigned_roots = concurrent_roots
                taking_roots = 0

                need_assign = len(concurrent) < max_concurrent

                def _batch_meta(batch):
                    bid = batch["benchmark_id"]
                    meta = job_meta.get(bid) or {}
                    challenge = batch.get("challenge") or meta.get("challenge") or ""
                    settings = batch.get("settings") or {}
                    track_id = settings.get("track_id") or meta.get("track_id") or ""
                    hardness = (
                        CAPABILITY_SCHEDULER.track_hardness(
                            challenge, track_id, views=cap_views
                        )
                        if cap_enabled
                        else 0.0
                    )
                    speed = (
                        CAPABILITY_SCHEDULER.slave_speed_ratio(
                            slave_name, challenge, track_id, views=cap_views
                        )
                        if cap_enabled
                        else 1.0
                    )
                    start_time = meta.get("start_time")
                    job_age_ms = (
                        int(now) - int(start_time)
                        if start_time is not None
                        else 0
                    )
                    roots_ready = int(meta.get("roots_ready") or 0)
                    return challenge, track_id, hardness, speed, job_age_ms, roots_ready

                # Own proofs first, then other proofs, then own sticky leftovers,
                # then sticky-idle-overflow leftovers (unlocked for the fleet),
                # then starved slotted roots, then capability-ranked roots.
                def _batch_priority(item):
                    idx, row = item
                    batch = row["batch"]
                    is_proof = batch.get("sampled_nonces") is not None
                    bid = batch["benchmark_id"]
                    sticky_own = (
                        (not is_proof)
                        and row.get("end_time") is None
                        and (
                            bid in finish_root_bids
                            or root_affinity.get(bid) == slave_name
                        )
                    )
                    feed = feed_leftover_rank(
                        unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                        remaining_nonces=batch_remaining_nonces(batch),
                        original_idx=idx,
                        sticky_own=sticky_own,
                        is_proof=is_proof,
                    )
                    own_proof = is_proof and has_artifacts(
                        batch["benchmark_id"], batch["batch_idx"]
                    )
                    starved_root = (
                        (not is_proof)
                        and batch["benchmark_id"] in starved_slot_benchmarks
                    )
                    sticky_own_unassigned = (
                        (not is_proof)
                        and row.get("slave") is None
                        and row.get("end_time") is None
                        and root_affinity.get(batch["benchmark_id"]) == slave_name
                    )
                    overflow_root = (
                        (not is_proof)
                        and row.get("slave") is None
                        and row.get("end_time") is None
                        and batch["benchmark_id"] in overflow_benchmark_ids
                    )
                    if (
                        not cap_enabled
                        or is_proof
                        or sticky_own_unassigned
                        or overflow_root
                        or starved_root
                    ):
                        return feed + (
                            0
                            if own_proof
                            else 1
                            if is_proof
                            else 2
                            if sticky_own_unassigned
                            else 3
                            if overflow_root
                            else 4
                            if starved_root
                            else 5,
                            -starved_slot_benchmarks.get(batch["benchmark_id"], 0),
                            idx,
                        )
                    _, _, hardness, speed, job_age_ms, roots_ready = _batch_meta(batch)
                    return feed + assign_rank_tuple(
                        is_proof=False,
                        own_proof=False,
                        starved_root=False,
                        starved_boost=starved_slot_benchmarks.get(batch["benchmark_id"], 0),
                        original_idx=idx,
                        slave_tier=slave_tier,
                        hardness=hardness,
                        slave_speed_ratio=speed,
                        job_age_ms=job_age_ms,
                        roots_ready=roots_ready,
                        hard_hardness=cap_settings["hard_hardness"],
                        hard_min_tier=cap_settings["hard_min_tier"],
                    )

                ordered_batches = []
                if need_assign:
                    ordered_batches = [
                        b for _, b in sorted(enumerate(self.batches), key=_batch_priority)
                    ]

                def _has_easier_claimable(min_hardness: float) -> bool:
                    if not cap_enabled:
                        return False
                    for row in ordered_batches:
                        batch = row["batch"]
                        if batch.get("sampled_nonces") is not None:
                            continue
                        if row.get("end_time") is not None:
                            continue
                        if row.get("slave") not in (None,):
                            continue
                        bid = batch["benchmark_id"]
                        if slot_types and bid not in slot_benchmark_ids:
                            continue
                        if not re.match(
                            slave["algorithm_id_regex"],
                            batch["settings"]["algorithm_id"],
                        ):
                            continue
                        preferred = root_affinity.get(bid)
                        if should_skip_root_for_slave(
                            slave_name,
                            preferred,
                            online_slaves,
                            preferred_at_cap=bool(
                                preferred and preferred in preferred_at_cap
                            ),
                            poller_idle=owner_idle_unlocks_sticky(
                                active_by_slave.get(slave_name),
                                working_by_slave.get(slave_name),
                            ),
                            preferred_working=working_by_slave.get(preferred)
                            if preferred
                            else None,
                            poller_is_gpu=poller_is_gpu,
                        ):
                            if bid not in overflow_benchmark_ids:
                                continue
                        if should_hold_unowned_gpu_for_idle(
                            algorithm_id=batch["settings"]["algorithm_id"],
                            preferred_slave=preferred,
                            slave_inflight=_slave_gpu_inflight(
                                slave_name, active_by_slave, slaves_with_proof_work
                            ),
                        ):
                            continue
                        _, _, hardness, _, job_age_ms, _ = _batch_meta(batch)
                        if hardness < min_hardness or job_age_ms >= cap_settings["age_out_ms"]:
                            return True
                    return False

                def assign_pass(respect_cap):
                    nonlocal concurrent_roots, fill_bid, taking_roots
                    for b in ordered_batches:
                        batch = b["batch"]
                        bid = batch["benchmark_id"]
                        is_proof = batch.get("sampled_nonces") is not None
                        finishes = (not is_proof) and bid in last_leftover_bids
                        if should_skip_foreign_root_for_last_leftover(
                            holds_last_leftover=held_last_leftover,
                            candidate_is_last_leftover=finishes,
                            is_proof=is_proof,
                            empty_seats=empty_seats,
                            max_concurrent=max_concurrent,
                            poller_is_gpu=poller_is_gpu,
                        ):
                            continue
                        if (
                            not is_proof
                            and (poller_assigned_roots + taking_roots) >= root_intake_cap
                        ):
                            continue
                        if len(concurrent) >= max_concurrent:
                            break
                        if (
                            b["slave"] == slave_name or
                            not re.match(slave["algorithm_id_regex"], batch["settings"]["algorithm_id"]) or
                            b["end_time"] is not None
                        ):
                            continue
                        if slot_types and bid not in slot_benchmark_ids and not finishes:
                            continue
                        if is_proof and not has_artifacts(bid, batch["batch_idx"]):
                            continue
                        preferred = root_affinity.get(bid)
                        if (not finishes) and (not is_proof) and should_skip_root_for_slave(
                            slave_name,
                            preferred,
                            online_slaves,
                            preferred_at_cap=bool(
                                preferred and preferred in preferred_at_cap
                            ),
                            poller_idle=owner_idle_unlocks_sticky(
                                active_by_slave.get(slave_name),
                                working_by_slave.get(slave_name),
                            ),
                            preferred_working=working_by_slave.get(preferred)
                            if preferred
                            else None,
                            poller_is_gpu=poller_is_gpu,
                        ):
                            if bid not in overflow_benchmark_ids:
                            continue
                        if (not is_proof) and should_hold_unowned_gpu_for_idle(
                            algorithm_id=batch["settings"]["algorithm_id"],
                            preferred_slave=preferred,
                            slave_inflight=_slave_gpu_inflight(
                                slave_name, active_by_slave, slaves_with_proof_work
                            ),
                        ):
                            continue
                        if cap_enabled and (not is_proof) and (not finishes):
                            _, _, hardness, _, job_age_ms, _ = _batch_meta(batch)
                            if should_skip_hard_for_weak(
                                slave_tier=slave_tier,
                                hardness=hardness,
                                hard_hardness=cap_settings["hard_hardness"],
                                hard_min_tier=cap_settings["hard_min_tier"],
                                has_easier_claimable=_has_easier_claimable(
                                    cap_settings["hard_hardness"]
                                ),
                                job_age_ms=job_age_ms,
                                age_out_ms=cap_settings["age_out_ms"],
                            ):
                                continue
                        if (
                            (not finishes)
                            and PROOF_PRIORITY_ENABLED
                            and has_proof_work
                            and (not is_proof)
                            and bid not in finish_root_bids
                            and concurrent_roots >= root_cap_while_proofs
                        ):
                            continue
                        owner = b.get("slave")
                        if not batch_owner_stealable(
                            now_ms=int(now),
                            slave=owner,
                            start_time=b.get("start_time"),
                            algorithm_id=batch["settings"]["algorithm_id"],
                            online_slaves=online_slaves,
                            is_proof=is_proof,
                            owner_active=active_by_slave.get(str(owner)) if owner else None,
                            owner_working=telem_slave_is_working(
                                self._slave_telemetry.get(str(owner)) or {}
                            )
                            if owner
                            else None,
                            unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                            remaining_nonces=batch_remaining_nonces(batch),
                        ):
                            continue
                        if respect_cap and concurrent_by_bench.get(bid, 0) >= per_bench_cap:
                            continue
                        if not is_proof:
                            sticky_own = (
                                finishes
                                or bid in finish_root_bids
                                or root_affinity.get(bid) == slave_name
                            )
                            pack_booked = cpu_pack_booked(
                                concurrent,
                                self._slave_telemetry.get(slave_name) or {},
                                workers=poller_workers,
                            )
                            pack_hole = cpu_worker_hole(poller_workers, pack_booked)
                            if not cpu_pack_candidate_ok(
                                is_proof=False,
                                is_gpu=poller_is_gpu,
                                remaining_nonces=batch_remaining_nonces(batch),
                                workers=poller_workers,
                                booked=pack_booked,
                            ):
                                continue
                            if not same_job_fill_allows(
                                fill_bid=fill_bid,
                                bid=bid,
                                sticky_own=sticky_own,
                                unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                                pack_cross_job=(
                                    not poller_is_gpu
                                    and pack_booked > 0
                                    and pack_hole > 0
                                ),
                            ):
                                continue
                            if (not finishes) and should_skip_crumb_for_empty_seat(
                                remaining_nonces=batch_remaining_nonces(batch),
                                unassigned_on_job=unassigned_by_bid.get(str(bid), 0),
                                workers=poller_workers,
                                empty_seats=max(1, empty_seats or int(max_concurrent or 1)),
                                poller_assigned=poller_assigned_roots,
                                taking_this_poll=taking_roots,
                                has_fat_claimable=has_fat_claimable,
                                sticky_own=sticky_own,
                            ):
                            continue
                        b["slave"] = slave_name
                        b["start_time"] = now
                        b["num_attempts"] += 1
                        concurrent_by_bench[bid] = concurrent_by_bench.get(bid, 0) + 1
                        table = "root_batch" if not is_proof else "proofs_batch"  # nosec B608 — two hardcoded table names, no user input
                        slot_state = "proof" if is_proof else "root"
                        updates.append((
                            f"""
                            UPDATE {table}
                            SET slave = %s,
                                start_time = %s,
                                num_attempts = %s
                            WHERE benchmark_id = %s
                                AND batch_idx = %s
                            """,
                            (slave_name, now, b["num_attempts"], batch["benchmark_id"], batch["batch_idx"])
                        ))
                        if slot_types:
                            updates.append((
                                """
                                UPDATE benchmark_slot
                                SET last_activity_at = %s,
                                    state = %s
                                WHERE benchmark_id = %s
                                """,
                                (now, slot_state, batch["benchmark_id"])
                        ))
                        concurrent.append(batch)
                        if not is_proof:
                            concurrent_roots += 1
                            taking_roots += 1
                            if not fill_bid:
                                fill_bid = bid

                # Pass 1: spread across benchmarks (respect per-benchmark cap) so all
                # challenges advance together. Pass 2: if slots remain because few
                # benchmarks are active, fill them ignoring the cap (use full capacity).
                if need_assign and ordered_batches:
                assign_pass(respect_cap=True)
                assign_pass(respect_cap=False)
                if PROOF_PRIORITY_ENABLED and has_proof_work:
                    logger.info(
                        f"proof_only slave={slave_name} proofs_assigned="
                        f"{sum(1 for batch in concurrent if batch.get('sampled_nonces') is not None)} "
                        f"roots_assigned={concurrent_roots} "
                        f"root_cap={PROOF_PRIORITY_MAX_ROOTS} own_proof_work={len(own_proof_work)} "
                        f"awaiting_proofs={int(awaiting_proofs)} "
                        f"finish_root_jobs={len(finish_root_bids)}"
                    )
                assigned_starved = [
                    batch["id"]
                    for batch in concurrent
                    if batch["sampled_nonces"] is None
                    and batch["benchmark_id"] in starved_slot_benchmarks
                ]
                if assigned_starved:
                    logger.info(
                        f"prioritized {len(assigned_starved)} starved slot batches for "
                        f"{slave_name}: {assigned_starved[:8]}"
                    )
            if len(concurrent) == 0:
                logger.debug(f"no batches available for {slave_name}")
            if len(updates) > 0:
                self._enqueue_assign_sql(updates)
            # Final safety net: never hand batches that are already ready in DB.
            # In-memory ghosts (submit/run race) can still sit in concurrent with
            # end_time=None even though root_batch.ready=true — that trapped
            # max_concurrent=1 slaves in resubmit loops.
            # Per-batch ready probes on every poll were catastrophic under fleet
            # load. Ghosts are handled by throttled purge + run() reload.
            if concurrent and os.environ.get("GET_BATCHES_READY_CHECK", "0") == "1":
                filtered = []
                dropped_ids = []
                for batch in concurrent:
                    bid = batch.get("benchmark_id")
                    bidx = batch.get("batch_idx")
                    is_proof = batch.get("sampled_nonces") is not None
                    table = "proofs_batch" if is_proof else "root_batch"  # nosec B608
                    row = get_db_conn().fetch_one(
                        f"""
                        SELECT 1 AS ok
                        FROM {table}
                        WHERE benchmark_id = %s
                          AND batch_idx = %s
                          AND ready = true
                        LIMIT 1
                        """,
                        (bid, int(bidx)),
                    )
                    if row is not None:
                        dropped_ids.append(batch.get("id"))
                        continue
                    filtered.append(batch)
                if dropped_ids:
                    logger.info(
                        "get-batches dropped %s already-ready batch(es) for %s: %s",
                        len(dropped_ids),
                        slave_name,
                        dropped_ids[:8],
                    )
                    self._purge_ready_assigned(slave_name)
                    concurrent = filtered
            logger.debug(
                f"get-batches slave={slave_name} assigned={len(concurrent)} "
                f"cap={max_concurrent} route_cap={route_cap} adaptive={max_concurrent != route_cap}"
            )
            with self._get_batches_inflight_lock:
                self._get_batches_inflight = max(0, self._get_batches_inflight - 1)
            return JSONResponse(
                content=jsonable_encoder(concurrent),
                headers=self._audit_fetch_headers(slave_name),
            )

        @app.route('/get-batches', methods=['GET'])
        async def get_batch(request: Request):
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(
                poll_executor, _get_batch_worker, request
            )

        def find_batch(batch_id: str, request: Request):
            if (slave_name := canonicalize_pool_slave_name(request.headers.get('User-Agent', None))) is None:
                raise HTTPException(status_code=403, detail="User-Agent header is required")
            self._require_authorized_slave(slave_name)
            
            with self.lock:
                b = next((
                    b for b in self.batches
                    if (
                        b["batch"]["id"] == batch_id and 
                        b["slave"] == slave_name and
                        b["end_time"] is None and
                        (
                            'error' in request.url.path or
                            (b["batch"]["sampled_nonces"] is None) == ('root' in request.url.path)
                        )
                    )
                ), None)
                if b is None:
                    raise HTTPException(
                        status_code=408, 
                        detail=f"Slave {slave_name} posted to {request.url.path}, but either took too long, or was not assigned this batch."
                    )
            
            return slave_name, b

        def _heartbeat(slave_name: str) -> None:
            """A root/proof submit is a live slave. Do not wait for get-batches."""
            if not slave_name:
                return
            try:
                self._touch_slave_seen(slave_name, int(time.time() * 1000))
            except Exception:
                logger.debug("slave_seen touch on submit failed for %s", slave_name)

        def _retire_batch_id(batch_id: str, *, is_proof: bool = False):
            """Mark in-memory copies of this phase finished and drop them.

            Root and proof share an id. Retiring a submitted root must not
            drop the proof row or remember the id as globally done.
            Only call this when the phase is actually done (submitted or closed).
            """
            if batch_id:
                self._ready_batch_ids.add(ready_phase_key(batch_id, is_proof=is_proof))
            end_ms = int(time.time() * 1000)
            with self.lock:
                keep = []
                for row in self.batches:
                    batch = row.get("batch") or {}
                    if batch.get("id") != batch_id:
                        keep.append(row)
                        continue
                    row_is_proof = batch.get("sampled_nonces") is not None
                    if row_is_proof == is_proof:
                        row["end_time"] = end_ms
                        continue
                    keep.append(row)
                self.batches = keep

        def _release_assigned_batch_id(batch_id: str, *, is_proof: bool = False):
            """Unassign this phase so another slave can take it.

            A failed attempt is not done. Adding it to _ready_batch_ids hid
            last leftovers (92f771d1 batch 106) after SQL released them.
            """
            if batch_id:
                self._ready_batch_ids.discard(ready_phase_key(batch_id, is_proof=is_proof))
            with self.lock:
                for row in self.batches:
                    batch = row.get("batch") or {}
                    if batch.get("id") != batch_id:
                        continue
                    row_is_proof = batch.get("sampled_nonces") is not None
                    if row_is_proof != is_proof:
                        continue
                    row["slave"] = None
                    row["start_time"] = None
                    row["end_time"] = None

        def _root_already_ready(benchmark_id: str, batch_idx: int) -> bool:
            row = get_db_conn().fetch_one(
                """
                SELECT 1 AS ok
                FROM root_batch
                WHERE benchmark_id = %s
                  AND batch_idx = %s
                  AND ready = true
                LIMIT 1
                """,
                (benchmark_id, batch_idx),
            )
            return row is not None

        def _proofs_already_ready(benchmark_id: str, batch_idx: int) -> bool:
            row = get_db_conn().fetch_one(
                """
                SELECT 1 AS ok
                FROM proofs_batch
                WHERE benchmark_id = %s
                  AND batch_idx = %s
                  AND ready = true
                LIMIT 1
                """,
                (benchmark_id, batch_idx),
            )
            return row is not None

        @app.post('/submit-batch-error/{batch_id}')
        async def submit_batch_error(batch_id: str, request: Request):
            result = await request.json()
            error = result.get("error", "")
            benchmark_id, batch_idx_s = batch_id.rsplit("_", 1)
            batch_idx = int(batch_idx_s)
            slave_name = canonicalize_pool_slave_name(request.headers.get("User-Agent"))
            b = None
            try:
                slave_name, b = find_batch(batch_id, request)
            except HTTPException as exc:
                if exc.status_code != 408:
                    raise
                # In-memory miss (restart / run() reload / steal). Fall back to DB
                # ownership so slaves are not stuck 408-retrying forever.
                self._require_authorized_slave(slave_name)
                row = get_db_conn().fetch_one(
                    """
                    SELECT num_attempts, 'root' AS kind
                    FROM root_batch
                    WHERE benchmark_id = %s
                      AND batch_idx = %s
                      AND slave = %s
                      AND ready IS NULL
                    UNION ALL
                    SELECT num_attempts, 'proof' AS kind
                    FROM proofs_batch
                    WHERE benchmark_id = %s
                      AND batch_idx = %s
                      AND slave = %s
                      AND ready IS NULL
                    LIMIT 1
                    """,
                    (
                        benchmark_id,
                        batch_idx,
                        slave_name,
                        benchmark_id,
                        batch_idx,
                        slave_name,
                    ),
                )
                if row is None:
                    # Truly stale — ack so the slave drops local result.json.
                    # Do not retire: the batch may still be pending unassigned.
                    logger.warning(
                        "stale error submit for %s from %s (not assigned) — acking to clear slave loop",
                        batch_id,
                        slave_name,
                    )
                    _release_assigned_batch_id(batch_id, is_proof=False)
                    _release_assigned_batch_id(batch_id, is_proof=True)
                    return submit_ack("duplicate_accepted", note="stale_assignment")
                b = {
                    "num_attempts": int(row.get("num_attempts") or 0),
                    "batch": {
                        "sampled_nonces": [] if row.get("kind") == "proof" else None,
                    },
                }
                logger.warning(
                    "accepted error submit for %s from %s via DB ownership fallback",
                    batch_id,
                    slave_name,
                )

            logger.warning(f"slave {slave_name} reported failure for {batch_id}: {error}")

            if _is_infrastructure_error(error):
                self._quarantine_slave(slave_name, error)
                _release_assigned_batch_id(
                    batch_id,
                    is_proof=(b or {}).get("batch", {}).get("sampled_nonces") is not None,
                )
                return {"status": "QUARANTINED"}

            is_proof = b["batch"]["sampled_nonces"] is not None
            stop_benchmark = _batch_failure_stops_benchmark(
                error,
                b["num_attempts"],
                CONFIG["max_batch_attempts"],
            )
            if stop_benchmark:
                queries = [
                    (
                        """
                        UPDATE job
                        SET stopped = True
                        WHERE benchmark_id = %s 
                        """, 
                        (
                            benchmark_id,
                        )
                    )
                ]
            else:
                if _is_cuda_driver_error(error):
                    logger.warning(
                        "CUDA driver error on %s from %s; releasing batch, benchmark %s stays open",
                        batch_id,
                        slave_name,
                        benchmark_id,
                    )
                table_name = "root_batch" if not is_proof else "proofs_batch"  # nosec B608 — two hardcoded table names, no user input
                queries = [
                    (
                        f"""
                        UPDATE {table_name}
                        SET slave = NULL,
                            start_time = NULL
                        WHERE benchmark_id = %s 
                            AND batch_idx = %s
                            AND slave = %s
                        """, 
                        (
                            benchmark_id,
                            batch_idx,
                            slave_name,
                        )
                    )
                ]
            get_db_conn().execute_many(*queries)
            if stop_benchmark:
                _retire_batch_id(batch_id, is_proof=is_proof)
            else:
                _release_assigned_batch_id(batch_id, is_proof=is_proof)

            return submit_ack("accepted")

        @app.post('/submit-batch-root/{batch_id}')
        async def submit_batch_root(batch_id: str, request: Request):
            benchmark_id, batch_idx_s = batch_id.split("_", 1)
            batch_idx = int(batch_idx_s)
            orphan = False
            try:
            slave_name, b = find_batch(batch_id, request)
            except HTTPException as exc:
                if exc.status_code != 408:
                    raise
                slave_name = canonicalize_pool_slave_name(request.headers.get("User-Agent"))
                self._require_authorized_slave(slave_name)
                if _root_already_ready(benchmark_id, batch_idx):
                    _retire_batch_id(batch_id, is_proof=False)
                    logger.debug(
                        "idempotent root accept for already-ready %s from %s",
                        batch_id,
                        slave_name,
                    )
                    _heartbeat(slave_name)
                    return submit_ack("duplicate_accepted")
                # Assignment raced away (ghost replace / steal) but work is still
                # unfinished — accept the root from the slave that computed it.
                orphan = True
                b = None
                logger.warning(
                    "accepting orphaned root submit for %s from %s",
                    batch_id,
                    slave_name,
                )
            try:
                result = await request.json()
                merkle_root = MerkleHash.from_str(result["merkle_root"])
                solution_quality = result["solution_quality"]
                if not (isinstance(solution_quality, list) and all(isinstance(x, int) for x in solution_quality)):
                    raise ValueError("solution_quality must be a list of integers")
                if b is not None:
                    expected_nonces = int(b["batch"]["num_nonces"])
                else:
                    row = get_db_conn().fetch_one(
                        """
                        SELECT LEAST(
                            B.batch_size,
                            B.num_nonces - A.batch_idx * B.batch_size
                        )::INT AS num_nonces
                        FROM root_batch A
                        INNER JOIN job B ON A.benchmark_id = B.benchmark_id
                        WHERE A.benchmark_id = %s
                          AND A.batch_idx = %s
                          AND A.ready IS NULL
                        """,
                        (benchmark_id, batch_idx),
                    )
                    if row is None or row.get("num_nonces") is None:
                        # Job/batch already closed (common after reboot / outage).
                        # Ack 200 so the slave stops retry-churning a dead result.
                        logger.warning(
                            "stale orphan root for %s from %s (batch not open) — acking",
                            batch_id,
                            slave_name,
                        )
                        _retire_batch_id(batch_id, is_proof=False)
                        _heartbeat(slave_name)
                        return submit_ack("duplicate_accepted", note="stale_closed_batch")
                    expected_nonces = int(row["num_nonces"])
                if len(solution_quality) != expected_nonces:
                    raise ValueError(
                        f"solution_quality length {len(solution_quality)} != expected {expected_nonces}"
                    )
                logger.debug(f"slave {slave_name} submitted root for {batch_id}")
            except Exception as e:
                logger.error(f"slave {slave_name} submitted INVALID root for {batch_id}: {e}")
                raise HTTPException(status_code=400, detail="INVALID root")

            # Capability EMA: learn slave×track runtime for affinity ranking.
            try:
                if b is not None:
                    settings_obj = b["batch"].get("settings") or {}
                    challenge = b["batch"].get("challenge") or ""
                    track_id = settings_obj.get("track_id") or ""
                    start_ms = b.get("start_time")
                    end_ms = int(time.time() * 1000)
                    if start_ms is not None:
                        runtime_ms = max(1.0, float(end_ms) - float(start_ms))
                        nonces = float(b["batch"].get("num_nonces") or 0)
                        mpn = runtime_ms / nonces if nonces > 0 else None
                        update_slave_track_ema(
                            execute=get_db_conn().execute,
                            fetch_one=get_db_conn().fetch_one,
                            slave_name=slave_name,
                            challenge=challenge,
                            track_id=track_id,
                            runtime_ms=runtime_ms,
                            ms_per_nonce=mpn,
                            now_ms=end_ms,
                            alpha=capability_settings(CONFIG).get("ema_alpha", 0.3),
                        )
            except Exception as exc:
                logger.debug("slave_track_ema update failed: %s", exc)

            queries = [
                (
                    """
                    UPDATE root_batch
                    SET ready = true,
                        end_time = (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT,
                        slave = COALESCE(slave, %s)
                    WHERE benchmark_id = %s 
                        AND batch_idx = %s
                        AND ready IS NULL
                    """, 
                    (
                        slave_name,
                        benchmark_id,
                        batch_idx
                    )
                ),
                (
                    """
                    UPDATE batch_data
                    SET merkle_root = %s,
                        solution_quality = %s,
                        average_quality = %s
                    WHERE benchmark_id = %s 
                        AND batch_idx = %s                    
                    """,
                    (
                        merkle_root.to_str(),
                        json.dumps(solution_quality),
                        sum(solution_quality) // len(solution_quality),
                        benchmark_id,
                        batch_idx
                    )
                )
            ]
            get_db_conn().execute_many(*queries)
            _retire_batch_id(batch_id, is_proof=False)
            _heartbeat(slave_name)

            # Quality audit: pick nonces only now that the slave has committed
            # to its quality list. Old slaves ignore the extra ack field.
            audit_nonces = _request_audit(
                benchmark_id=benchmark_id,
                batch_idx=batch_idx,
                slave_name=slave_name,
                batch=(b or {}).get("batch"),
                solution_quality=solution_quality,
            )
            ack = submit_ack("accepted")
            if audit_nonces:
                ack["audit_nonces"] = audit_nonces
            return ack

        def _request_audit(*, benchmark_id, batch_idx, slave_name, batch, solution_quality):
            """Insert a batch_audit request row and return the nonces to ask for.

            Never raises: an audit bookkeeping failure must not fail the root.
            """
            try:
                settings = audit_settings(CONFIG)
                if not settings["enabled"]:
                    return []
                # No-op once created; retries if the DB was not up at boot.
                ensure_audit_schema(get_db_conn())
                if not (batch and batch.get("settings") and batch.get("rand_hash")):
                    row = get_db_conn().fetch_one(
                        """
                        SELECT settings, rand_hash, challenge, algorithm, batch_size
                        FROM job
                        WHERE benchmark_id = %s
                        """,
                        (benchmark_id,),
                    )
                    if row is None:
                        return []
                    batch = {
                        "settings": row["settings"],
                        "rand_hash": row["rand_hash"],
                        "challenge": row["challenge"],
                        "algorithm": row["algorithm"],
                        "start_nonce": int(batch_idx) * int(row["batch_size"]),
                    }
                # Never sampled (no verifier can judge it / leaves too big to post).
                if str(batch.get("challenge") or "") in settings.get("skip_challenges", ()):
                    return []
                # Dispatchers without a leaf archive (C3) can never answer.
                if slave_audit_exempt(slave_name, settings):
                    return []
                start_nonce = int(batch.get("start_nonce") or 0)
                nonces = choose_audit_nonces(
                    start_nonce,
                    solution_quality,
                    leaves_per_batch=settings["leaves_per_batch"],
                    include_max_quality=settings["include_max_quality"],
                )
                if not nonces:
                    return []
                record_audit_request(
                    get_db_conn(),
                    benchmark_id=benchmark_id,
                    batch_idx=batch_idx,
                    slave=slave_name,
                    challenge=str(batch.get("challenge") or ""),
                    algorithm=batch.get("algorithm"),
                    settings=batch["settings"],
                    rand_hash=str(batch["rand_hash"]),
                    nonces=nonces,
                    expected_qualities=[solution_quality[n - start_nonce] for n in nonces],
                )
                return nonces
            except Exception as exc:
                logger.warning("audit request for %s_%s failed: %s", benchmark_id, batch_idx, exc)
                return []

        @app.post('/submit-batch-audit/{batch_id}')
        async def submit_batch_audit(batch_id: str, request: Request):
            """Slave delivers the original leaves the root ack asked for."""
            if (slave_name := canonicalize_pool_slave_name(request.headers.get('User-Agent', None))) is None:
                raise HTTPException(status_code=403, detail="User-Agent header is required")
            self._require_authorized_slave(slave_name)
            try:
                benchmark_id, batch_idx_s = batch_id.split("_", 1)
                batch_idx = int(batch_idx_s)
            except Exception:
                raise HTTPException(status_code=400, detail="bad batch id")
            try:
                body = await request.json()
            except Exception:
                raise HTTPException(status_code=400, detail="INVALID audit body")
            # Slaves >= 0.1.23 name the row (fetches); older ones mean the sample.
            audit_id = None
            if isinstance(body, dict) and body.get("audit_id") is not None:
                try:
                    audit_id = int(body["audit_id"])
                except Exception:
                    raise HTTPException(status_code=400, detail="bad audit_id")
            req = fetch_audit_request(get_db_conn(), benchmark_id=benchmark_id, batch_idx=batch_idx, audit_id=audit_id)
            if req is None:
                # No request outstanding (audit disabled, row pruned, or never asked).
                # Ack so the slave drops it instead of retrying forever.
                return submit_ack("duplicate_accepted", note="no_audit_request")
            if req["slave"] != slave_name:
                logger.warning(
                    "audit leaves for %s from %s but requested from %s",
                    batch_id, slave_name, req["slave"],
                )
                raise HTTPException(status_code=403, detail="audit was requested from a different slave")
            if req["status"] != "requested":
                return submit_ack("duplicate_accepted", note=f"audit_{req['status']}")
            if isinstance(body, dict) and body.get("unavailable") and not body.get("leaves"):
                # Fetch the slave cannot serve (archive expired / never written).
                mark_audit_unavailable(get_db_conn(), audit_id=int(req["id"]), reason=str(body["unavailable"]))
                self._forget_audit_fetch(int(req["id"]))
                logger.warning("slave %s cannot serve audit #%s for %s: %s", slave_name, req["id"], batch_id, body["unavailable"])
                return submit_ack("accepted", note="unavailable_recorded")
            try:
                leaves = validate_audit_leaves(
                    body,
                    requested_nonces=req["requested_nonces"],
                    max_leaf_bytes=audit_settings(CONFIG)["max_leaf_bytes"],
                )
                if not leaves:
                    raise ValueError("no leaves")
            except Exception as exc:
                logger.error("slave %s submitted INVALID audit leaves for %s: %s", slave_name, batch_id, exc)
                raise HTTPException(status_code=400, detail="INVALID audit leaves")
            # Merkle check: the leaf must be the one committed under the
            # batch's merkle_root at root submit. Only possible when the slave
            # sent a branch and the root is still in batch_data.
            merkle_ok = {}
            if any(leaf.get("branch") for leaf in leaves):
                root_row = fetch_batch_root(get_db_conn(), benchmark_id=benchmark_id, batch_idx=batch_idx)
                if root_row and root_row.get("merkle_root"):
                    start_nonce = batch_idx * int(root_row["batch_size"])
                    for leaf in leaves:
                        merkle_ok[int(leaf["nonce"])] = verify_leaf_branch(
                            leaf, merkle_root=root_row["merkle_root"], start_nonce=start_nonce
                        )
                    bad = [n for n, ok in merkle_ok.items() if ok is False]
                    if bad:
                        logger.error(
                            "slave %s audit #%s for %s: leaves %s do NOT match committed merkle root",
                            slave_name, req["id"], batch_id, bad,
                        )
            store_audit_leaves(get_db_conn(), audit_id=int(req["id"]), leaves=leaves, merkle_ok=merkle_ok)
            if req.get("kind") == "fetch":
                self._forget_audit_fetch(int(req["id"]))
            _heartbeat(slave_name)
            logger.debug("slave %s delivered %s audit leaves for %s (audit #%s)", slave_name, len(leaves), batch_id, req["id"])
            return submit_ack("accepted")

        @app.post('/submit-batch-proofs/{batch_id}')
        async def submit_batch_proofs(batch_id: str, request: Request):
            try:
            slave_name, b = find_batch(batch_id, request)
            except HTTPException as exc:
                if exc.status_code == 408:
                    benchmark_id, batch_idx_s = batch_id.split("_", 1)
                    if _proofs_already_ready(benchmark_id, int(batch_idx_s)):
                        _retire_batch_id(batch_id, is_proof=True)
                        proof_slave = canonicalize_pool_slave_name(
                            request.headers.get("User-Agent")
                        )
                        logger.debug(
                            "idempotent proofs accept for already-ready %s from %s",
                            batch_id,
                            proof_slave,
                        )
                        _heartbeat(proof_slave)
                        Thread(
                            target=assemble_ready_proofs,
                            args=(benchmark_id,),
                            name=f"assemble-proof-{benchmark_id[:8]}",
                            daemon=True,
                        ).start()
                        return submit_ack("duplicate_accepted")
                raise
            try:
                result = await request.json()
                merkle_proofs = [MerkleProof.from_dict(x) for x in result["merkle_proofs"]]
                logger.debug(f"slave {slave_name} submitted proofs for {batch_id}")
            except Exception as e:
                logger.error(f"slave {slave_name} submitted INVALID proofs for {batch_id}: {e}")
                raise HTTPException(status_code=400, detail="INVALID proofs")
            # Update proofs table with merkle proofs
            benchmark_id, batch_idx = batch_id.split("_")
            batch_idx = int(batch_idx)
            get_db_conn().execute_many(*[
                (
                    """
                    UPDATE proofs_batch
                    SET ready = true,
                        end_time = (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT
                    WHERE benchmark_id = %s 
                        AND batch_idx = %s
                    """, 
                    (benchmark_id, batch_idx)
                ),
                (
                    """
                    UPDATE batch_data
                    SET merkle_proofs = %s
                    WHERE benchmark_id = %s 
                        AND batch_idx = %s
                    """, 
                    (
                        json.dumps([x.to_dict() for x in merkle_proofs]), 
                        benchmark_id, 
                        batch_idx
                    )
                )
            ])
            _retire_batch_id(batch_id, is_proof=True)
            _heartbeat(slave_name)
            Thread(
                target=assemble_ready_proofs,
                args=(benchmark_id,),
                name=f"assemble-proof-{benchmark_id[:8]}",
                daemon=True,
            ).start()
            return submit_ack("accepted")
            
        ensure_audit_schema(get_db_conn())
        thread = Thread(target=lambda: uvicorn.run(app, host="0.0.0.0", port=5115, access_log=False))  # nosec B104 — container binds all interfaces; nginx controls external exposure
        thread.daemon = True
        thread.start()

        logger.info(f"webserver started on 0.0.0.0:5115")
