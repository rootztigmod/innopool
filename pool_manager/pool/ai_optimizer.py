"""
Read-only AI pool optimizer.

The AI optimizer asks DeepSeek for a structured recommendation using stable
operator context plus live autopilot telemetry. It never applies changes itself;
recommendations are stored for review and future guarded execution.
"""
from __future__ import annotations

import json
import logging
import math
import os
import time
from pathlib import Path
from typing import Any

import requests

from pool import autopilot
from pool import database as db
from pool import ops_metrics

logger = logging.getLogger("pool.ai_optimizer")

AI_OPTIMIZER_MODE = os.environ.get("AI_OPTIMIZER_MODE", "off").lower()
AI_OPTIMIZER_ENABLED = os.environ.get("AI_OPTIMIZER_ENABLED", "false").lower() in (
    "1",
    "true",
    "yes",
    "on",
)
AI_OPTIMIZER_INTERVAL_S = int(os.environ.get("AI_OPTIMIZER_INTERVAL_S", "600"))
DEEPSEEK_API_KEY = os.environ.get("DEEPSEEK_API_KEY", "")
DEEPSEEK_MODEL = os.environ.get("DEEPSEEK_MODEL", "deepseek-chat")
DEEPSEEK_API_URL = os.environ.get(
    "DEEPSEEK_API_URL",
    "https://api.deepseek.com/chat/completions",
)
AI_CONTEXT_PATH = os.environ.get("AI_CONTEXT_PATH", "/app/docs/ai_pool_operator_context.md")
AI_OPTIMIZER_TIMEOUT_S = int(os.environ.get("AI_OPTIMIZER_TIMEOUT_S", "90"))
AI_OPTIMIZER_HISTORY_LIMIT = int(os.environ.get("AI_OPTIMIZER_HISTORY_LIMIT", "8"))
AI_OPTIMIZER_MAX_TOKENS = int(os.environ.get("AI_OPTIMIZER_MAX_TOKENS", "4000"))

_last_run_ts = 0.0
_decision_table_ready = False

KNOWN_SCHEMA = {
    "job": {
        "benchmark_id",
        "settings",
        "hyperparameters",
        "num_nonces",
        "num_batches",
        "rand_hash",
        "fuel_budget",
        "batch_size",
        "challenge",
        "algorithm",
        "download_url",
        "block_started",
        "start_time",
        "sampled_nonces",
        "merkle_root_ready",
        "merkle_proofs_ready",
        "stopped",
        "end_time",
    },
    "root_batch": {
        "benchmark_id",
        "batch_idx",
        "slave",
        "start_time",
        "end_time",
        "ready",
        "num_attempts",
    },
    "proofs_batch": {
        "benchmark_id",
        "batch_idx",
        "sampled_nonces",
        "slave",
        "start_time",
        "end_time",
        "ready",
        "num_attempts",
    },
    "benchmark_slot": {
        "slot_id",
        "slot_type",
        "benchmark_id",
        "challenge",
        "algorithm_id",
        "track_id",
        "assigned_at",
        "last_activity_at",
        "state",
    },
    "pool_members": {
        "slave_name",
        "wallet_address",
        "invite_code",
        "registered_at",
        "active",
        "notes",
        "fleet_id",
        "worker_type",
        "machine_index",
        "declared_cores",
        "declared_gpu_model",
        "trust_state",
        "preflight_status",
        "preflight_report",
        "trusted_at",
    },
    "autopilot_decisions": {
        "id",
        "mode",
        "generated_at_ms",
        "clean_windows",
        "healthy",
        "applied",
        "reason",
        "changes",
        "report",
        "created_at",
    },
    "ai_optimizer_decisions": {
        "id",
        "mode",
        "generated_at_ms",
        "model",
        "status",
        "decision_category",
        "confidence",
        "summary",
        "recommendation",
        "raw_response",
        "prompt_context",
        "error",
        "created_at",
    },
}

ALLOWED_ACTION_TYPES = {
    "set_config",
    "increase_config",
    "decrease_config",
    "release_stale_assignments",
    "quarantine_slave",
    "request_more_data",
    "worker_probation",
    "worker_investigation",
    "stale_track_attention",
    "gpu_unserved_stranded_attention",
    "no_op",
}

CONFIG_ACTION_TYPES = {"set_config", "increase_config", "decrease_config"}

ALLOWED_CONFIG_KEYS = {
    "max_concurrent_benchmarks",
    "per_challenge_max_benchmarks",
    "resource_slots.slots",
    "adaptive_slave_caps.cpu_min_cap",
    "adaptive_slave_caps.cpu_max_cap",
    "adaptive_slave_caps.gpu_min_cap",
    "adaptive_slave_caps.gpu_max_cap",
    "adaptive_slave_caps.target_buffer_ms",
    "adaptive_slave_caps.warmup_completed_batches",
    "max_batches_per_benchmark",
    "per_challenge_time_before_batch_retry",
    "track_allowlist",
    "track_algorithm_map",
}


def _ensure_decision_table():
    global _decision_table_ready
    if _decision_table_ready:
        return
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS ai_optimizer_decisions (
            id BIGSERIAL PRIMARY KEY,
            mode TEXT NOT NULL,
            generated_at_ms BIGINT NOT NULL,
            model TEXT,
            status TEXT NOT NULL,
            decision_category TEXT,
            confidence DOUBLE PRECISION,
            summary TEXT,
            recommendation JSONB NOT NULL DEFAULT '{}'::JSONB,
            raw_response TEXT,
            prompt_context JSONB NOT NULL DEFAULT '{}'::JSONB,
            error TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )
    _decision_table_ready = True


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _load_context() -> str:
    path = Path(AI_CONTEXT_PATH)
    if path.exists():
        return path.read_text(encoding="utf-8")

    fallback = Path(__file__).resolve().parents[2] / "docs" / "ai_pool_operator_context.md"
    if fallback.exists():
        return fallback.read_text(encoding="utf-8")

    raise FileNotFoundError(f"AI context document not found: {AI_CONTEXT_PATH}")


def _recent_ai_decisions() -> list[dict]:
    _ensure_decision_table()
    rows = db.fetch_all(
        """
        SELECT
            id,
            created_at,
            status,
            decision_category,
            confidence,
            summary,
            recommendation,
            error
        FROM ai_optimizer_decisions
        ORDER BY id DESC
        LIMIT %s
        """,
        (AI_OPTIMIZER_HISTORY_LIMIT,),
    )
    return [_json_safe(dict(r)) for r in rows]


def _recent_autopilot_decisions() -> list[dict]:
    try:
        rows = db.fetch_all(
            """
            SELECT
                id,
                created_at,
                reason,
                applied,
                clean_windows,
                changes
            FROM autopilot_decisions
            ORDER BY id DESC
            LIMIT %s
            """,
            (AI_OPTIMIZER_HISTORY_LIMIT,),
        )
        return [_json_safe(dict(r)) for r in rows]
    except Exception as exc:
        logger.info("recent autopilot decisions unavailable: %s", exc)
        return []


def _slot_state_counts(report: dict) -> dict:
    counts: dict[str, dict[str, int]] = {}
    for row in (report.get("slots") or {}).get("summary", []):
        slot_type = str(row.get("slot_type") or "unknown")
        state = str(row.get("state") or "unknown")
        counts.setdefault(slot_type, {})
        counts[slot_type][state] = counts[slot_type].get(state, 0) + int(row.get("count") or 0)
    return counts


def _slave_health_note(slave: dict) -> str:
    completed = int(slave.get("completed_recent") or 0)
    stale = int(slave.get("stale_roots") or 0) + int(slave.get("stale_proofs") or 0)
    live = int(slave.get("active_unfinished") or 0) + int(slave.get("active_proofs") or 0)
    if stale:
        return "attention: stale work exists"
    if completed >= 10 and live:
        return "healthy: completing work and still has live assignments"
    if completed >= 5:
        return "acceptable: recent completions present"
    if live:
        return "warming_or_slow: live assignments but low recent completions"
    return "idle_or_recently_quiet"


def _recommendation_signals(report: dict) -> list[dict]:
    signals = []
    for rec in report.get("recommendations") or []:
        key = rec.get("key")
        current = rec.get("current")
        signal = {
            "key": key,
            "current": current,
            "proposed": rec.get("proposed"),
            "reason": rec.get("reason"),
            "signals": rec.get("signals") or {},
        }
        if key == "proof_queue" and isinstance(current, dict):
            signal["stale_proofs"] = int(current.get("stale_proofs") or 0)
        if str(key or "").startswith("challenge_health.") and isinstance(current, dict):
            signal["stale_roots"] = int(current.get("stale_roots") or 0)
            signal["stale_proofs"] = int(current.get("stale_proofs") or 0)
        signals.append(signal)
    return signals


def _normalize_gpu_stranded(stranded: dict) -> dict:
    normalized = {
        "unserved": list(stranded.get("unserved") or []),
        "capacity_waiting": list(stranded.get("capacity_waiting") or []),
        "live_by_profile": stranded.get("live_by_profile") or {},
        "slot_capacity": stranded.get("slot_capacity") or {},
    }
    kept_unserved = []
    moved_to_waiting = []
    for item in normalized["unserved"]:
        if item.get("capacity_profile") != "gpu":
            kept_unserved.append(item)
            continue
        live = int(item.get("matching_live_roots") or 0)
        capacity = int(item.get("matching_slot_capacity") or 0)
        if capacity > 0 and live >= max(1, math.floor(capacity * 0.60)):
            moved = dict(item)
            moved["classification"] = "capacity_waiting"
            moved["reclassified_by_ai_optimizer"] = "gpu_near_capacity"
            moved_to_waiting.append(moved)
        else:
            kept_unserved.append(item)
    normalized["unserved"] = kept_unserved
    normalized["capacity_waiting"].extend(moved_to_waiting)
    return normalized


def _compact_ops_metrics(ops: dict | None) -> dict:
    """Shrink ops metrics for the model prompt (no per-slave row spam)."""
    if not ops:
        return {}
    slaves = ops.get("slaves") or {}
    by_profile = slaves.get("by_profile") or {}
    governor = ops.get("governor") or {}
    creates = ops.get("creates") or {}
    finishes = ops.get("finishes") or {}
    idle_window = slaves.get("idle_window") or {}
    return {
        "fill_rate": slaves.get("fill_rate"),
        "online": slaves.get("online"),
        "instant_idle": slaves.get("idle"),
        "sustained_idle": slaves.get("sustained_idle"),
        "mean_idle_frac_window": slaves.get("mean_idle_frac_window"),
        "by_profile": {
            profile: {
                "online": (by_profile.get(profile) or {}).get("online"),
                "busy": (by_profile.get(profile) or {}).get("busy"),
                "instant_idle": (by_profile.get(profile) or {}).get("idle"),
                "sustained_idle": (by_profile.get(profile) or {}).get("sustained_idle"),
                "mean_idle_frac_window": (by_profile.get(profile) or {}).get(
                    "mean_idle_frac_window"
                ),
                "fill_rate": (by_profile.get(profile) or {}).get("fill_rate"),
                "inflight": (by_profile.get(profile) or {}).get("inflight"),
                "sum_caps": (by_profile.get(profile) or {}).get("sum_caps"),
            }
            for profile in ("cpu", "gpu")
        },
        "idle_window": {
            "enabled": idle_window.get("enabled"),
            "window_ms": idle_window.get("window_ms"),
            "frac_threshold": idle_window.get("frac_threshold"),
            "cpu": idle_window.get("cpu"),
            "fleet": idle_window.get("fleet"),
        },
        "unassigned_root_total": ops.get("unassigned_root_total"),
        "claimable_root_total": ops.get("claimable_root_total"),
        "sticky_reserved_root_total": ops.get("sticky_reserved_root_total"),
        "oldest_unassigned_root_age_min": ops.get("oldest_unassigned_root_age_min"),
        "creates_15m": creates.get("creates_15m"),
        "creates_60m": creates.get("creates_60m"),
        "created_stopped_15m": creates.get("created_stopped_15m"),
        "roots_done_15m": finishes.get("roots_done_15m"),
        "roots_done_60m": finishes.get("roots_done_60m"),
        "governor": {
            "enabled": governor.get("enabled"),
            "idle_cpu_needs_work": governor.get("idle_cpu_needs_work"),
            "at_max_concurrent": governor.get("at_max_concurrent"),
            "would_block_global": governor.get("would_block_global"),
            "global_reason": governor.get("global_reason"),
            "block_reasons": (governor.get("block_reasons") or [])[:8],
            "profile_blocks": governor.get("profile_blocks"),
            "counts": {
                k: (governor.get("counts") or {}).get(k)
                for k in (
                    "open_jobs",
                    "max_concurrent_benchmarks",
                    "cpu_unassigned_claimable",
                    "gpu_unassigned_claimable",
                    "online_idle_cpu_slaves_instant",
                    "sustained_idle_cpu_slaves",
                    "cpu_jobs_needing_roots",
                    "cpu_create_target",
                    "gpu_slots_total",
                    "roots_pending",
                )
            },
        },
        "config_snapshot": ops.get("config_snapshot") or {},
        "fattest_open_jobs": (ops.get("fattest_open_jobs") or [])[:6],
    }


def _safe_ops_metrics() -> dict:
    try:
        return ops_metrics.build_ops_metrics() or {}
    except Exception as exc:
        logger.warning("ai_optimizer ops_metrics unavailable: %s", exc)
        return {"error": str(exc)}


def _derived_pool_facts(report: dict, ops: dict | None = None) -> dict:
    gpu_slaves = []
    cpu_slaves = []
    worker_trust = {
        "cpu": {"active": 0, "capacity_eligible": 0, "probation": 0, "low_spec_override": 0},
        "gpu": {"active": 0, "capacity_eligible": 0, "probation": 0, "low_spec_override": 0},
    }
    exact_stale_totals = report.get("stale_totals") or {}
    stale_roots = int(exact_stale_totals.get("roots") or 0)
    stale_proofs = int(exact_stale_totals.get("proofs") or 0)
    for slave in report.get("slaves") or []:
        if not exact_stale_totals:
            stale_roots += int(slave.get("stale_roots") or 0)
            stale_proofs += int(slave.get("stale_proofs") or 0)
        if not slave.get("active_now"):
            continue
        profile = slave.get("profile") if slave.get("profile") in ("cpu", "gpu") else "cpu"
        worker_trust[profile]["active"] += 1
        if slave.get("capacity_eligible"):
            worker_trust[profile]["capacity_eligible"] += 1
        elif slave.get("registered_active"):
            worker_trust[profile]["probation"] += 1
        if slave.get("preflight_status") == "low_spec_override":
            worker_trust[profile]["low_spec_override"] += 1
        item = {
            "slave_name": slave.get("slave_name"),
            "completed_recent": int(slave.get("completed_recent") or 0),
            "live_roots": int(slave.get("active_unfinished") or 0),
            "live_proofs": int(slave.get("active_proofs") or 0),
            "stale_total": int(slave.get("stale_roots") or 0) + int(slave.get("stale_proofs") or 0),
            "failed_recent": int(slave.get("failed_recent") or 0),
            "avg_runtime_sec": slave.get("avg_runtime_sec"),
            "idle_for_min": slave.get("idle_for_min"),
            "trust_state": slave.get("trust_state") or "probation",
            "preflight_status": slave.get("preflight_status") or "not_reported",
            "capacity_eligible": bool(slave.get("capacity_eligible")),
            "capacity_reason": slave.get("capacity_reason"),
            "health_note": _slave_health_note(slave),
        }
        if profile == "gpu":
            gpu_slaves.append(item)
        elif profile == "cpu":
            cpu_slaves.append(item)

    if not exact_stale_totals:
        challenge_stale_roots = 0
        challenge_stale_proofs = 0
        for challenge in report.get("challenges") or []:
            challenge_stale_roots += int(challenge.get("stale_roots") or 0)
            challenge_stale_proofs += int(challenge.get("stale_proofs") or 0)
        stale_roots = max(stale_roots, challenge_stale_roots)
        stale_proofs = max(stale_proofs, challenge_stale_proofs)

    recommendation_signals = _recommendation_signals(report)
    stale_track_signals = [
        signal for signal in recommendation_signals
        if str(signal.get("key") or "").startswith("challenge_health.")
    ]
    if not exact_stale_totals:
        stale_roots = max(
            stale_roots,
            sum(int(signal.get("stale_roots") or 0) for signal in recommendation_signals),
        )
        stale_proofs = max(
            stale_proofs,
            sum(int(signal.get("stale_proofs") or 0) for signal in recommendation_signals),
        )

    safe_capacity_upscale = []
    for signal in recommendation_signals:
        key = signal.get("key")
        current = signal.get("current")
        proposed = signal.get("proposed")
        if key == "max_concurrent_benchmarks":
            try:
                if int(proposed) > int(current):
                    safe_capacity_upscale.append({
                        "key": key,
                        "current": current,
                        "proposed": proposed,
                    })
            except (TypeError, ValueError):
                pass
        elif key == "adaptive_slave_caps" and isinstance(current, dict) and isinstance(proposed, dict):
            cap_changes = {
                cap_key: {"current": current.get(cap_key), "proposed": proposed.get(cap_key)}
                for cap_key in ("cpu_max_cap", "gpu_max_cap")
                if int(proposed.get(cap_key) or 0) > int(current.get(cap_key) or 0)
            }
            if cap_changes:
                safe_capacity_upscale.append({
                    "key": key,
                    "changes": cap_changes,
                })

        elif key == "per_challenge_max_benchmarks" and isinstance(current, dict) and isinstance(proposed, dict):
            cap_changes = {
                challenge_id: {"current": current.get(challenge_id), "proposed": proposed.get(challenge_id)}
                for challenge_id, target in proposed.items()
                if int(target or 0) > int(current.get(challenge_id) or 0)
            }
            if cap_changes:
                safe_capacity_upscale.append({
                    "key": key,
                    "changes": cap_changes,
                })

    workload_actionable = (report.get("workload_targets") or {}).get("actionable") or []
    workload_safety_reductions = [
        {
            "algorithm_id": row.get("algorithm_id"),
            "track": row.get("track"),
            "action": row.get("action"),
            "current": row.get("current"),
            "target": row.get("target"),
            "observed": {
                "roots_not_started": (row.get("observed") or {}).get("roots_not_started"),
                "old_roots_not_started": (row.get("observed") or {}).get("old_roots_not_started"),
                "oldest_not_started_root_age_min": (row.get("observed") or {}).get("oldest_not_started_root_age_min"),
                "proof_conversion_rate": (row.get("observed") or {}).get("proof_conversion_rate"),
                "avg_time_to_proof_submit_sec": (row.get("observed") or {}).get("avg_time_to_proof_submit_sec"),
            },
            "reasons": row.get("reasons") or [],
        }
        for row in workload_actionable
        if row.get("action") in {
            "drain_root_backlog_pressure",
            "reduce_or_fix_unrunnable_track",
            "reduce_workload_until_proofs_convert",
            "reduce_workload_until_stopped_rate_recovers",
            "reduce_tail_time",
        }
    ]

    stranded_classification = _normalize_gpu_stranded(report.get("stranded_classification") or {})
    stale_roots_tolerated_for_capacity = (
        stale_roots <= autopilot.PRODUCTIVE_IDLE_STALE_ROOT_TOLERANCE
        and stale_proofs == 0
        and not stranded_classification.get("unserved")
    )
    selective_challenge_upscale_allowed = (
        stale_proofs == 0
        and not stranded_classification.get("unserved")
        and any(item.get("key") == "per_challenge_max_benchmarks" for item in safe_capacity_upscale)
    )

    ops_live = _compact_ops_metrics(ops if isinstance(ops, dict) else None)
    gov = ops_live.get("governor") or {}
    gov_counts = gov.get("counts") or {}
    creates_15m = ops_live.get("creates_15m")
    claimable = ops_live.get("claimable_root_total")
    sticky = ops_live.get("sticky_reserved_root_total")
    sustained_cpu = ((ops_live.get("by_profile") or {}).get("cpu") or {}).get("sustained_idle")
    instant_cpu = ((ops_live.get("by_profile") or {}).get("cpu") or {}).get("instant_idle")
    create_gate_saturated = bool(gov.get("at_max_concurrent")) or any(
        "max_concurrent_benchmarks saturated" in str(reason)
        for reason in (gov.get("block_reasons") or [])
    )
    sticky_starvation_risk = (
        claimable is not None
        and sticky is not None
        and int(claimable or 0) == 0
        and int(sticky or 0) > 0
        and int(sustained_cpu or 0) > 0
    )
    theoretical_upscale_only = False
    for item in safe_capacity_upscale:
        if item.get("key") != "max_concurrent_benchmarks":
            continue
        try:
            current = int(item.get("current") or 0)
            proposed = int(item.get("proposed") or 0)
        except (TypeError, ValueError):
            continue
        if proposed >= current + 20 or (current > 0 and proposed >= current * 2):
            theoretical_upscale_only = True

    return {
        "slot_state_counts": _slot_state_counts(report),
        "active_gpu_slaves": gpu_slaves,
        "active_cpu_slave_count": len(cpu_slaves),
        "worker_trust": worker_trust,
        "stranded_classification": stranded_classification,
        "stale_totals": {
            "roots": stale_roots,
            "proofs": stale_proofs,
            "combined": stale_roots + stale_proofs,
        },
        "stale_track_signals": stale_track_signals,
        "autopilot_recommendation_signals": recommendation_signals,
        "safe_capacity_upscale": safe_capacity_upscale,
        "workload_safety_reductions": workload_safety_reductions[:10],
        "root_backlog_drain_available": any(
            row.get("action") == "drain_root_backlog_pressure"
            for row in workload_safety_reductions
        ),
        "stale_roots_tolerated_for_capacity_upscale": stale_roots_tolerated_for_capacity,
        "selective_challenge_upscale_allowed": selective_challenge_upscale_allowed,
        "productive_idle_stale_root_tolerance": autopilot.PRODUCTIVE_IDLE_STALE_ROOT_TOLERANCE,
        "ops_live": ops_live,
        "create_path": {
            "creates_15m": creates_15m,
            "creates_60m": ops_live.get("creates_60m"),
            "created_stopped_15m": ops_live.get("created_stopped_15m"),
            "roots_done_15m": ops_live.get("roots_done_15m"),
            "idle_cpu_needs_work": gov.get("idle_cpu_needs_work"),
            "create_gate_saturated": create_gate_saturated,
            "open_jobs": gov_counts.get("open_jobs"),
            "max_concurrent_benchmarks": gov_counts.get("max_concurrent_benchmarks"),
            "governor_block_reasons": gov.get("block_reasons") or [],
        },
        "idle_telemetry": {
            "instant_idle_cpu": instant_cpu,
            "sustained_idle_cpu": sustained_cpu,
            "mean_idle_frac_window_cpu": (
                ((ops_live.get("by_profile") or {}).get("cpu") or {}).get("mean_idle_frac_window")
            ),
            "fill_rate_cpu": ((ops_live.get("by_profile") or {}).get("cpu") or {}).get("fill_rate"),
            "prefer_sustained_over_instant": True,
        },
        "root_availability": {
            "unassigned_root_total": ops_live.get("unassigned_root_total"),
            "claimable_root_total": claimable,
            "sticky_reserved_root_total": sticky,
            "sticky_starvation_risk": sticky_starvation_risk,
            "oldest_unassigned_root_age_min": ops_live.get("oldest_unassigned_root_age_min"),
        },
        "capacity_caution": {
            "theoretical_upscale_not_apply_target": theoretical_upscale_only or bool(
                safe_capacity_upscale
            ),
            "step_bounded_upscale_only": True,
            "post_outage_stopped_rate_is_scar_tissue": True,
        },
        "interpretation_hints": [
            "Do not describe a GPU slave with completed_recent >= 10 and stale_total == 0 as low throughput.",
            "A C3 GPU dispatcher with live_roots > 0 and completed_recent >= 10 is healthy unless stale work exists.",
            "Occupied GPU slots plus active GPU slaves usually means observe unless stale work or idle live assignments grow.",
            "If stale_totals.proofs is greater than zero, never say there are no stale proofs.",
            "If autopilot_recommendation_signals includes proof_queue, mention it as a proof queue signal.",
            "If stranded_classification.capacity_waiting is non-empty and unserved is empty, describe it as queued behind saturated capacity, not broken.",
            "If safe_capacity_upscale is non-empty and stale_roots_tolerated_for_capacity_upscale is true, do not say autopilot is blocked by stale work.",
            "If selective_challenge_upscale_allowed is true, say autopilot can selectively raise non-stale challenge caps even while stale tracks are investigated.",
            "If root_backlog_drain_available is true, say deterministic autopilot can reduce the affected track's bundles/challenge cap to drain old not-started root backlog; do not describe the situation as no safe config changes.",
            "Use exact values from derived_pool_facts when summarizing throughput.",
            "Use worker_trust.active and worker_trust.capacity_eligible when discussing scaling readiness.",
            "Do not count registered-but-offline workers as active miners or capacity-eligible workers.",
            "Low-spec override workers should remain conservative unless recent clean completions prove them.",
            "Prefer idle_telemetry.sustained_idle_cpu over instant idle when diagnosing CPU starvation or create bias.",
            "If create_path.create_gate_saturated is true, diagnose proof-phase / open-job backlog before recommending create or capacity jumps.",
            "If root_availability.sticky_starvation_risk is true, cite claimable vs sticky separately; do not treat unassigned_root_total as free work.",
            "safe_capacity_upscale is advisory. Never recommend jumping from a crushed max_concurrent_benchmarks to fleet-theoretical capacity in one step.",
            "Idle CPU boxes with high load_1m alone are not a downscale signal; load-shed uses cool-off/escape while idle.",
            "submit-precommit HTTP 200 is not a local job until creating job from confirmed precommit appears.",
            "After API outage recovery with mass stops, treat unexpected_stopped_rate as scar tissue for one clean window.",
            "AI remains recommend-only; do not claim changes were applied.",
        ],
    }


def _allowed_followup_checks() -> list[dict]:
    return [
        {
            "check_id": "admin_autopilot",
            "command": "python3 admin.py autopilot",
            "purpose": "Refresh the deterministic pool health report.",
        },
        {
            "check_id": "ai_optimizer_json",
            "command": "python3 admin.py ai-optimizer --json",
            "purpose": "Show the full AI recommendation and evidence.",
        },
        {
            "check_id": "ops_metrics_snapshot",
            "command": "curl -sS -H \"X-Admin-Secret: $ADMIN_SECRET\" \"http://127.0.0.1:${WEB_PORT:-8080}/api/admin/ops/metrics\"",
            "purpose": "Live fill rate, sustained idle, claimable/sticky roots, creates, and governor blocks.",
        },
        {
            "check_id": "pool_health_monitor",
            "command": "python3 tools/monitor_pool_health.py --summary-only",
            "purpose": "Trend fill / idle / sustained idle / claimable over recent samples.",
        },
        {
            "check_id": "create_path_logs",
            "command": "docker compose logs --since 10m master | grep -Ei \"submit-precommit|submitted precommit|creating job|max of|Selecting algorithm|idle_cpu|force_cpu_only|gpu_below_floor|load-shed\"",
            "purpose": "Verify create lag, idle-CPU bias, GPU floor, and load-shed cool-off/escape.",
        },
        {
            "check_id": "open_jobs_by_phase",
            "command": "docker compose exec -T db psql -U postgres -d innopool -c \"select count(*) filter (where merkle_root_ready is null) as root_phase, count(*) filter (where merkle_root_ready is not null and merkle_proofs_ready is null) as proof_phase, count(*) as open_jobs from job where merkle_proofs_ready is null and stopped is null;\"",
            "purpose": "Split open jobs into root vs proof phase when creates are blocked.",
        },
        {
            "check_id": "tig_api_liveness",
            "command": "curl -sS -o /tmp/tig_block.json -w \"%{http_code}\" https://mainnet-api.tig.foundation/get-block && echo && head -c 200 /tmp/tig_block.json",
            "purpose": "Confirm TIG API reachability before blaming local create path.",
        },
        {
            "check_id": "gpu_slot_detail",
            "command": "docker compose exec -T db psql -U postgres -d innopool -c \"select slot_type, slot_id, left(benchmark_id, 10) as benchmark, challenge, track_id, algorithm_id, state, round((extract(epoch from now())*1000 - coalesce(last_activity_at, assigned_at))/60000.0::numeric, 1) as idle_min from benchmark_slot where slot_type in ('hypergraph','vector_search','neuralnet_optimizer') order by slot_type, slot_id;\"",
            "purpose": "Inspect GPU slot occupancy and slot age.",
        },
        {
            "check_id": "active_gpu_roots",
            "command": "docker compose exec -T db psql -U postgres -d innopool -c \"select j.challenge, j.settings->>'track_id' as track, j.settings->>'algorithm_id' as algorithm_id, count(*) as active_unassigned_roots from root_batch rb join job j on j.benchmark_id = rb.benchmark_id where rb.ready is null and rb.slave is null and j.stopped is null and j.end_time is null and j.challenge in ('hypergraph','vector_search','neuralnet_optimizer') group by j.challenge, j.settings->>'track_id', j.settings->>'algorithm_id' order by active_unassigned_roots desc;\"",
            "purpose": "Check whether usable active GPU roots exist.",
        },
        {
            "check_id": "unserved_gpu_stranded",
            "command": "docker compose exec -T db psql -U postgres -d innopool -c \"select left(j.benchmark_id, 10) as benchmark, j.challenge, j.settings->>'track_id' as track, j.settings->>'algorithm_id' as algorithm_id, count(rb.*) filter (where rb.ready is null) as pending_roots, count(rb.*) filter (where rb.ready is null and rb.slave is not null and rb.start_time is not null) as assigned_roots, bs.slot_id, bs.slot_type, bs.state from job j join root_batch rb on rb.benchmark_id = j.benchmark_id left join benchmark_slot bs on bs.benchmark_id = j.benchmark_id where j.stopped is null and j.end_time is null and j.merkle_root_ready is null and j.challenge in ('hypergraph','vector_search','neuralnet_optimizer') group by j.benchmark_id, j.challenge, j.settings, bs.slot_id, bs.slot_type, bs.state having count(rb.*) filter (where rb.ready is null) > 0 and count(rb.*) filter (where rb.ready is null and rb.slave is not null and rb.start_time is not null) = 0 order by j.challenge, track;\"",
            "purpose": "Inspect active GPU benchmarks that have pending roots but no assigned roots.",
        },
        {
            "check_id": "c3_master_logs",
            "command": "docker compose logs --tail=160 master | grep -Ei \"pool-gpu-0123456789ab-c3-001|get-batches|submitted root|adaptive cap\"",
            "purpose": "Verify C3 assignment, adaptive cap, and root submission activity.",
        },
    ]


def _is_allowed_config_key(key: str | None) -> bool:
    if not key:
        return False
    if key in ALLOWED_CONFIG_KEYS:
        return True
    return any(key.startswith(f"{allowed}.") for allowed in ALLOWED_CONFIG_KEYS)


def _allowed_action_contract() -> dict:
    return {
        "allowed_action_types": sorted(ALLOWED_ACTION_TYPES),
        "config_action_types": sorted(CONFIG_ACTION_TYPES),
        "allowed_config_keys": sorted(ALLOWED_CONFIG_KEYS),
        "policy": (
            "Read-only co-pilot advice. Unsupported actions are blocked before "
            "storage/display; deterministic autopilot remains the executor."
        ),
    }


def _validate_recommendation_contract(recommendation: dict) -> None:
    actions = recommendation.get("recommended_actions")
    if not isinstance(actions, list):
        actions = []

    valid_actions = []
    blocked = recommendation.setdefault("blocked_actions", [])
    if not isinstance(blocked, list):
        blocked = []
        recommendation["blocked_actions"] = blocked
    warnings = []

    for action in actions:
        if not isinstance(action, dict):
            blocked.append({
                "action_type": "invalid",
                "reason": "Recommended action was not a JSON object.",
            })
            warnings.append("blocked_non_object_action")
            continue

        action_type = action.get("action_type")
        key = action.get("key")
        if action_type not in ALLOWED_ACTION_TYPES:
            blocked.append({
                "action_type": action_type,
                "key": key,
                "reason": "Action type is outside the allowed AI co-pilot contract.",
            })
            warnings.append(f"blocked_action_type:{action_type}")
            continue

        if action_type in CONFIG_ACTION_TYPES and not _is_allowed_config_key(key):
            blocked.append({
                "action_type": action_type,
                "key": key,
                "reason": "Config key is outside the allowed AI co-pilot action surface.",
            })
            warnings.append(f"blocked_config_key:{key}")
            continue

        valid_actions.append(action)

    recommendation["recommended_actions"] = valid_actions
    if warnings:
        recommendation["contract_warnings"] = warnings


def _compact_autopilot_report(report: dict, derived: dict) -> dict:
    recommendations = []
    for rec in report.get("recommendations") or []:
        key = rec.get("key")
        item = {
            "key": key,
            "current": rec.get("current"),
            "proposed": rec.get("proposed"),
            "reason": rec.get("reason"),
        }
        if str(key or "").startswith("challenge_health."):
            recommendations.append(item)
        elif key in {
            "max_concurrent_benchmarks",
            "per_challenge_max_benchmarks",
            "resource_slots.slots",
            "adaptive_slave_caps",
            "proof_queue",
        }:
            recommendations.append(item)
        elif key == "track_settings.bundle_runtime_economics":
            current = rec.get("current") or []
            item["current"] = current[:8] if isinstance(current, list) else current
            recommendations.append(item)

    stranded = report.get("stranded_classification") or {}
    return {
        "generated_at_ms": report.get("generated_at_ms"),
        "current_config": report.get("current_config"),
        "active_slave_counts": report.get("active_slave_counts"),
        "stale_totals": report.get("stale_totals"),
        "slot_state_counts": derived.get("slot_state_counts"),
        "capacity_targets": report.get("capacity_targets"),
        "stranded_classification": {
            "unserved_count": len(stranded.get("unserved") or []),
            "capacity_waiting_count": len(stranded.get("capacity_waiting") or []),
            "unserved_examples": (stranded.get("unserved") or [])[:8],
            "capacity_waiting_examples": (stranded.get("capacity_waiting") or [])[:8],
        },
        "worker_trust": derived.get("worker_trust"),
        "active_gpu_slaves": derived.get("active_gpu_slaves"),
        "active_cpu_slave_count": derived.get("active_cpu_slave_count"),
        "stale_track_signals": (derived.get("stale_track_signals") or [])[:10],
        "safe_capacity_upscale": derived.get("safe_capacity_upscale"),
        "workload_safety_reductions": derived.get("workload_safety_reductions"),
        "root_backlog_drain_available": derived.get("root_backlog_drain_available"),
        "create_path": derived.get("create_path"),
        "idle_telemetry": derived.get("idle_telemetry"),
        "root_availability": derived.get("root_availability"),
        "capacity_caution": derived.get("capacity_caution"),
        "recommendations": recommendations[:30],
    }


def _build_prompt_payload(report: dict) -> dict:
    ops = _safe_ops_metrics()
    derived = _derived_pool_facts(report, ops=ops)
    return {
        "generated_at_ms": int(time.time() * 1000),
        "mode": AI_OPTIMIZER_MODE,
        "autopilot_report": _compact_autopilot_report(report, derived),
        "derived_pool_facts": derived,
        "ops_metrics": derived.get("ops_live") or {},
        "known_database_schema": {table: sorted(cols) for table, cols in KNOWN_SCHEMA.items()},
        "allowed_action_contract": _allowed_action_contract(),
        "allowed_followup_checks": _allowed_followup_checks(),
        "recent_autopilot_decisions": _recent_autopilot_decisions(),
        "recent_ai_optimizer_decisions": _recent_ai_decisions(),
        "instructions": {
            "output": "Return strict JSON only. Follow the schema in the context document.",
            "apply_policy": "Read-only analysis. Do not claim any change has been applied. Guarded apply is not enabled.",
            "if_uncertain": "Use request_more_data or observe_only.",
            "sql_policy": "Do not invent SQL. Prefer allowed_followup_checks check_id values. If SQL is included, it must use only known_database_schema tables and columns.",
            "accuracy_policy": (
                "Use derived_pool_facts for throughput, create_path, idle_telemetry, and "
                "root_availability statements. Prefer sustained idle over instant idle. "
                "Cite claimable vs sticky separately. Treat theoretical safe_capacity_upscale "
                "as advisory only, not an apply target."
            ),
            "contract_policy": "Use only allowed_action_contract action types and config keys; unsupported suggestions will be blocked.",
            "monitoring_policy": (
                "Prefer follow-up check_ids ops_metrics_snapshot, pool_health_monitor, "
                "create_path_logs, and open_jobs_by_phase when diagnosing idle CPUs or no creates."
            ),
        },
    }


def _strip_json_fences(text: str) -> str:
    stripped = text.strip()
    if stripped.startswith("```"):
        lines = stripped.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        stripped = "\n".join(lines).strip()
    return stripped


def _parse_model_json(text: str) -> dict:
    try:
        parsed = json.loads(_strip_json_fences(text))
    except json.JSONDecodeError as exc:
        parsed = {
            "schema_version": 1,
            "decision_category": "investigate",
            "summary": "AI model returned malformed JSON; deterministic autopilot facts were used for fallback actions.",
            "confidence": 0.0,
            "evidence": [],
            "recommended_actions": [],
            "blocked_actions": [],
            "queries_to_run_next": [{"check_id": "admin_autopilot", "purpose": "Refresh deterministic autopilot report."}],
            "requires_human_approval": False,
            "parse_warning": {
                "error": str(exc),
                "raw_prefix": text[:180],
            },
        }
    if not isinstance(parsed, dict):
        raise ValueError("model response JSON must be an object")
    parsed.setdefault("schema_version", 1)
    parsed.setdefault("decision_category", "observe_only")
    parsed.setdefault("summary", "")
    parsed.setdefault("confidence", 0.0)
    parsed.setdefault("recommended_actions", [])
    parsed.setdefault("requires_human_approval", False)
    _sanitize_followup_queries(parsed)
    return parsed


def _ensure_evidence_metric(recommendation: dict, metric: str, value: int, interpretation: str):
    evidence = recommendation.setdefault("evidence", [])
    for item in evidence:
        if isinstance(item, dict) and item.get("metric") == metric:
            item["value"] = value
            item["interpretation"] = interpretation
            return
    evidence.append({
        "metric": metric,
        "value": value,
        "interpretation": interpretation,
    })


def _deterministic_summary(derived: dict) -> str:
    stale_totals = derived.get("stale_totals") or {}
    stranded = derived.get("stranded_classification") or {}
    create_path = derived.get("create_path") or {}
    idle_telem = derived.get("idle_telemetry") or {}
    root_avail = derived.get("root_availability") or {}
    stale_roots = int(stale_totals.get("roots") or 0)
    stale_proofs = int(stale_totals.get("proofs") or 0)
    unserved_count = len(stranded.get("unserved") or [])
    capacity_waiting_count = len(stranded.get("capacity_waiting") or [])
    cpu_count = int(derived.get("active_cpu_slave_count") or 0)
    gpu_count = len(derived.get("active_gpu_slaves") or [])
    stale_track_count = len(derived.get("stale_track_signals") or [])
    parts = [f"Pool has {cpu_count} active CPU slaves and {gpu_count} active GPU slaves."]
    parts.append(f"Deterministic stale totals: roots={stale_roots}, proofs={stale_proofs}.")
    parts.append(
        f"Stranded classification: unserved={unserved_count}, capacity_waiting={capacity_waiting_count}."
    )
    if idle_telem:
        parts.append(
            "Idle telemetry: "
            f"sustained_idle_cpu={idle_telem.get('sustained_idle_cpu')}, "
            f"instant_idle_cpu={idle_telem.get('instant_idle_cpu')}."
        )
    if create_path:
        parts.append(
            "Create path: "
            f"creates_15m={create_path.get('creates_15m')}, "
            f"create_gate_saturated={create_path.get('create_gate_saturated')}, "
            f"idle_cpu_needs_work={create_path.get('idle_cpu_needs_work')}."
        )
    if root_avail:
        parts.append(
            "Roots: "
            f"claimable={root_avail.get('claimable_root_total')}, "
            f"sticky={root_avail.get('sticky_reserved_root_total')}, "
            f"sticky_starvation_risk={root_avail.get('sticky_starvation_risk')}."
        )
    if stale_track_count:
        parts.append(f"{stale_track_count} active track(s) need stale-work investigation.")
    if unserved_count:
        parts.append("Investigate unserved stranded benchmarks before broad capacity increases.")
    elif capacity_waiting_count:
        parts.append("Capacity-waiting benchmarks indicate queued work behind active capacity, not broken assignment.")
    return " ".join(parts)


def _enforce_recommendation_consistency(recommendation: dict, prompt_context: dict):
    """Correct AI text that contradicts deterministic derived facts."""
    derived = prompt_context.get("derived_pool_facts") or {}
    stale_totals = derived.get("stale_totals") or {}
    stranded = _normalize_gpu_stranded(derived.get("stranded_classification") or {})
    stale_roots = int(stale_totals.get("roots") or 0)
    stale_proofs = int(stale_totals.get("proofs") or 0)
    unserved_count = len(stranded.get("unserved") or [])
    capacity_waiting_count = len(stranded.get("capacity_waiting") or [])
    safe_capacity_upscale = derived.get("safe_capacity_upscale") or []
    stale_track_signals = derived.get("stale_track_signals") or []
    stale_tolerated_for_capacity = bool(derived.get("stale_roots_tolerated_for_capacity_upscale"))
    selective_challenge_upscale_allowed = bool(derived.get("selective_challenge_upscale_allowed"))
    unserved_gpu_stranded = [
        item for item in stranded.get("unserved") or []
        if item.get("capacity_profile") == "gpu"
    ]
    worker_trust = derived.get("worker_trust") or {}
    active_gpu_count = max(
        len(derived.get("active_gpu_slaves") or []),
        int((worker_trust.get("gpu") or {}).get("active") or 0),
    )
    active_cpu_count = max(
        int(derived.get("active_cpu_slave_count") or 0),
        int((worker_trust.get("cpu") or {}).get("active") or 0),
    )
    warnings = []
    if recommendation.get("parse_warning"):
        recommendation["summary"] = _deterministic_summary(derived)
        warnings.append({
            "field": "summary",
            "reason": "replaced_parse_fallback_summary_with_deterministic_summary",
        })

    _ensure_evidence_metric(
        recommendation,
        "deterministic_stale_roots",
        stale_roots,
        f"Deterministic derived stale root total is {stale_roots}.",
    )
    _ensure_evidence_metric(
        recommendation,
        "deterministic_stale_proofs",
        stale_proofs,
        f"Deterministic derived stale proof total is {stale_proofs}.",
    )
    _ensure_evidence_metric(
        recommendation,
        "deterministic_unserved_stranded",
        unserved_count,
        f"Deterministic unserved stranded benchmark count is {unserved_count}.",
    )
    _ensure_evidence_metric(
        recommendation,
        "deterministic_capacity_waiting",
        capacity_waiting_count,
        f"Deterministic capacity-waiting benchmark count is {capacity_waiting_count}.",
    )
    _ensure_evidence_metric(
        recommendation,
        "active_cpu_slaves",
        active_cpu_count,
        f"Deterministic active CPU slave count is {active_cpu_count}.",
    )
    _ensure_evidence_metric(
        recommendation,
        "active_gpu_slaves",
        active_gpu_count,
        f"Deterministic active GPU slave count is {active_gpu_count}.",
    )
    if safe_capacity_upscale:
        _ensure_evidence_metric(
            recommendation,
            "deterministic_safe_capacity_upscale",
            len(safe_capacity_upscale),
            (
                "Deterministic autopilot has safe capacity-upscale recommendations. "
                f"Stale roots tolerated for capacity upscale: {stale_tolerated_for_capacity}."
            ),
        )
    if stale_track_signals:
        _ensure_evidence_metric(
            recommendation,
            "deterministic_stale_track_signals",
            len(stale_track_signals),
            "Deterministic autopilot reported stale active tracks that need investigation or drain handling.",
        )

    create_path = derived.get("create_path") or {}
    idle_telem = derived.get("idle_telemetry") or {}
    root_avail = derived.get("root_availability") or {}
    create_gate_saturated = bool(create_path.get("create_gate_saturated"))
    sticky_starvation_risk = bool(root_avail.get("sticky_starvation_risk"))
    sustained_idle_cpu = idle_telem.get("sustained_idle_cpu")
    claimable_roots = root_avail.get("claimable_root_total")
    sticky_roots = root_avail.get("sticky_reserved_root_total")
    creates_15m = create_path.get("creates_15m")
    if creates_15m is not None:
        _ensure_evidence_metric(
            recommendation,
            "ops_creates_15m",
            int(creates_15m or 0),
            f"Ops metrics: creates_15m={creates_15m}; create_gate_saturated={create_gate_saturated}.",
        )
    if sustained_idle_cpu is not None:
        _ensure_evidence_metric(
            recommendation,
            "ops_sustained_idle_cpu",
            int(sustained_idle_cpu or 0),
            (
                f"Ops metrics: sustained_idle_cpu={sustained_idle_cpu}, "
                f"instant_idle_cpu={idle_telem.get('instant_idle_cpu')}; prefer sustained."
            ),
        )
    if claimable_roots is not None or sticky_roots is not None:
        _ensure_evidence_metric(
            recommendation,
            "ops_claimable_vs_sticky_roots",
            {
                "claimable_root_total": claimable_roots,
                "sticky_reserved_root_total": sticky_roots,
                "unassigned_root_total": root_avail.get("unassigned_root_total"),
            },
            (
                "Claimable roots feed newcomers; sticky-reserved roots prefer online owners. "
                f"sticky_starvation_risk={sticky_starvation_risk}."
            ),
        )

    # Block one-shot jumps of max_concurrent_benchmarks when create gate is full
    # or the proposed jump is theoretical fleet capacity.
    if create_gate_saturated or sticky_starvation_risk:
        actions = recommendation.get("recommended_actions") or []
        blocked_actions = recommendation.setdefault("blocked_actions", [])
        if not isinstance(blocked_actions, list):
            blocked_actions = []
            recommendation["blocked_actions"] = blocked_actions
        kept = []
        for action in actions:
            if not isinstance(action, dict):
                kept.append(action)
                continue
            key = action.get("key")
            action_type = action.get("action_type")
            if key == "max_concurrent_benchmarks" and action_type in CONFIG_ACTION_TYPES:
                blocked = dict(action)
                if create_gate_saturated:
                    blocked["reason"] = (
                        "Create gate is saturated (open jobs at max_concurrent_benchmarks). "
                        "Diagnose proof-phase backlog before raising the global cap; "
                        "theoretical fleet upscale is not an apply target."
                    )
                else:
                    blocked["reason"] = (
                        "Sticky-reserved roots dominate while sustained idle CPUs have no "
                        "claimable work. Raising max_concurrent_benchmarks will not feed newcomers."
                    )
                blocked_actions.append(blocked)
                warnings.append({
                    "field": "recommended_actions",
                    "reason": "blocked_max_concurrent_while_create_or_sticky_blocked",
                    "create_gate_saturated": create_gate_saturated,
                    "sticky_starvation_risk": sticky_starvation_risk,
                })
                continue
            kept.append(action)
        recommendation["recommended_actions"] = kept
        if create_gate_saturated and recommendation.get("decision_category") == "safe_config_change":
            recommendation["decision_category"] = "investigate"
            recommendation.setdefault("queries_to_run_next", [])
            queries = recommendation["queries_to_run_next"]
            if isinstance(queries, list):
                have = {q.get("check_id") for q in queries if isinstance(q, dict)}
                for check_id, purpose in (
                    ("open_jobs_by_phase", "Split open jobs into root vs proof phase."),
                    ("create_path_logs", "Confirm create gate / load-shed / idle-cpu bias."),
                    ("ops_metrics_snapshot", "Refresh sustained idle and governor blocks."),
                ):
                    if check_id not in have:
                        queries.append({"check_id": check_id, "purpose": purpose})

    if stale_track_signals:
        deduped_stale_tracks = []
        seen_stale_track_keys = set()
        for signal in stale_track_signals:
            key = signal.get("key")
            if key in seen_stale_track_keys:
                continue
            seen_stale_track_keys.add(key)
            deduped_stale_tracks.append(signal)

        actions = recommendation.setdefault("recommended_actions", [])
        recommendation["recommended_actions"] = [
            action for action in actions
            if not (
                isinstance(action, dict)
                and action.get("key") == "challenge_health"
                and action.get("action_type") in {
                    "no_op",
                    "investigate",
                    "request_more_data",
                    "stale_track_attention",
                }
            )
        ]
        recommendation["recommended_actions"].append({
            "action_type": "stale_track_attention",
            "key": "challenge_health",
            "current": deduped_stale_tracks[:10],
            "proposed": "investigate_or_wait_for_stale_cleanup",
            "reason": "Active tracks have stale unfinished root work; broad capacity increases should wait, but stale-free challenge caps may still be raised selectively.",
            "risk": "Ignoring stale roots can keep weak or stuck slaves holding work and distort capacity estimates.",
            "rollback_condition": "If stale roots return to zero and workers remain idle, resume normal capacity scaling.",
        })
        if recommendation.get("decision_category") == "observe_only":
            recommendation["decision_category"] = "investigate"
        warnings.append({
            "field": "recommended_actions",
            "reason": "normalized_stale_track_action",
            "stale_track_count": len(deduped_stale_tracks),
        })
    if unserved_gpu_stranded and active_gpu_count > 0:
        actions = recommendation.setdefault("recommended_actions", [])
        actions = [
            action for action in actions
            if not (
                isinstance(action, dict)
                and action.get("key") == "stranded_classification.unserved_gpu"
            )
        ]
        actions.append({
            "action_type": "gpu_unserved_stranded_attention",
            "key": "stranded_classification.unserved_gpu",
            "current": unserved_gpu_stranded[:10],
            "proposed": "inspect_gpu_slot_assignment_and_route_caps",
            "reason": "Active GPU benchmarks have pending roots but no assigned roots even though matching GPU slot capacity appears available.",
            "risk": "GPU work can starve while C3/local GPU capacity polls for batches and receives none.",
            "rollback_condition": "If unserved GPU stranded count returns to zero, resume normal GPU capacity scaling.",
        })
        recommendation["recommended_actions"] = actions
        if recommendation.get("decision_category") == "observe_only":
            recommendation["decision_category"] = "investigate"
        warnings.append({
            "field": "recommended_actions",
            "reason": "added_unserved_gpu_stranded_action",
            "unserved_gpu_count": len(unserved_gpu_stranded),
        })
    else:
        actions = recommendation.get("recommended_actions") or []
        filtered_actions = [
            action for action in actions
            if not (
                isinstance(action, dict)
                and action.get("key") in {
                    "stranded_classification.unserved_gpu",
                    "gpu_unserved_stranded",
                }
            )
        ]
        if len(filtered_actions) != len(actions):
            recommendation["recommended_actions"] = filtered_actions
            warnings.append({
                "field": "recommended_actions",
                "reason": "removed_false_unserved_gpu_action_after_normalization",
            })
        elif unserved_gpu_stranded and active_gpu_count == 0:
            warnings.append({
                "field": "recommended_actions",
                "reason": "suppressed_unserved_gpu_action_no_active_gpu_slaves",
                "unserved_gpu_count": len(unserved_gpu_stranded),
            })
        queries = recommendation.get("queries_to_run_next") or []
        recommendation["queries_to_run_next"] = [
            query for query in queries
            if not (
                isinstance(query, dict)
                and query.get("check_id") in {
                    "unserved_gpu_stranded",
                    "c3_master_logs",
                    "active_gpu_roots",
                }
            )
        ]

    if active_cpu_count == 0 and active_gpu_count == 0 and stale_roots == 0 and stale_proofs == 0:
        actions = recommendation.get("recommended_actions") or []
        kept_actions = []
        blocked_actions = recommendation.setdefault("blocked_actions", [])
        if not isinstance(blocked_actions, list):
            blocked_actions = []
            recommendation["blocked_actions"] = blocked_actions
        for action in actions:
            if isinstance(action, dict) and action.get("action_type") in CONFIG_ACTION_TYPES:
                blocked = dict(action)
                blocked["reason"] = (
                    "Rejected idle-pool capacity tuning: zero active workers and zero stale work "
                    "is not evidence that benchmark caps should be changed."
                )
                blocked_actions.append(blocked)
            else:
                kept_actions.append(action)
        recommendation["recommended_actions"] = kept_actions
        if len(kept_actions) != len(actions):
            warnings.append({
                "field": "recommended_actions",
                "reason": "blocked_idle_pool_config_actions",
            })
        if not kept_actions:
            recommendation["decision_category"] = "observe_only"
            recommendation["summary"] = (
                "Pool is idle: 0 active CPU slaves, 0 active GPU slaves, and zero stale roots/proofs. "
                "Pending benchmarks are waiting for workers, so no config change is recommended."
            )
            recommendation["requires_human_approval"] = False
            warnings.append({
                "field": "decision_category",
                "reason": "normalized_idle_pool_without_stale_work_to_observe_only",
            })

    summary = str(recommendation.get("summary") or "")
    if not unserved_gpu_stranded and summary:
        summary = (
            summary
            .replace("but 9 unserved GPU stranded benchmarks exist with pending roots and no assigned roots, despite matching slot capacity being available. ", "")
            .replace("but 10 unserved GPU stranded benchmarks exist with pending roots and no assigned roots, despite matching slot capacity being available. ", "")
            .replace("but 11 unserved GPU stranded benchmarks exist with pending roots and no assigned roots, despite matching slot capacity being available. ", "")
            .replace("Autopilot is blocked by unserved stranded benchmarks and stale work.", "Autopilot is blocked by stale work; GPU stranded benchmarks are waiting behind near-saturated capacity.")
            .replace("autopilot is blocked by unserved stranded benchmarks and stale work.", "autopilot is blocked by stale work; GPU stranded benchmarks are waiting behind near-saturated capacity.")
            .replace("Autopilot is blocked by stale work and unserved stranded benchmarks.", "Autopilot is blocked by stale work; GPU stranded benchmarks are waiting behind near-saturated capacity.")
            .replace("autopilot is blocked by stale work and unserved stranded benchmarks.", "autopilot is blocked by stale work; GPU stranded benchmarks are waiting behind near-saturated capacity.")
            .replace("investigate GPU assignment and stale tracks", "investigate stale tracks")
            .replace("investigate stale tracks and GPU assignment", "investigate stale tracks; GPU work is capacity-waiting")
            .replace("investigate GPU assignment", "treat GPU work as capacity-waiting")
        )
        recommendation["summary"] = summary
        warnings.append({
            "field": "summary",
            "reason": "removed_false_unserved_gpu_summary_after_normalization",
        })
    if stale_track_signals and summary:
        summary = (
            summary
            .replace(
                "Pool is stable",
                "Pool has active capacity, but stale root pressure needs investigation",
            )
            .replace(
                "pool is stable",
                "pool has active capacity, but stale root pressure needs investigation",
            )
            .replace(
                "No safe config change is recommended now.",
                "No broad capacity change is recommended until stale tracks clear; stale-track investigation or cleanup is recommended.",
            )
            .replace(
                "no safe config change is recommended now.",
                "no broad capacity change is recommended until stale tracks clear; stale-track investigation or cleanup is recommended.",
            )
        )
        recommendation["summary"] = summary
        warnings.append({
            "field": "summary",
            "reason": "corrected_stale_track_observe_only_wording",
            "stale_track_count": len(stale_track_signals),
        })
    if stale_proofs > 0 and "no stale proofs" in summary.lower():
        recommendation["summary"] = (
            summary.rstrip(".")
            + f". Deterministic check: stale_proofs={stale_proofs}, so proof queue should be monitored."
        )
        warnings.append({
            "field": "summary",
            "reason": "model_claimed_no_stale_proofs_but_derived_total_is_positive",
            "derived_stale_proofs": stale_proofs,
        })
    if unserved_count == 0 and capacity_waiting_count > 0 and "blocked by stranded" in summary.lower():
        recommendation["summary"] = (
            summary
            .replace(
                "Autopilot is blocked by stranded benchmarks at drain target.",
                f"Deterministic classification shows 0 unserved stranded benchmarks and {capacity_waiting_count} benchmarks waiting behind saturated capacity.",
            )
            .replace(
                "autopilot is blocked by stranded benchmarks at drain target.",
                f"deterministic classification shows 0 unserved stranded benchmarks and {capacity_waiting_count} benchmarks waiting behind saturated capacity.",
            )
        )
        warnings.append({
            "field": "summary",
            "reason": "model_called_capacity_waiting_stranded_blocked",
            "unserved": unserved_count,
            "capacity_waiting": capacity_waiting_count,
        })
    if safe_capacity_upscale and stale_tolerated_for_capacity and "blocked by stale work" in summary.lower():
        recommendation["summary"] = (
            summary
            .replace(
                "Autopilot is blocked by stale work.",
                "Deterministic autopilot is not blocked: stale roots are within the productive-capacity tolerance and there are no stale proofs or unserved stranded benchmarks.",
            )
            .replace(
                "autopilot is blocked by stale work.",
                "deterministic autopilot is not blocked: stale roots are within the productive-capacity tolerance and there are no stale proofs or unserved stranded benchmarks.",
            )
        )
        warnings.append({
            "field": "summary",
            "reason": "model_called_tolerated_stale_roots_blocking",
            "safe_capacity_upscale": safe_capacity_upscale,
            "stale_roots": stale_roots,
            "stale_proofs": stale_proofs,
        })
    elif selective_challenge_upscale_allowed and "blocked by stale work" in summary.lower():
        recommendation["summary"] = (
            summary
            .replace(
                "Autopilot is blocked by stale work.",
                "Autopilot should hold broad capacity increases, but can selectively raise non-stale CPU challenge caps while stale tracks are investigated.",
            )
            .replace(
                "autopilot is blocked by stale work.",
                "autopilot should hold broad capacity increases, but can selectively raise non-stale CPU challenge caps while stale tracks are investigated.",
            )
        )
        warnings.append({
            "field": "summary",
            "reason": "model_called_selective_challenge_upscale_globally_blocked",
            "safe_capacity_upscale": safe_capacity_upscale,
            "stale_roots": stale_roots,
        })

    for action in recommendation.get("blocked_actions") or []:
        if not isinstance(action, dict):
            continue
        reason = str(action.get("reason") or "")
        if unserved_count == 0 and capacity_waiting_count > 0 and "stranded benchmarks" in reason.lower():
            action["reason"] = (
                f"Deterministic classification shows 0 unserved stranded benchmarks and "
                f"{capacity_waiting_count} benchmarks waiting behind saturated capacity; "
                "this is not the blocking reason. Broad capacity changes should be judged "
                "against stale roots/proofs and explicit autopilot guardrails."
            )
            warnings.append({
                "field": f"blocked_actions.{action.get('key')}",
                "reason": "model_called_capacity_waiting_stranded_blocked",
                "unserved": unserved_count,
                "capacity_waiting": capacity_waiting_count,
            })
        if safe_capacity_upscale and stale_tolerated_for_capacity and "stale work" in reason.lower():
            action["reason"] = (
                "Deterministic autopilot does not treat the current stale roots as blocking: "
                "stale roots are within productive-capacity tolerance, stale proofs are zero, "
                "and unserved stranded benchmarks are zero."
            )
            warnings.append({
                "field": f"blocked_actions.{action.get('key')}",
                "reason": "model_blocked_safe_upscale_due_to_tolerated_stale_roots",
                "safe_capacity_upscale": safe_capacity_upscale,
                "stale_roots": stale_roots,
            })
        elif selective_challenge_upscale_allowed and "stale work" in reason.lower():
            action["reason"] = (
                "Broad capacity increases should wait, but deterministic autopilot can selectively "
                "raise non-stale CPU challenge caps because stale proofs and unserved stranded "
                "benchmarks are zero."
            )
            warnings.append({
                "field": f"blocked_actions.{action.get('key')}",
                "reason": "model_blocked_selective_challenge_upscale_due_to_stale_roots",
                "safe_capacity_upscale": safe_capacity_upscale,
                "stale_roots": stale_roots,
            })

    for item in recommendation.get("evidence") or []:
        if not isinstance(item, dict):
            continue
        metric = str(item.get("metric") or "")
        text = f"{item.get('value', '')} {item.get('interpretation', '')}".lower()
        if metric in {"stale_proofs", "proof_queue"} and stale_proofs > 0 and "no stale proofs" in text:
            item["value"] = stale_proofs
            item["interpretation"] = (
                f"Deterministic derived stale proof total is {stale_proofs}; "
                "proof_queue should be monitored."
            )
            warnings.append({
                "field": f"evidence.{metric}",
                "reason": "model_claimed_no_stale_proofs_but_derived_total_is_positive",
                "derived_stale_proofs": stale_proofs,
            })
        if metric == "stale_roots":
            item["value"] = stale_roots
        if metric == "stale_proofs":
            item["value"] = stale_proofs
        if metric in {"autopilot_blocked", "stranded_benchmarks"} and unserved_count == 0 and capacity_waiting_count > 0:
            item["value"] = {
                "unserved": unserved_count,
                "capacity_waiting": capacity_waiting_count,
            }
            item["interpretation"] = (
                f"Deterministic classification shows no unserved stranded benchmarks; "
                f"{capacity_waiting_count} benchmarks are waiting behind saturated capacity."
            )
            warnings.append({
                "field": f"evidence.{metric}",
                "reason": "model_called_capacity_waiting_stranded_blocked",
                "unserved": unserved_count,
                "capacity_waiting": capacity_waiting_count,
            })

    if warnings:
        recommendation["deterministic_consistency_warnings"] = warnings


def _validate_sql_query(sql: str) -> list[str]:
    import re

    errors = []
    alias_to_table = {}
    for table, alias in re.findall(r"\b(?:from|join)\s+([a-zA-Z_][a-zA-Z0-9_]*)\s+([a-zA-Z_][a-zA-Z0-9_]*)", sql, flags=re.I):
        if table not in KNOWN_SCHEMA:
            errors.append(f"unknown table '{table}'")
            continue
        alias_to_table[alias] = table
    for table in re.findall(r"\b(?:from|join)\s+([a-zA-Z_][a-zA-Z0-9_]*)\b", sql, flags=re.I):
        if table not in KNOWN_SCHEMA and table not in alias_to_table:
            errors.append(f"unknown table '{table}'")
    for alias, column in re.findall(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\.([a-zA-Z_][a-zA-Z0-9_]*)\b", sql):
        table = alias_to_table.get(alias)
        if not table:
            continue
        if column not in KNOWN_SCHEMA[table]:
            errors.append(f"unknown column '{alias}.{column}' for table '{table}'")
    return sorted(set(errors))


def _sanitize_followup_queries(recommendation: dict):
    queries = recommendation.get("queries_to_run_next")
    if not isinstance(queries, list):
        recommendation["queries_to_run_next"] = []
        return
    warnings = []
    sanitized = []
    for query in queries:
        if not isinstance(query, dict):
            continue
        sql = query.get("sql")
        if not sql:
            sanitized.append(query)
            continue
        errors = _validate_sql_query(str(sql))
        if errors:
            warnings.append({
                "purpose": query.get("purpose"),
                "rejected_sql": sql,
                "errors": errors,
            })
            sanitized.append({
                "purpose": query.get("purpose"),
                "status": "rejected_invalid_sql",
                "reason": "; ".join(errors),
                "suggestion": "Use allowed_followup_checks instead of invented SQL.",
            })
        else:
            sanitized.append(query)
    recommendation["queries_to_run_next"] = sanitized
    if warnings:
        recommendation["query_validation_warnings"] = warnings


def _call_deepseek(context_doc: str, payload: dict) -> tuple[dict, str]:
    if not DEEPSEEK_API_KEY:
        raise RuntimeError("DEEPSEEK_API_KEY is not configured")

    messages = [
        {
            "role": "system",
            "content": context_doc,
        },
        {
            "role": "user",
            "content": (
                "Analyze this live InnoPool telemetry and return strict JSON only.\n\n"
                + json.dumps(payload, sort_keys=True)
            ),
        },
    ]
    body = {
        "model": DEEPSEEK_MODEL,
        "messages": messages,
        "temperature": 0.1,
        "max_tokens": AI_OPTIMIZER_MAX_TOKENS,
        "response_format": {"type": "json_object"},
    }
    resp = requests.post(
        DEEPSEEK_API_URL,
        headers={
            "Authorization": f"Bearer {DEEPSEEK_API_KEY}",
            "Content-Type": "application/json",
        },
        json=body,
        timeout=AI_OPTIMIZER_TIMEOUT_S,
    )
    resp.raise_for_status()
    data = resp.json()
    raw = data["choices"][0]["message"]["content"]
    return _parse_model_json(raw), raw


def _save_decision(
    *,
    status: str,
    recommendation: dict | None,
    prompt_context: dict,
    raw_response: str = "",
    error: str = "",
):
    _ensure_decision_table()
    recommendation = recommendation or {}
    db.execute(
        """
        INSERT INTO ai_optimizer_decisions (
            mode,
            generated_at_ms,
            model,
            status,
            decision_category,
            confidence,
            summary,
            recommendation,
            raw_response,
            prompt_context,
            error
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s, %s::JSONB, %s)
        """,
        (
            AI_OPTIMIZER_MODE,
            int(time.time() * 1000),
            DEEPSEEK_MODEL,
            status,
            recommendation.get("decision_category"),
            float(recommendation.get("confidence") or 0),
            recommendation.get("summary"),
            json.dumps(recommendation),
            raw_response,
            json.dumps(prompt_context),
            error,
        ),
    )


def run_once(force: bool = False) -> dict:
    """Run one read-only AI recommendation cycle and store the result."""
    _ensure_decision_table()
    if not AI_OPTIMIZER_ENABLED:
        return {"status": "skipped", "reason": "ai_optimizer_disabled"}
    if AI_OPTIMIZER_MODE not in {"report", "off"}:
        return {"status": "skipped", "reason": f"unsupported_mode:{AI_OPTIMIZER_MODE}"}
    if AI_OPTIMIZER_MODE == "off" and not force:
        return {"status": "skipped", "reason": "mode_off"}

    prompt_context: dict = {}
    try:
        context_doc = _load_context()
        report = autopilot.build_report()
        prompt_context = _build_prompt_payload(report)
        recommendation, raw = _call_deepseek(context_doc, prompt_context)
        _enforce_recommendation_consistency(recommendation, prompt_context)
        _validate_recommendation_contract(recommendation)
        _save_decision(
            status="ok",
            recommendation=recommendation,
            prompt_context={
                "generated_at_ms": prompt_context["generated_at_ms"],
                "autopilot_generated_at_ms": report.get("generated_at_ms"),
                "recent_autopilot_decisions": len(prompt_context["recent_autopilot_decisions"]),
                "recent_ai_optimizer_decisions": len(prompt_context["recent_ai_optimizer_decisions"]),
            },
            raw_response=raw,
        )
        logger.info(
            "ai_optimizer status=ok category=%s confidence=%s summary=%s",
            recommendation.get("decision_category"),
            recommendation.get("confidence"),
            recommendation.get("summary"),
        )
        return {"status": "ok", "recommendation": recommendation}
    except Exception as exc:
        error = str(exc)
        _save_decision(
            status="error",
            recommendation={"decision_category": "observe_only", "summary": "AI optimizer failed."},
            prompt_context=prompt_context,
            error=error,
        )
        logger.error("ai_optimizer error: %s", error)
        return {"status": "error", "error": error}


def maybe_run():
    global _last_run_ts
    if not AI_OPTIMIZER_ENABLED:
        return None
    if AI_OPTIMIZER_MODE != "report":
        return None
    now = time.time()
    if now - _last_run_ts < AI_OPTIMIZER_INTERVAL_S:
        return None
    _last_run_ts = now
    return run_once()


def latest(limit: int = 10) -> list[dict]:
    _ensure_decision_table()
    rows = db.fetch_all(
        """
        SELECT
            id,
            mode,
            created_at,
            model,
            status,
            decision_category,
            confidence,
            summary,
            recommendation,
            error
        FROM ai_optimizer_decisions
        ORDER BY id DESC
        LIMIT %s
        """,
        (max(1, min(50, int(limit or 10))),),
    )
    return [_json_safe(dict(r)) for r in rows]
