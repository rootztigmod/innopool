#!/usr/bin/env python3
"""Remote GPU audit worker API: token auth, server-side challenge allowlist
(c006 excluded), verdict validation, retry/finalise state machine, and the
worker-side verifier command / outcome logic shared with the CPU auditor."""

from __future__ import annotations

import pathlib
import random
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pool_manager"))
sys.path.insert(0, str(ROOT / "auditor"))

from pool.audit_worker import (  # noqa: E402
    DEFAULT_GPU_CHALLENGES,
    WorkerSettings,
    allowed_challenges,
    authenticate,
    next_state,
    parse_worker_tokens,
    should_verify,
    validate_verdict,
)
import audit_core  # noqa: E402
from audit_core import AuditorSettings, LeafVerdict, build_verifier_cmd, judge  # noqa: E402


def main() -> int:
    failed = 0

    def check(ok: bool, label: str) -> None:
        nonlocal failed
        print(f"{'pass' if ok else 'FAIL'}: {label}")
        if not ok:
            failed += 1

    # ── tokens / auth ────────────────────────────────────────────────────────
    toks = parse_worker_tokens("work-gpu:abc123, home:zzz ,broken,:notoken,noname:")
    check(toks == {"work-gpu": "abc123", "home": "zzz"}, "parse_worker_tokens drops malformed entries")
    check(authenticate("work-gpu", "abc123", toks), "authenticate accepts matching token")
    check(not authenticate("work-gpu", "abc124", toks), "authenticate rejects wrong token")
    check(not authenticate("nobody", "abc123", toks), "authenticate rejects unknown worker")
    check(not authenticate("work-gpu", "", toks), "authenticate rejects empty token")
    check(not authenticate("work-gpu", "abc123", {}), "no tokens configured -> nobody authenticates")

    # ── challenge allowlist (c006 stays out) ─────────────────────────────────
    check(DEFAULT_GPU_CHALLENGES == ("vector_search", "hypergraph"), "default GPU allowlist is c004+c005 only")
    check("neuralnet_optimizer" not in DEFAULT_GPU_CHALLENGES, "neuralnet_optimizer excluded by default")
    s = WorkerSettings.from_env({"AUDIT_WORKER_TOKENS": "w:t"})
    check(s.challenges == DEFAULT_GPU_CHALLENGES, "from_env default challenges")
    got = allowed_challenges(["vector_search", "hypergraph", "neuralnet_optimizer", "knapsack"], s.challenges)
    check(got == ["vector_search", "hypergraph"], f"worker asking for c006/knapsack gets only c004+c005 ({got})")
    check(allowed_challenges(None, s.challenges) == list(DEFAULT_GPU_CHALLENGES), "no request list -> everything allowed")
    check(allowed_challenges([], s.challenges) == list(DEFAULT_GPU_CHALLENGES), "empty request list -> everything allowed")
    check(allowed_challenges(["hypergraph"], s.challenges) == ["hypergraph"], "subset honoured")
    check(allowed_challenges(["neuralnet_optimizer"], s.challenges) == [], "c006-only worker gets nothing")
    s2 = WorkerSettings.from_env({"AUDIT_GPU_CHALLENGES": "hypergraph", "AUDIT_WORKER_CLAIM_TTL_S": "30"})
    check(s2.challenges == ("hypergraph",), "AUDIT_GPU_CHALLENGES override")
    check(s2.claim_ttl_ms == 60_000, "claim ttl floor 60s")
    check(s2.tokens == {}, "no AUDIT_WORKER_TOKENS -> empty")

    # ── sampling mirrors the VPS auditor ─────────────────────────────────────
    a = AuditorSettings.from_env({"AUDIT_TRUSTED_SAMPLE_RATE": "0.3"})
    w = WorkerSettings.from_env({"AUDIT_TRUSTED_SAMPLE_RATE": "0.3"})
    same = True
    for state in ("probation", "unknown", "trusted", "operator", "quarantined", None):
        for seed in range(50):
            if audit_core.should_verify(state, a, random.Random(seed)) != should_verify(state, w, random.Random(seed)):
                same = False
    check(same, "should_verify identical between auditor and pool_manager for all states")
    check(should_verify("probation", w), "probation always verified")
    check(not should_verify("trusted", WorkerSettings.from_env({"AUDIT_TRUSTED_SAMPLE_RATE": "0"})), "rate 0 skips trusted")

    # ── verdict validation ───────────────────────────────────────────────────
    st, res, err = validate_verdict({"status": "passed", "result": {"5": {"expected": 1, "actual": 1, "ok": True}}})
    check((st, err) == ("passed", None) and "5" in res, "valid passed verdict")
    st, res, err = validate_verdict({"status": "error"})
    check(st == "error" and err and err.startswith("infra:"), "error without detail gets an infra: message")
    for bad in ({"status": "skipped"}, {"status": "pending"}, {"status": "passed", "result": []}, "nope"):
        try:
            validate_verdict(bad)
            check(False, f"rejects {bad!r}")
        except ValueError:
            check(True, f"rejects {bad!r}")

    # ── retry / finalise state machine (mirrors auditor.process_pending) ────
    check(next_state("error", 0, 3) == {"status": "pending", "attempts": 1, "final": False}, "error attempt 1/3 stays pending")
    check(next_state("error", 1, 3) == {"status": "pending", "attempts": 2, "final": False}, "error attempt 2/3 stays pending")
    check(next_state("error", 2, 3) == {"status": "error", "attempts": 3, "final": True}, "error attempt 3/3 finalises")
    check(next_state("failed", 0, 3) == {"status": "failed", "attempts": 1, "final": True}, "failed is final at once")
    check(next_state("passed", 2, 3) == {"status": "passed", "attempts": 3, "final": True}, "passed is final")

    # ── worker verifier command (needs --ptx for GPU challenges) ─────────────
    cmd = build_verifier_cmd("vector_search", {"a": 1}, "rh", 7, "/app/audit/scratch/x.json", ptx_path="/app/algorithms/vector_search/ptx/algo.ptx", gpu=1)
    check(cmd[:4] == ["docker", "exec", "vector_search", "tig-verifier"], "docker exec into challenge container")
    check(cmd[4:8] == ['{"a":1}', "rh", "7", "/app/audit/scratch/x.json"], "positional args")
    check(cmd[8:] == ["--ptx", "/app/algorithms/vector_search/ptx/algo.ptx", "--gpu", "1"], "ptx + gpu flags appended")
    cmd = build_verifier_cmd("knapsack", "{}", "rh", 1, "/x.json")
    check("--ptx" not in cmd and "--gpu" not in cmd, "CPU command unchanged without ptx/gpu")

    # ── merkle mismatch / quality mismatch judged like the CPU path ──────────
    verdicts = {
        10: LeafVerdict(10, 500, 500, True),
        11: LeafVerdict(11, 700, None, False, error="merkle: leaf does not match the root committed at submit"),
    }
    out = judge([500, 700], [10, 11], verdicts, delivered=[10, 11])
    check(out.status == "failed", "merkle mismatch on one leaf fails the audit")
    verdicts[11] = LeafVerdict(11, 700, None, False, error="infra: No CUDA devices found")
    out = judge([500, 700], [10, 11], verdicts, delivered=[10, 11])
    check(out.status == "error", "CUDA infra failure -> error (retry), not a strike")
    verdicts[11] = LeafVerdict(11, 700, 690, False)
    out = judge([500, 700], [10, 11], verdicts, delivered=[10, 11])
    check(out.status == "failed" and out.result_json()["11"]["actual"] == 690, "quality mismatch fails with actual recorded")

    # ── worker module imports and treats CUDA panics as infra ────────────────
    import worker  # noqa: E402  (gpu-auditor/worker.py)
    check(worker.DEFAULT_CHALLENGES == ("vector_search", "hypergraph"), "worker default challenges c004+c005")

    # ── master-side sampling exemptions (skip_challenges / skip_slave_regexes) ─
    sys.path.insert(0, str(ROOT))
    from master.batch_audit import audit_settings, slave_audit_exempt  # noqa: E402
    s = audit_settings({"audit": {"skip_slave_regexes": "^pool-gpu-0123456789ab-, ^c3-slave-"}})
    check(s["skip_slave_regexes"] == ("^pool-gpu-0123456789ab-", "^c3-slave-"), "skip_slave_regexes accepts comma string from CONFIG")
    check(slave_audit_exempt("pool-gpu-0123456789ab-2", s), "C3 dispatcher name is exempt from sampling")
    check(slave_audit_exempt("pool-gpu-0123456789ab-c3-001", s), "second C3 name is exempt too")
    check(not slave_audit_exempt("pool-gpu-abcdefabcdef-home-box43", s), "member GPU slave is still sampled")
    check(not slave_audit_exempt("pool-cpu-0123456789ab-home-operator-box", s), "regex is anchored to prefix (cpu name not exempt)")
    s = audit_settings({"audit": {"skip_slave_regexes": ["(unclosed"]}})
    check(not slave_audit_exempt("pool-gpu-x", s), "invalid regex is ignored, never exempts")
    s = audit_settings({})
    check("neuralnet_optimizer" in s["skip_challenges"], "default skip_challenges keeps c006 out")
    check(not slave_audit_exempt("pool-gpu-0123456789ab-2", s), "no regexes configured -> nobody exempt")

    print(f"\n{'ALL PASS' if not failed else f'{failed} FAILED'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT / "gpu-auditor"))
    sys.exit(main())
