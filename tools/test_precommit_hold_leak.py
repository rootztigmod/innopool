#!/usr/bin/env python3
"""Per-challenge precommit holds must not leak and lock a challenge out.

Reproduces the round-135 state: a job closes in the same tick another opens,
the open count stays flat, the hold is never released, and after enough
ticks `submitted >= cap` blocks the challenge for the rest of the round.
"""

from __future__ import annotations

import ast
import logging
import pathlib
import sys
import time
import types


def _load():
    path = pathlib.Path(__file__).resolve().parents[1] / "master" / "precommit_manager.py"
    module = ast.parse(path.read_text(encoding="utf-8"))
    fns = {}
    cls = next(n for n in module.body if isinstance(n, ast.ClassDef) and n.name == "PrecommitManager")
    for node in cls.body:
        if isinstance(node, ast.FunctionDef) and node.name in {"note_precommit_accepted", "_decay_submitted_precommits"}:
            fns[node.name] = node
    under_cap = next(n for n in module.body if isinstance(n, ast.FunctionDef) and n.name == "challenge_under_create_cap")
    ns = {"time": time, "logger": logging.getLogger("t"), "PRECOMMIT_HOLD_TTL_S": 300.0, "GPU_CHALLENGE_IDS": frozenset()}
    exec(compile(ast.Module(body=[*fns.values(), under_cap], type_ignores=[]), str(path), "exec"), ns, ns)
    return ns


def _manager(ns):
    m = types.SimpleNamespace(num_precommits_submitted=0, per_challenge_precommits_submitted={}, _hold_times={})
    m.note_precommit_accepted = types.MethodType(ns["note_precommit_accepted"], m)
    m._decay_submitted_precommits = types.MethodType(ns["_decay_submitted_precommits"], m)
    return m


def main() -> int:
    ns = _load()
    failed = 0

    def check(ok: bool, label: str) -> None:
        nonlocal failed
        print(f"{'pass' if ok else 'FAIL'}: {label}")
        if not ok:
            failed += 1

    t0 = 1_000_000.0

    # happy path: accept, job row lands next tick, hold released
    m = _manager(ns)
    m._decay_submitted_precommits({"c007": 3}, now_s=t0)
    m.note_precommit_accepted("c007", now_s=t0 + 1)
    check(m.per_challenge_precommits_submitted == {"c007": 1}, "accept adds one hold")
    m._decay_submitted_precommits({"c007": 4}, now_s=t0 + 30)
    check(m.per_challenge_precommits_submitted == {}, "open count +1 releases the hold")

    # the leak: one job closes as the accepted one opens -> count flat
    m = _manager(ns)
    m._decay_submitted_precommits({"c007": 3}, now_s=t0)
    for i in range(50):
        m.note_precommit_accepted("c007", now_s=t0 + 5 * i + 1)
        m._decay_submitted_precommits({"c007": 3}, now_s=t0 + 5 * (i + 1))
    check(m.per_challenge_precommits_submitted.get("c007", 0) == 50, "flat open count leaks every hold (the bug)")
    under = ns["challenge_under_create_cap"]
    blocked = not under(
        "c007", pending_counts={"c007": 0}, root_phase_counts={"c007": 0},
        submitted=m.per_challenge_precommits_submitted, per_challenge_max={"c007": 48},
    )
    check(blocked, "leaked holds >= cap block the challenge with nothing in flight")

    # the fix: holds older than TTL expire, challenge is creatable again
    m._decay_submitted_precommits({"c007": 3}, now_s=t0 + 5 * 50 + 300)
    check(m.per_challenge_precommits_submitted == {}, "holds older than PRECOMMIT_HOLD_TTL_S expire")
    check(m._hold_times == {}, "timestamps cleared with the counts")
    ok_again = under(
        "c007", pending_counts={"c007": 3}, root_phase_counts={"c007": 3},
        submitted=m.per_challenge_precommits_submitted, per_challenge_max={"c007": 48},
    )
    check(ok_again, "challenge creatable again after expiry")

    # partial expiry keeps young holds
    m = _manager(ns)
    m._decay_submitted_precommits({}, now_s=t0)
    m.note_precommit_accepted("c001", now_s=t0)          # old
    m.note_precommit_accepted("c001", now_s=t0 + 290)    # young
    m._decay_submitted_precommits({}, now_s=t0 + 301)
    check(m.per_challenge_precommits_submitted == {"c001": 1}, "only the stale hold expires")

    # counts without timestamps (state from before this fix) get stamped now, then age out
    m = _manager(ns)
    m.per_challenge_precommits_submitted = {"c008": 6}
    m._decay_submitted_precommits({"c008": 0}, now_s=t0)
    check(m.per_challenge_precommits_submitted == {"c008": 6}, "unstamped legacy holds kept at first sight")
    m._decay_submitted_precommits({"c008": 0}, now_s=t0 + 300)
    check(m.per_challenge_precommits_submitted == {}, "legacy holds expire after one TTL")

    print()
    print("all passed" if not failed else f"{failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
