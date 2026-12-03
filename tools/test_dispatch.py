#!/usr/bin/env python3
"""Unit checks for per-profile create-when-short dispatch."""

from __future__ import annotations

import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from master.dispatch import (  # noqa: E402
    creates_for_profile,
    dispatch_shorts,
    leftover_food,
    leftover_jobs_cover_spare,
    leftover_jobs_or_fallback,
    leftovers_cover_spare,
    profile_has_hole,
    ready_job_buffer_short,
    extra_create_this_tick,
    lock_eligible_algorithms,
    lock_positive_algorithms,
    next_create_profile,
    next_hole_profile,
    pin_expired,
    pin_limit,
    pin_targets,
    profile_needs_create,
    should_hold_leftover_for_xl,
    slave_work_profile,
)


def main() -> int:
    failed = 0

    def check(ok: bool, label: str) -> None:
        nonlocal failed
        print(f"{'pass' if ok else 'FAIL'}: {label}")
        if not ok:
            failed += 1

    check(
        profile_needs_create(idle=28, claimable=0, unowned_jobs=4) is True,
        "idle CPUs with 0 claimable need a create",
    )
    check(
        profile_needs_create(idle=0, claimable=0, unowned_jobs=0) is True,
        "busy fleet still wants unowned jobs in the pipeline",
    )
    check(
        profile_needs_create(idle=0, claimable=0, unowned_jobs=1) is True,
        "fewer than 2 unowned jobs still counts as short",
    )
    check(
        profile_needs_create(idle=0, claimable=17, unowned_jobs=2) is False,
        "busy CPUs with a warehouse of 2 unowned jobs do not create",
    )
    check(
        profile_needs_create(idle=4, claimable=0, unowned_jobs=2) is True,
        "empty GPUs need a create even if unowned jobs exist",
    )
    check(
        next_create_profile(cpu_short=True, gpu_short=False) == "cpu",
        "only CPU short → CPU create",
    )
    check(
        next_create_profile(cpu_short=False, gpu_short=True) == "gpu",
        "only GPU short → GPU create",
    )
    check(
        next_create_profile(cpu_short=True, gpu_short=True, last_profile="cpu") == "gpu",
        "both short after CPU → GPU next",
    )
    check(
        next_create_profile(cpu_short=True, gpu_short=True, last_profile="gpu") == "cpu",
        "both short after GPU → CPU next",
    )
    check(
        next_create_profile(cpu_short=False, gpu_short=False) == "",
        "neither short → skip create",
    )
    check(
        leftover_food(claimable=0, unassigned=171) == 171,
        "sticky helper still reports reserved leftovers",
    )
    check(
        profile_has_hole(idle=10, claimable=0) is True,
        "10 idle GPUs with 0 claimable is a hole",
    )
    check(
        dispatch_shorts(
            cpu_idle=1,
            cpu_claimable=789,
            cpu_unowned=0,
            gpu_idle=10,
            gpu_claimable=0,
            gpu_unowned=0,
        )
        == (False, True),
        "CPU leftover warehouse must not freeze idle GPU creates",
    )
    check(
        leftovers_cover_spare(claimable=572, spare=2) is True,
        "572 claimable leftovers already are the spare pile",
    )
    check(
        leftovers_cover_spare(claimable=1, spare=2) is False,
        "one leftover is still short of a 2-job spare",
    )
    check(
        leftover_jobs_cover_spare(leftover_jobs=2, spare=2) is True,
        "2 leftover jobs already are the spare pile",
    )
    check(
        leftover_jobs_cover_spare(leftover_jobs=1, spare=2) is False,
        "1 leftover job still needs a replacement",
    )
    check(
        leftover_jobs_or_fallback(None, leftover_roots=300, unowned=0, spare=2) == 3,
        "missing job census with a root warehouse must not look empty",
    )
    check(
        leftover_jobs_or_fallback(1, leftover_roots=32, unowned=0, spare=2) == 1,
        "counted leftover jobs win over leftover roots",
    )
    check(
        profile_needs_create(idle=0, claimable=572, unowned_jobs=0) is False,
        "busy fleet with a leftover warehouse must not keep-ahead create",
    )
    check(
        ready_job_buffer_short(idle=0, claimable=32, unowned_jobs=0) is False,
        "32 leftover roots are the next poll — do not mint yet",
    )
    check(
        ready_job_buffer_short(idle=0, claimable=0, unowned_jobs=0) is True,
        "empty pull queue on a busy fleet needs 2 waiting jobs",
    )
    check(
        ready_job_buffer_short(idle=0, claimable=0, unowned_jobs=2) is False,
        "2 unowned jobs already sit ready for the next poll",
    )
    check(
        profile_needs_create(
            idle=0, claimable=32, leftover_jobs=1, unowned_jobs=0
        )
        is False,
        "leftover roots on one job are already-fetched work",
    )
    check(
        profile_needs_create(
            idle=0, claimable=300, leftover_jobs=8, unowned_jobs=0
        )
        is False,
        "8 leftover jobs already are the warehouse",
    )
    check(
        profile_needs_create(
            idle=5, claimable=236, leftover_jobs=8, unowned_jobs=0
        )
        is False,
        "new workers pull leftovers when food covers the seats",
    )
    check(
        profile_needs_create(
            idle=10, claimable=2, leftover_jobs=1, unowned_jobs=0
        )
        is True,
        "fleet grew past leftover food → create",
    )
    check(
        dispatch_shorts(
            cpu_idle=0,
            cpu_claimable=171,
            cpu_unowned=1,
            gpu_idle=0,
            gpu_claimable=375,
            gpu_unowned=0,
            allow_keep_ahead=False,
        )
        == (False, False),
        "over parked cap: leftovers exist → do not keep-ahead create",
    )
    check(
        dispatch_shorts(
            cpu_idle=1,
            cpu_claimable=171,
            cpu_unowned=1,
            gpu_idle=0,
            gpu_claimable=375,
            gpu_unowned=0,
            allow_keep_ahead=False,
        )
        == (False, False),
        "one empty seat cannot punch a hole through 171 leftovers",
    )
    check(
        next_hole_profile(
            cpu_hole=True,
            gpu_hole=True,
            cpu_idle=65,
            cpu_claimable=0,
            gpu_idle=16,
            gpu_claimable=0,
            last_profile="",
        )
        == "cpu",
        "both holes, no last profile → CPU first (then alternate)",
    )
    check(
        next_hole_profile(
            cpu_hole=True,
            gpu_hole=True,
            cpu_idle=65,
            cpu_claimable=0,
            gpu_idle=16,
            gpu_claimable=0,
            last_profile="cpu",
        )
        == "gpu",
        "both holes after a CPU create → GPU, even if CPU seats are 65",
    )
    check(
        next_hole_profile(
            cpu_hole=True,
            gpu_hole=True,
            cpu_idle=27,
            cpu_claimable=0,
            gpu_idle=14,
            gpu_claimable=0,
            last_profile="cpu",
        )
        == "gpu",
        "14 idle GPUs + 0 GPU claimable after a CPU create → GPU",
    )
    check(
        next_hole_profile(
            cpu_hole=True,
            gpu_hole=True,
            cpu_idle=2,
            cpu_claimable=0,
            gpu_idle=17,
            gpu_claimable=0,
            last_profile="gpu",
        )
        == "cpu",
        "both holes after a GPU create → CPU",
    )
    check(
        next_hole_profile(
            cpu_hole=False,
            gpu_hole=True,
            cpu_idle=61,
            cpu_claimable=61,
            gpu_idle=3,
            gpu_claimable=0,
            cpu_short=False,
            gpu_short=True,
        )
        == "gpu",
        "CPU hole closed → GPU still gets the slot",
    )
    check(
        extra_create_this_tick(cpu_short=True, gpu_short=True) == 1,
        "both short → one extra create this tick",
    )
    check(
        extra_create_this_tick(cpu_short=True, gpu_short=False) == 0,
        "one profile short → no 59-job burst",
    )
    cpu_busy_gpu_hole = dispatch_shorts(
        cpu_idle=0,
        cpu_claimable=0,
        cpu_unowned=2,
        gpu_idle=6,
        gpu_claimable=0,
        gpu_unowned=1,
    )
    check(
        cpu_busy_gpu_hole == (False, True),
        "busy CPUs keep-ahead must not steal an idle GPU hole",
    )
    cpu_hole_gpu_busy = dispatch_shorts(
        cpu_idle=19,
        cpu_claimable=0,
        cpu_unowned=4,
        gpu_idle=0,
        gpu_claimable=8,
        gpu_unowned=0,
    )
    check(
        cpu_hole_gpu_busy == (True, False),
        "idle CPUs win over GPU keep-ahead",
    )
    both_busy = dispatch_shorts(
        cpu_idle=0,
        cpu_claimable=10,
        cpu_unowned=1,
        gpu_idle=0,
        gpu_claimable=4,
        gpu_unowned=1,
    )
    check(
        dispatch_shorts(
            cpu_idle=0,
            cpu_claimable=0,
            cpu_leftover_jobs=0,
            cpu_unowned=0,
            gpu_idle=0,
            gpu_claimable=300,
            gpu_leftover_jobs=8,
            gpu_unowned=0,
        )
        == (True, False),
        "CPU pull queue empty while GPU leftovers cover the next GPU poll",
    )
    check(
        dispatch_shorts(
            cpu_idle=0,
            cpu_claimable=300,
            cpu_leftover_jobs=8,
            cpu_unowned=0,
            gpu_idle=0,
            gpu_claimable=200,
            gpu_leftover_jobs=8,
            gpu_unowned=0,
        )
        == (True, False),
        "CPU crumbs on working jobs do not freeze keep-ahead; GPU leftovers still do",
    )
    check(
        dispatch_shorts(
            cpu_idle=0,
            cpu_claimable=300,
            cpu_leftover_jobs=8,
            cpu_unowned=8,
            gpu_idle=0,
            gpu_claimable=200,
            gpu_leftover_jobs=8,
            gpu_unowned=8,
        )
        == (False, False),
        "unowned leftover jobs already are the keep-ahead spare",
    )
    check(
        dispatch_shorts(
            cpu_idle=20,
            cpu_claimable=910,
            cpu_leftover_jobs=7,
            cpu_unowned=4,
            gpu_idle=0,
            gpu_claimable=0,
            gpu_unowned=0,
        )
        == (True, False),
        "910 leftover roots / 4 unowned leftover jobs + idle 20 is a CPU hole",
    )
    check(
        both_busy == (False, False),
        "leftover warehouse covers keep-ahead on a busy fleet",
    )
    both_busy_empty = dispatch_shorts(
        cpu_idle=0,
        cpu_claimable=0,
        cpu_unowned=1,
        gpu_idle=0,
        gpu_claimable=0,
        gpu_unowned=1,
    )
    check(
        both_busy_empty == (True, True),
        "neither hole and no leftovers → both may keep-ahead",
    )
    check(
        creates_for_profile(
            has_hole=True, is_short=True, idle=17, claimable=0, n_algos=3
        )
        == 3,
        "17 idle GPUs get all 3 GPU algorithms this tick",
    )
    check(
        creates_for_profile(
            has_hole=True, is_short=True, idle=2, claimable=0, n_algos=3
        )
        == 2,
        "do not create more GPU jobs than idle cards",
    )
    check(
        creates_for_profile(
            has_hole=False, is_short=True, idle=0, claimable=10, n_algos=5
        )
        == 1,
        "CPU keep-ahead without a hole stays one create",
    )
    check(
        creates_for_profile(
            has_hole=False, is_short=False, idle=0, claimable=10, n_algos=5
        )
        == 0,
        "neither hole nor short → no create",
    )
    mixed = [
        {"algorithm_id": "c001_a098", "weight": 3},
        {"algorithm_id": "c004_a100", "weight": 3},
        {"algorithm_id": "c008_a039", "weight": 3},
    ]
    cpu_ids = ("c001", "c002", "c003", "c007", "c008")
    gpu_ids = ("c004", "c005", "c006")
    cpu_locked = lock_eligible_algorithms(
        mixed, profile="cpu", cpu_ids=cpu_ids, gpu_ids=gpu_ids
    )
    check(
        [x["algorithm_id"][:4] for x in cpu_locked] == ["c001", "c008"],
        "CPU lock drops GPU algorithms",
    )
    gpu_locked = lock_eligible_algorithms(
        mixed, profile="gpu", cpu_ids=cpu_ids, gpu_ids=gpu_ids
    )
    check(
        [x["algorithm_id"][:4] for x in gpu_locked] == ["c004"],
        "GPU lock drops CPU algorithms",
    )
    check(
        lock_eligible_algorithms(
            [{"algorithm_id": "c004_a100"}],
            profile="cpu",
            cpu_ids=cpu_ids,
            gpu_ids=gpu_ids,
        )
        == [],
        "CPU lock of GPU-only list is empty so caller can fail open",
    )
    weight_zero_gpu = [
        {"algorithm_id": "c001_a128", "weight": 2},
        {"algorithm_id": "c006_a055", "weight": 0},
        {"algorithm_id": "c008_a052", "weight": 3},
    ]
    fell, fell_profile = lock_positive_algorithms(
        weight_zero_gpu, profile="gpu", cpu_ids=cpu_ids, gpu_ids=gpu_ids
    )
    check(fell_profile == "cpu", "weight-0 GPU lock falls through to CPU")
    check(
        [x["algorithm_id"][:4] for x in fell] == ["c001", "c008"],
        "GPU fallthrough keeps positive-weight CPU algorithms",
    )
    real_gpu = [
        {"algorithm_id": "c004_a107", "weight": 1},
        {"algorithm_id": "c006_a055", "weight": 0},
        {"algorithm_id": "c001_a128", "weight": 2},
    ]
    kept_gpu, kept_profile = lock_positive_algorithms(
        real_gpu, profile="gpu", cpu_ids=cpu_ids, gpu_ids=gpu_ids
    )
    check(kept_profile == "gpu", "positive-weight GPU lock stays on GPU")
    check(
        [x["algorithm_id"] for x in kept_gpu] == ["c004_a107"],
        "GPU lock drops weight-0 neuralnet when another GPU algo can be created",
    )
    check(pin_limit(num_batches=12, idle_boxes=40) == 12, "pin at most this job's batches")
    check(pin_limit(num_batches=12, idle_boxes=3) == 3, "pin at most idle boxes")
    check(pin_limit(num_batches=12, idle_boxes=0) == 0, "no idle boxes → no pins")
    check(
        pin_limit(num_batches=12, empty_seats=4) == 4,
        "pin follows empty seats, not hostnames",
    )
    box_pins = pin_targets(
        boxes=[("box1", 1), ("box2", 1), ("box3", 1), ("box4", 1)],
        num_batches=12,
    )
    epyc_pins = pin_targets(boxes=[("epyc1", 4)], num_batches=12)
    check(len(box_pins) == len(epyc_pins) == 4, "4 32-thread box seats pin like 1 EPYC×4")
    check(epyc_pins == [(0, "epyc1"), (1, "epyc1"), (2, "epyc1"), (3, "epyc1")], "EPYC gets 4 roots")
    check(pin_expired(now_ms=40_000, pinned_at_ms=5_000) is True, "stale pin expires")
    check(pin_expired(now_ms=20_000, pinned_at_ms=5_000) is False, "fresh pin is kept")
    check(slave_work_profile("pool-gpu-abc") == "gpu", "pool-gpu is GPU")
    check(slave_work_profile("pool-cpu-abc") == "cpu", "pool-cpu is CPU")
    check(slave_work_profile("c3-slave-1") == "cpu", "c3-slave leftover name is CPU")
    check(
        should_hold_leftover_for_xl(
            poller_earnable=1, hungry_xl_seats=4, sticky_own=False
        )
        is False,
        "1-seat poller is not held for hungry XL",
    )
    check(
        should_hold_leftover_for_xl(
            poller_earnable=1, hungry_xl_seats=4, sticky_own=True
        )
        is False,
        "sticky owner is not held",
    )
    check(
        should_hold_leftover_for_xl(
            poller_earnable=1,
            hungry_xl_seats=4,
            poller_is_cpu=False,
            leftover_is_cpu=False,
        )
        is False,
        "GPU leftover hold must not starve idle cards",
    )
    return failed


if __name__ == "__main__":
    raise SystemExit(main())
