#!/usr/bin/env python3
"""Effort-credit math: VRPTW vs knapsack, cap, conversion floor, split."""

from __future__ import annotations

import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pool_manager"))

from pool.work_credits import (  # noqa: E402
    CAP_MULT,
    CONVERSION_FLOOR,
    blend_seconds_per_nonce,
    challenge_effort_pots,
    conversion_factor,
    credits_for_nonces,
    fractions_from_amounts,
    pay_window_start_ms,
    baseline_subject_share,
    load_measure_baseline,
    load_weight_table,
    pay_mode,
    prior_seconds_per_nonce,
    score_root_group,
    member_coinbase_frac,
    split_recorded_coinbase,
)


def main() -> int:
    failed = 0

    def check(ok: bool, label: str) -> None:
        nonlocal failed
        print(f"{'pass' if ok else 'FAIL'}: {label}")
        if not ok:
            failed += 1

    now = 1_000_000_000_000
    two_h = 120 * 60 * 1000
    check(
        pay_window_start_ms(now, now - 5 * 24 * 3600 * 1000) == now - two_h,
        "five days of earlier nonces stay outside the pay window",
    )
    check(
        pay_window_start_ms(now, now - 30 * 60 * 1000) == now - 30 * 60 * 1000,
        "a round younger than 2 hours is not cut further",
    )

    knap = prior_seconds_per_nonce("knapsack")
    vrptw = prior_seconds_per_nonce("vehicle_routing")
    check(vrptw / knap == 5.0, "VRPTW prior is 5x knapsack (3.0 / 0.6)")

    knap_c = credits_for_nonces(32, knap)
    vrptw_c = credits_for_nonces(32, vrptw)
    check(vrptw_c == knap_c * 5.0, f"same 32 nonces: VRPTW {vrptw_c} = 5x knapsack {knap_c}")

    check(credits_for_nonces(0, 2.0) == 0.0, "zero nonces -> 0 credits")
    check(credits_for_nonces(10, 2.0) == 20.0, "10 nonces * 2s = 20 credits")

    # Cap is on the weight, not a higher invented weight: passing a huge
    # sec/nonce that is already the table weight is not increased; the cap
    # only clips a per-batch override above CAP_MULT * weight. credits_for_nonces
    # uses the given weight as both value and cap base, so weight==cap.
    check(
        credits_for_nonces(10, 2.0, cap_mult=CAP_MULT) == 20.0,
        "normal weight is unchanged by the cap",
    )

    check(conversion_factor(stopped=False, proof_submitted=False) == 1.0, "live job converts 1.0")
    check(conversion_factor(stopped=True, proof_submitted=True) == 1.0, "proved job converts 1.0")
    check(
        conversion_factor(stopped=True, proof_submitted=False) == CONVERSION_FLOOR,
        "stopped no-proof uses the floor, not zero",
    )

    scored = score_root_group(
        nonces=32,
        challenge="knapsack",
        stopped=True,
        proof_submitted=False,
    )
    check(
        scored["credits_converted"] == round(scored["credits"] * CONVERSION_FLOOR, 6),
        "junk knapsack keeps half the effort credits",
    )

    check(blend_seconds_per_nonce(None, 2.0, 0) == 2.0, "no EMA -> prior")
    check(blend_seconds_per_nonce(4.0, 2.0, 8) == 4.0, "enough samples -> EMA")
    blended = blend_seconds_per_nonce(4.0, 2.0, 4)
    check(abs(blended - 3.0) < 1e-9, f"4/8 samples blend 50/50 -> {blended}")

    table = load_weight_table(
        [
            {
                "challenge": "knapsack",
                "track_id": "n=100",
                "ema_ms_per_nonce": 400.0,
                "sample_n": 20,
            }
        ]
    )
    check(table[("knapsack", "n=100")]["source"] == "ema", "20 samples -> ema source")
    check(
        abs(table[("knapsack", "n=100")]["sec_per_nonce"] - 0.4) < 1e-9,
        "400ms/nonce -> 0.4s/nonce",
    )
    check(table[("knapsack", "")]["source"] == "prior", "challenge fallback stays prior")

    # Two wallets, same nonce count, different challenges: credit split
    # must favor the slower work. member_share=1.0 for a clean ratio.
    a = score_root_group(nonces=1000, challenge="knapsack")["credits_converted"]
    b = score_root_group(nonces=1000, challenge="vehicle_routing")["credits_converted"]
    frac = fractions_from_amounts({"knap-wallet": a, "vrptw-wallet": b}, 1.0)
    check(abs(sum(frac.values()) - 1.0) < 1e-6, "credit fractions sum to member_share")
    check(frac["vrptw-wallet"] > frac["knap-wallet"], "VRPTW wallet gets the larger slice")
    check(
        abs(frac["vrptw-wallet"] / frac["knap-wallet"] - 5.0) < 1e-3,
        f"VRPTW/knapsack share ratio ~5, got {frac['vrptw-wallet']/frac['knap-wallet']}",
    )

    nonce_frac = fractions_from_amounts({"knap-wallet": 1000, "vrptw-wallet": 1000}, 0.95)
    check(abs(sum(nonce_frac.values()) - 0.95) < 1e-6, "nonce split respects 5% fee")
    check(
        abs(nonce_frac["knap-wallet"] - nonce_frac["vrptw-wallet"]) < 1e-9,
        "same nonces -> same live share (the unfair status quo)",
    )

    check(
        credits_for_nonces(10, 10.0, cap_ref_sec=2.0) == 60.0,
        "actual 10s/nonce capped at 3x table 2s = 6s -> 60 credits",
    )
    hung = score_root_group(
        nonces=10,
        challenge="satisfiability",
        runtime_ms=100_000,
    )
    check(hung["actual_sec"] == 10.0, "100s / 10 nonces = 10s actual")
    check(hung["credits_actual"] == 60.0, "hung SAT actual capped at 3x prior 2s")
    check(hung["credits_weight"] == 20.0, "SAT weight credits stay 10*2")

    cutoff_pool = {
        "knapsack": 14_000_000,
        "energy_arbitrage": 8_900_000,
        "satisfiability": 400_000,
        "job_scheduling": 300_000,
        "vehicle_routing": 200_000,
        "hypergraph": 273_000,
        "vector_search": 54_000,
        "neuralnet_optimizer": 50_000,
    }
    pots = challenge_effort_pots(100.0, cutoff_pool)
    gpu_tig = sum(
        pots.get(c, 0.0)
        for c in ("hypergraph", "vector_search", "neuralnet_optimizer")
    )
    check(abs(sum(pots.values()) - 100.0) < 1e-6, "effort pots sum to pool TIG")
    check(gpu_tig < 27.0, f"cutoff-scale GPU effort is {gpu_tig:.2f}% not a 27% pot")
    check(gpu_tig > 0.5, f"GPU still earns something, got {gpu_tig:.2f}")
    check(
        pots["vehicle_routing"] > pots["knapsack"] * (200_000 / 14_000_000),
        "VRPTW pot beats raw-nonce share because each nonce costs more",
    )
    check(pay_mode() == "safety", "default pay_mode is the GPU safety net")
    from pool.revenue_split import safety_net_pots, safety_shares
    today = safety_net_pots(0.988, 0.012, rate=0.21, cap=0.30)
    check(today["sunset"] is False, "1% GPU qualifiers do not retire the safety net")
    check(abs(float(today["subsidy"]) - 0.21 * 0.988) < 1e-9, "skim is 21% of CPU qualifiers")
    check(abs(float(today["cpu"]) + float(today["gpu"]) - 1.0) < 1e-9, "safety pots sum to the pool")
    check(float(today["cpu"]) >= 0.70 * 0.988 - 1e-9, "CPU keeps at least 70% of its own earnings")
    capped = safety_net_pots(1.0, 0.0, rate=0.50, cap=0.30)
    check(abs(float(capped["subsidy"]) - 0.30) < 1e-9, "skim cannot pass 30%")
    check(abs(float(capped["cpu"]) - 0.70) < 1e-9, "CPU keeps 70% at the cap")
    from pool.revenue_split import DEFAULT_SAFETY_FRAC
    check(DEFAULT_SAFETY_FRAC == 0.12, "default skim is 12% of CPU qualifiers")
    noskim = safety_net_pots(0.80, 0.20, rate=0.0, cap=0.30)
    check(float(noskim["subsidy"]) == 0.0, "zero skim leaves the CPU pot intact")
    check(abs(float(noskim["cpu"]) - 0.80) < 1e-9, "CPU pot is its own qualifiers")
    check(abs(float(noskim["gpu"]) - 0.20) < 1e-9, "GPU pot is its own qualifiers")
    retired = safety_net_pots(0.60, 0.40, rate=0.21, cap=0.30)
    check(retired["sunset"] is True and float(retired["subsidy"]) == 0.0, "safety net stops once GPUs cover it")
    check(abs(float(retired["gpu"]) - 0.40) < 1e-9, "self-sufficient GPUs keep their own qualifiers")
    pots = {"satisfiability": 0.988, "hypergraph": 0.012}
    one_gpu = {
        ("cpu-a", "satisfiability"): 100.0,
        ("cpu-b", "satisfiability"): 300.0,
        ("gpu-1", "hypergraph"): 20.0,
    }
    two_gpu = dict(one_gpu)
    two_gpu[("gpu-1", "hypergraph")] = 10.0
    two_gpu[("gpu-2", "hypergraph")] = 10.0
    shares_one = safety_shares(one_gpu, pots, rate=0.21, cap=0.30)
    shares_two = safety_shares(two_gpu, pots, rate=0.21, cap=0.30)
    check(abs(sum(shares_two.values()) - 1.0) < 1e-9, "safety shares sum to 1")
    check(abs(shares_one["cpu-a"] - shares_two["cpu-a"]) < 1e-9, "a second GPU does not cut CPU pay")
    check(abs(shares_one["cpu-b"] - shares_two["cpu-b"]) < 1e-9, "CPU machines keep their pot")
    check(abs(shares_two["gpu-1"] - shares_two["gpu-2"]) < 1e-9, "GPUs split one pot")
    check(shares_two["gpu-1"] < shares_one["gpu-1"], "each GPU earns less when another joins")
    from pool.revenue_split import blended_safety_weights, rate_eras, safety_shares
    era_credits = {("gpu-1", "hypergraph"): 10.0, ("cpu-1", "satisfiability"): 90.0}
    era_pots = {"hypergraph": 0.10, "satisfiability": 0.90}
    at_zero = safety_shares(era_credits, era_pots, rate=0.0)
    at_twelve = safety_shares(era_credits, era_pots, rate=0.12)
    blended = blended_safety_weights(era_credits, era_pots, [(1.0, 0.0), (1.0, 0.12)])
    blended_total = sum(blended.values())
    check(
        abs(blended["gpu-1"] / blended_total - 0.5 * (at_zero["gpu-1"] + at_twelve["gpu-1"])) < 1e-9,
        "a round blends the subsidy rates that were actually in force",
    )
    check(blended["gpu-1"] > at_zero["gpu-1"], "the 12% era adds a GPU subsidy")
    check(at_twelve["gpu-1"] > at_zero["gpu-1"], "12% of CPU qualifiers moves to the GPU")
    eras = dict((rate, weight) for weight, rate in rate_eras(
        [(100, 5.0), (200, 5.0), (300, 2.0)],
        [(150, 0.21), (250, 0.0)],
    ))
    check(abs(eras[0.21] - 10.0) < 1e-9, "reward before the rate change stays at 21%")
    check(abs(eras[0.0] - 2.0) < 1e-9, "reward after the change uses the new rate")
    keep = member_coinbase_frac(127.485, 96.958)
    check(keep is not None and abs(keep - 96.958 / 127.485) < 1e-9, "2h uses the member coinbase fraction of gross reward")
    check(member_coinbase_frac(0, 10) is None, "no gross reward means no coinbase fraction")
    wallets = {"gpu-a": "0xabc", "gpu-b": "0xabc", "cpu-a": "0xdef"}
    effort = {"gpu-a": 1.0, "gpu-b": 3.0, "cpu-a": 4.0}
    recorded = split_recorded_coinbase(wallets, effort, {"0xabc": 8.0, "0xdef": 10.0})
    check(abs(recorded["gpu-a"] - 2.0) < 1e-9, "recorded coinbase splits a wallet by effort")
    check(abs(recorded["gpu-b"] - 6.0) < 1e-9, "the other machine on that wallet gets the rest")
    check(abs(recorded["cpu-a"] - 10.0) < 1e-9, "another wallet keeps its own recorded total")
    check(abs(sum(recorded.values()) - 18.0) < 1e-9, "recorded round totals stay put")
    shares = baseline_subject_share(100, 40, 20, 0.95)
    check(shares["current_share"] == 0.38, "current share keeps the fleet total")
    check(shares["baseline_share"] == round(20 / 80 * 0.95, 6), "baseline share replaces only the subject")
    table = load_measure_baseline("/home/operator/innopool-slave/measure_out/measure_20260924T152619Z.json")
    check(table.get(("satisfiability", "n_vars=5000,ratio=4267"), 0) > 1, "clean measure row becomes seconds per nonce")

    return 2 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
