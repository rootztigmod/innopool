#!/usr/bin/env python3
"""InnoPool admin CLI — manage invites and members without curl.

Usage:
  python3 admin.py invite                    # create 1 invite code
  python3 admin.py invite 5                  # create 5 invite codes
  python3 admin.py invites                   # list all invite codes
  python3 admin.py add <wallet> [cpu|gpu]    # add member directly (no invite needed)
  python3 admin.py create-fleet <wallet> <label> [cpu|gpu|mixed] [--cpu N] [--gpu N]
  python3 admin.py fleets                    # list registered fleets
  python3 admin.py members                   # list all registered members
  python3 admin.py activate <wallet|slave>   # reactivate a member/slave
  python3 admin.py deactivate <wallet|slave> # deactivate a member/slave
  python3 admin.py clear-slave <slave>       # unassign unfinished batches
  python3 admin.py member-health <slave>     # show slave assignment health
  python3 admin.py autopilot [--json]        # read-only scheduler/scale readiness report
  python3 admin.py hit-rate [--json]         # quality vs qualifier floor, bundles, time
  python3 admin.py audit [--json]            # quality spot-check: per-slave pass/fail, backlog
  python3 admin.py audit --failures          # recent failed audits with expected vs actual
  python3 admin.py audit <id>                # one audit incl. kept leaves (dispute evidence)
  python3 admin.py audit --benchmark <bid> [--nonce N] [--dump DIR]
                                             # answer a TIG report: who computed each batch,
                                             # posted vs verifier quality, write kept leaves
  python3 admin.py audit --benchmark <bid> --nonce N --fetch [--wait [SECS]] [--note "..."]
  python3 admin.py audit --benchmark <bid> --nonces 12,57,301 --fetch --wait
                                             # pull the archived leaf(s) from the slave that
                                             # computed them (merkle-checked) and re-verify
  python3 admin.py ai-optimizer [--json]     # run read-only DeepSeek analyst
  python3 admin.py ai-decisions [N]          # show recent AI recommendations
  python3 admin.py compute-types [--apply]   # validate/add TIG 0.0.7 compute_type
  python3 admin.py coinbase                  # show last 10 coinbase updates
  python3 admin.py coinbase --round 122      # full audit ledger for round 122
  python3 admin.py coinbase --all            # full audit ledger, all rounds
  python3 admin.py coinbase --failures       # only failed /set-coinbase calls, with error text
  python3 admin.py member-earnings <wallet> [rounds]  # on-chain earnings by round for a wallet
  python3 admin.py payout-shadow             # nonce vs effort-credit split (shadow; live pay unchanged)
  python3 admin.py payout-revenue [--sample] [--blend 0.2] [--json]
                                             # effort vs TIG-revenue-attributed split per challenge /
                                             # wallet / slave (shadow unless PAY_MODE=revenue)
"""
import json
import os
import sys
import urllib.request
import urllib.error

# ── config ────────────────────────────────────────────────────────────────────
# Reads ADMIN_SECRET from .env if not set in environment.
# On the VPS the public HTTP port is normally handled by Caddy, so the CLI should
# talk to the local nginx/pool API port directly instead of following redirects
# through the public domain.
def _load_env():
    env_path = os.path.join(os.path.dirname(__file__), ".env")
    env = {}
    if os.path.exists(env_path):
        for line in open(env_path):
            line = line.split("#")[0].strip()
            if "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env

_env = _load_env()
ADMIN_SECRET    = os.environ.get("ADMIN_SECRET") or _env.get("ADMIN_SECRET", "changeme")
WEB_PORT        = os.environ.get("WEB_PORT") or _env.get("WEB_PORT", "8088")
ADMIN_BASE_URL  = os.environ.get("ADMIN_BASE_URL") or _env.get("ADMIN_BASE_URL")
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL") or _env.get("PUBLIC_BASE_URL", "https://pool.example.com")
BASE_URL        = (ADMIN_BASE_URL or f"http://127.0.0.1:{WEB_PORT}/api").rstrip("/")
MASTER_CONFIG_URL = os.environ.get("MASTER_CONFIG_URL") or _env.get("MASTER_CONFIG_URL", "http://127.0.0.1:3336")
GPU_CHALLENGES = {"c004", "c005", "c006"}
COMPUTE_TYPE_WHITELIST = {
    "aws_t3", "aws_t3a", "aws_t4g",
    "aws_c7i", "aws_c7a", "aws_c7g",
    "aws_m7i", "aws_m7a", "aws_m7g",
    "aws_g4dn",
}

# ── http helpers ──────────────────────────────────────────────────────────────
def _req(method, path, body=None):
    url = BASE_URL + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={
            "Content-Type": "application/json",
            "X-Admin-Secret": ADMIN_SECRET,
        },
    )
    try:
        with urllib.request.urlopen(req) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        print(f"HTTP {e.code}: {e.read().decode()}")
        sys.exit(1)
    except urllib.error.URLError as e:
        print(f"Request failed: {e}")
        print(f"Tried: {url}")
        print("If running on the VPS, set ADMIN_BASE_URL=http://127.0.0.1:8088/api or check WEB_PORT in .env.")
        sys.exit(1)

def _get(path):   return _req("GET", path)
def _post(path, body=None): return _req("POST", path, body)

def _master_get_config():
    with urllib.request.urlopen(f"{MASTER_CONFIG_URL.rstrip('/')}/get-config", timeout=10) as r:
        return json.loads(r.read())

def _master_update_config(cfg):
    data = json.dumps(cfg).encode()
    req = urllib.request.Request(
        f"{MASTER_CONFIG_URL.rstrip('/')}/update-config",
        data=data,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read().decode()

def _compute_type_overrides():
    raw = os.environ.get("COMPUTE_TYPE_OVERRIDES") or _env.get("COMPUTE_TYPE_OVERRIDES", "")
    raw = raw.strip()
    if not raw:
        return {}
    try:
        overrides = json.loads(raw)
    except json.JSONDecodeError as exc:
        sys.exit(f"Invalid COMPUTE_TYPE_OVERRIDES JSON: {exc}")
    if not isinstance(overrides, dict):
        sys.exit("COMPUTE_TYPE_OVERRIDES must be a JSON object")
    return overrides

def _compute_type_for_algorithm(algorithm_id, overrides):
    challenge_id = algorithm_id.split("_", 1)[0]
    if algorithm_id in overrides:
        return overrides[algorithm_id]
    if challenge_id in overrides:
        return overrides[challenge_id]
    env_key = f"COMPUTE_TYPE_{challenge_id.upper()}"
    if os.environ.get(env_key) or _env.get(env_key):
        return (os.environ.get(env_key) or _env.get(env_key)).strip()
    cpu_default = os.environ.get("CPU_COMPUTE_TYPE") or _env.get("CPU_COMPUTE_TYPE", "aws_c7a")
    gpu_default = os.environ.get("GPU_COMPUTE_TYPE") or _env.get("GPU_COMPUTE_TYPE", "aws_g4dn")
    return gpu_default.strip() if challenge_id in GPU_CHALLENGES else cpu_default.strip()

# ── commands ──────────────────────────────────────────────────────────────────
def cmd_invite(args):
    count = int(args[0]) if args else 1
    result = _post("/admin/invite", {"count": count})
    print(f"Created {len(result['codes'])} invite code(s):\n")
    for code in result["codes"]:
        print(f"  {code}")
    print(f"\nShare the registration URL:")
    print(f"  {PUBLIC_BASE_URL.rstrip('/')}/register.html")

def cmd_invites(_):
    rows = _get("/admin/invites")
    if not rows:
        print("No invite codes yet.")
        return
    print(f"{'CODE':<20} {'USED BY':<45} {'CREATED'}")
    print("-" * 80)
    for r in rows:
        used = r["used_by"] or "—"
        from datetime import datetime
        created = datetime.fromtimestamp(r["created_at"] / 1000).strftime("%Y-%m-%d %H:%M")
        print(f"{r['code']:<20} {used:<45} {created}")

def cmd_add(args):
    if not args:
        sys.exit("Usage: python3 admin.py add <wallet_address> [cpu|gpu]")
    wallet = args[0]
    worker_type = args[1] if len(args) > 1 else "cpu"
    result = _post("/admin/members", {"wallet_address": wallet, "worker_type": worker_type})
    print(f"Member added:")
    print(f"  wallet     : {result['wallet_address']}")
    print(f"  slave_name : {result['slave_name']}")
    print(f"\nSlave config to give to the member:")
    print("─" * 40)
    print(result["slave_config"])

def cmd_members(_):
    rows = _get("/admin/members")
    if not rows:
        print("No members registered yet.")
        return
    print(f"{'WALLET':<45} {'SLAVE NAME':<36} {'TYPE':<4} {'ENABLED':<7} {'TRUST':<10} {'PREFLIGHT':<18}")
    print("-" * 125)
    for r in rows:
        active = "yes" if r["active"] else "no"
        worker_type = r.get("worker_type") or "?"
        trust = r.get("trust_state") or "probation"
        preflight = r.get("preflight_status") or "not_reported"
        print(
            f"{r['wallet_address']:<45} {r['slave_name']:<36} "
            f"{worker_type:<4} {active:<7} {trust:<10} {preflight:<18}"
        )

def cmd_create_fleet(args):
    if len(args) < 2:
        sys.exit("Usage: python3 admin.py create-fleet <wallet> <label> [cpu|gpu|mixed] [--cpu N] [--gpu N] [--cores N] [--gpu-model MODEL]")
    wallet = args[0]
    label = args[1]
    worker_type = args[2] if len(args) > 2 and not args[2].startswith("--") else "mixed"
    opts = args[3:] if len(args) > 2 and not args[2].startswith("--") else args[2:]

    def opt_int(name, default=0):
        if name in opts:
            i = opts.index(name)
            if i + 1 < len(opts):
                return int(opts[i + 1])
        return default

    def opt_str(name, default=None):
        if name in opts:
            i = opts.index(name)
            if i + 1 < len(opts):
                return opts[i + 1]
        return default

    body = {
        "wallet_address": wallet,
        "label": label,
        "worker_type": worker_type,
        "cpu_count": opt_int("--cpu", 0),
        "gpu_count": opt_int("--gpu", 0),
        "cores_per_machine": opt_int("--cores", 0) or None,
        "gpu_model": opt_str("--gpu-model"),
    }
    result = _post("/admin/fleets", body)
    print("Fleet created:")
    print(f"  fleet_id : {result['fleet_id']}")
    print(f"  wallet   : {result['wallet_address']}")
    print(f"  label    : {result['label']}")
    print(f"  token    : {result['fleet_token']}")
    installs = result.get("install_commands") or {}
    if installs:
        print("\nInstall command templates:")
        for kind, cmd in installs.items():
            print(f"\n[{kind}]")
            print(cmd)
    else:
        print("\nUse token with /api/fleet/config to generate machine configs.")

def cmd_fleets(_):
    rows = _get("/admin/fleets")
    if not rows:
        print("No fleets registered yet.")
        return
    print(f"{'FLEET':<34} {'WALLET':<45} {'LABEL':<18} {'TYPE':<6} {'CPU':>4} {'GPU':>4} {'SLAVES':>6} {'ACTIVE'}")
    print("-" * 130)
    for r in rows:
        active = "yes" if r.get("active") else "no"
        print(
            f"{r['fleet_id']:<34} {r['wallet_address']:<45} {r['label']:<18} "
            f"{r['worker_type']:<6} {int(r.get('declared_cpu_machines') or 0):>4} "
            f"{int(r.get('declared_gpu_machines') or 0):>4} {int(r.get('registered_slaves') or 0):>6} {active}"
        )

def cmd_activate(args):
    if not args:
        sys.exit("Usage: python3 admin.py activate <wallet_or_slave_name>")
    ident = args[0]
    _post(f"/admin/members/{ident}/activate", {})
    print(f"Activated: {ident}")

def cmd_deactivate(args):
    if not args:
        sys.exit("Usage: python3 admin.py deactivate <wallet_or_slave_name>")
    ident = args[0]
    _post(f"/admin/members/{ident}/deactivate", {})
    print(f"Deactivated: {ident}")

def cmd_clear_slave(args):
    if not args:
        sys.exit("Usage: python3 admin.py clear-slave <slave_name>")
    slave = args[0]
    _post(f"/admin/slaves/{slave}/clear", {})
    print(f"Cleared unfinished assignments for: {slave}")

def cmd_member_health(args):
    if not args:
        sys.exit("Usage: python3 admin.py member-health <slave_name>")
    slave = args[0]
    result = _get(f"/admin/slaves/{slave}/health")
    member = result.get("member") or {}
    root = result.get("root_batches") or {}
    proofs = result.get("proof_batches") or {}
    print(f"Slave: {slave}")
    if member:
        print(f"  wallet : {member.get('wallet_address')}")
        print(f"  active : {'yes' if member.get('active') else 'no'}")
        if member.get("notes"):
            print(f"  notes  : {member.get('notes')}")
    else:
        print("  member : not registered")
    print("\nRoot batches:")
    for key in (
        "assigned_total",
        "completed_total",
        "active_unfinished",
        "assigned_last_5m",
        "completed_last_5m",
        "assigned_last_30m",
        "completed_last_30m",
        "active_over_30m",
        "active_high_attempts",
        "oldest_active_min",
        "nonces_last_30m",
        "avg_runtime_sec_30m",
    ):
        print(f"  {key:<18}: {root.get(key, 0)}")
    print("\nProof batches:")
    for key in ("assigned_total", "completed_total", "active_unfinished"):
        print(f"  {key:<18}: {proofs.get(key, 0)}")
    active = result.get("active_root_batches") or []
    if active:
        print("\nActive root batches:")
        for r in active[:20]:
            print(
                f"  {r['benchmark']} {r['challenge']} {r['track']} "
                f"batch={r['batch_idx']} attempts={r['num_attempts']} age_min={r['assigned_min']}"
            )

def cmd_coinbase(args):
    """
    Audit the append-only coinbase distribution ledger.
      admin.py coinbase                 last 10 updates (any round)
      admin.py coinbase --round 122     full ledger for round 122, with % breakdown
      admin.py coinbase --all           full ledger, all rounds (up to 1000 rows)
      admin.py coinbase --failures      only show FAILed updates with the API error
      admin.py coinbase --breakdown     show % breakdown for every row (not just --round)
    """
    round_arg = None
    limit = 10
    if "--round" in args:
        i = args.index("--round")
        round_arg = int(args[i + 1])
        limit = 1000
    if "--all" in args or "--failures" in args:
        limit = 1000
    only_failures = "--failures" in args
    show_breakdown = round_arg is not None or "--breakdown" in args

    path = "/admin/coinbase-history?limit=" + str(limit)
    if round_arg is not None:
        path += f"&round_id={round_arg}"

    rows = _get(path)
    if only_failures:
        rows = [r for r in rows if not r.get("success")]
    if not rows:
        suffix = f" for round {round_arg}" if round_arg is not None else ""
        print(f"No coinbase updates found{suffix}.")
        return

    from datetime import datetime
    header = f"Full coinbase ledger for round {round_arg}" if round_arg is not None else f"Last {len(rows)} coinbase update(s)"
    if only_failures:
        header = f"Failed coinbase updates ({len(rows)})"
    print(f"{header} ({len(rows)} entr{'y' if len(rows) == 1 else 'ies'}):\n")

    for r in rows:
        ts = datetime.fromtimestamp(r["submitted_at"] / 1000).strftime("%Y-%m-%d %H:%M")
        ok = "OK" if r["success"] else "FAIL"
        dist = r.get("distribution") or {}
        rid = r.get("round_id")
        rid_label = rid if rid is not None else "?"
        n = len(dist) if isinstance(dist, dict) else "?"
        print(f"  [{ok}] round={rid_label}  block={r['block_height']}  members={n}  at={ts}")
        if not r.get("success") and r.get("api_response"):
            print(f"      error: {r['api_response'][:300]}")
        if show_breakdown and isinstance(dist, dict):
            for wallet, weight in sorted(dist.items(), key=lambda kv: -kv[1]):
                print(f"      {wallet}: {weight * 100:.2f}%")

def cmd_member_earnings(args):
    """
    Look up a member's actual on-chain coinbase earnings, round by round —
    sourced directly from TIG's /get-round-emissions, not an estimate.
      admin.py member-earnings <wallet> [rounds]
    """
    if not args:
        sys.exit("Usage: python3 admin.py member-earnings <wallet> [rounds]")
    wallet = args[0]
    rounds = int(args[1]) if len(args) > 1 else 8
    result = _get(f"/admin/member-earnings?wallet={wallet}&rounds={rounds}")
    if result.get("error"):
        print(f"Error: {result['error']}")
        return
    print(f"Earnings for {result['wallet']} across last {result['rounds_checked']} round(s):\n")
    print(f"{'ROUND':<8} {'STATUS':<8} {'WALLET TIG':<12} {'% OF COINBASE':<14} {'POOL COINBASE TIG'}")
    print("-" * 70)
    for h in result["history"]:
        status = "final" if h["final"] else "live"
        print(
            f"{h['round']:<8} {status:<8} {h['wallet_tig']:<12} "
            f"{h['wallet_pct_of_coinbase']:<14} {h['pool_coinbase_total_tig']}"
        )
    print(f"\nTotal across {result['rounds_checked']} round(s): {result['total_tig_across_rounds']} TIG")

def cmd_autopilot(args):
    report = _get("/admin/autopilot/report")
    if "--json" in args:
        print(json.dumps(report, indent=2, sort_keys=True))
        return

    windows = report.get("windows", {})
    active = report.get("active_slave_counts", {})
    current = report.get("current_config", {})
    recommendations = report.get("recommendations") or []
    readiness = report.get("scale_readiness") or {}

    print("Autopilot report (read-only)")
    print(f"  active slaves : CPU={active.get('cpu', 0)} GPU={active.get('gpu', 0)}")
    print(f"  metric window : {int(windows.get('metric_window_ms', 0) / 60000)} min")
    if readiness:
        print(f"  scale gate    : {readiness.get('gate')} ({readiness.get('posture')})")
        blockers = readiness.get("blockers") or []
        if blockers:
            print(f"  blockers      : {', '.join(blockers)}")
    if report.get("master_config_error"):
        print(f"  master config : ERROR {report['master_config_error']}")
    else:
        print(f"  max benchmarks: {current.get('max_concurrent_benchmarks')}")
        print(f"  resource slots: {current.get('resource_slots', {}).get('slots', {})}")

    print("\nTop slaves:")
    print(f"{'SLAVE':<32} {'TYPE':<4} {'ACTIVE':<6} {'DONE':>5} {'LIVE':>5} {'STALE':>5} {'AVG S':>7} {'IDLE M':>7}")
    print("-" * 82)
    for slave in (report.get("slaves") or [])[:20]:
        stale = int(slave.get("stale_roots") or 0) + int(slave.get("stale_proofs") or 0)
        avg = slave.get("avg_runtime_sec")
        idle = slave.get("idle_for_min")
        print(
            f"{slave.get('slave_name', ''):<32} "
            f"{slave.get('profile', ''):<4} "
            f"{'yes' if slave.get('active_now') else 'no':<6} "
            f"{int(slave.get('completed_recent') or 0):>5} "
            f"{int(slave.get('active_unfinished') or 0):>5} "
            f"{stale:>5} "
            f"{str(avg if avg is not None else '-'):>7} "
            f"{str(idle if idle is not None else '-'):>7}"
        )

    print("\nChallenge pressure:")
    print(f"{'CHALLENGE':<22} {'TRACK':<30} {'BENCH':>5} {'ROOT PEND':>9} {'ROOT LIVE':>9} {'STALE':>5}")
    print("-" * 88)
    for row in report.get("challenges") or []:
        stale = int(row.get("stale_roots") or 0) + int(row.get("stale_proofs") or 0)
        print(
            f"{row.get('challenge', ''):<22} "
            f"{str(row.get('track') or ''):<30} "
            f"{int(row.get('active_benchmarks') or 0):>5} "
            f"{int(row.get('roots_pending') or 0):>9} "
            f"{int(row.get('roots_inflight') or 0):>9} "
            f"{stale:>5}"
        )

    print("\nWould-change recommendations:")
    if not recommendations:
        print("  No changes suggested from the current window.")
    for rec in recommendations:
        print(f"  - {rec.get('key')}: {rec.get('current')} -> {rec.get('proposed')}")
        print(f"    {rec.get('reason')}")

def cmd_hit_rate(args):
    report = _get("/admin/ops/hit-rate")
    if "--json" in args:
        print(json.dumps(report, indent=2, sort_keys=True))
        return

    window_min = int((report.get("window_ms") or 0) / 60000)
    print("Hit-rate report (observe-only)")
    print(f"  window      : {window_min} min")
    print(f"  block       : {report.get('block_height')}")
    print(f"  jobs w/ qty : {report.get('jobs_with_quality')}")
    print(f"  vs floor    : {report.get('jobs_vs_floor')}  hits={report.get('hits')}  rate={report.get('hit_rate')}")
    print(
        f"  proofs      : {report.get('proofs_local')} local submitted / "
        f"{report.get('proofs_tig')} still in TIG 120-block window"
    )
    if report.get("block_sec"):
        print(f"  block ~     : {report['block_sec']:.0f}s (used to backfill BLK on older local proofs)")
    if report.get("tig_error"):
        print(f"  tig warning : {report['tig_error']}")

    print()
    print(
        f"{'CHAL':<5} {'TRACK':<28} {'BND':>4} {'JOBS':>5} {'HIT':>5} "
        f"{'BESTQ':>8} {'FLOOR':>8} {'GAP':>7} {'SEC':>6} {'BLK':>5}"
    )
    print("-" * 90)
    for row in report.get("tracks") or []:
        hit = row.get("hits")
        judged = row.get("jobs_vs_floor")
        hit_s = f"{hit}/{judged}" if judged else "—"
        gap = row.get("gap_best")
        gap_s = f"{int(gap):+d}" if gap is not None else "—"
        sec = row.get("wall_clock_sec_p50")
        sec_s = f"{int(round(sec))}" if sec is not None else "—"
        blk = row.get("blocks_to_proof_p50")
        blk_s = f"{int(round(blk))}" if blk is not None else "—"
        best = row.get("max_nonce_quality_best")
        floor = row.get("qualifier_floor")
        print(
            f"{str(row.get('challenge') or ''):<5} "
            f"{str(row.get('track') or ''):<28} "
            f"{str(row.get('num_bundles') if row.get('num_bundles') is not None else '—'):>4} "
            f"{int(row.get('jobs') or 0):>5} "
            f"{hit_s:>5} "
            f"{str(int(best) if best is not None else '—'):>8} "
            f"{str(int(floor) if floor is not None else '—'):>8} "
            f"{gap_s:>7} "
            f"{sec_s:>6} "
            f"{blk_s:>5}"
        )
    if not (report.get("tracks") or []):
        print("  No jobs with solution_quality in this window.")

def _fmt_ms(ms):
    if not ms:
        return "—"
    import datetime
    return datetime.datetime.fromtimestamp(int(ms) / 1000).strftime("%m-%d %H:%M")

def _opt(args, flag):
    if flag in args:
        i = args.index(flag)
        if i + 1 < len(args):
            return args[i + 1]
    return None

_AUDIT_TERMINAL = ("passed", "failed", "missing", "skipped", "error")


def _audit_verdict_lines(row):
    """Human lines for one batch_audit row (as returned by /admin/ops/audit/<id>)."""
    lines = []
    status = row.get("status")
    kind = row.get("kind") or "sample"
    lines.append(
        f"  {kind} #{row.get('id')} batch {row.get('batch_idx')} slave={row.get('slave')} status={status}"
        + (f" ({row.get('error')})" if row.get("error") else "")
    )
    result = row.get("result") or {}
    leaves = {int(l["nonce"]): l for l in (row.get("leaves") or [])}
    nonces = [int(n) for n in (row.get("requested_nonces") or [])]
    expected = row.get("expected_qualities") or []
    for i, n in enumerate(nonces):
        v = result.get(str(n)) or {}
        exp = v.get("expected", expected[i] if i < len(expected) else None)
        leaf = leaves.get(n) or {}
        mk = leaf.get("merkle_ok")
        merkle = "merkle=ok" if mk is True else ("merkle=MISMATCH" if mk is False else "merkle=n/a")
        if not leaf:
            lines.append(f"      nonce {n}: posted={exp} leaf not delivered")
            continue
        if v.get("actual") is None and not v.get("error"):
            state = "not verified (skipped — trusted-slave sampling; --fetch forces it)" if status == "skipped" else "verifier pending"
            lines.append(f"      nonce {n}: posted={exp} {merkle} {state}")
            continue
        flag = "MATCH" if v.get("ok") else "MISMATCH"
        lines.append(f"      nonce {n}: posted={exp} verifier={v.get('actual')} {flag} {merkle} {v.get('error') or ''}".rstrip())
    return lines


def cmd_audit_fetch(args, bid, nonces):
    """audit --benchmark <bid> --nonce N | --nonces a,b,c --fetch [--wait [SECS]] [--note ...]"""
    import time as _time

    body = {"benchmark_id": bid, "nonces": nonces, "requested_by": _opt(args, "--note") or "admin.py"}
    rep = _post("/admin/ops/audit/fetch", body)
    if "--json" in args and "--wait" not in args:
        print(json.dumps(rep, indent=2, sort_keys=True, default=str))
        return
    created = rep.get("created") or []
    errors = rep.get("errors") or []
    print(f"Benchmark {bid}: fetch requested for nonces {nonces}")
    for c in created:
        seen = _fmt_ms(c.get("slave_last_seen"))
        print(
            f"  fetch #{c['audit_id']} batch {c['batch_idx']} nonces={c['nonces']} posted={c.get('posted_qualities')}"
            f"  slave={c['slave']} active={'yes' if c.get('slave_active') else 'no'} trust={c.get('slave_trust') or '?'} last_seen={seen}"
        )
    for e in errors:
        print(f"  cannot fetch {e.get('nonces') or e.get('nonce')}: {e.get('error')}")
    if not created:
        return
    if "--wait" not in args:
        ids = " ".join(str(c["audit_id"]) for c in created)
        print(f"\n  Slave answers on its next poll (seconds if online). Check with: python3 admin.py audit {ids.split()[0]}")
        return
    wait_s = _opt(args, "--wait")
    try:
        wait_s = float(wait_s) if wait_s and not wait_s.startswith("--") else 600.0
    except ValueError:
        wait_s = 600.0
    deadline = _time.time() + wait_s
    pending = {int(c["audit_id"]) for c in created}
    rows = {}
    print(f"\n  waiting up to {int(wait_s)}s for leaves + verifier ...", flush=True)
    while pending and _time.time() < deadline:
        for aid in list(pending):
            row = _get(f"/admin/ops/audit/{aid}")
            rows[aid] = row
            if row.get("status") in _AUDIT_TERMINAL:
                pending.discard(aid)
        if pending:
            _time.sleep(5)
    print()
    for aid in sorted(rows):
        for line in _audit_verdict_lines(rows[aid]):
            print(line)
    if pending:
        print(f"\n  still open: {sorted(pending)} — slave offline or verifier busy; re-check with python3 admin.py audit <id>")
    if "--json" in args:
        print(json.dumps(list(rows.values()), indent=2, sort_keys=True, default=str))


def cmd_audit_benchmark(args):
    """audit --benchmark <id> [--nonce N] [--nonces a,b] [--fetch] [--dump DIR] [--json]"""
    bid = _opt(args, "--benchmark")
    nonce = _opt(args, "--nonce")
    dump = _opt(args, "--dump")
    if "--fetch" in args:
        wanted = []
        if nonce is not None:
            wanted.append(int(nonce))
        if (many := _opt(args, "--nonces")):
            wanted.extend(int(x) for x in many.replace(" ", "").split(",") if x)
        if not wanted:
            print("audit --fetch needs --nonce N or --nonces a,b,c")
            sys.exit(2)
        cmd_audit_fetch(args, bid, sorted(set(wanted)))
        return
    q = []
    if nonce is not None:
        q.append(f"nonce={int(nonce)}")
    if dump:
        q.append("leaves=true")
    rep = _get(f"/admin/ops/audit/benchmark/{bid}" + (("?" + "&".join(q)) if q else ""))
    if "--json" in args:
        print(json.dumps(rep, indent=2, sort_keys=True, default=str))
        return
    job = rep.get("job")
    batches = rep.get("batches") or []
    print(f"Benchmark {bid}")
    if not job and not batches:
        print("  nothing known — outside job retention and never audited")
        return
    if job:
        print(
            f"  challenge={job.get('challenge')} algorithm={job.get('algorithm')} "
            f"nonces={job.get('num_nonces')} batch_size={job.get('batch_size')} started={_fmt_ms(job.get('start_time'))}"
            + (f"  ({job['note']})" if job.get("note") else "")
        )
    focus = rep.get("focus")
    if focus:
        v = focus.get("verifier") or {}
        print(f"\n  nonce {focus['nonce']} -> batch {focus['batch_idx']} computed by {focus.get('slave') or '?'}")
        print(f"    posted quality : {focus.get('posted_quality') if focus.get('posted_quality') is not None else 'unknown (batch_data pruned)'}")
        if focus.get("audited"):
            ok = "MATCH" if v.get("ok") else ("pending" if v.get("actual") is None and not v.get("error") else "MISMATCH")
            mk = focus.get("merkle_ok")
            merkle = "merkle=ok" if mk is True else ("merkle=MISMATCH" if mk is False else "")
            print(
                f"    audited        : yes ({focus.get('audit_kind') or 'sample'} #{focus.get('audit_id')}, {focus.get('audit_status')}) "
                f"verifier={v.get('actual')} {ok} {merkle} {v.get('error') or ''}".rstrip()
            )
            print(f"    leaf kept      : {'yes — --dump DIR writes it for re-verification' if focus.get('leaf_kept') else 'no (pruned)'}")
        else:
            print(f"    audited        : no — not in the sample for this batch")
            if focus.get("root_available"):
                print(f"    fetch          : python3 admin.py audit --benchmark {bid} --nonce {focus['nonce']} --fetch --wait")
            else:
                print(f"    fetch          : not possible — batch root no longer in DB (outside retention)")
    print()
    print(f"{'BATCH':>5} {'SLAVE':<34} {'KIND':<7} {'AUDIT':<9} {'NONCES -> posted/verifier':<44} {'LEAVES':>6}")
    print("-" * 110)
    for b in batches:
        rows = b.get("audits") or ([b["audit"]] if b.get("audit") else [])
        if not rows:
            print(f"{int(b.get('batch_idx')):>5} {str(b.get('slave') or '—'):<34} {'—':<7} {'—':<9} {'':<44} {0:>6}")
            continue
        for a in rows:
            res = a.get("result") or {}
            parts = []
            for n in (a.get("requested_nonces") or []):
                v = res.get(str(n)) or {}
                exp = v.get("expected")
                if exp is None:
                    idx = (a.get("requested_nonces") or []).index(n)
                    eq = a.get("expected_qualities") or []
                    exp = eq[idx] if idx < len(eq) else "?"
                act = v.get("actual")
                mark = "" if act is None else ("=" if v.get("ok") else "!=")
                parts.append(f"{n}:{exp}{mark}{'' if act is None else act}")
            mk = a.get("merkle_ok")
            merkle = "" if mk is None else (" merkle=ok" if mk else " merkle=BAD")
            print(
                f"{int(b.get('batch_idx')):>5} {str(b.get('slave') or '—'):<34} {str(a.get('kind') or 'sample'):<7} "
                f"{str(a.get('status') or '—'):<9} {(' '.join(parts) + merkle)[:44]:<44} {int(a.get('leaves_kept') or 0):>6}"
            )
            if a.get("error"):
                print(f"      error: {a['error']}")
    if dump:
        import os
        os.makedirs(dump, exist_ok=True)
        written = []
        for b in batches:
            for a in (b.get("audits") or ([b["audit"]] if b.get("audit") else [])):
                for l in (a.get("leaves") or []):
                    path = os.path.join(dump, f"{int(l['nonce'])}.json")
                    with open(path, "w") as f:
                        json.dump(l["leaf"], f, separators=(",", ":"))
                    written.append(int(l["nonce"]))
        written = sorted(set(written))
        print(f"\n  wrote {len(written)} leaf file(s) to {dump}/")
        if job and written:
            # The challenge containers mount ${AUDIT_DIR:-./data/audit} at /app/audit.
            # Translate the host dump dir so the printed command runs as-is.
            audit_dir = os.path.realpath(os.environ.get("AUDIT_DIR") or os.path.join(os.getcwd(), "data", "audit"))
            dump_real = os.path.realpath(dump)
            if dump_real == audit_dir or dump_real.startswith(audit_dir + os.sep):
                in_container = "/app/audit" + dump_real[len(audit_dir):].replace(os.sep, "/")
            else:
                in_container = None
                print(f"  ({dump} is outside {audit_dir}; the challenge container cannot see it — dump under ./data/audit/ to get runnable commands)")
            settings = json.dumps(job.get("settings"), separators=(",", ":"))
            prefix = f"  docker exec {job.get('challenge')} tig-verifier '{settings}' {job.get('rand_hash')}"
            # Verify the nonce asked about first; otherwise the ones with a solution.
            if nonce is not None and int(nonce) in written:
                show = [int(nonce)]
            else:
                show = written[:3]
            print("  re-verify with:")
            for nn in show:
                leaf_path = f"{in_container}/{nn}.json" if in_container else f"/app/audit/<dir>/{nn}.json"
                print(f"{prefix} {nn} {leaf_path}")
            rest = [x for x in written if x not in show]
            if rest:
                print(f"  (same command with nonce/file changed for: {', '.join(str(x) for x in rest)})")

def cmd_audit(args):
    if "--benchmark" in args:
        cmd_audit_benchmark(args)
        return
    if args and args[0].isdigit():
        row = _get(f"/admin/ops/audit/{args[0]}")
        if "--json" in args:
            print(json.dumps(row, indent=2, sort_keys=True, default=str))
            return
        print(f"Audit #{args[0]} — benchmark {row.get('benchmark_id')} {row.get('challenge')}/{row.get('algorithm')}")
        for line in _audit_verdict_lines(row):
            print(line)
        print(f"  requested={_fmt_ms(row.get('requested_at'))} leaves={_fmt_ms(row.get('leaves_received_at'))} verified={_fmt_ms(row.get('verified_at'))}"
              + (f" by={row.get('requested_by')}" if row.get("requested_by") else ""))
        print("  (--json for the full row incl. leaf payloads)")
        return
    report = _get("/admin/ops/audit")
    if "--json" in args:
        print(json.dumps(report, indent=2, sort_keys=True, default=str))
        return
    if not report.get("available"):
        print(report.get("note") or "audit not available")
        return
    window_d = (report.get("window_ms") or 0) / 86400000
    totals = report.get("totals") or {}
    backlog = report.get("backlog") or {}
    print(f"Quality audit report (observe-only) — last {window_d:.0f}d")
    print(
        "  totals    : "
        + "  ".join(f"{k}={totals.get(k, 0)}" for k in ("passed", "failed", "missing", "skipped", "pending", "requested", "error"))
    )
    print(
        f"  backlog   : pending={backlog.get('pending') or 0} awaiting_leaves={backlog.get('awaiting_leaves') or 0} "
        f"error={backlog.get('error') or 0} oldest_pending={_fmt_ms(backlog.get('oldest_pending_at'))}"
    )
    gw = report.get("gpu_workers") or {}
    if gw:
        print(f"  gpu audit : challenges={','.join(gw.get('challenges') or [])} tokens={gw.get('tokens_configured', 0)}")
        for w in gw.get("workers") or []:
            print(
                f"      worker {w.get('worker')}: last_claim={_fmt_ms(w.get('last_claim_at'))} "
                f"verified_24h={w.get('verified', 0)} passed={w.get('passed', 0)} failed={w.get('failed', 0)} "
                f"error={w.get('error', 0)}" + (f"  ({w['note']})" if w.get("note") else "")
            )
        for b in gw.get("backlog") or []:
            print(
                f"      {b.get('challenge')}: pending={b.get('pending') or 0} claimed={b.get('claimed') or 0} "
                f"awaiting_leaves={b.get('awaiting_leaves') or 0} oldest={_fmt_ms(b.get('oldest_pending_at'))}"
            )

    if "--failures" in args:
        fails = report.get("recent_failures") or []
        print(f"\nRecent failed audits ({len(fails)}):")
        if not fails:
            print("  none")
        for f in fails:
            print(
                f"  #{f.get('id')} {f.get('benchmark_id')}_{f.get('batch_idx')} slave={f.get('slave')} "
                f"chal={f.get('challenge')} algo={f.get('algorithm')} at={_fmt_ms(f.get('verified_at'))} "
                f"leaves_kept={f.get('leaves_kept')}"
            )
            result = f.get("result") or {}
            for nonce, v in sorted(result.items(), key=lambda kv: int(kv[0])):
                flag = "ok " if v.get("ok") else "BAD"
                print(f"      {flag} nonce {nonce}: posted={v.get('expected')} verifier={v.get('actual')} {v.get('error') or ''}")
            if f.get("error"):
                print(f"      error: {f['error']}")
        return

    print()
    print(f"{'SLAVE':<34} {'TRUST':<12} {'ACT':<4} {'REQ':>5} {'PASS':>5} {'FAIL':>5} {'MISS':>5} {'SKIP':>5} {'OPEN':>5} {'LAST':>12}")
    print("-" * 104)
    for r in report.get("per_slave") or []:
        print(
            f"{str(r.get('slave') or ''):<34} "
            f"{str(r.get('trust_state') or ''):<12} "
            f"{'yes' if r.get('active') else 'no':<4} "
            f"{int(r.get('requested') or 0):>5} "
            f"{int(r.get('passed') or 0):>5} "
            f"{int(r.get('failed') or 0):>5} "
            f"{int(r.get('missing') or 0):>5} "
            f"{int(r.get('skipped') or 0):>5} "
            f"{int(r.get('open') or 0):>5} "
            f"{_fmt_ms(r.get('last_verified_at')):>12}"
        )
    if not (report.get("per_slave") or []):
        print("  No audits in window yet.")
    if totals.get("failed"):
        print("\nRun `python3 admin.py audit --failures` for expected vs verifier qualities.")

def cmd_ai_optimizer(args):
    result = _post("/admin/ai-optimizer/run", {})
    if "--json" in args:
        print(json.dumps(result, indent=2, sort_keys=True))
        return
    if result.get("status") != "ok":
        print(f"AI optimizer failed/skipped: {result.get('error') or result.get('reason')}")
        return
    rec = result.get("recommendation") or {}
    print("AI optimizer recommendation (read-only)")
    print(f"  category  : {rec.get('decision_category')}")
    print(f"  confidence: {rec.get('confidence')}")
    print(f"  approval  : {'yes' if rec.get('requires_human_approval') else 'no'}")
    print(f"  summary   : {rec.get('summary')}")
    warnings = []
    warnings.extend(rec.get("contract_warnings") or [])
    for warning in rec.get("deterministic_consistency_warnings") or []:
        if isinstance(warning, dict):
            warnings.append(warning.get("reason") or str(warning))
        else:
            warnings.append(str(warning))
    for warning in rec.get("query_validation_warnings") or []:
        if isinstance(warning, dict):
            warnings.append(warning.get("reason") or "; ".join(warning.get("errors") or []) or str(warning))
        else:
            warnings.append(str(warning))
    if warnings:
        print("\nValidation warnings:")
        for warning in warnings[:10]:
            print(f"  - {warning}")
    actions = rec.get("recommended_actions") or []
    print("\nRecommended actions:")
    if not actions:
        print("  No actions recommended.")
    for action in actions:
        print(
            f"  - {action.get('action_type')} {action.get('key', '')}: "
            f"{action.get('current')} -> {action.get('proposed')}"
        )
        if action.get("reason"):
            print(f"    {action.get('reason')}")
        if action.get("rollback_condition"):
            print(f"    rollback: {action.get('rollback_condition')}")
    blocked = rec.get("blocked_actions") or []
    if blocked:
        print("\nBlocked actions:")
        for action in blocked[:10]:
            print(
                f"  - {action.get('action_type', 'unknown')} {action.get('key', '')}: "
                f"{action.get('reason', '')}"
            )
    queries = rec.get("queries_to_run_next") or []
    if queries:
        print("\nFollow-up checks:")
        for query in queries[:10]:
            check_id = query.get("check_id") or query.get("status") or "custom"
            print(f"  - {check_id}: {query.get('purpose') or query.get('reason') or ''}")

def cmd_ai_decisions(args):
    limit = int(args[0]) if args and args[0].isdigit() else 10
    rows = _get(f"/admin/ai-optimizer/decisions?limit={limit}")
    if not rows:
        print("No AI optimizer decisions yet.")
        return
    print(f"{'ID':>4} {'STATUS':<8} {'CATEGORY':<24} {'CONF':>5} {'ACT':>3} {'BLK':>3} SUMMARY")
    print("-" * 112)
    for row in rows:
        conf = row.get("confidence")
        conf_s = f"{float(conf):.2f}" if conf is not None else "-"
        rec = row.get("recommendation") or {}
        actions = rec.get("recommended_actions") or []
        blocked = rec.get("blocked_actions") or []
        print(
            f"{int(row.get('id') or 0):>4} "
            f"{str(row.get('status') or ''):<8} "
            f"{str(row.get('decision_category') or ''):<24} "
            f"{conf_s:>5} "
            f"{len(actions):>3} "
            f"{len(blocked):>3} "
            f"{row.get('summary') or row.get('error') or ''}"
        )

def cmd_compute_types(args):
    apply = "--apply" in args
    preserve = "--force" not in args
    cfg = _master_get_config()
    overrides = _compute_type_overrides()
    changed = []
    counts = {}
    invalid = []
    for sel in cfg.get("algo_selection", []):
        algorithm_id = sel.get("algorithm_id", "")
        before = sel.get("compute_type")
        after = before if preserve and before else _compute_type_for_algorithm(algorithm_id, overrides)
        if after not in COMPUTE_TYPE_WHITELIST:
            invalid.append((algorithm_id, after))
            continue
        if before != after:
            sel["compute_type"] = after
            changed.append((algorithm_id, before, after))
        counts[after] = counts.get(after, 0) + 1

    if invalid:
        print("Invalid compute_type values:")
        for algorithm_id, value in invalid:
            print(f"  {algorithm_id}: {value}")
        print("Allowed:", ", ".join(sorted(COMPUTE_TYPE_WHITELIST)))
        sys.exit(1)

    missing = [
        sel.get("algorithm_id", "")
        for sel in cfg.get("algo_selection", [])
        if not sel.get("compute_type")
    ]
    if missing:
        print("Missing compute_type after normalization:")
        for algorithm_id in missing:
            print(f"  {algorithm_id}")
        sys.exit(1)

    print("compute_type summary:")
    for key, value in sorted(counts.items()):
        print(f"  {key}: {value} algorithm(s)")
    if changed:
        print("\nChanges:")
        for algorithm_id, before, after in changed:
            print(f"  {algorithm_id}: {before or '<missing>'} -> {after}")
    else:
        print("\nNo changes needed.")

    if not apply:
        print("\nDry run only. Re-run with:")
        print("  python3 admin.py compute-types --apply")
        return

    resp = _master_update_config(cfg)
    print(f"\nupdate-config: {resp}")

def cmd_payout_shadow(args):
    path = "/admin/payout-shadow"
    if "--force" in args:
        path += "?force=true"
    report = _get(path)
    if "--json" in args:
        print(json.dumps(report, indent=2, sort_keys=True))
        return
    v = report.get("verdict") or {}
    print("Payout shadow (live /set-coinbase uses the last 2 hours of effort)")
    print(f"  live payout : {report.get('live_payout')}")
    print(f"  member share: {report.get('member_share')}")
    print(
        f"  jobs/batches: {report.get('jobs')} / {report.get('batches')}  "
        f"groups={report.get('scored_groups')}  junk={report.get('discounted_jobs')}"
    )
    print(
        f"  hours       : actual={report.get('actual_hours')}  "
        f"weight={report.get('weight_hours')}  prior={report.get('prior_hours')}"
    )
    print(
        f"  GPU pie     : nonce={v.get('gpu_nonce_pct')}%  "
        f"WT={v.get('gpu_weight_credit_pct')}%  ACT={v.get('gpu_actual_credit_pct')}%"
    )
    print(f"  WT/ACT hours: {v.get('weight_over_actual')}")
    print()
    print("VERDICT")
    for note in v.get("notes") or []:
        print(f"  - {note}")
    print()
    print(
        f"{'CHALLENGE':<22} {'TYP':<3} {'NONCE':>6} {'WT':>6} {'ACT':>6} {'PRI':>6} "
        f"{'PRIOR':>6} {'EFF':>6} {'ACTUAL':>7} {'SRC':<6}"
    )
    print("-" * 88)
    for row in report.get("challenges") or []:
        print(
            f"{str(row.get('challenge') or ''):<22} "
            f"{str(row.get('profile') or ''):<3} "
            f"{float(row.get('nonce_pct') or 0):>6.1f} "
            f"{float(row.get('wt_pct') or 0):>6.1f} "
            f"{float(row.get('act_pct') or 0):>6.1f} "
            f"{float(row.get('pri_pct') or 0):>6.1f} "
            f"{float(row.get('prior_sec') or 0):>6.2f} "
            f"{float(row.get('effective_sec') or 0):>6.2f} "
            f"{float(row.get('act_sec') or 0):>7.2f} "
            f"{str(row.get('source') or ''):<6}"
        )
    print()
    print("TRACKS (by weight credits)")
    print(
        f"{'CHAL':<16} {'TRACK':<22} {'NONCE':>6} {'WT':>6} {'ACT':>6} "
        f"{'WSEC':>6} {'ASEC':>6} {'SRC':<6} {'N':>4}"
    )
    print("-" * 90)
    for row in report.get("tracks") or []:
        if float(row.get("nonce_pct") or 0) < 0.05 and float(row.get("wt_pct") or 0) < 0.5:
            continue
        print(
            f"{str(row.get('challenge') or ''):<16} "
            f"{str(row.get('track_id') or ''):<22} "
            f"{float(row.get('nonce_pct') or 0):>6.1f} "
            f"{float(row.get('wt_pct') or 0):>6.1f} "
            f"{float(row.get('act_pct') or 0):>6.1f} "
            f"{float(row.get('weight_sec') or 0):>6.2f} "
            f"{float(row.get('act_sec') or 0):>6.2f} "
            f"{str(row.get('source') or ''):<6} "
            f"{int(row.get('samples') or 0):>4}"
        )
    print()
    print("WALLETS combined pot  (NONCE=live  WT=table  ACT=wall-clock  PRI=prior-only)")
    print(f"{'WALLET':<44} {'NONCE':>7} {'WT':>7} {'ACT':>7} {'PRI':>7} {'dWT':>7} {'dACT':>7}")
    print("-" * 90)
    for row in report.get("wallets_combined") or []:
        print(
            f"{str(row.get('wallet_address') or ''):<44} "
            f"{float(row.get('nonce_share') or 0):>7.3f} "
            f"{float(row.get('weight_share') or 0):>7.3f} "
            f"{float(row.get('actual_share') or 0):>7.3f} "
            f"{float(row.get('prior_share') or 0):>7.3f} "
            f"{float(row.get('delta_wt') or 0):>+7.3f} "
            f"{float(row.get('delta_act') or 0):>+7.3f}"
        )

    def _pot(title, rows):
        print()
        print(title)
        print(f"{'WALLET':<44} {'NONCE':>7} {'WT':>7} {'dWT':>7}")
        print("-" * 70)
        for row in rows or []:
            print(
                f"{str(row.get('id') or row.get('wallet_address') or ''):<44} "
                f"{float(row.get('nonce_share') or 0):>7.3f} "
                f"{float(row.get('credit_share') or 0):>7.3f} "
                f"{float(row.get('delta') or 0):>+7.3f}"
            )

    _pot("WALLETS CPU-only pot", report.get("wallets_cpu"))
    _pot("WALLETS GPU-only pot", report.get("wallets_gpu"))
    print()
    print("TOP SLAVES by |weight-nonce|  (shows mix luck inside a wallet)")
    print(f"{'SLAVE':<40} {'TYP':<3} {'NONCE':>7} {'WT':>7} {'ACT':>7} {'dWT':>7}")
    print("-" * 80)
    for row in report.get("top_slaves") or []:
        name = str(row.get("slave_name") or "")
        if len(name) > 40:
            name = name[:18] + "…" + name[-21:]
        print(
            f"{name:<40} "
            f"{str(row.get('profile') or ''):<3} "
            f"{float(row.get('nonce_share') or 0):>7.3f} "
            f"{float(row.get('weight_share') or 0):>7.3f} "
            f"{float(row.get('actual_share') or 0):>7.3f} "
            f"{float(row.get('delta_wt') or 0):>+7.3f}"
        )
    base = report.get("baseline") or {}
    print()
    print("BASELINE shadow, every slave priced from the reference file")
    if not base.get("files"):
        print("  no PAY_BASELINE_FILE set. Live pay is unchanged.")
    elif base.get("error"):
        print("  baseline file error:", base.get("error"))
    else:
        print(
            "  tracks=%s  unscored fleet credits=%s"
            % (
                base.get("tracks"),
                base.get("unscored_credits"),
            )
        )

        def _base_pot(title, rows):
            print()
            print(title)
            print(f"{'WALLET':<44} {'NOW':>7} {'FILE':>7} {'dFILE':>7}")
            print("-" * 70)
            for row in rows or []:
                print(
                    f"{str(row.get('wallet_address') or ''):<44} "
                    f"{float(row.get('current_share') or 0):>7.3f} "
                    f"{float(row.get('baseline_share') or 0):>7.3f} "
                    f"{float(row.get('delta') or 0):>+7.3f}"
                )

        _base_pot("CPU pot  (NOW=fleet table  FILE=reference seconds)", base.get("cpu_wallets"))
        _base_pot("GPU pot  (NOW=fleet table  FILE=reference seconds)", base.get("gpu_wallets"))

        def _slave_label(name):
            text = str(name or "")
            marker = "-home-"
            if marker in text:
                return text.split(marker, 1)[1]
            return text

        def _base_slaves(title, rows):
            print()
            print(title)
            print(f"{'SLAVE':<24} {'NOW':>7} {'FILE':>7} {'dFILE':>7}")
            print("-" * 50)
            ordered = sorted(rows or [], key=lambda r: _slave_label(r.get("wallet_address")))
            for row in ordered:
                print(
                    f"{_slave_label(row.get('wallet_address')):<24} "
                    f"{float(row.get('current_share') or 0):>7.3f} "
                    f"{float(row.get('baseline_share') or 0):>7.3f} "
                    f"{float(row.get('delta') or 0):>+7.3f}"
                )

        _base_slaves("CPU slaves  (share of the CPU pot)", base.get("cpu_slaves"))
        _base_slaves("GPU slaves  (share of the GPU pot)", base.get("gpu_slaves"))
        print()
        print("Reference box matching %r" % (base.get("slave_needle") or ""))
        for row in base.get("slaves") or []:
            print(
                "  %s nonces=%s current=%s baseline=%s unscored=%s"
                % (
                    row.get("slave_name"),
                    row.get("nonces"),
                    row.get("current"),
                    row.get("baseline"),
                    row.get("unscored"),
                )
            )
        missing = base.get("missing_tracks") or []
        if missing:
            print("  no baseline row for:")
            for row in missing:
                print("    %s %s nonces=%s" % (row.get("challenge"), row.get("track_id"), row.get("nonces")))
    print()
    print(report.get("note") or "")


def cmd_payout_revenue(args):
    """Effort vs revenue-attributed split. --sample takes a TIG sample first."""
    if "--sample" in args:
        out = _post("/admin/payout-revenue/sample")
        s = out.get("sample") or {}
        if out.get("stored"):
            print(
                f"sampled block {s.get('block_height')} round {s.get('round_id')} "
                f"reward {float(s.get('reward_tig') or 0):.4f} TIG/block"
            )
        else:
            print("no new block since last sample")
    path = "/admin/payout-revenue"
    q = []
    if "--force" in args or "--sample" in args:
        q.append("force=true")
    if "--blend" in args:
        q.append(f"blend={float(args[args.index('--blend') + 1])}")
    if q:
        path += "?" + "&".join(q)
    report = _get(path)
    if "--json" in args:
        print(json.dumps(report, indent=2, sort_keys=True))
        return
    live = report.get("live_payout")
    tag = "LIVE" if live == "revenue" else f"shadow; live pay is {live}"
    print(f"Payout revenue attribution ({tag})")
    print(
        f"  round {report.get('round_id')}  samples={report.get('samples')}  "
        f"blocks={report.get('blocks_covered')}  latest block={report.get('latest_block')}  "
        f"reward/block={report.get('latest_reward_tig_per_block')} TIG"
    )
    print(f"  effort blend: {float(report.get('blend') or 0):.0%}   member share: {report.get('member_share')}")
    fam = report.get("family") or {}
    for k in ("cpu", "gpu"):
        f = fam.get(k) or {}
        print(f"  {k.upper():<3} effort {float(f.get('effort_pct') or 0):>5.1f}%  earns {float(f.get('revenue_pct') or 0):>5.1f}%")
    print()
    for note in report.get("notes") or []:
        print(f"  - {note}")
    print()
    print(f"{'CHALLENGE':<22} {'TYP':<3} {'EFFORT%':>8} {'EARNS%':>7} {'VALUE':>6} {'POOLQ':>6} {'TOTQ':>6} {'HOURS':>8}")
    print("-" * 74)
    for row in report.get("challenges") or []:
        vi = row.get("value_index")
        print(
            f"{str(row.get('challenge') or ''):<22} "
            f"{str(row.get('type') or ''):<3} "
            f"{float(row.get('effort_pct') or 0):>8.2f} "
            f"{float(row.get('revenue_pct') or 0):>7.2f} "
            f"{(f'{vi:.2f}' if vi is not None else '-'):>6} "
            f"{str(row.get('pool_q') if row.get('pool_q') is not None else '-'):>6} "
            f"{str(row.get('total_q') if row.get('total_q') is not None else '-'):>6} "
            f"{float(row.get('effort_hours') or 0):>8.1f}"
        )
    print()
    print(f"WALLETS ({report.get('wallets_total')})  EFFORT=current pay  REV=pure attribution  BLEND=proposed")
    print(f"{'WALLET':<44} {'EFFORT':>7} {'REV':>7} {'BLEND':>7} {'DELTA':>7} {'%':>6} {'HOURS':>8}")
    print("-" * 92)
    for row in report.get("wallets") or []:
        pct = row.get("delta_pct_of_effort")
        print(
            f"{str(row.get('wallet_address') or ''):<44} "
            f"{float(row.get('effort_share') or 0):>7.3f} "
            f"{float(row.get('revenue_share') or 0):>7.3f} "
            f"{float(row.get('blended_share') or 0):>7.3f} "
            f"{float(row.get('delta') or 0):>+7.3f} "
            f"{(f'{pct:+.1f}' if pct is not None else '-'):>6} "
            f"{float(row.get('credit_hours') or 0):>8.1f}"
        )
    print()
    print("SLAVES by |delta|")
    print(f"{'SLAVE':<40} {'TYP':<3} {'EFFORT':>7} {'REV':>7} {'BLEND':>7} {'DELTA':>7} {'%':>6}")
    print("-" * 82)
    for row in report.get("slaves") or []:
        name = str(row.get("slave_name") or "")
        if len(name) > 40:
            name = name[:18] + "…" + name[-21:]
        pct = row.get("delta_pct_of_effort")
        print(
            f"{name:<40} "
            f"{str(row.get('profile') or ''):<3} "
            f"{float(row.get('effort_share') or 0):>7.3f} "
            f"{float(row.get('revenue_share') or 0):>7.3f} "
            f"{float(row.get('blended_share') or 0):>7.3f} "
            f"{float(row.get('delta') or 0):>+7.3f} "
            f"{(f'{pct:+.1f}' if pct is not None else '-'):>6}"
        )
    print()
    print(report.get("note") or "")


def cmd_new_round(_):
    """
    Run this AFTER you have claimed the round on TIG.
    Resets the contribution window so the next round starts fresh.
    Members who only benchmarked in the previous round will not carry
    their contributions forward into the new round.
    """
    result = _post("/admin/new-round", {})
    print(f"New round started.")
    print(f"  Round start: {result['new_round_start']}")
    print(f"  Contributions before this timestamp will no longer affect /set-coinbase.")

# ── main ──────────────────────────────────────────────────────────────────────
COMMANDS = {
    "invite":    cmd_invite,
    "invites":   cmd_invites,
    "add":       cmd_add,
    "create-fleet": cmd_create_fleet,
    "fleets":    cmd_fleets,
    "members":   cmd_members,
    "activate":  cmd_activate,
    "deactivate": cmd_deactivate,
    "clear-slave": cmd_clear_slave,
    "member-health": cmd_member_health,
    "autopilot": cmd_autopilot,
    "hit-rate": cmd_hit_rate,
    "audit": cmd_audit,
    "ai-optimizer": cmd_ai_optimizer,
    "ai-decisions": cmd_ai_decisions,
    "compute-types": cmd_compute_types,
    "coinbase":  cmd_coinbase,
    "member-earnings": cmd_member_earnings,
    "payout-shadow": cmd_payout_shadow,
    "payout-revenue": cmd_payout_revenue,
    "new-round": cmd_new_round,
}

if __name__ == "__main__":
    args = sys.argv[1:]
    if not args or args[0] not in COMMANDS:
        print(__doc__)
        sys.exit(0)
    COMMANDS[args[0]](args[1:])
