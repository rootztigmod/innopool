# InnoPool

Start here if you want to run your own pool. This repository is a clean
operator tree: pool master, member website, GPU auditor, and the slave.
It ships with placeholders only. Your TIG API key, player id, admin secret,
database password, and member data are never part of this source tree.

```bash
git clone https://github.com/rootztigmod/innopool.git
cd innopool
cp .env.example .env
# Set POSTGRES_PASSWORD, ADMIN_SECRET, OPERATOR_PASSWORD,
# POOL_NAME, POOL_SERVER_IP, and POOL_PUBLIC_URL.
docker compose up -d --build
```

Then open the benchmarker UI on `OPERATOR_PORT` and set your own `player_id`,
`api_key`, and `api_url`. Those values live in Postgres, not in git.

The member site is `pool_website/`. Replace it with your own frontend; nginx
serves that directory. Slave installs are in `slave/`. The website install
script clones this repository and uses that directory.

Do not commit `.env` or `saved_config.json`.

---


A self-hosted, open-source mining pool for [The Innovation Game (TIG)](https://tig.foundation), built on the official `tig-benchmarker` master/slave architecture.

Pool members run TIG slave nodes pointing at your server. The pool manager tracks contributions, distributes rewards on-chain via `/set-coinbase`, tunes capacity through an autopilot, and independently verifies the quality of every member's work with `tig-verifier`.

This README is the operator's manual. Everything you need to run, inspect, debug and defend the pool is here; `.env.example` is the full knob list.

---

## Contents

1. [Features](#features)
2. [Architecture](#architecture)
3. [Quick start](#quick-start)
4. [Production deployment](#production-deployment)
5. [Members and slaves](#members-and-slaves)
6. [Master configuration](#master-configuration)
7. [How work is scheduled](#how-work-is-scheduled)
8. [Autopilot](#autopilot)
9. [Quality audit](#quality-audit)
10. [Payouts and rounds](#payouts-and-rounds)
11. [TIG version bumps](#tig-version-bumps)
12. [Daily operations checklist](#daily-operations-checklist)
13. [Troubleshooting](#troubleshooting)
14. [Useful database queries](#useful-database-queries)
15. [Admin CLI reference](#admin-cli-reference)
16. [Configuration reference](#configuration-reference)
17. [API reference](#api-reference)
18. [Codebase overview](#codebase-overview)
19. [Data retention](#data-retention)

---

## Features

- **Fleet-based registration** — members register with invite codes, receive a fleet token and auto-generated slave names (`pool-cpu-<wallet-hash>-<host>`, `pool-gpu-…`)
- **Live pool website** — public stats, leaderboard, per-member dashboard, operator ops page, fleet install scripts
- **Autopilot** — continuously tunes benchmark slots, per-slave caps and workload from live pool health; refuses to act while its books do not balance
- **Worker trust system** — probation → trusted promotion driven by audit results; operator machines never auto-locked
- **Quality audit** — every slave posts a sample of its original solutions after each root; the pool re-scores them with `tig-verifier` (CPU on the VPS, GPU on a remote worker) and quarantines on a confirmed mismatch. Every leaf is archived on the slave for 14 days and can be pulled and Merkle-checked on demand
- **Scheduling** — any machine can take any track, lane-packing on multi-core boxes, sticky roots so proofs are not stranded
- **Payout modes** — effort, revenue-attributed, or family split; shadow reports before switching
- **AI co-pilot** — optional DeepSeek-backed read-only advisor
- **Admin CLI** — `admin.py` for every operator task
- **Security audit tool** — `tools/security_audit.py` static analysis

---

## Architecture

```
Community miners (innopool-slave)          Remote GPU audit worker (gpu-auditor/)
        │  get-batches / submit-batch-*             │  claim / verdict (HTTPS, outbound only)
        ▼                                           ▼
  Nginx (Docker) ───────────────────────────────────┤  :80/:443 website + /api/ + slave API
        │                                           │  :OPERATOR_PORT benchmarker UI (basic auth)
        ▼                                           │
  TIG Master (Docker)  ← jobs, precommits, roots, proofs, audit sampling
        │ :3336 (internal only)                     │
        ▼                                           ▼
  Pool Manager (FastAPI) ← contributions, autopilot, coinbase, audit API, ops reports
        │
  Auditor (Docker) ← tig-verifier on CPU-challenge leaves; strikes, quarantine, promotion
        │   └─ CPU challenge runtime containers (satisfiability, vehicle_routing, knapsack,
        │      job_scheduling, energy_arbitrage) sharing ./data/audit at /app/audit
  PostgreSQL (Docker) ← one schema for master + pool
```

| Service | Container | Host port | Purpose |
|---|---|---|---|
| nginx | `innopool_nginx` | `WEB_PORT` (80), `OPERATOR_PORT` (8888) | Website, `/api/`, slave endpoints, benchmarker UI behind HTTP basic auth |
| master | `innopool_master` | `MASTER_PORT` (5115) | Direct slave API (nginx also proxies it on port 80) |
| pool_manager | `innopool_manager` | — | Internal; proxied at `/api/` |
| auditor | `innopool_auditor` | — | No ports; Postgres + host Docker socket |
| CPU runtimes | `satisfiability` … `energy_arbitrage` | — | Hold `tig-verifier` for the auditor |
| benchmarker_ui | `innopool_benchmarker_ui` | 7777 | Master config UI. Bind to `127.0.0.1` (`BIND_ADDR`) or firewall it; use the nginx `OPERATOR_PORT` route instead |
| db | `innopool_db` | `DB_PORT` (5432) | Internal only |

> Never expose 3336 (master internal API), 5432 (Postgres) or 7777 (unauthenticated benchmarker UI) publicly.

Slaves normally connect through nginx on port 80 (`MASTER_IP=<pool host>`, `MASTER_PORT=80` in the slave `.env`). Nginx forwards `/get-batches` and `/submit-batch-{root,proofs,error,audit}/…` to the master with a `client_max_body_size` of 10 MB.

---

## Quick start

### Prerequisites

- Ubuntu 22.04+ (any Linux with Docker works), Docker + Compose v2 (`docker compose`)
- A TIG benchmarker `player_id` and `api_key`
- Optional: a domain and TLS certificate

### 1. Clone and configure

```bash
git clone <your tig-pool repo> && cd tig-pool
cp .env.example .env
```

Set at minimum in `.env`:

```env
TIG_VERSION=0.0.8                  # must match the runtime images your slaves run
POSTGRES_PASSWORD=<openssl rand -hex 24>
ADMIN_SECRET=<openssl rand -hex 32>
OPERATOR_PASSWORD=<strong>
POOL_NAME=InnoPool
POOL_SERVER_IP=<public IP or domain>
POOL_FEE=0.05
```

### 2. Build and start

```bash
docker compose up -d --build
docker compose ps
```

### 3. Set TIG credentials and algorithm selection

Open `http://<host>:8888/benchmarker/` (basic auth `OPERATOR_USER`/`OPERATOR_PASSWORD`), go to **Config**, set `player_id`, `api_key`, `api_url`, `algo_selection`, then **Update Config**. Migrating an existing tig-master? See [Master configuration](#master-configuration).

### 4. Register the first member (yourself)

```bash
python3 admin.py add 0xYourWallet cpu      # prints slave_name, fleet token, slave .env block
python3 admin.py invite 5                  # or invite codes for others
```

### 5. Connect a slave

Members run the install one-liner served by the website (`/static/fleet-install.sh`) or clone `innopool-slave`, fill `.env` (`SLAVE_NAME`, `MASTER_IP`, `MASTER_PORT=80`, `NUM_WORKERS`, `TIG_VERSION`) and run `scripts/start-fresh.sh cpu` or `scripts/start-fresh.sh gpu`.

### 6. Verify

```bash
python3 admin.py members        # the slave is listed, active, trust_state=probation
python3 admin.py autopilot      # active slaves, pressure, recommendations
docker compose logs -f master | grep -i "get-batches"
```

---

## Production deployment

- **VPS**: a 2-vCPU/4 GB box runs master + pool manager + auditor comfortably for tens of slaves. Larger fleets: 4 vCPU.
- **Firewall**: `ufw allow 22 80 443 5115`; keep 3336/5432/7777 closed. If you route slaves through nginx on 80 you can close 5115 too.
- **TLS**: Cloudflare proxy or `certbot --nginx -d yourpool.example.com`; then `docker compose restart nginx`.
- **Deploying updates**:

```bash
cd ~/tig-pool && git pull
docker compose up -d --build            # rebuilds master, pool_manager, auditor as needed
docker compose ps && docker compose logs --since 2m pool_manager auditor master | tail -50
```

`admin.py` runs on the host with Python 3 standard library only — no rebuild needed after pulling CLI changes.

- **Backups**: `docker compose exec -T db pg_dump -U $POSTGRES_USER $POSTGRES_DB | gzip > pool-$(date +%F).sql.gz`. The tables that matter forever are `pool_members`, `pool_fleets`, `pool_contributions`, `pool_coinbase_history`, and failed `batch_audit` rows.

---

## Members and slaves

### Slave names and how they are authorised

Slave names carry meaning:

| Prefix | Meaning |
|---|---|
| `pool-cpu-<12-hex wallet hash>-<host>` | Public member CPU slave |
| `pool-gpu-<12-hex wallet hash>-<host>` | Public member GPU slave |
| anything else | Operator/private slave — routed only if a master route matches it |

The master decides who may work in `_is_authorized_slave` (`master/slave_manager.py`):

1. Names that do not start with `pool-` are allowed if a master route (`slaves[].name_regex`) matches.
2. Names in the master config `trusted_slave_names` / `trusted_slave_regexes` are always allowed.
3. Any other `pool-*` name must have a row in `pool_members` with `active = true`, otherwise **`403 Unregistered slave`**.

The **pool manager** (autopilot, payouts, trust) only knows `pool_members`. A slave that the master serves via the trusted list but that has no `pool_members` row will work, but the autopilot flags it as `active_unregistered` and its effort has no wallet to land on. Every slave you run — including your own C3/cloud dispatchers — should have a `pool_members` row.

### Adding members

```bash
python3 admin.py invite 3                                   # codes for self-registration on the website
python3 admin.py add 0xWallet cpu                           # direct add, prints slave .env block
python3 admin.py create-fleet 0xWallet "home rack" mixed --cpu 4 --gpu 2
python3 admin.py fleets
python3 admin.py members                                    # slave_name, wallet, type, active, trust_state, preflight
```

Registering a name by hand (operator machines, cloud dispatchers, re-adding a deleted slave):

```bash
docker compose exec -T db psql -U "$(grep ^POSTGRES_USER .env|cut -d= -f2)" -d "$(grep ^POSTGRES_DB .env|cut -d= -f2)" -c "
INSERT INTO pool_members (wallet_address, slave_name, registered_at, worker_type, active, trust_state)
VALUES ('0x<lowercase wallet>', 'pool-gpu-<hash>-<host>', (EXTRACT(EPOCH FROM NOW())*1000)::BIGINT, 'gpu', true, 'operator')
ON CONFLICT (slave_name) DO UPDATE SET active = true;"
```

`wallet_address` **must be lowercase and start with `0x`** — `/set-coinbase` rejects anything else and the whole payout fails (the pool normalises case, but a placeholder like `<your_wallet_address>` is dropped with a warning). `trust_state` for your own machines: `operator` (never auto-quarantined; audits sampled at `AUDIT_TRUSTED_SAMPLE_RATE`).

### Activating, deactivating, removing

```bash
python3 admin.py deactivate pool-cpu-…-box44     # master starts 403ing it; unfinished batches stay until cleared
python3 admin.py clear-slave pool-cpu-…-box44    # release its unfinished roots/proofs back to the pool
python3 admin.py activate pool-cpu-…-box44
python3 admin.py member-health pool-cpu-…-box44  # assignment health: inflight, stale, avg runtime
```

Deleting machines that are gone for good (check there is no in-flight work first):

```bash
PSQL='docker compose exec -T db psql -U '"$(grep ^POSTGRES_USER .env|cut -d= -f2)"' -d '"$(grep ^POSTGRES_DB .env|cut -d= -f2)"
$PSQL -c "SELECT slave, COUNT(*) FROM root_batch WHERE ready IS NULL AND slave ~* 'box4[456]' GROUP BY 1;"
$PSQL -c "DELETE FROM slave_seen      WHERE slave_name ~* 'box4[456]';
          DELETE FROM slave_track_ema WHERE slave      ~* 'box4[456]';
          DELETE FROM pool_members    WHERE slave_name ~* 'box4[456]';"
```

Keep `pool_contributions` and `batch_audit` — they are the earnings ledger and evidence. Rows in `slave_seen` with `last_seen` days old are harmless (their `telem_state` is just the last telemetry stored); prune them with `DELETE FROM slave_seen WHERE last_seen < (EXTRACT(EPOCH FROM NOW())*1000 - 86400000)::BIGINT`.

### The slave software (`innopool-slave`)

Members run the `innopool-slave` repo. Key facts for support:

- `.env`: `SLAVE_NAME`, `MASTER_IP`, `MASTER_PORT` (80 via nginx), `NUM_WORKERS` (threads for CPU, 1 per GPU), `TIG_VERSION`, `AUDIT_DIR`, `AUDIT_TTL` (14 days).
- `scripts/start-fresh.sh cpu|gpu` does `git pull`, `docker compose pull` and recreates containers. **With `TIG_VERSION=latest` this pulls whatever ghcr.io currently tags `latest`** — pin `TIG_VERSION=0.0.8` (or the pool's version) in `.env` so a member does not jump runtimes before the pool does.
- GPU runtimes (`vector_search`, `hypergraph`, `neuralnet_optimizer`) are in the compose profile `gpu`; `docker compose up -d slave` alone leaves them down and the slave logs `waiting for challenge containers`. Use `docker compose --profile gpu up -d` (or `start-fresh.sh gpu`) and `docker compose --profile gpu down` to stop everything (plain `down` reports the network still in use).
- Slaves ≥ 0.1.22 answer audit requests; ≥ 0.1.23 archive every leaf; ≥ 0.1.24 treat `413` as terminal. `VERSION` in the repo is what the slave reports.
- Slave-side telemetry (`cores`, `num_workers`, `load_1m`, `active_batches`) is what the master uses for tiering, packing and load-shed. Old slaves without telemetry are capped to one batch.

---

## Master configuration

The master's config is a JSON document in Postgres, edited through the benchmarker UI (`/benchmarker/` on `OPERATOR_PORT`) or the API:

```bash
curl -s http://127.0.0.1:3336/get-config | python3 -m json.tool > /tmp/cfg.json
# edit /tmp/cfg.json
curl -s -X POST http://127.0.0.1:3336/update-config -H 'Content-Type: application/json' --data @/tmp/cfg.json
```

The sections that matter operationally:

| Key | What it does |
|---|---|
| `player_id`, `api_key`, `api_url` | TIG identity |
| `algo_selection[]` | Per algorithm: `algorithm_id`, `weight` (0 = never precommit), `num_nonces`, `batch_size`, `compute_type` (required since TIG 0.0.7; `admin.py compute-types --apply` fixes them), `hyperparameters`. **The operator owns weights** — `AUTOPILOT_WEIGHT_LOCK=true` stops the autopilot touching them |
| `slaves[]` | Routes: `name_regex` → `algorithm_id_regex`, `max_concurrent_batches` (route cap), optional `root_challenge_limits`. Order matters: first match wins. Tyboxl: `^pool-gpu-.*$` → `^(c004\|c005\|c006)`, `^pool-cpu-.*$` → `^(c001\|c002\|c003\|c007\|c008)` |
| `trusted_slave_names`, `trusted_slave_regexes` | Bypass the `pool_members` check at the master (your own dispatchers). Still add them to `pool_members` |
| `max_concurrent_benchmarks`, `per_challenge_max_benchmarks`, `resource_slots.slots` | How many benchmarks may be open; autopilot-managed |
| `audit` | `enabled`, `leaves_per_batch`, `include_max_quality`, `max_leaf_bytes` (2 MiB), `request_ttl_ms`, `skip_challenges` |
| `adaptive_slave_caps` | CPU tier caps, `cpu_workers_per_job`, pack seats (see below) |

### Migrating from a standalone tig-master

```bash
docker compose -f ~/tig-master/master.yml exec db psql -U postgres -d postgres -t -c 'SELECT config FROM config LIMIT 1;' \
  | python3 -c 'import sys,json; print(json.dumps(json.loads(sys.stdin.read().strip()), indent=2))' > ~/tig-master/saved_config.json
echo 'YOUR_TIG_API_KEY' > ~/.tig_api_key && chmod 600 ~/.tig_api_key
python3 configure_innopool.py
```

`configure_innopool.py` rewrites routes to `pool-gpu-.*` / `pool-cpu-.*`, sets pool batch sizes (`CPU_BATCH_SIZE`=64, `GPU_BATCH_SIZE`=8 by default), validates `compute_type` and pushes the config. Env overrides: `SLAVE_MODE=pool|hybrid`, `CPU_BATCH_SIZE`, `GPU_BATCH_SIZE`, `CPU_COMPUTE_TYPE`, `GPU_COMPUTE_TYPE`, `SAVED_CONFIG`.

---

## How work is scheduled

Understanding this saves most "why is X idle / why is Y stranded" investigations.

**Jobs, roots, proofs.** The master precommits a benchmark (a *job*) of `num_nonces` split into root batches of `batch_size`. Slaves poll `get-batches`, receive root batches, compute every nonce, and post the batch's Merkle root plus per-nonce qualities. Once all roots are in, TIG samples nonces and slaves that computed those batches post proofs. Slaves holding proof work take no new roots (`SLAVE_PROOF_PRIORITY_*`).

**Ordering.** Pending batches are ordered oldest job first (`ORDER BY block_started`) so old work is never starved by new work by default. Proof batches outrank roots.

**Per-slave concurrency (CPU).** A slave's cap is `min(route max_concurrent_batches, adaptive cap, tier ceiling)`:

- Tier from telemetry cores: **S/M** (< 64 cores, e.g. a 32-thread 32-thread box), **L** (< 96), **XL**. Defaults `{"S":1,"M":1,"L":3,"XL":6}` concurrent jobs, L/XL scaling one job per 32 workers.
- **Lane packing** for S/M: a batch occupies `min(nonces, cores)` lanes. A 32-core box can hold `32`, `16+16`, `24+8` — any mix that sums to its cores (seat ceiling `cores/8`). A batch of ≥ 32 nonces fills the box on its own, so `inflight = 1` on a 32-thread box running a 64- or 256-nonce batch **is** full utilisation, not a cap problem. Packing only adds batches for small tail batches or `batch_size` < cores.
- **Load shed**: `load_1m > cores × CPU_LOAD_SHED_MULT` (while active) pauses assignment for `CPU_LOAD_SHED_COOLDOWN_MS`; `> cores × CPU_LOAD_OK_MULT` drops the ceiling to 1.

**Per-slave concurrency (GPU).** One batch per GPU worker; C3-style dispatchers are one slave name with many GPUs — set their route cap ≥ their `num_workers` so the autopilot counts them as units (`AUTOPILOT_GPU_UNITS_PER_JOB`).

**Capability scheduler.** Tracks get a hardness score; weak slaves skip hard work while easier claimable roots exist, until the job ages past `CAPABILITY_SCHEDULER_AGE_OUT_MS` (20 min).

**Sticky roots.** One job's roots stay on one live slave so its proofs are not stranded if a member disappears; overflow to others after `SLAVE_STICKY_OVERFLOW_IDLE_MS` when the owner is at cap.

**Reclaim/shed.** Dark assignees lose roots after `SLAVE_DARK_OWNER_RECLAIM_MS` (3 min); zombie (heartbeating, idle, holding work) and stuck slaves are shed; jobs whose proofs sit on offline slaves are stopped after `SLAVE_STRANDED_PROOF_STOP_MS`.

**Precommit governor.** Creates new jobs only while pending roots per profile are under `PRECOMMIT_GOVERNOR_MAX_{CPU,GPU}_ROOTS_PENDING`, with an idle-CPU override so an empty fleet is never left without work. Job counts are sized to connected capacity — with two 32-thread boxes the sustainable open-CPU-job count is small, and anything beyond it turns into `stranded`.

---

## Autopilot

Runs every `AUTOPILOT_INTERVAL_S` (300 s) in the pool manager. `AUTOPILOT_MODE=apply` writes config once the pool has been healthy for `AUTOPILOT_APPLY_MIN_CLEAN_WINDOWS` (2) consecutive runs; any other value (default `off`) only reports.

It adjusts `max_concurrent_benchmarks`, `resource_slots`, per-challenge job ceilings, workload bundles and per-slave caps, in bounded steps (`AUTOPILOT_*_STEP`), toward what the connected fleet can drain. It **never** changes `algo_selection[].weight` while `AUTOPILOT_WEIGHT_LOCK=true`.

### Reading the log line

```
autopilot mode=apply healthy=False clean_windows=0 applied=False
  reason=blocked_by_stale_or_unregistered_work changes=[]
  blockers=['active_unregistered','unserved_stranded'] stale_roots=0 stale_proofs=0
  unregistered=['pool-gpu-0123456789ab-2'] stranded=19
```

| Blocker | Meaning | Fix |
|---|---|---|
| `active_unregistered` | A `pool-cpu-*`/`pool-gpu-*` name is polling but has no `pool_members` row (the master serves it via the trusted list). Listed in `unregistered=[…]` | Insert the `pool_members` row (see [Members](#members-and-slaves)) |
| `unserved_stranded` | `stranded=N` jobs older than 30 min (`AUTOPILOT_STRANDED_BENCHMARK_MS`) have pending roots and no slave assigned | Usually demand > capacity. Autopilot steps `max_concurrent` down (`AUTOPILOT_STRANDED_DOWNSCALE_STEP`) once unblocked; or add compute; or lower weights of challenges nobody can serve |
| `stale_roots` / `stale_proofs` | Assigned work on slaves that stopped progressing | Shed/reclaim handles it; `admin.py clear-slave` for a dead one |
| funnel gates | proof conversion < `AUTOPILOT_FUNNEL_MIN_PROOF_CONVERSION_RATE`, stopped/expired > max | Look at `admin.py autopilot` → challenge pressure; often GPU proof tails |

```bash
python3 admin.py autopilot          # active CPU/GPU, scale gate + blockers, top slaves, challenge pressure, would-change recommendations
python3 admin.py autopilot --json
python3 admin.py hit-rate           # local qualities vs TIG qualifier floor per track
docker compose logs --since 30m pool_manager | grep autopilot
```

### Setting workload by hand

`curl 127.0.0.1:3336/get-config`, edit `max_concurrent_benchmarks` / `resource_slots.slots` / `per_challenge_max_benchmarks`, `POST /update-config`. With two 32-thread CPU boxes at one batch each, ~4 CPU slots (2 running + 2 queued) is the honest number; the autopilot converges there on its own once unblocked.

---

## Quality audit

A root submit commits to the *solutions* (Merkle root) but not to the *quality numbers* the slave posts alongside them. A hostile member could post real solutions with inflated qualities; TIG re-checks a few nonces per benchmark and a disagreement is clawed back from the whole pool. The audit closes that gap **without re-running any algorithm**: `tig-verifier` regenerates the challenge instance from settings + rand_hash + nonce and checks the slave's actual solution against it. Same solution in, same quality out, every time — so a mismatch is proof of a wrong quality, and never an artefact of algorithm nondeterminism.

### Flow

1. Slave POSTs `/submit-batch-root` with the Merkle root and qualities.
2. Master picks `audit_nonces` **after** seeing the qualities — the highest-quality nonce plus `leaves_per_batch` random ones — and returns them in the ack. The slave cannot know the sample before committing.
3. Slave (≥ 0.1.22) POSTs the original `{nonce}.json` leaves to `/submit-batch-audit/{batch_id}`. Not requested at all: leaves over `max_leaf_bytes` (2 MiB), challenges in `AUDIT_SKIP_CHALLENGES`, and slaves matching `AUDIT_SKIP_SLAVE_REGEXES` (operator dispatchers with no leaf archive, e.g. C3 — otherwise every request to them ends as `missing`). Never list a member's slave there.
4. **CPU challenges**: the `auditor` container runs `tig-verifier` inside the matching runtime container. **GPU challenges** (`vector_search`, `hypergraph`): rows are claimed by a remote [gpu-auditor](gpu-auditor/README.md) worker over `POST /api/audit-worker/claim` and judged with `tig-verifier --ptx`. Same table, same consequences.
5. Verdict per batch: `passed`, `failed`, `skipped` (trusted-slave sampling or nobody claimed it within `AUDIT_UNHANDLED_TTL_H`), `missing` (leaves never arrived), `error` (infrastructure, retried up to `AUDIT_MAX_ATTEMPTS`).

**Trust sampling.** Probation members are verified on every audit. `trusted`/`operator` members still deliver leaves (Merkle-checked) but only `AUDIT_TRUSTED_SAMPLE_RATE` (10 %) are scored; the rest show `status=skipped (not sampled (trust_state=trusted))`. Fetches are always scored.

**Consequences.** `AUDIT_FAIL_QUARANTINE_THRESHOLD` (default **1**) confirmed failed audits → `active=false`, `trust_state=quarantined`, unfinished batches released, master 403s the slave. Members with `trust_state=operator` are never auto-quarantined (logged loudly instead). `AUDIT_MISSING_QUARANTINE_THRESHOLD` (default 0 = off) does the same for undelivered leaves — leave it off until every member runs ≥ 0.1.22. Failed audits and their leaves are kept forever; passed ones pruned after `AUDIT_RETENTION_DAYS`.

**Promotion.** The auditor promotes probation → trusted after `AUDIT_PROMOTE_MIN_PASSED` (50) passes, first audit ≥ `AUDIT_PROMOTE_MIN_AGE_H` (24 h) old, zero failed/missing in `AUDIT_PROMOTE_WINDOW_H`. Any fail demotes an auditor-promoted member; operator-set trust is never touched.

### Why `neuralnet_optimizer` (c006) is excluded

Its "solution" is the whole trained network (≈ 5–6 MB per leaf — a 3-leaf POST would exceed nginx's 10 MB limit anyway), and verifying it means evaluating that network on a GPU, which is **not bit-identical across GPU architectures**. Re-scoring on a different card would quarantine honest members. So: `AUDIT_SKIP_CHALLENGES=neuralnet_optimizer` (master never asks for c006 leaves) and `AUDIT_GPU_CHALLENGES=vector_search,hypergraph` (workers may not claim it). Do not add it.

### Every leaf, on demand (fetch)

Slaves ≥ 0.1.23 archive **every** leaf of every finished batch (`AUDIT_DIR/<batch>/leaves.json.gz`, `AUDIT_TTL` = 14 days). The pool can pull any nonce:

1. `admin.py audit --benchmark <bid> --nonce <n> --fetch` creates a `kind=fetch` row for the slave that computed that batch.
2. The master advertises it in the `X-Innopool-Audit-Fetch` header of that slave's next `get-batches` (seconds if online).
3. The slave answers with the leaf **and its Merkle branch**; the master recomputes the root and compares with the one committed at root time (`merkle_ok`). A leaf altered after the fact cannot pass. A slave without the archive reports `unavailable` → `missing`.
4. The verifier scores it exactly like a sample. `merkle_ok=false` is a `failed` audit regardless of quality.

### Walkthrough: check one nonce yourself

```bash
# 1. find a batch a slave computed
$PSQL -c "SELECT r.benchmark_id, j.challenge, r.batch_idx, r.batch_idx*j.batch_size AS first_nonce, j.batch_size
          FROM root_batch r JOIN job j USING (benchmark_id)
          WHERE r.slave='pool-cpu-…-box43' AND r.ready ORDER BY r.end_time DESC LIMIT 5;"

# 2. what the pool knows about a nonce (posted quality, sampled?, verdict, leaf kept?)
python3 admin.py audit --benchmark 9da5a801ec1befa0125bed4797368419 --nonce 308

# 3. not sampled?  pull it from the slave's archive, merkle-check, verify (blocks until done)
python3 admin.py audit --benchmark 9da5a801ec1befa0125bed4797368419 --nonce 300 --fetch --wait
#   → fetch #5331 … status=passed / nonce 300: posted=0 verifier=0 MATCH merkle=ok

# 4. run tig-verifier by hand on the kept leaf
python3 admin.py audit --benchmark 9da5a801ec1befa0125bed4797368419 --nonce 308 --dump ./data/audit/manual
#   prints, ready to paste:
docker exec satisfiability tig-verifier '{"block_id":"…","track_id":"n_vars=7500,ratio=4267","player_id":"0x…","algorithm_id":"c001_a119","challenge_id":"c001"}' b13cf99603fc7b926610324e6c1cb973 308 /app/audit/manual/308.json
#   → quality: 1000000
```

`./data/audit` on the host is `/app/audit` inside every challenge container, so `--dump` under it yields runnable commands. A posted quality of `0` means the algorithm found no solution for that nonce; the verifier reports `0` too — that is a match, not a failure. For GPU leaves run the last step on the gpu-auditor box: `docker compose exec hypergraph tig-verifier '<settings>' <rand_hash> <n> /app/audit/manual/<n>.json --ptx /algorithms/<algo>/ptx/<algo>.ptx`.

### When an audit fails

```bash
docker compose logs -f auditor | grep -E "FAIL|QUARANTINE"        # live
python3 admin.py audit                                           # totals: failed=N; per-slave FAIL column
python3 admin.py audit --failures                                # #id benchmark_batch slave chal algo, BAD nonce: posted=X verifier=Y
python3 admin.py audit <id>                                      # one row: per-nonce verdict, merkle_ok, timestamps, verified_by
python3 admin.py audit --benchmark <bid> --nonce <n> --dump ./data/audit/manual   # reproduce it
python3 admin.py members                                         # slave now trust_state=quarantined active=no
```

Failed leaves are never pruned, so this works at any age. If the fail was legitimate, leave the member quarantined. If it was an infrastructure fault (wrong runtime version, see [TIG version bumps](#tig-version-bumps)), `admin.py activate <slave>` and set `trust_state` back by SQL.

### Answering a TIG report

If TIG flags one of the pool's benchmarks: `admin.py audit --benchmark <bid> --nonce <n>` shows who computed the batch, the posted quality from `batch_data`, whether it was sampled, the verdict, and whether the leaf is kept; if not sampled it prints the `--fetch` command. `--dump DIR` writes the evidence you can re-verify in front of anyone. Needs the job within 14-day retention and the slave still holding its archive.

### GPU audit worker

`gpu-auditor/` runs on any box with an NVIDIA GPU (Linux + NVIDIA Container Toolkit, or Windows Docker Desktop with WSL 2). Pool side: `AUDIT_WORKER_TOKENS=name:token[,…]` in `.env`, `docker compose up -d --build pool_manager auditor master`. Worker side: `cp .env.example .env`, set name/token/`TIG_VERSION`, `docker compose up -d --build`. `admin.py audit` shows a `gpu audit` block (last claim, verified/passed/failed per worker, per-challenge backlog). Full details: [gpu-auditor/README.md](gpu-auditor/README.md).

---

## Payouts and rounds

`/set-coinbase` splits the round's member pot (`1 − POOL_FEE`) between wallets. The pool manager calls it when due (TIG rate-limits to once per `coinbase_update_period` blocks). Wallet keys are lowercased and merged; non-`0x` entries are dropped with a warning.

| `PAY_MODE` | Wallet share |
|---|---|
| `effort` (default) | Last 2 hours only (`PAY_WINDOW_MS`): Σ nonces × fleet seconds/nonce. Older nonces do not share TIG earned in the window |
| `revenue` | Effort within each challenge; each challenge's pot is the fraction of TIG the pool actually earned there (sampled every `REVENUE_SAMPLE_INTERVAL_S`). `PAY_EFFORT_BLEND` (0.2) keeps part on pure effort. Falls back to `effort` until the round has samples |
| `family` | GPU challenges share `PAY_GPU_POT_FRAC`, CPU the rest |

```bash
python3 admin.py coinbase                     # last 10 /set-coinbase calls
python3 admin.py coinbase --failures          # failed calls with TIG's error text
python3 admin.py coinbase --round 122         # full ledger for a round
python3 admin.py member-earnings 0xWallet 5   # on-chain earnings by round
python3 admin.py payout-revenue [--blend 0]   # compare effort vs revenue attribution before switching
python3 admin.py payout-shadow
python3 admin.py new-round                    # AFTER claiming the round on TIG: reset the contribution window
```

`/set-coinbase failed (400): Invalid coinbase output address` means a `pool_members.wallet_address` is not a lowercase `0x…` address — find it with `SELECT slave_name, wallet_address FROM pool_members WHERE wallet_address !~ '^0x[0-9a-f]{40}$';` and `UPDATE` it (also in `pool_contributions`).

---

## TIG version bumps

TIG runtime images are tagged (`0.0.7`, `0.0.8`, …). Leaves produced by one runtime **must** be verified by the same runtime version, and slaves must run the version the master expects. Order for a bump (e.g. after a TIG restart at 09:00):

1. Stop the GPU audit worker: `docker compose stop gpu_auditor` on the audit box.
2. Pool: `sed -i 's/^TIG_VERSION=.*/TIG_VERSION=0.0.8/' .env && docker compose pull && docker compose up -d --build`.
3. Members: `TIG_VERSION=0.0.8` in the slave `.env`, then `docker compose pull && docker compose up -d --force-recreate` (or `scripts/start-fresh.sh cpu|gpu`). Members pinned to `latest` may already be there — check `docker compose logs slave | head`.
4. Audit box: `TIG_VERSION=0.0.8`, `docker compose pull && docker compose up -d`.
5. Cloud dispatchers (C3 etc.): rebuild their runtime images for the new version and bump `runtime_version` in their config.
6. Watch `admin.py audit --failures` for the first hour — a fail immediately after a bump is more likely a version mismatch than a cheat.

Nobody should pull `latest` before the pool moves.

---

## Daily operations checklist

```bash
cd ~/tig-pool
docker compose ps                                  # everything Up
python3 admin.py autopilot                         # active CPU/GPU, blockers, pressure
python3 admin.py audit                             # passed/failed/missing/pending, gpu workers, backlog
python3 admin.py audit --failures                  # should be "none"
python3 admin.py members                           # anyone quarantined / probation for too long?
python3 admin.py coinbase --failures               # payouts landing?
python3 admin.py hit-rate                          # are we clearing TIG's qualifier floor?
docker compose logs --since 1h master | grep -ciE "error|traceback"
df -h . && docker system df                        # ./data/audit and Postgres growth
```

The website's ops page (`/ops.html`, admin secret) shows the same metrics live via `/api/admin/ops/metrics`.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Slave logs `403 Unregistered slave` | `pool-*` name has no active `pool_members` row (deleted, deactivated, or never added) and is not on the master trusted list | `admin.py members`; `admin.py activate <slave>` or insert the row. Master caches auth briefly |
| Slave logs `413 Request Entity Too Large` on `/submit-batch-audit` | Leaves > nginx 10 MB (c006 networks) | Pool ≥ d348b9b skips c006 sampling; slave ≥ 0.1.24 treats 413 as terminal and stops retrying |
| Slave loops `waiting for challenge containers` | Runtime containers not started (GPU profile) or still pulling | `docker compose --profile gpu up -d` / `scripts/start-fresh.sh gpu` |
| `docker compose down` → `Network … still in use` | Profile containers (GPU runtimes) still running | `docker compose --profile gpu down`; harmless otherwise |
| `/set-coinbase failed (400): Invalid coinbase output address` | Non-lowercase or placeholder wallet in `pool_members` | Fix the row (see [Payouts](#payouts-and-rounds)) |
| Autopilot `blockers=['active_unregistered']` | Trusted-list slave without `pool_members` row | Insert the row |
| Autopilot `stranded=N`, CPU challenges, slaves idle-looking with `inflight=1` | Demand > capacity: a ≥ 32-nonce batch fills a 32-thread 32-thread box; more jobs open than the fleet can drain | Nothing broken. Let autopilot step down, add compute, or lower CPU slots/weights |
| 32-thread box01/43 hold 1 batch each while hundreds of roots are pending | Same as above — lane packing is working as designed | — |
| `nvidia-container-runtime did not terminate successfully: exit status 2` on a cloud GPU node | Broken node on the provider side | Slave posts `/submit-batch-error`, master re-queues; retry on another node |
| GPU audits stay `pending` then close `skipped` | gpu-auditor offline or token wrong | `admin.py audit` gpu block: `last_claim`; worker logs `401` → token mismatch |
| `failed` audits right after a version bump | Verifier runtime ≠ slave runtime | Follow the bump order; re-activate wrongly quarantined members |
| Slave sends leaves but audit `missing` | Slave < 0.1.22, or restarted before `AUDIT_PUSH_DEADLINE_MS` | Update slave; it re-queues unsent leaves from the archive on restart |
| `admin.py` says `No ADMIN_SECRET` / 401 | `.env` missing next to `admin.py` or wrong secret | Run from `~/tig-pool`; check `ADMIN_SECRET` |
| Autopilot never applies | `AUTOPILOT_MODE` not `apply`, or `healthy=False` | Check blockers above; `clean_windows` must reach `AUTOPILOT_APPLY_MIN_CLEAN_WINDOWS` |

---

## Useful database queries

Define once per shell:

```bash
cd ~/tig-pool
PSQL="docker compose exec -T db psql -U $(grep ^POSTGRES_USER .env|cut -d= -f2) -d $(grep ^POSTGRES_DB .env|cut -d= -f2)"
```

Who is polling right now, with telemetry:

```bash
$PSQL -c "SELECT slave_name, num_workers, telem_state, ROUND((EXTRACT(EPOCH FROM NOW())*1000 - last_seen)/60000) AS min_ago
          FROM slave_seen ORDER BY last_seen DESC LIMIT 20;"
```

What each slave holds in flight:

```bash
$PSQL -c "SELECT 'root' AS kind, r.slave, j.challenge, COUNT(*) AS inflight, ROUND(AVG((EXTRACT(EPOCH FROM NOW())*1000 - r.start_time)/60000)) AS avg_min
          FROM root_batch r JOIN job j USING (benchmark_id) WHERE r.ready IS NULL AND r.slave IS NOT NULL GROUP BY 1,2,3
          UNION ALL
          SELECT 'proof', p.slave, j.challenge, COUNT(*), ROUND(AVG((EXTRACT(EPOCH FROM NOW())*1000 - p.start_time)/60000))
          FROM proofs_batch p JOIN job j USING (benchmark_id) WHERE p.ready IS NULL AND p.slave IS NOT NULL GROUP BY 1,2,3 ORDER BY 2,1,3;"
```

Unassigned root backlog per challenge:

```bash
$PSQL -c "SELECT j.challenge, COUNT(*) AS pending_roots, COUNT(DISTINCT j.benchmark_id) AS jobs
          FROM root_batch r JOIN job j USING (benchmark_id) WHERE r.ready IS NULL AND r.slave IS NULL AND j.stopped IS NULL GROUP BY 1 ORDER BY 2 DESC;"
```

Stranded jobs (what the autopilot counts):

```bash
$PSQL -c "SELECT j.challenge, j.algorithm, COUNT(DISTINCT j.benchmark_id) AS jobs,
                 ROUND(MIN((EXTRACT(EPOCH FROM NOW())*1000 - j.start_time)/60000)) AS youngest_min,
                 ROUND(MAX((EXTRACT(EPOCH FROM NOW())*1000 - j.start_time)/60000)) AS oldest_min
          FROM job j JOIN root_batch rb ON rb.benchmark_id = j.benchmark_id
          WHERE j.end_time IS NULL AND j.stopped IS NULL AND j.merkle_root_ready IS NULL AND rb.ready IS NULL AND rb.slave IS NULL
          GROUP BY 1,2 ORDER BY jobs DESC;"
```

Open jobs and their batch sizes:

```bash
$PSQL -c "SELECT challenge, batch_size, num_nonces, COUNT(*) FROM job WHERE stopped IS NULL AND end_time IS NULL GROUP BY 1,2,3 ORDER BY 1;"
```

Members with bad wallet addresses; members not seen for a week:

```bash
$PSQL -c "SELECT slave_name, wallet_address FROM pool_members WHERE wallet_address !~ '^0x[0-9a-f]{40}$';"
$PSQL -c "SELECT m.slave_name, m.trust_state, m.active, ROUND((EXTRACT(EPOCH FROM NOW())*1000 - COALESCE(s.last_seen,0))/86400000,1) AS days_ago
          FROM pool_members m LEFT JOIN slave_seen s USING (slave_name) ORDER BY s.last_seen NULLS FIRST LIMIT 20;"
```

Master 403s in the last 10 minutes, by slave:

```bash
docker compose logs --since 10m master 2>&1 | grep "Unregistered slave" | sed 's/.*slave //' | sort | uniq -c
```

---

## Admin CLI reference

`admin.py` reads `ADMIN_SECRET` from `.env` and talks to the pool manager through local nginx. Run it from the repo root.

```
python3 admin.py invite [N]                        create invite codes
python3 admin.py invites                           list invite codes
python3 admin.py add <wallet> [cpu|gpu]            add a member directly; prints slave .env block
python3 admin.py create-fleet <wallet> <label> [cpu|gpu|mixed] [--cpu N] [--gpu N]
python3 admin.py fleets                            list fleets
python3 admin.py members                           all members: name, wallet, type, active, trust_state, preflight
python3 admin.py activate <wallet|slave>
python3 admin.py deactivate <wallet|slave>
python3 admin.py clear-slave <slave>               release a slave's unfinished batches
python3 admin.py member-health <slave>             assignment health for one slave

python3 admin.py autopilot [--json]                health, scale gate + blockers, top slaves, pressure, recommendations
python3 admin.py hit-rate [--json]                 local quality vs TIG qualifier floor per track

python3 admin.py audit [--json]                    per-slave pass/fail/missing/open, backlog, gpu workers
python3 admin.py audit --failures                  failed audits: BAD nonce posted=X verifier=Y
python3 admin.py audit <id>                        one audit (--json includes leaf payloads)
python3 admin.py audit --benchmark <bid> [--nonce N] [--dump DIR] [--json]
                                                   who computed each batch, posted vs verifier, kept leaves;
                                                   --dump writes <nonce>.json and prints the tig-verifier command
python3 admin.py audit --benchmark <bid> --nonce N --fetch [--wait [SECS]] [--note "..."]
python3 admin.py audit --benchmark <bid> --nonces 12,57 --fetch --wait 900
                                                   pull archived leaves from the computing slave, merkle-check, verify

python3 admin.py coinbase [--round N | --all | --failures]
python3 admin.py member-earnings <wallet> [rounds]
python3 admin.py payout-shadow
python3 admin.py payout-revenue [--sample] [--blend 0.2] [--json]
python3 admin.py new-round                         reset contribution window after claiming the round on TIG

python3 admin.py compute-types [--apply]           validate/fix compute_type in algo_selection
python3 admin.py ai-optimizer [--json]             run the read-only AI analyst now
python3 admin.py ai-decisions [N]                  recent AI recommendations
```

Other tools: `tools/monitor_pool_health.py` (event monitor), `tools/scale_readiness.py`, `tools/security_audit.py`, `tools/show_last_workload_decision.py`, `tools/autopilot_sim/` (scenario simulator), `tools/test_*.py` (unit tests, run with `python3 tools/test_x.py`).

---

## Configuration reference

All in `.env`; `.env.example` documents every variable. Groups:

| Group | Variables | Notes |
|---|---|---|
| Core | `TIG_VERSION`, `POSTGRES_*`, `WEB_PORT`, `OPERATOR_PORT`, `MASTER_PORT`, `DB_PORT`, `BIND_ADDR`, `POOL_NAME`, `POOL_SERVER_IP`, `POOL_FEE`, `ADMIN_SECRET`, `OPERATOR_USER/PASSWORD`, `VERBOSE` | `TIG_VERSION` must equal the slaves' runtime tag |
| Payouts | `PAY_MODE`, `PAY_EFFORT_BLEND`, `PAY_GPU_POT_FRAC`, `REVENUE_SAMPLE_INTERVAL_S` | see [Payouts](#payouts-and-rounds) |
| Audit | `AUDIT_DIR`, `AUDIT_TRUSTED_SAMPLE_RATE`, `AUDIT_FAIL_QUARANTINE_THRESHOLD`, `AUDIT_MISSING_QUARANTINE_THRESHOLD`, `AUDIT_RETENTION_DAYS`, `AUDIT_FETCH_TTL_H`, `AUDIT_PROMOTE_*`, `AUDIT_WORKER_TOKENS`, `AUDIT_GPU_CHALLENGES`, `AUDIT_WORKER_CLAIM_TTL_S`, `AUDIT_UNHANDLED_TTL_H`, `AUDIT_SKIP_CHALLENGES`, `AUDIT_SKIP_SLAVE_REGEXES`, `AUDIT_MAX_ATTEMPTS` | c006 stays excluded; skip-slave only for archive-less operator dispatchers |
| Autopilot | `AUTOPILOT_MODE`, `AUTOPILOT_INTERVAL_S`, `AUTOPILOT_MAX_*`, `AUTOPILOT_*_STEP`, `AUTOPILOT_GPU_UNITS_PER_JOB`, `AUTOPILOT_GPU_JOB_SPARE`, `AUTOPILOT_STRANDED_*`, `AUTOPILOT_FUNNEL_*`, `AUTOPILOT_WORKLOAD_*`, `AUTOPILOT_MIN_BUNDLES_*`, `AUTOPILOT_WEIGHT_LOCK`, `HIT_RATE_WINDOW_MS` | `AUTOPILOT_MAX_CPU_SLAVE_CAP` is the ceiling for all CPU caps — never set it to 1 |
| Precommit | `PRECOMMIT_GOVERNOR_*`, `PRECOMMIT_HOLD_TTL_S`, `PRECOMMIT_IDLE_BURST`, `ADAPTIVE_CPU_BATCH_SIZE_*`, `IDLE_WINDOW_*` | how many new jobs get created |
| Assignment | `SLAVE_STICKY_*`, `SLAVE_ONLINE_MS`, `GET_BATCHES_*`, `SLAVE_DARK_OWNER_RECLAIM_MS`, `SLAVE_STUCK_SHED_*`, `SLAVE_ZOMBIE_*`, `SLAVE_OVERLOAD_SHED_*`, `SLAVE_PROOF_PRIORITY_*`, `SLAVE_SAMPLING_GAP_LOCK_MS`, `SLAVE_STRANDED_PROOF_STOP_*` | master dispatch behaviour |
| Capability / CPU tiers | `CAPABILITY_SCHEDULER_*`, `CAPABILITY_LIVE_TELEMETRY`, `CPU_CONCURRENT_REQUIRES_TELEMETRY`, `CPU_HEADROOM_RATIO`, `CPU_LOAD_OK_MULT`, `CPU_LOAD_SHED_*`, `CPU_MIN_FREE_RAM_GB`, `CPU_TIER_L_MAX`, `CPU_TIER_XL_MAX`, `CPU_SM_PACK_SEATS`, `CPU_TIER_ALLOW_XL_CAP_3` | see [How work is scheduled](#how-work-is-scheduled); `docs/public_cpu_member_capacity.md` |
| Compute type | `CPU_COMPUTE_TYPE`, `GPU_COMPUTE_TYPE`, `COMPUTE_TYPE_OVERRIDES` | TIG 0.0.7 requirement; `docs/tig_0_0_7_compute_type_rollout.md` |
| AI | `AI_OPTIMIZER_*`, `DEEPSEEK_*` | read-only |
| Housekeeping | `RETENTION_DAYS`, `OPS_METRICS_CACHE_S` | |

Changing `.env` requires recreating the affected container: `docker compose up -d pool_manager` (autopilot/audit API/payout vars), `docker compose up -d master` (dispatch/precommit vars), `docker compose up -d auditor` (auditor vars).

---

## API reference

All pool-manager endpoints are under `/api/`. Admin endpoints require the `X-Admin-Secret` header.

### Public

| Method | Endpoint | Description |
|---|---|---|
| GET | `/stats` | Pool overview (workers, benchmarks, slots) |
| GET | `/health` | Health indicators |
| GET | `/leaderboard` | Top contributors (24 h) |
| GET | `/member/{wallet}` | Member stats |
| GET | `/earnings`, `/member-earnings`, `/worker-earnings` | Earnings views used by the dashboard |
| GET | `/fleet/config` | Fleet install config (token-authenticated) |
| POST | `/register` | Register with invite code |
| POST | `/slave/preflight` | Slave preflight report |

### Audit workers (token in body/header, see `gpu-auditor/`)

| Method | Endpoint | Description |
|---|---|---|
| POST | `/audit-worker/claim` | Claim pending GPU-challenge audits (`FOR UPDATE SKIP LOCKED`, TTL `AUDIT_WORKER_CLAIM_TTL_S`) |
| POST | `/audit-worker/verdict/{audit_id}` | Post `passed`/`failed`/`error` with per-nonce results |

### Admin

| Method | Endpoint | Description |
|---|---|---|
| POST/GET | `/admin/invite`, `/admin/invites` | Create / list invite codes |
| POST/GET | `/admin/members` | Add / list members |
| DELETE | `/admin/members/{wallet}` | Remove a member's rows |
| POST | `/admin/members/{id}/activate`, `/deactivate` | Toggle a member or slave |
| POST/GET | `/admin/fleets` | Create / list fleets |
| POST | `/admin/slaves/{slave}/clear` | Release unfinished batches |
| GET | `/admin/slaves/{slave}/health` | Assignment health |
| GET | `/admin/autopilot/report` | Autopilot report |
| GET | `/admin/ops/metrics` | Ops dashboard metrics (cached `OPS_METRICS_CACHE_S`) |
| GET | `/admin/ops/hit-rate` | Quality vs qualifier floor |
| GET | `/admin/ops/audit` | Audit report: totals, per-slave, backlog, gpu workers, recent failures |
| GET | `/admin/ops/audit/{id}` | One audit with kept leaves |
| GET | `/admin/ops/audit/benchmark/{bid}?nonce=N&leaves=true` | Per-batch audit picture for one benchmark |
| POST | `/admin/ops/audit/fetch` | `{benchmark_id, nonces[], requested_by}` → fetch rows |
| GET | `/admin/coinbase-history`, `/admin/member-earnings` | Payout ledger |
| GET | `/admin/payout-shadow`, `/admin/payout-revenue`; POST `/admin/payout-revenue/sample` | Payout comparisons |
| POST/GET | `/admin/ai-optimizer/run`, `/admin/ai-optimizer/decisions` | AI co-pilot |
| POST | `/admin/new-round` | Reset contribution window |

### Master (slave-facing, via nginx port 80 or `MASTER_PORT`)

`GET /get-batches`, `POST /submit-batch-root/{batch_id}`, `POST /submit-batch-proofs/{batch_id}`, `POST /submit-batch-error/{batch_id}`, `POST /submit-batch-audit/{batch_id}`. Operator-only (basic auth on `OPERATOR_PORT`, or `127.0.0.1:3336` on the host): `/get-config`, `/update-config`, `/get-jobs`, `/get-latest-data`, `/get-batch-data`, `/stop`.

---

## Codebase overview

| Path | Purpose |
|---|---|
| `docker-compose.yml` | All services; CPU runtime containers for the auditor |
| `postgres/init.sql` | Master + pool schema (fresh installs; services also `ALTER … IF NOT EXISTS` on start) |
| `nginx/nginx.conf` | `/`, `/api/`, slave endpoints, `/benchmarker/` with basic auth, 10 MB body limit |
| `master/slave_manager.py` | Slave auth, get-batches assignment, roots/proofs/audit endpoints |
| `master/batch_audit.py` | Audit nonce sampling, leaf validation, `batch_audit` schema |
| `master/precommit_manager.py` | Precommit selection, governor, create gate |
| `master/capability_scheduler.py`, `cpu_tier_caps.py`, `proof_affinity.py`, `assign_views.py`, `idle_tracker.py` | Scheduling policy pieces |
| `pool_manager/main.py` | FastAPI app + background loops (tracker, coinbase, autopilot, retention) |
| `pool_manager/pool/routes.py` | All HTTP endpoints |
| `pool_manager/pool/autopilot.py` | Capacity/workload tuning, blockers, stranded detection |
| `pool_manager/pool/audit_worker.py`, `audit_report.py` | GPU worker claim/verdict API; audit reports |
| `pool_manager/pool/coinbase.py`, `tracker.py` | Payout allocation and contribution snapshots |
| `pool_manager/pool/ai_optimizer.py` | Read-only AI advisor |
| `auditor/main.py`, `auditor/audit_core.py` | CPU verifier loop, strikes/quarantine/promotion, retention |
| `gpu-auditor/` | Remote GPU verifier worker (own compose) |
| `pool_website/` | `index.html`, `dashboard.html`, `register.html`, `ops.html`, `static/` (fleet install script) |
| `admin.py` | Operator CLI |
| `configure_innopool.py` | Migrate a tig-master config into the pool |
| `tools/` | Tests, monitors, simulator, security audit |
| `docs/` | `public_cpu_member_capacity.md`, `tig_0_0_7_compute_type_rollout.md`, `ai_pool_operator_context.md`, incident write-ups |

---

## Data retention

- **Slaves** keep every leaf of every batch for `AUDIT_TTL` (14 days).
- **Pool manager** runs an hourly sweep deleting job/batch rows and autopilot/AI decision logs older than `RETENTION_DAYS` (14). Without it `batch_data`/`root_batch` grow ~1 GB/day.
- **Auditor** prunes passed-audit leaves after `AUDIT_RETENTION_DAYS`; failed audits and their leaves are kept forever.
- Never trimmed: `pool_members`, `pool_fleets`, `pool_contributions`, `pool_coinbase_history`, failed `batch_audit`.
- Fetching an old nonce needs the job within `RETENTION_DAYS` **and** the slave still holding its archive — after 14 days neither side can produce it.

---

## Notes

- The pool operator is the on-chain benchmarker. Members trust you to call `/set-coinbase` proportionally; the code is open so they can verify it does.
- Fleet labels are cosmetic; workers are identified by fleet token hash, fixed at registration.
- The benchmarker UI must never be public. Nginx restricts `/benchmarker/` to `OPERATOR_USER`/`OPERATOR_PASSWORD`; bind container port 7777 to localhost with `BIND_ADDR=127.0.0.1` or firewall it.
- The audit checks solution validity and quality. It does not recompute fuel consumption or the runtime signature the protocol's own re-execution checks.
