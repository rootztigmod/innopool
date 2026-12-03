# InnoPool GPU audit worker

Re-scores sampled GPU-challenge leaves (`vector_search` c004, `hypergraph`
c005) with `tig-verifier` on a box that has an NVIDIA GPU. The pool VPS has no
GPU, so without this the GPU audits it collects are stored but never checked.

The worker only polls the pool over HTTPS. Nothing listens on the audit box.
It never runs `tig-runtime` and never re-solves a nonce — verifier only.

## How it fits

```
slave (pool-gpu-*) ──leaves──▶ master ──▶ batch_audit (status=pending)
                                             │
VPS auditor: CPU challenges only ◀───────────┤ challenge IN (satisfiability, ...)
                                             │
this worker: POST /api/audit-worker/claim ◀──┘ challenge IN AUDIT_GPU_CHALLENGES
             docker exec <challenge> tig-verifier ... --ptx <algo>.ptx
             POST /api/audit-worker/verdict/<id>  → passed | failed | error
                                             │
VPS auditor strikes / quarantine / promotion ◀┘ (same table, same rules)
```

A GPU verdict has exactly the same consequences as a CPU one: a `failed`
audit is a strike, enough strikes quarantine the slave, and clean audits
count toward probation → trusted promotion. GPU-only members could never be
promoted before because all their audits were `skipped`.

## Why not neuralnet_optimizer (c006)

Its verifier is not deterministic across GPU architectures (known TIG issue):
the same leaf can legitimately re-score differently on a different card. A
remote re-check would quarantine honest members. The pool refuses to hand
c006 rows to workers (`AUDIT_GPU_CHALLENGES` on the VPS) and this stack does
not start a c006 runtime container. Those audits are closed as `skipped`
after `AUDIT_UNHANDLED_TTL_H` (72 h) with their leaves kept as evidence.

## Requirements on the audit box

- Linux: Docker Engine + Compose v2, NVIDIA driver, [NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html)
- Windows: Docker Desktop with the WSL 2 backend and a current NVIDIA Windows driver (no Linux driver or toolkit needed inside WSL)
- Either way this must print your card before you go further:
  `docker run --rm --gpus all nvidia/cuda:12.4.1-base-ubuntu22.04 nvidia-smi`
- Outbound HTTPS to the pool and to TIG's algorithm download host

## Pool side (VPS, once)

```bash
cd ~/tig-pool
TOKEN=$(openssl rand -hex 24); echo "$TOKEN"
echo "AUDIT_WORKER_TOKENS=work-gpu:$TOKEN" >> .env
# optional, default already vector_search,hypergraph:
# echo "AUDIT_GPU_CHALLENGES=vector_search,hypergraph" >> .env
docker compose up -d --build pool_manager auditor master
```

Several workers: `AUDIT_WORKER_TOKENS=work-gpu:tok1,home-gpu:tok2`.

## Audit box

```bash
git clone <tig-pool repo> && cd tig-pool/gpu-auditor
cp .env.example .env
# set AUDIT_WORKER_NAME=work-gpu and AUDIT_WORKER_TOKEN=<the token>
# TIG_VERSION must match the pool's slaves (0.0.8)
docker compose up -d --build
docker compose logs -f gpu_auditor
```

Healthy start looks like:

```
gpu-auditor work-gpu start: pool=https://pool.example.com/api challenges=vector_search,hypergraph gpu=auto
vector_search sees: GPU 0: NVIDIA RTX ...
hypergraph sees: GPU 0: NVIDIA RTX ...
claimed 2 audit(s): #1234 vector_search/optimax_gpu, #1235 hypergraph/...
audit #1234 <benchmark>_3 slave=pool-gpu-... vector_search -> passed (3 leaves, 4.2s)
```

## Checking from the VPS

```bash
python3 admin.py audit            # "gpu audit" block: worker last_claim, verified_24h, per-challenge backlog
python3 admin.py audit <id>       # one row; verified_by shows which worker judged it
```

## Version bumps

When the pool moves runtimes (e.g. 0.0.7 → 0.0.8 on Mon 28 Sep after the TIG
restart), do the same here **at the same time**:

```bash
sed -i 's/^TIG_VERSION=.*/TIG_VERSION=0.0.8/' .env && docker compose pull && docker compose up -d
```

Leaves produced under the old runtime that are still pending would then fail
verification and count as strikes against honest members. Safe order: stop
this worker (`docker compose stop gpu_auditor`) just before the pool bumps,
bump the pool and its slaves, then bump `TIG_VERSION` here and start the
worker again once the slaves are producing 0.0.8 leaves. Anything still
pending from before is worth a glance in `admin.py audit --failures` before
trusting a quarantine that lands in the first hour.

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `AUDIT_WORKER_NAME` / `AUDIT_WORKER_TOKEN` | — | identity; must match `AUDIT_WORKER_TOKENS` on the pool |
| `POOL_API_URL` | `https://pool.example.com/api` | pool_manager base URL |
| `TIG_VERSION` | `0.0.8` | runtime image tag; equal to the pool's slaves |
| `AUDIT_CHALLENGES` | `vector_search,hypergraph` | what this box offers; pool intersects with its own allowlist |
| `AUDIT_POLL_INTERVAL_S` | `10` | idle poll interval |
| `AUDIT_CLAIM_LIMIT` | `4` | rows per claim |
| `AUDIT_VERIFIER_TIMEOUT_S` | `600` | per-leaf verifier timeout |
| `GPU_DEVICE` | auto | pin `--gpu N` |
| `NVIDIA_VISIBLE_DEVICES` | `all` | which cards the runtime containers see |
| `AUDIT_DATA_DIR` | `./data` | scratch leaves + algorithm PTX cache |
