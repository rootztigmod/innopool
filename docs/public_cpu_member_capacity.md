# Public CPU member capacity (large machines)

InnoPool keeps a **fleet-safe default of 1 concurrent batch** for public
S/M `pool-cpu-*` members (32-thread 32-thread box-class). L/XL boxes scale from live
`NUM_WORKERS`: one job per 32 workers, capped at 3 (L) / 6 (XL). An EPYC
9654 with 153 workers gets 4 jobs; a 7950X stays at 1. `num_bundles` is
unchanged.

## Why core count alone is not enough

Stock TIG slaves often set `NUM_WORKERS ≈ nproc`. A 96-thread box running one
batch already saturates the machine. Giving it `cap=2` recreates the 32-thread box
overload failure mode.

## Optional telemetry (earn concurrent=2 on L/XL)

Send optional fields on `GET /get-batches` (query params or headers). Stock
slaves that omit them keep `cap=1`.

| Field | Meaning |
|---|---|
| `cores` | Logical CPUs |
| `num_workers` | Active `NUM_WORKERS` |
| `load_1m` | 1-minute load average |
| `free_ram_gb` | Available RAM |
| `ram_gb` | Total RAM (optional) |
| `state` | `idle` / `downloading` / `running` / `submitting` (custom slave) |
| `active_batches` / `pending_batches` | Local queue depths (custom slave) |
| `last_idle_ms` | Idle gap / current idle age (custom slave) |
| `slave_version` | e.g. `innopool-slave/0.1.0` (custom slave) |

Headers: `X-InnoPool-Cores`, `X-InnoPool-Num-Workers`, `X-InnoPool-Load-1m`,
`X-InnoPool-Free-Ram-Gb`, plus `X-InnoPool-State`, `X-InnoPool-Active-Batches`,
`X-InnoPool-Pending-Batches`, `X-InnoPool-Last-Idle-Ms`, `X-InnoPool-Slave-Version`.

Runtime (v1.5) fields drive load-shed gating: high `load_1m` hard-sheds while
`active_batches > 0` / working `state` (timer not reset every poll). Idle with
load still hot gets a short cool-off (`CPU_LOAD_SHED_IDLE_COOL_MS`); after
`CPU_LOAD_SHED_IDLE_MAX_MS` escape and allow work even if load is still hot;
clear immediately when load drops. Low `free_ram_gb` still sheds when idle.

**Headroom rule:** `cores / num_workers >= 1.25` (~80% workers) and
`load_1m <= cores * 0.85`. Then L/XL may earn concurrent **2**. While a slave is
**working**, load spikes (`load_1m > cores * 1.25`) or `free_ram_gb < 4` force
concurrent **0** for a cooldown — including fleet/32-thread box boxes already at cap 1.

## Member recommendations

- Leave ~10–20% CPU headroom in `NUM_WORKERS` (e.g. 80 on a 96-thread box).
- Report telemetry if you want the master to consider concurrent > 1.
- Do not expect name tricks alone to raise caps; evidence is required.
