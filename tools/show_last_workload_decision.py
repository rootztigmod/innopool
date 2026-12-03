#!/usr/bin/env python3
"""Pretty-print the latest autopilot workload_controller decision from Postgres."""

from __future__ import annotations

import json
import os
import sys

import psycopg2
import psycopg2.extras


def main() -> int:
    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
    )
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        """
        SELECT id, mode, generated_at_ms, clean_windows, healthy, applied,
               reason, changes
        FROM autopilot_decisions
        WHERE reason IN (
            'workload_safety_adjustment',
            'drain_root_backlog_max_concurrent'
        )
           OR changes ? 'workload_controller'
        ORDER BY id DESC
        LIMIT 1
        """
    )
    row = cur.fetchone()
    if not row:
        cur.execute(
            """
            SELECT id, mode, generated_at_ms, clean_windows, healthy, applied,
                   reason, changes
            FROM autopilot_decisions
            ORDER BY id DESC
            LIMIT 1
            """
        )
        row = cur.fetchone()
    if not row:
        print("No autopilot_decisions rows found")
        return 1

    changes = row["changes"]
    if isinstance(changes, str):
        changes = json.loads(changes)

    print(
        f"id={row['id']} reason={row['reason']} applied={row['applied']} "
        f"healthy={row['healthy']} clean_windows={row['clean_windows']}"
    )
    wc = (changes or {}).get("workload_controller")
    if not wc:
        print("No workload_controller in changes; full changes:")
        print(json.dumps(changes, indent=2)[:8000])
        return 0

    print("\n=== workload_controller summary ===")
    for key in ("action", "algorithm_id", "track", "reasons"):
        if key in wc:
            print(f"{key}: {wc.get(key)}")

    field_changes = wc.get("changes") or {}
    if field_changes:
        print("\n=== field deltas ===")
        for field, delta in field_changes.items():
            if isinstance(delta, dict) and {"current", "next"} <= set(delta):
                print(
                    f"{field}: {delta.get('current')!r} -> {delta.get('next')!r} "
                    f"(target={delta.get('target')!r})"
                )
            else:
                print(f"{field}: {delta!r}")
    else:
        current = wc.get("current") or {}
        proposed = wc.get("target") or wc.get("proposed") or {}
        if current or proposed:
            print("\n=== field deltas ===")
            for key in sorted(set(current) | set(proposed)):
                before = current.get(key)
                after = proposed.get(key)
                if before != after:
                    print(f"{key}: {before!r} -> {after!r}")

    if wc.get("observed"):
        print("\n=== observed ===")
        print(json.dumps(wc.get("observed"), indent=2)[:4000])

    print("\n=== full workload_controller ===")
    print(json.dumps(wc, indent=2)[:12000])
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyError as exc:
        print(f"Missing env var: {exc}", file=sys.stderr)
        raise SystemExit(2)
