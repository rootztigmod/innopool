#!/usr/bin/env python3
"""A CUDA driver fault releases the batch. It must not stop the benchmark."""

from __future__ import annotations

import ast
import pathlib

CUDA = (
    "batch 3875f6f8a5be299290f3e1b98afe4402_3, nonce 48, runtime error: "
    "failed with exit code 84: Runtime Error: DriverError(CUDA_ERROR_UNKNOWN, "
    '"unknown error")'
)


def _load():
    path = pathlib.Path(__file__).resolve().parents[1] / "master" / "slave_manager.py"
    source = path.read_text(encoding="utf-8")
    module = ast.parse(source)
    names = {"_is_cuda_driver_error", "_batch_failure_stops_benchmark"}
    keep = [
        node
        for node in module.body
        if isinstance(node, ast.FunctionDef) and node.name in names
    ]
    if len(keep) != 2:
        raise RuntimeError("cuda helpers not found")
    ns = {}
    exec(compile(ast.Module(body=keep, type_ignores=[]), str(path), "exec"), ns, ns)
    return ns["_batch_failure_stops_benchmark"]


def main() -> int:
    stops = _load()
    cases = [
        (
            stops(CUDA, 3, 3) is False,
            "CUDA fault at the attempt cap does not stop the benchmark",
        ),
        (
            stops(CUDA, 1, 3) is False,
            "CUDA fault under the cap does not stop the benchmark",
        ),
        (
            stops("batch x, nonce 1, runtime error: failed with exit code 1", 3, 3)
            is True,
            "a non-CUDA failure at the cap still stops the benchmark",
        ),
        (
            stops("batch x, nonce 1, runtime error: failed with exit code 1", 2, 3)
            is False,
            "a non-CUDA failure under the cap is retried",
        ),
    ]
    failed = False
    for ok, label in cases:
        print(("PASS " if ok else "FAIL ") + label)
        failed = failed or not ok
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
