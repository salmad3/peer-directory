"""Observe one sparse tenant while another tenant rotates endpoint leases."""

import json
import math
import os
import platform
import random
import re
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import perf_counter_ns, sleep

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
from support import NEIGHBOR, TOKEN, Server  # noqa: E402

LIMIT = 4096
WINDOWS = 16
ACTIVE = 64
SEED = 4031
TTL = 3_600_000
SHORT_TTL = 250


def summary(samples):
    values = sorted(samples)
    return {
        "count": len(values),
        "latency_ms": {
            name: round(values[math.ceil(len(values) * p) - 1] / 1e6, 4)
            for name, p in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99), ("max", 1))
        },
    }


def send(server, command, token=TOKEN, samples=None):
    start = perf_counter_ns()
    result = server.request(command, token=token)
    elapsed = perf_counter_ns() - start
    if samples is not None:
        samples.append(elapsed)
    return result


def claim(server, key, port=7001, token=TOKEN, samples=None):
    result = send(server, f"CLAIM {key} 192.0.2.1 {port} {TTL}", token, samples)
    if not re.fullmatch(rb"OK LEASE [0-9a-f]{32}\n", result):
        raise AssertionError(("claim", key, result))
    return result.split()[2].decode()


def expect(result, expected):
    if result != expected:
        raise AssertionError((result, expected))


def probe(server, name, samples):
    result = send(server, f"LOOKUP {name}", NEIGHBOR, samples)
    if not re.fullmatch(rb"OK AT 192\.0\.2\.1 9001 [1-9][0-9]*\n", result):
        raise AssertionError(("sparse tenant endpoint", result))


def measure(server, keys, leases):
    # Two writers own disjoint sets. Each window starts together and issues
    # exactly as many calls per writer as the sparse tenant makes reads.
    barrier = threading.Barrier(3, timeout=15)

    def reader():
        samples = []
        for _ in range(WINDOWS):
            barrier.wait()
            for _ in range(ACTIVE):
                probe(server, keys[0], samples)
        return samples

    def writer(lane):
        drops, claims = [], []
        for _ in range(WINDOWS):
            barrier.wait()
            for i in range(lane, ACTIVE, 2):
                key = keys[i]
                expect(send(server, f"DROP {key} {leases[i]}", samples=drops), b"OK\n")
                leases[i] = claim(server, key, samples=claims)
        return drops, claims

    with ThreadPoolExecutor(3) as pool:
        sparse = pool.submit(reader)
        writers = [pool.submit(writer, lane) for lane in range(2)]
        elapsed = sparse.result()
        a, b = [worker.result() for worker in writers]
    return {
        "sparse_lookup": summary(elapsed),
        "hot_drop": summary(a[0] + b[0]),
        "hot_claim": summary(a[1] + b[1]),
    }


def check_full(server):
    expect(send(server, f"CLAIM spare 192.0.2.1 7001 {TTL}"), b"ERR FULL\n")


def reclaim(server, keys, leases):
    check_full(server)
    for key, generation in zip(keys, leases, strict=True):
        expect(send(server, f"RENEW {key} {generation} {SHORT_TTL}"), b"OK\n")
    # Only start replacements after even the last renewal has expired.
    sleep(SHORT_TTL / 1000 + 0.1)
    samples = []
    for key in keys:
        claim(server, "new-" + key, samples=samples)
    check_full(server)
    for key in keys:
        expect(send(server, f"LOOKUP {key}"), b"ERR MISSING\n")
        result = send(server, f"LOOKUP new-{key}")
        if not re.fullmatch(rb"OK AT 192\.0\.2\.1 7001 [1-9][0-9]*\n", result):
            raise AssertionError(("refill", key, result))
    probe(server, keys[0], [])
    return {
        "first_claim_ms": round(samples[0] / 1e6, 4),
        "remaining_claims": summary(samples[1:]),
        "expired_names_absent": len(keys),
        "new_names_found": len(keys),
    }


def run(language, keys):
    binary = ROOT / "build" / f"{language}-server"
    with Server(binary=binary, limit=LIMIT) as s:
        claim(s, keys[0], port=9001, token=NEIGHBOR)
        leases = [claim(s, key) for key in keys[:ACTIVE]]
        quiet = []
        for _ in range(WINDOWS * ACTIVE):
            probe(s, keys[0], quiet)
        small = measure(s, keys, leases)
        leases.extend(claim(s, key) for key in keys[ACTIVE:])
        check_full(s)
        full = measure(s, keys, leases)
        refill = reclaim(s, keys, leases)
    return {
        "sparse_alone": summary(quiet),
        "small": small,
        "full": full,
        "refill": refill,
    }


def repeat(keys):
    order = ("c", "go", "rust")
    for _ in range(len(order)):
        yield {language: run(language, keys) for language in order}
        order = order[1:] + order[:1]


def main():
    values = random.Random(SEED).sample(range(1 << 31), LIMIT)
    keys = [f"p{v:08x}" for v in values]
    result = {
        "system": platform.system(),
        "architecture": platform.machine(),
        "logical_cpus": os.cpu_count(),
        "limit": LIMIT,
        "rotating_keys": ACTIVE,
        "windows": WINDOWS,
        "seed": SEED,
        "short_ttl_ms": SHORT_TTL,
        "runs": list(repeat(keys)),
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
