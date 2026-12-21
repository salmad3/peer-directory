"""Exercise a lease handoff under concurrent traffic from other tenants."""

import re
import time

SCHEMA = "directory"
MAX_PER_TENANT = None  # Each completed handoff withdraws the successor.
UNIT = "verified_handoffs"
MAX_REPLY = 513


def workflow(call, run_id, index):
    name = f"fleet-{run_id}-{index}"
    address = f"192.0.2.{index % 254 + 1}"
    port = 10000 + index % 40000

    def claim(step, number):
        reply = call(step, f"CLAIM {name} {address} {number} 60000")
        lease = re.fullmatch(rb"OK LEASE ([a-f0-9]{32})\n", reply)
        if not lease:
            raise ValueError("invalid lease reply")
        return lease[1].decode("ascii")

    def lookup(step, number, lifetime, start):
        reply = call(step, f"LOOKUP {name}")
        expected = f"OK AT {address} {number} ".encode("ascii")
        remaining = reply.removeprefix(expected)
        elapsed_ms = (time.monotonic_ns() - start) // 1_000_000 + 1
        if (
            not reply.startswith(expected)
            or not re.fullmatch(rb"[1-9][0-9]{0,4}\n", remaining)
            or not lifetime - elapsed_ms <= int(remaining) <= lifetime
        ):
            raise ValueError("wrong endpoint or lifetime")

    initial = claim("claim", port)
    call("isolation", f"LOOKUP {name}", "ERR MISSING", neighbor=True)
    call("foreign_drop", f"DROP {name} {initial}", "ERR MISSING", neighbor=True)
    renewed = time.monotonic_ns()
    call("renew", f"RENEW {name} {initial} 30000", "OK")
    lookup("renewed_lookup", port, 30000, renewed)
    call("withdraw", f"DROP {name} {initial}", "OK")
    replaced = time.monotonic_ns()
    successor = claim("replace", port + 1)
    if successor == initial:
        raise ValueError("reused lease identifier")
    call("stale_drop", f"DROP {name} {initial}", "ERR STALE")
    lookup("successor_lookup", port + 1, 60000, replaced)
    call("drop", f"DROP {name} {successor}", "OK")
    call("absent", f"LOOKUP {name}", "ERR MISSING")
    return 1
