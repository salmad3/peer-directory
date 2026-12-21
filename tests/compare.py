"""Check parsing and error precedence with a full single-slot directory."""

import ipaddress
import random
import re
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from support import NEIGHBOR, OTHER, Server

ROOT = Path(__file__).resolve().parents[1]
LANGUAGES = ("c", "go", "rust")


def cases():
    rng = random.Random(51015)
    for _ in range(1500):
        key = rng.choice(
            ["lock", "other", "a" * 64, "a" * 65, "hello.world", "-", "w0z", "-1", ""]
        )
        ip = rng.choice(
            [
                "192.0.2.1",
                "0.0.0.0",
                "1.2.3.04",
                "1.2.3.256",
                "+1.2.3.4",
                "::ffff:1.2.3.4",
                "256.0.0.0",
                "255.255.255.255",
            ]
        )
        port = rng.choice(
            ["1", "0", "65535", "65536", "01", "+1", "-1", "80", "1" * 40]
        )
        ttl = rng.choice(
            ["100", "99", "3600000", "3600001", "1_000", "-100", "0100", "10000"]
        )
        lease = rng.choice(["f" * 32, "a" * 31, "b" * 33, "G" * 32, "0" * 32])
        yield rng.choice(
            [
                f"CLAIM {key} {ip} {port} {ttl}",
                f"CLAIM {key} {ip} 1 100",
                f"CLAIM {key} 127.0.0.1 {port} 100",
                f"RENEW {key} {lease} {ttl}",
                f"DROP {key} {lease}",
            ]
        )


def number(s, low, high):
    return s.isdecimal() and str(int(s)) == s and low <= int(s) <= high


def oracle(command):
    # The tenant's only slot belongs to a different principal and never
    # changes during the run. Even a valid request should be rejected.
    op, key, *fields = command.split(" ")
    if not re.fullmatch(r"[a-z0-9_-]{1,64}", key):
        return "BAD"
    if op == "CLAIM":
        ip, port, ttl = fields
        try:
            if str(ipaddress.IPv4Address(ip)) != ip:
                return "BAD"
        except ValueError:
            return "BAD"
        if not number(port, 1, 65535) or not number(ttl, 100, 3_600_000):
            return "BAD"
        return "TAKEN" if key == "lock" else "FULL"
    if not re.fullmatch("[a-f0-9]{32}", fields[0]):
        return "BAD"
    if op == "RENEW" and not number(fields[1], 100, 3_600_000):
        return "BAD"
    return "STALE" if key == "lock" else "MISSING"


def check_handoffs(server):
    """Compare normalized outcomes. ID values and clocks are process-local."""
    prior = None
    for generation in range(32):
        port = 8000 + generation
        result = server.request(f"CLAIM mobile 192.0.2.1 {port} 60000")
        match = re.fullmatch(rb"OK LEASE ([0-9a-f]{32})\n", result)
        if not match:
            raise AssertionError("failed to acquire a fresh lease")
        current = match[1].decode()
        if prior is not None:
            if (
                prior == current
                or server.request(f"DROP mobile {prior}") != b"ERR STALE\n"
            ):
                raise AssertionError("old lease affected a new owner")
        if server.request("LOOKUP mobile", token=NEIGHBOR) != b"ERR MISSING\n":
            raise AssertionError("listing reached a different tenant")
        if server.request(f"RENEW mobile {current} 30000") != b"OK\n":
            raise AssertionError("owner renewal rejected")
        lookup = server.request("LOOKUP mobile", token=OTHER)
        reply = re.fullmatch(rb"OK AT 192\.0\.2\.1 %d ([1-9][0-9]*)\n" % port, lookup)
        if not reply or int(reply[1]) > 30000:
            raise AssertionError("lookup disagreed with renewed generation")
        if server.request(f"DROP mobile {current}") != b"OK\n":
            raise AssertionError("owner withdrawal rejected")
        if server.request("LOOKUP mobile") != b"ERR MISSING\n":
            raise AssertionError("withdrawn listing still visible")
        prior = current


def main():
    counts = Counter()
    with ExitStack() as stack:
        servers = {}
        for language in LANGUAGES:
            binary = ROOT / "build" / f"{language}-server"
            server = stack.enter_context(Server(binary=binary, limit=1))
            check_handoffs(server)
            if not server.request("CLAIM lock 192.0.2.3 1 3600000").startswith(
                b"OK LEASE "
            ):
                raise AssertionError(
                    f"{language} failed to establish the initial lease"
                )
            for malformed in (
                "LOOKUP",
                "LOOKUP lock extra",
                "CLAIM lock",
                "RENEW lock",
                "DROP lock",
            ):
                if server.request(malformed, token=OTHER) != b"ERR BAD\n":
                    raise AssertionError(f"{language} accepted a malformed request")
            servers[language] = server
        for command in cases():
            expected = oracle(command)
            for language, server in servers.items():
                result = server.request(command, token=OTHER)
                if result != f"ERR {expected}\n".encode("ascii"):
                    raise AssertionError((language, command, expected, result))
            counts[expected] += 1
        for language, server in servers.items():
            if not server.request("LOOKUP lock").startswith(b"OK AT 192.0.2.3 1 "):
                raise AssertionError(f"{language} lost the original lease")
    if set(counts) != {"STALE", "MISSING", "TAKEN", "FULL", "BAD"}:
        raise AssertionError("incomplete error coverage")
    print(f"C, Go and Rust matched the reference on {sum(counts.values())} requests")
    print(" ".join(f"{key}={n}" for key, n in sorted(counts.items())))


if __name__ == "__main__":
    main()
