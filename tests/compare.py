"""Check parsing and error precedence with a full single-slot directory."""

import ipaddress
import random
import re
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from support import OTHER, Server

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


def main():
    counts = Counter()
    with ExitStack() as stack:
        servers = {}
        for language in LANGUAGES:
            binary = ROOT / "build" / f"{language}-server"
            server = stack.enter_context(Server(binary=binary, limit=1))
            if not server.request("CLAIM lock 192.0.2.3 1 3600000").startswith(
                b"OK LEASE "
            ):
                raise AssertionError(
                    f"{language} failed to establish the initial lease"
                )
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
