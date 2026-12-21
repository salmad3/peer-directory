"""Check whether concurrent replies admit a legal order for one listing."""

import re
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from itertools import combinations, permutations
from time import monotonic_ns

from support import OTHER, TOKEN, Server

ORIGINAL = 7010


@dataclass(frozen=True)
class Call:
    action: str
    start: int
    end: int
    reply: bytes = field(repr=False)
    port: int | None = None


def matches_lookup(port, reply):
    if port is None:
        return reply == b"ERR MISSING\n"
    match = re.fullmatch(rb"OK AT 127\.0\.0\.1 %d ([1-9][0-9]{0,4})\n" % port, reply)
    return match is not None and int(match[1]) <= 60_000


def linearizable(calls, final):
    # Distinct ports identify generations. Renewals and drops use the original ID.
    for order in permutations(calls):
        if any(a.start > b.end for a, b in combinations(order, 2)):
            continue  # A completed call must precede any call started later.
        live = ORIGINAL
        for call in order:
            if call.action == "lookup":
                if not matches_lookup(live, call.reply):
                    break
                continue
            if call.action == "claim":
                if live is None:
                    if not re.fullmatch(rb"OK LEASE [0-9a-f]{32}\n", call.reply):
                        break
                    live = call.port
                    continue
                expected = b"ERR TAKEN\n"
            elif live is None:
                expected = b"ERR MISSING\n"
            elif live != ORIGINAL or call.action == "foreign drop":
                expected = b"ERR STALE\n"
            else:
                expected = b"OK\n"
                if call.action == "drop":
                    live = None
            if call.reply != expected:
                break
        else:
            if matches_lookup(live, final):
                return True
    return False


class HandoffTests(unittest.TestCase):
    def test_only_an_overlapping_read_can_see_the_withdrawn_port(self):
        drop = Call("drop", 1, 3, b"OK\n")
        prior = b"OK AT 127.0.0.1 7010 59000\n"
        missing = b"ERR MISSING\n"
        self.assertTrue(linearizable([drop, Call("lookup", 2, 5, prior)], missing))
        self.assertFalse(linearizable([drop, Call("lookup", 4, 5, prior)], missing))

    def test_concurrent_handoffs(self):
        with Server(limit=1) as server, ThreadPoolExecutor(max_workers=6) as pool:
            for trial in range(24):
                with self.subTest(trial=trial):
                    self.race(server, pool)

    def race(self, server, pool):
        initial = server.request(f"CLAIM peer 127.0.0.1 {ORIGINAL} 60000")
        match = re.fullmatch(rb"OK LEASE ([0-9a-f]{32})\n", initial)
        self.assertIsNotNone(match)
        old = match[1].decode()
        jobs = [
            ("drop", TOKEN, f"DROP peer {old}", None),
            ("renew", TOKEN, f"RENEW peer {old} 60000", None),
            ("foreign drop", OTHER, f"DROP peer {old}", None),
            ("lookup", OTHER, "LOOKUP peer", None),
            ("claim", TOKEN, "CLAIM peer 127.0.0.1 7011 60000", 7011),
            ("claim", OTHER, "CLAIM peer 127.0.0.1 7012 60000", 7012),
        ]
        gate = threading.Barrier(len(jobs), timeout=5)

        def run(job):
            action, token, command, port = job
            gate.wait()
            start = monotonic_ns()
            reply = server.request(command, token=token)
            return Call(action, start, monotonic_ns(), reply, port)

        calls = list(pool.map(run, jobs))
        self.assertTrue(
            linearizable(calls, server.request("LOOKUP peer")),
            "no legal order explains the replies and final listing",
        )
        # If both claims lost, the drop left the slot empty. Otherwise only
        # the winning principal and its new ID can release it for the next round.
        for call, (_, token, _, _) in zip(calls, jobs, strict=True):
            if call.action == "claim" and call.reply.startswith(b"OK LEASE "):
                new = call.reply.split()[2].decode()
                self.assertTrue(new != old, "reused lease ID")
                self.assertTrue(
                    server.request(f"DROP peer {old}") == b"ERR STALE\n",
                    "the directory failed to reject a stale withdrawal",
                )
                self.assertTrue(
                    server.request(f"DROP peer {new}", token=token) == b"OK\n",
                    "the winning publisher could not withdraw the listing",
                )
