"""Check every server through its public socket, including competing writers."""

import random
import socket
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from support import NEIGHBOR, OTHER, TOKEN, Server


class DirectoryTests(unittest.TestCase):
    def claim(self, server, key, port=5123, ttl=60_000, token=TOKEN, ip="127.0.0.1"):
        result = server.request(f"CLAIM {key} {ip} {port} {ttl}", token=token)
        self.assertRegex(result, rb"^OK LEASE [0-9a-f]{32}\n\Z")
        return result.split()[2].decode()

    def lookup(self, server, key, port=5123, ttl=60_000, token=TOKEN, ip="127.0.0.1"):
        result = server.request(f"LOOKUP {key}", token=token)
        expected = f"OK AT {ip} {port} ".encode()
        self.assertTrue(result.startswith(expected), result)
        remaining = result[len(expected) :]
        self.assertRegex(remaining, rb"^[1-9][0-9]*\n\Z")
        self.assertLessEqual(int(remaining), ttl)
        return int(remaining)

    def test_search_never_waits_for_a_download_receipt(self):
        with Server(limit=2) as s:
            self.claim(s, "tides")
            with socket.create_connection(("127.0.0.1", s.port), timeout=3) as reader:
                reader.sendall(f"{OTHER} LOOKUP tides\n".encode())
                with reader.makefile("rb") as stream:
                    self.assertTrue(stream.readline().startswith(b"OK AT "))
                    # The reader sends no receipt and leaves its socket open.
                    self.claim(s, "currents", token=OTHER)
                    self.assertEqual(stream.read(1), b"")
            self.lookup(s, "tides")
            self.lookup(s, "currents")

    def test_owner_and_tenant_are_independent_checks(self):
        with Server(limit=1) as s:
            lease = self.claim(s, "x")
            self.lookup(s, "x", token=OTHER)
            for cmd in [f"RENEW x {lease} 100", f"DROP x {lease}"]:
                self.assertEqual(s.request(cmd, token=OTHER), b"ERR STALE\n")
                self.assertEqual(s.request(cmd, token=NEIGHBOR), b"ERR MISSING\n")
            self.assertEqual(s.request("LOOKUP x", token=NEIGHBOR), b"ERR MISSING\n")
            other = self.claim(s, "x", port=80, token=NEIGHBOR)
            self.assertNotEqual(other, lease)
            self.lookup(s, "x", port=80, token=NEIGHBOR)
            self.lookup(s, "x")
            self.assertEqual(s.request(f"DROP x {lease}"), b"OK\n")
            self.lookup(s, "x", port=80, token=NEIGHBOR)

    def test_owner_identity_survives_overlapping_credentials(self):
        accounts = [
            (TOKEN, "alpha", "alice"),
            (OTHER, "alpha", "alice"),
            (NEIGHBOR, "alpha", "bob"),
        ]
        with Server(accounts=accounts) as s:
            lease = self.claim(s, "tides")
            self.assertEqual(
                s.request(f"RENEW tides {lease} 60000", token=OTHER), b"OK\n"
            )
            self.assertEqual(
                s.request(f"DROP tides {lease}", token=NEIGHBOR), b"ERR STALE\n"
            )
            self.assertEqual(s.request(f"DROP tides {lease}", token=OTHER), b"OK\n")

    def test_late_writes_cannot_change_a_new_claim_by_the_same_owner(self):
        with Server(limit=1) as s:
            old = self.claim(s, "peer")
            self.assertEqual(s.request(f"DROP peer {old}"), b"OK\n")
            self.assertEqual(s.request(f"DROP peer {old}"), b"ERR MISSING\n")
            live = self.claim(s, "peer", port=65535)
            self.assertNotEqual(old, live)
            self.assertEqual(s.request(f"RENEW peer {old} 100"), b"ERR STALE\n")
            self.assertEqual(s.request(f"DROP peer {old}"), b"ERR STALE\n")
            self.lookup(s, "peer", port=65535)
            self.assertEqual(s.request(f"RENEW peer {live} 3600000"), b"OK\n")
            remaining = self.lookup(s, "peer", port=65535, ttl=3_600_000)
            self.assertGreater(remaining, 60_000)
            self.assertEqual(s.request(f"DROP peer {live}"), b"OK\n")

    def test_reads_do_not_renew_and_expiry_frees_capacity(self):
        with Server(limit=1) as s:
            old = self.claim(s, "alpha")
            self.assertEqual(s.request(f"RENEW alpha {old} 100"), b"OK\n")
            end = time.monotonic() + 3
            while True:
                result = s.request("LOOKUP alpha", token=OTHER)
                if result == b"ERR MISSING\n":
                    break
                self.assertRegex(result, rb"^OK AT 127\.0\.0\.1 5123 [1-9][0-9]*\n\Z")
                self.assertLessEqual(int(result.split()[-1]), 100)
                self.assertLess(time.monotonic(), end)
                time.sleep(0.01)
            for cmd in [f"DROP alpha {old}", f"RENEW alpha {old} 1000"]:
                self.assertEqual(s.request(cmd, token=OTHER), b"ERR MISSING\n")
            self.claim(s, "beta", token=OTHER)

    def test_expired_slot_reused_without_a_lookup(self):
        with Server(limit=2) as s:
            self.claim(s, "z")
            self.claim(s, "a", ttl=100)
            time.sleep(0.15)
            self.claim(s, "m")
            self.lookup(s, "z")
            self.lookup(s, "m")
            self.assertEqual(s.request("LOOKUP a"), b"ERR MISSING\n")

    def test_restart_discards_all_leases(self):
        with Server(limit=2) as s:
            lease = self.claim(s, "peer")
            s.restart()
            self.assertEqual(s.request("LOOKUP peer"), b"ERR MISSING\n")
            self.assertNotEqual(lease, self.claim(s, "peer"))
            self.assertEqual(s.request(f"DROP peer {lease}"), b"ERR STALE\n")

    def test_canonical_endpoints_and_name_boundaries(self):
        with Server(limit=3) as s:
            for key, ip, port in [
                ("0", "0.0.0.0", 1),
                ("a9_-" * 16, "255.255.255.255", 65535),
                ("-", "192.0.2.12", 443),
            ]:
                self.claim(s, key, ip=ip, port=port)
                self.lookup(s, key, ip=ip, port=port)

    def test_bad_syntax_takes_precedence_over_lease_state(self):
        with Server(limit=1) as s:
            lease = self.claim(s, "x")
            bad = [
                "CLAIM x 0.0.0.0 1",
                "LOOKUP",
                "LOOKUP x extra",
                "LOOKUP wrong/name",
                "LOOKUP Mixed",
                f"LOOKUP {'x' * 65}",
                "DROP missing",
                f"DROP missing {lease} extra",
                f"RENEW missing {lease}",
                f"RENEW missing {lease} 99",
                f"RENEW x {lease} 3600001",
                f"RENEW x {lease} 0100",
                "UNKNOWN x",
            ]
            for ip in [
                "1.2.3",
                "1.2.3.4.",
                "1.2.3.4:1",
                "01.2.3.4",
                "255.255.255.256",
                "::1",
                "localhost",
                "0x7f000001",
            ]:
                bad.append(f"CLAIM x {ip} 1 100")
            for port in ["0", "+1", "1a", "01", "65536", "9" * 100]:
                bad.append(f"CLAIM x 0.0.0.0 {port} 100")
            for ttl in ["0", "99", "-100", "0100", "3600001", "9" * 100]:
                bad.append(f"CLAIM y 0.0.0.0 1 {ttl}")
            for value in [lease[1:], lease + "0", "f" * 31 + "g", "A" * 32]:
                bad.extend([f"DROP x {value}", f"RENEW missing {value} 100"])
            for cmd in bad:
                with self.subTest(command=cmd):
                    self.assertEqual(s.request(cmd), b"ERR BAD\n")
            self.lookup(s, "x")

    def test_two_tenants_rotate_the_same_names(self):
        # Keep TTLs long. Each request should depend only on the preceding
        # commands, even when two tenants claim the same name and endpoint.
        rng = random.Random(127)
        limit = 11
        models = {"alpha": {}, "beta": {}}
        principals = [(TOKEN, "alpha"), (OTHER, "alpha"), (NEIGHBOR, "beta")]
        with Server(limit=limit) as s:
            for step in range(600):
                token, tenant = rng.choice(principals)
                records = models[tenant]
                key = f"worker-{rng.randrange(17)}"
                port = 10_000 + step
                op = rng.choice(["CLAIM", "LOOKUP", "RENEW", "DROP"])
                with self.subTest(step=step, tenant=tenant, key=key, op=op):
                    if op == "CLAIM":
                        if key in records or len(records) == limit:
                            cmd = f"CLAIM {key} 127.0.0.1 {port} 60000"
                            expected = (
                                b"ERR TAKEN\n" if key in records else b"ERR FULL\n"
                            )
                            self.assertEqual(s.request(cmd, token=token), expected)
                        else:
                            lease = self.claim(s, key, port, token=token)
                            records[key] = token, lease, port
                    elif op == "LOOKUP":
                        if key in records:
                            self.lookup(s, key, records[key][2], token=token)
                        else:
                            self.assertEqual(
                                s.request(f"LOOKUP {key}", token=token),
                                b"ERR MISSING\n",
                            )
                    else:
                        owner, lease, _ = records.get(key, (None, "0" * 32, 0))
                        cmd = f"{op} {key} {lease}"
                        if op == "RENEW":
                            cmd += " 60000"
                        result = s.request(cmd, token=token)
                        if not owner:
                            self.assertEqual(result, b"ERR MISSING\n")
                        elif owner != token:
                            self.assertEqual(result, b"ERR STALE\n")
                        else:
                            self.assertEqual(result, b"OK\n")
                            if op == "DROP":
                                del records[key]

    def test_parallel_claims_respect_uniqueness_and_quota(self):
        with Server(limit=3) as s, ThreadPoolExecutor(max_workers=4) as pool:
            barrier = threading.Barrier(4, timeout=5)

            def compete(args):
                name, port = args
                barrier.wait()
                return s.request(f"CLAIM {name} 192.0.2.2 {port} 60000")

            replies = list(pool.map(compete, [("x", 10 + i) for i in range(4)]))
            self.assertEqual(replies.count(b"ERR TAKEN\n"), 3)
            (winner,) = [
                i for i, line in enumerate(replies) if line.startswith(b"OK LEASE ")
            ]
            self.lookup(s, "x", ip="192.0.2.2", port=10 + winner)
            candidates = [(f"p{i}", 20 + i) for i in range(4)]
            replies = list(pool.map(compete, candidates))
            self.assertEqual(replies.count(b"ERR FULL\n"), 2)
            for (key, port), line in zip(candidates, replies, strict=True):
                if line == b"ERR FULL\n":
                    self.assertEqual(s.request(f"LOOKUP {key}"), b"ERR MISSING\n")
                else:
                    self.assertRegex(line, rb"^OK LEASE [0-9a-f]{32}\n\Z")
                    self.lookup(s, key, port=port, ip="192.0.2.2")
            duplicate = s.request("CLAIM x 192.0.2.3 1 60000", token=OTHER)
            self.assertEqual(duplicate, b"ERR TAKEN\n")
