"""Reclaim a listing after each restart of a credential rotation."""

import re
import unittest

from support import NEIGHBOR, OTHER, TOKEN, Server, manifest_bytes

OLD, NEW = TOKEN, OTHER


def accounts(*keys):
    return [(key, "alpha", "alice") for key in keys] + [(NEIGHBOR, "beta", "alice")]


def replace_manifest(path, *keys):
    pending = path.with_suffix(".next")
    pending.touch(mode=0o600, exist_ok=False)
    pending.write_bytes(manifest_bytes(accounts(*keys)))
    pending.replace(path)


class RotationTests(unittest.TestCase):
    def test_reclaim_after_key_rotation(self):
        with Server(limit=1, accounts=accounts(OLD)) as server:

            def expect(key, command, reply):
                actual = server.request(command, token=key)
                self.assertTrue(
                    actual == reply, f"unexpected {command.split()[0]} reply"
                )

            def publish(key, port):
                expect(key, "LOOKUP peer", b"ERR MISSING\n")
                reply = server.request(f"CLAIM peer 127.0.0.1 {port} 60000", token=key)
                match = re.fullmatch(rb"OK LEASE ([0-9a-f]{32})\n", reply)
                self.assertIsNotNone(match, "publisher could not acquire a lease")
                return match[1].decode()

            first = publish(OLD, 7010)
            publish(NEIGHBOR, 8010)
            replace_manifest(server.manifest, OLD, NEW)
            expect(NEW, "LOOKUP peer", b"ERR AUTH\n")
            expect(OLD, f"RENEW peer {first} 60000", b"OK\n")

            server.restart()
            second = publish(OLD, 7011)
            publish(NEIGHBOR, 8010)
            expect(NEW, f"DROP peer {first}", b"ERR STALE\n")
            expect(NEW, f"RENEW peer {second} 60000", b"OK\n")
            replace_manifest(server.manifest, NEW)
            expect(OLD, f"RENEW peer {second} 60000", b"OK\n")

            server.restart()
            third = publish(NEW, 7012)
            neighbor = publish(NEIGHBOR, 8010)
            expect(OLD, f"DROP peer {third}", b"ERR AUTH\n")
            expect(NEW, f"DROP peer {second}", b"ERR STALE\n")
            expect(NEW, f"RENEW peer {third} 60000", b"OK\n")
            expect(NEIGHBOR, f"RENEW peer {neighbor} 60000", b"OK\n")
