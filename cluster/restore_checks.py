"""Recover the old listings offline, invalidate them and require fresh claims."""

import re

from stack import LANGUAGES
from support import NEIGHBOR, OTHER, TOKEN


class UnconfirmedWrite(AssertionError):
    """Keep payloads and leases out of diagnostics, even on malformed replies."""

    def __init__(self, phase, reply):
        reason = {
            b"": "empty reply",
            b"ERR IO\n": "backend I/O",
            b"ERR BUSY\n": "busy",
            b"ERR NOROUTE\n": "no route",
        }.get(reply, "unexpected reply")
        super().__init__(f"{phase} write unconfirmed ({reason})")


def claim(app, lang, name, port, token=TOKEN, *, phase="claim"):
    reply = app.request(lang, f"CLAIM {name} 127.0.0.1 {port} 600000", token=token)
    if not re.fullmatch(rb"OK LEASE [0-9a-f]{32}\n", reply):
        raise UnconfirmedWrite(phase, reply)
    return reply.split()[2].decode()


class Checks:
    table = "directory.lease"
    read = "LOOKUP reports"
    write = "CLAIM isolated 127.0.0.1 7021 600000"
    verified = [
        "lease_purge",
        "stale_generation",
        "tenant_isolation",
        "cutoff",
        "standby",
    ]

    def seed(self, app):
        self.alpha = claim(app, "c", "reports", 7010, phase="seed")

    def during(self, app):
        self.beta = claim(app, "go", "reports", 7020, NEIGHBOR, phase="concurrent")

    def after(self, app):
        reply = app.request("rust", f"DROP reports {self.alpha}")
        if reply != b"OK\n":
            raise UnconfirmedWrite("drop", reply)
        self.late = claim(app, "c", "late", 7030, phase="cutoff")

    def quarantine(self, writer):
        # A formerly valid publisher may have withdrawn after this backup.
        # Inspect without exposing endpoints and purge before routing clients.
        rows = writer.query(
            "SELECT tenant, key, port, generation FROM directory.lease "
            "WHERE tenant IN ('alpha', 'beta') AND key IN ('reports', 'late') ORDER BY tenant"
        )
        assert rows == f"alpha|reports|7010|{self.alpha}\nbeta|reports|7020|{self.beta}"
        writer.query(
            "BEGIN; SET LOCAL synchronous_commit=local; "
            "SET LOCAL statement_timeout='5s'; TRUNCATE directory.lease; COMMIT"
        )
        assert writer.query("SELECT count(*) FROM directory.lease") == "0"

    def recovered(self, app):
        for lang in LANGUAGES:
            assert app.request(lang, self.read) == b"ERR MISSING\n"
            assert app.request(lang, self.read, token=NEIGHBOR) == b"ERR MISSING\n"
            assert app.request(lang, "LOOKUP late") == b"ERR MISSING\n"
        fresh = claim(app, "rust", "reports", 7040, phase="recovery")
        assert fresh not in (self.alpha, self.beta, self.late)
        for lang in LANGUAGES:
            assert app.request(lang, f"DROP reports {self.alpha}") == b"ERR STALE\n"
            assert (
                app.request(lang, f"RENEW reports {self.alpha} 600000")
                == b"ERR STALE\n"
            )
            assert (
                app.request(lang, f"DROP reports {fresh}", token=OTHER)
                == b"ERR STALE\n"
            )
            assert app.request(lang, self.read, token=NEIGHBOR) == b"ERR MISSING\n"
            assert app.request(lang, self.read).startswith(b"OK AT 127.0.0.1 7040 ")
            reply = app.request(lang, f"RENEW reports {fresh} 300000")
            if reply != b"OK\n":
                raise UnconfirmedWrite("renew", reply)
        self.fresh = fresh

    def on_standby(self, standby):
        assert (
            standby.query(
                "SELECT tenant, key, port, generation, granted_ms FROM directory.lease"
            )
            == f"alpha|reports|7040|{self.fresh}|300000"
        )
