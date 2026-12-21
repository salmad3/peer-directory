"""Verify the lease roster offline before clearing it for fresh claims."""

import time

from restore_checks import Checks, claim


class SiteChecks(Checks):
    verified = [*Checks.verified, "archived_lease_roster"]

    def before_loss(self, app):
        assert app.request("rust", f"DROP reports {self.alpha}") == b"OK\n"
        return {
            "operation": "drop",
            "tenant": "alpha",
            "key": "reports",
            "generation": self.alpha,
        }

    def after_loss(self, app):
        self.late = claim(app, "c", "late", 7030)
        return {
            "operation": "claim",
            "tenant": "alpha",
            "key": "late",
            "generation": self.late,
        }

    def validate(self, receipts):
        if receipts != [
            {
                "operation": "drop",
                "tenant": "alpha",
                "key": "reports",
                "generation": self.alpha,
            },
            {
                "operation": "claim",
                "tenant": "alpha",
                "key": "late",
                "generation": self.late,
            },
        ]:
            raise ValueError("unexpected directory receipts")

    def quarantine(self, writer, receipts):
        self.validate(receipts)
        # The base restore checks the archived roster, clears the entire
        # lease table offline and requires a zero count before routing.
        super().quarantine(writer)

    def inventory(self, node, *, late):
        rows = node.query("""
            SELECT tenant,key,principal,host(address),port,generation,granted_ms
            FROM directory.lease ORDER BY tenant,key
        """).splitlines()
        expected = [
            f"alpha|late|alice|127.0.0.1|7030|{self.late}|600000"
            if late
            else f"alpha|reports|alice|127.0.0.1|7010|{self.alpha}|600000",
            f"beta|reports|alice|127.0.0.1|7020|{self.beta}|600000",
        ]
        if rows != expected:
            raise ValueError("lease inventory differs from client receipts")

    def round_trip(self, app):
        lease = claim(app, "proxy", "probe", 7100)
        assert app.request("proxy", "LOOKUP probe").startswith(b"OK AT 127.0.0.1 7100 ")
        read_at = time.monotonic()
        assert app.request("proxy", f"DROP probe {lease}") == b"OK\n"
        return read_at
