"""Row counts alone cannot detect an incorrect generation or tenant."""

import sys
import unittest
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).parent))

import population


class RestoredLeases(unittest.TestCase):
    def test_match_client_receipts_before_purge(self):
        accounts = Mock()
        accounts.read_text.return_value = "a\nb\n"
        app = Mock()
        app.request.side_effect = lambda *args, token: (
            f"OK LEASE {token * 32}\n".encode()
        )
        roster = population.prepare(app, accounts)
        writer = Mock()
        rows = [
            f"fleet{i}|resident|192.0.2.10|{10000 + i}|{key * 32}|t"
            for i, key in enumerate("ab")
        ]
        writer.query.return_value = "\n".join(rows[::-1])
        workload = {"tenants": 2}
        self.assertEqual(
            population.inventory(writer, workload, roster)["matched_generations"], 2
        )
        for replacement in (
            rows[0],
            rows[1].replace("fleet1", "fleet2"),
            rows[1].replace("b" * 32, "c" * 32),
            rows[1].replace("10001", "10000"),
            rows[1][:-1] + "f",
        ):
            writer.query.return_value = "\n".join((rows[0], replacement))
            with self.assertRaisesRegex(AssertionError, "roster"):
                population.inventory(writer, workload, roster)
