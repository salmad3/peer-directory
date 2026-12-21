"""A replayed archive needs an exact cut, retired source and valid receipts."""

import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).parent))

import site_recovery as site


class ReceiptLog(unittest.TestCase):
    def test_require_complete_receipts_bound_to_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "client"
            log = site.ClientJournal(path)
            log.append("point", "partial", {"ack": 1})
            with self.assertRaisesRegex(ValueError, "receipts"):
                log.read("point")
            log.append("point", "disconnected", {"ack": 2})
            self.assertEqual(log.read("point"), [{"ack": 1}, {"ack": 2}])
            with self.assertRaisesRegex(ValueError, "receipts"):
                log.read("stale")
            path.write_bytes(path.read_bytes().replace(b"2", b"1"))
            with self.assertRaisesRegex(ValueError, "journal"):
                log.read("point")
            path.unlink()
            with self.assertRaises(FileNotFoundError):
                log.read("point")


class RecoveryGates(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "source"
        self.wal = self.root / "wal"
        self.wal.mkdir()
        self.segment = self.wal / "000000010000000000000006"
        self.segment.write_bytes(b"archived")
        self.target = Mock(lsn="0/6000090", hashes=site.inventory(self.wal))
        self.lab = Mock()
        self.checks = Mock()

    def recover(self):
        site.recover(
            self.lab,
            self.source,
            self.root / "base",
            self.target,
            self.wal,
            self.checks,
            Mock(),
            0,
        )

    def test_require_source_removal(self):
        self.source.mkdir()
        with self.assertRaisesRegex(RuntimeError, "source site"):
            self.recover()
        self.source.rmdir()
        self.source.symlink_to(self.root / "absent")
        with self.assertRaisesRegex(RuntimeError, "source site"):
            self.recover()

    def test_damage_targets_the_payload_across_page_headers(self):
        marker = b"site_01ab23cd45ef67ba89de01fa"
        for split in range(len(marker)):
            data = b"header" + marker[:split] + b"page" + marker[split:]
            offset = site.payload_offset(data, marker)
            self.assertTrue(data[offset:].startswith((marker[:14], marker[14:])))
        with self.assertRaisesRegex(ValueError, "payload missing"):
            site.payload_offset(b"padding", marker)

    def test_damaged_or_partial_segment(self):
        self.segment.write_bytes(b"archivEd")
        with self.assertRaisesRegex(ValueError, "archive inventory"):
            self.recover()
        self.segment.write_bytes(b"archived")
        self.segment.rename(self.segment.with_suffix(".partial"))
        with self.assertRaisesRegex(ValueError, "archive inventory"):
            self.recover()

    @patch.object(site, "load_copy")
    def test_pg_ctl_can_return_before_replay_fails(self, load):
        self.target.gap = self.segment.name

        def attempt(message):
            # A successful pg_ctl exit alone proves nothing about replay.
            load.side_effect = lambda node, *args, **kwargs: node.log.write_text(
                message
            )
            with redirect_stderr(StringIO()):
                site.reject_damage(
                    self.root,
                    self.root / "base",
                    self.target,
                    self.wal,
                    fault="missing",
                )

        attempt("FATAL: recovery ended before configured recovery target was reached")
        with self.assertRaisesRegex(AssertionError, "unexpected missing WAL outcome"):
            attempt("FATAL: invalid configuration")

    @patch.object(site, "load_copy")
    def test_wrong_replay_position(self, load):
        self.lab.a.query.side_effect = ["paused", "0/6000080"]
        with self.assertRaisesRegex(RuntimeError, "log position"):
            self.recover()
        load.assert_called_once()
        self.checks.inventory.assert_not_called()
        self.lab.route.assert_not_called()

    @patch.object(site, "load_copy")
    def test_source_reappears_before_resume(self, load):
        self.lab.a.query.side_effect = ["paused", self.target.lsn]
        self.checks.inventory.side_effect = lambda node, late: self.source.mkdir()
        with self.assertRaisesRegex(RuntimeError, "source site"):
            self.recover()
        load.assert_called_once()
        self.assertEqual(self.lab.a.query.call_count, 2)
        self.lab.route.assert_not_called()


class DirectoryReceipts(unittest.TestCase):
    def test_wrong_owner_or_generation_before_purge(self):
        checks = site.SiteChecks()
        checks.alpha, checks.beta = "a" * 32, "b" * 32
        writer = Mock()
        rows = (
            f"alpha|reports|alice|127.0.0.1|7010|{checks.alpha}|600000\n"
            f"beta|reports|alice|127.0.0.1|7020|{checks.beta}|600000"
        )
        writer.query.return_value = rows
        checks.inventory(writer, late=False)
        for wrong in (
            rows.replace("alice", "mallory"),
            rows.replace(checks.alpha, checks.beta),
            rows.replace("beta", "alpha"),
            rows.splitlines()[0],
        ):
            writer.query.return_value = wrong
            with self.assertRaisesRegex(ValueError, "client receipts"):
                checks.inventory(writer, late=False)

    def test_drop_receipt_cannot_retire_new_generation(self):
        checks = site.SiteChecks()
        checks.alpha = "a" * 32
        checks.late = "b" * 32
        drop = {
            "operation": "drop",
            "tenant": "alpha",
            "key": "reports",
            "generation": checks.alpha,
        }
        claim = {
            "operation": "claim",
            "tenant": "alpha",
            "key": "late",
            "generation": checks.late,
        }
        checks.validate([drop, claim])
        writer = Mock()
        with self.assertRaisesRegex(ValueError, "directory receipts"):
            checks.quarantine(writer, [{**drop, "generation": checks.late}, claim])
        writer.query.assert_not_called()
