"""Exercise the public CLI, token handling and one-shot wire client."""

import errno
import io
import json
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stderr
from pathlib import Path
from unittest.mock import patch

from support import TOKEN, Server

from client import Client, ProtocolError, ServerError
from client.__main__ import main


@contextmanager
def responder(reply: bytes, tls: ssl.SSLContext | None = None):
    """One blocking loopback connection, with a bounded wait in both directions."""
    with socket.socket() as listener, ThreadPoolExecutor(1) as pool:
        listener.settimeout(5)
        listener.bind(("127.0.0.1", 0))
        listener.listen()

        def respond():
            raw, _ = listener.accept()
            with raw:
                raw.settimeout(5)
                try:
                    sock = tls.wrap_socket(raw, server_side=True) if tls else raw
                except ssl.SSLError:
                    return b""  # A failed handshake must precede the token.
                with sock, sock.makefile("rb") as stream:
                    line = stream.readline(513)
                    sock.sendall(reply)
                    return line

        request = pool.submit(respond)
        yield listener.getsockname()[1], request
        request.result(timeout=5)


def tls_identity(root: Path, name: str = "local-test"):
    key, cert = root / "key.pem", root / "cert.pem"
    config = root / "cert.cnf"
    config.write_text(
        "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ext\n"
        f"[dn]\nCN={name}\n[ext]\nsubjectAltName=IP:127.0.0.1\n"
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-config",
            str(config),
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
        ],
        check=True,
        capture_output=True,
        timeout=10,
    )
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    return tls, cert


class ClientTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.token = self.root / "token"
        self.token.write_text(TOKEN + "\n")
        self.token.chmod(0o600)

    def cli(self, port: int, *args: str, success=True):
        out = subprocess.run(
            [
                sys.executable,
                "-m",
                "client",
                "--port",
                str(port),
                "--token-file",
                str(self.token),
                *args,
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
        self.assertNotIn(TOKEN, out.stdout + out.stderr)
        self.assertEqual(out.returncode, 0 if success else 1, out.stderr)
        if success:
            self.assertEqual(out.stderr, "")
            return json.loads(out.stdout)
        self.assertEqual(out.stdout, "")
        self.assertNotIn("Traceback", out.stderr)
        return out.stderr

    def test_credentials_and_remote_connections_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "tls"):
            Client(port=1, token_file=self.token, host="example.invalid")
        alias = self.root / "link"
        alias.symlink_to(self.token)
        with self.assertRaises(OSError):
            Client(port=1, token_file=alias)
        self.token.chmod(0o640)
        with self.assertRaisesRegex(ValueError, "0600"):
            Client(port=1, token_file=self.token)
        self.token.chmod(0o600)
        self.token.write_text(TOKEN + "\n\n")
        with self.assertRaisesRegex(ValueError, "token"):
            Client(port=1, token_file=self.token)

    @unittest.skipUnless(
        shutil.which("openssl"), "openssl CLI generates a temporary certificate"
    )
    def test_tls_checks_trust_before_sending_credentials(self):
        tls, cert = tls_identity(self.root)
        with responder(b"ERR MISSING\n", tls) as (port, request):
            with self.assertRaises(ssl.SSLCertVerificationError):
                Client(port=port, token_file=self.token, tls=True).lookup("artifacts")
            self.assertEqual(request.result(timeout=5), b"")
        with responder(b"ERR MISSING\n", tls) as (port, request):
            client = Client(
                port=port, token_file=self.token, host="wrong.invalid", ca=cert
            )
            # Route to loopback without DNS while retaining the requested TLS name.
            with (
                patch(
                    "client.dial.socket.getaddrinfo",
                    return_value=[
                        (socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", 0))
                    ],
                ),
                self.assertRaises(ssl.SSLCertVerificationError),
            ):
                client.lookup("artifacts")
            self.assertEqual(request.result(timeout=5), b"")
        with responder(b"ERR MISSING\n", tls) as (port, request):
            error = self.cli(
                port, "--ca", str(cert), "lookup", "artifacts", success=False
            )
            self.assertIn("MISSING", error)
            self.assertEqual(request.result(), f"{TOKEN} LOOKUP artifacts\n".encode())

    def test_cli_lease_lifecycle_and_fencing(self):
        with Server() as server:
            port = server.port
            lease = self.cli(port, "claim", "artifacts", "127.0.0.1", "8010")["lease"]
            self.assertRegex(lease, r"^[a-f0-9]{32}$")
            result = self.cli(port, "lookup", "artifacts")
            self.assertEqual(result["ip"], "127.0.0.1")
            self.assertEqual(result["port"], 8010)
            self.assertTrue(0 < result["remaining_ms"] <= 30000)
            self.assertNotIn("lease", result)
            self.assertEqual(
                self.cli(port, "renew", "artifacts", lease, "--ttl-ms", "60000"),
                {"renewed": "artifacts"},
            )
            client = Client(port=port, token_file=self.token)
            self.assertGreater(client.lookup("artifacts").remaining_ms, 30000)
            self.assertEqual(
                self.cli(port, "drop", "artifacts", lease), {"dropped": "artifacts"}
            )
            self.assertIn(
                "MISSING", self.cli(port, "lookup", "artifacts", success=False)
            )
            replacement = client.claim("artifacts", "127.0.0.1", 8011)
            self.assertNotEqual(lease, replacement)
            with self.assertRaisesRegex(ServerError, "STALE"):
                client.renew("artifacts", lease)
            self.assertIn(
                "STALE", self.cli(port, "drop", "artifacts", lease, success=False)
            )
            self.assertEqual(client.lookup("artifacts").port, 8011)
            client.drop("artifacts", replacement)

    def test_rejects_bad_claims_before_connecting(self):
        client = Client(port=1, token_file=self.token)
        for claim in [
            ("x\ny", "127.0.0.1", 80, 30000),
            ("x", "127.00.0.1", 80, 30000),
            ("x", "127.0.0.1", 0, 30000),
            ("x", "127.0.0.1", True, 30000),
            ("x", "127.0.0.1", 80, 99),
        ]:
            with self.subTest(claim=claim), self.assertRaises(ValueError):
                client.claim(*claim)
        with self.assertRaises(ValueError):
            client.drop("valid", "bad-id")

    def test_rejects_invalid_or_incomplete_addresses(self):
        for reply in [
            b"OK AT 999.0.0.1 80 500\n",
            b"OK AT 127.0.0.1 65536 500\n",
            b"OK AT 127.0.0.1 80 0\n",
            b"OK AT 127.0.0.1 80 9999999\n",
            b"OK AT 127.0.0.1 80 500",
            b"X" * 513 + b"\n",
        ]:
            with self.subTest(reply=reply[:30]), responder(reply) as (port, _):
                client = Client(port=port, token_file=self.token)
                with self.assertRaises(ProtocolError):
                    client.lookup("artifacts")

    def test_lost_claim_reply_leaves_a_live_lease(self):
        with Server() as server:
            client = Client(port=server.port, token_file=self.token)
            request = client._request

            def suppress(command):
                request(command)
                raise ProtocolError("reply lost after the server installed the lease")

            with patch.object(client, "_request", side_effect=suppress) as calls:
                with self.assertRaisesRegex(ProtocolError, "reply lost"):
                    client.claim("reports", "127.0.0.1", 8010)
                calls.assert_called_once()
            self.assertEqual(client.lookup("reports").port, 8010)
            with self.assertRaisesRegex(ServerError, "TAKEN"):
                client.claim("reports", "127.0.0.1", 8010)

    def test_connection_failure_after_send_prints_recovery_advice(self):
        command = ["claim", "reports", "127.0.0.1", "8010"]
        argv = [
            "client",
            "--tls",
            "--port",
            "1",
            "--token-file",
            str(self.token),
            *command,
        ]
        for failure in (
            ssl.SSLEOFError(),
            ssl.SSLZeroReturnError(),
            ConnectionAbortedError(),
            OSError(errno.ENETRESET, "network reset"),
        ):
            with (
                self.subTest(error=type(failure).__name__),
                patch.object(sys, "argv", argv),
                patch.object(Client, "_connect") as connect,
                redirect_stderr(io.StringIO()) as diagnostic,
            ):
                sock = connect.return_value.__enter__.return_value
                sock.send.side_effect = len
                sock.recv.side_effect = failure
                self.assertEqual(main(), 1)
                self.assertEqual(sock.send.call_count, 1)
                self.assertIn("lease may remain active", diagnostic.getvalue())
                self.assertNotIn(TOKEN, diagnostic.getvalue())
        for failure in (ssl.SSLCertVerificationError(), TimeoutError(), ssl.SSLError()):
            with (
                self.subTest(before_send=type(failure).__name__),
                patch.object(sys, "argv", argv),
                patch.object(Client, "_connect", side_effect=failure),
                redirect_stderr(io.StringIO()) as diagnostic,
            ):
                self.assertEqual(main(), 1)
                self.assertNotIn("lease may remain active", diagnostic.getvalue())
        bad_ca = self.root / "invalid.pem"
        bad_ca.write_text("invalid certificate")
        error = self.cli(1, "--ca", str(bad_ca), *command, success=False)
        self.assertNotIn("lease may remain active", error)

    def test_ambiguous_claim_warns_about_expiry(self):
        with responder(b"") as (port, _):
            error = self.cli(
                port, "claim", "reports", "127.0.0.1", "8010", success=False
            )
            self.assertIn("lease may remain active", error)
