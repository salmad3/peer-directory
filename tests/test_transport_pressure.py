"""Exercise listener admission at a small descriptor limit."""

import resource
import socket
import unittest
from contextlib import ExitStack

from support import SERVER, TOKEN, Server

PROBE = "LOOKUP unclaimed"


def receive_line(sock: socket.socket) -> bytes:
    with sock.makefile("rb") as reader:
        return reader.readline(514)


class AdmissionTests(unittest.TestCase):
    def test_header_limit_preserves_headroom_and_recovers(self):
        original = resource.getrlimit(resource.RLIMIT_NOFILE)
        server = Server()
        # Only this child lowers its limits. Set both so runtimes that raise
        # their soft limit on startup still see exactly 256 descriptors.
        wrapper = server.root.parent / "limited"
        wrapper.write_text(
            "#!/usr/bin/env python3\n"
            "import os, resource, sys\n"
            "resource.setrlimit(resource.RLIMIT_NOFILE, (256, 256))\n"
            f"sys.argv[0] = {str(SERVER)!r}\n"
            "os.execv(sys.argv[0], sys.argv)\n"
        )
        wrapper.chmod(0o700)
        server.binary = wrapper
        with server as s:
            address = ("127.0.0.1", s.port)
            with ExitStack() as stack:
                # 256 minus 32 queued sockets and 160 reserved handles.
                held = [
                    stack.enter_context(socket.create_connection(address, 2))
                    for _ in range(63)
                ]
                self.assertEqual(s.request(PROBE), b"ERR MISSING\n")
                stack.enter_context(socket.create_connection(address, 2))
                with socket.create_connection(address, 2) as overflow:
                    self.assertEqual(receive_line(overflow), b"ERR BUSY\n")

                # Finish a header that predates overload. A rejection must
                # leave the admitted connections usable.
                held[0].sendall(f"{TOKEN} {PROBE}\n".encode())
                self.assertEqual(receive_line(held[0]), b"ERR MISSING\n")
            self.assertEqual(s.request(PROBE), b"ERR MISSING\n")
        self.assertEqual(resource.getrlimit(resource.RLIMIT_NOFILE), original)
