"""The proxy refusal contains no request data and never declares success."""

import asyncio
import unittest
from unittest.mock import AsyncMock, Mock

from refuse import MAX_CONNECTIONS, listen, refuse


class Refusal(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.reader = asyncio.StreamReader(limit=512)
        self.writer = Mock(drain=AsyncMock())

    async def test_complete_header(self):
        self.reader.feed_data(b"private " + b"x" * 504 + b"\n")
        await refuse(self.reader, self.writer)
        self.writer.write.assert_called_once_with(b"ERR NOROUTE\n")

    async def test_overlong_or_incomplete_header(self):
        for frame, error in (
            (b"x" * 513 + b"\n", asyncio.LimitOverrunError),
            (b"private", asyncio.IncompleteReadError),
        ):
            with self.subTest(error=error), self.assertRaises(error):
                reader = asyncio.StreamReader(limit=512)
                reader.feed_data(frame)
                reader.feed_eof()
                await refuse(reader, self.writer)
        self.writer.write.assert_not_called()


class Listener(unittest.IsolatedAsyncioTestCase):
    request = b"0" * 64 + b" LOOKUP wire\n"

    async def asyncSetUp(self):
        self.slots = asyncio.Semaphore(MAX_CONNECTIONS)
        server = await listen(0, self.slots)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        self.address = server.sockets[0].getsockname()

    async def connect(self):
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(*self.address), timeout=3
        )
        self.addAsyncCleanup(writer.wait_closed)
        self.addCleanup(writer.close)
        return reader, writer

    async def test_stalled_header_expires_without_reply(self):
        loop = asyncio.get_running_loop()
        start = loop.time()
        reader, writer = await self.connect()
        writer.write(self.request[:-1])
        self.assertEqual(await asyncio.wait_for(reader.read(), timeout=8), b"")
        self.assertGreaterEqual(loop.time() - start, 4)

    async def test_saturation_and_recovery(self):
        # Reserve the slots directly to avoid opening 128 socket pairs in CI.
        self.assertEqual(MAX_CONNECTIONS, 128)
        for _ in range(MAX_CONNECTIONS):
            await self.slots.acquire()
        excess, _ = await self.connect()
        self.assertEqual(await asyncio.wait_for(excess.read(), timeout=2), b"")

        self.slots.release()
        reader, writer = await self.connect()
        writer.write(self.request)
        self.assertEqual(
            await asyncio.wait_for(reader.read(), timeout=3), b"ERR NOROUTE\n"
        )
        self.assertFalse(self.slots.locked())
