"""Claim, locate and renew named endpoints in a tenant directory."""

import ipaddress
import re
from dataclasses import dataclass

from .transport import ProtocolError, Transport, WriteReplyError


@dataclass(frozen=True)
class Endpoint:
    ip: str
    port: int
    remaining_ms: int


def check_name(name: str) -> None:
    if not re.fullmatch(r"[a-z0-9_-]{1,64}", name):
        raise ValueError("expected 1 to 64 lowercase ASCII letters, digits, _ or -")


def check_lease(lease: str) -> None:
    if not re.fullmatch(r"[a-f0-9]{32}", lease):
        raise ValueError("expected a lease ID of 32 lowercase hex digits")


def check_ttl(ttl_ms: int) -> None:
    if not isinstance(ttl_ms, int) or not 100 <= ttl_ms <= 3_600_000:
        raise ValueError("lease duration must be between 100 and 3600000 ms")


def check_endpoint(ip: str, port: int) -> None:
    if str(ipaddress.IPv4Address(ip)) != ip:
        raise ValueError("expected a dotted decimal IPv4 address")
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("expected a port between 1 and 65535")


class Client(Transport):
    def claim(self, name: str, ip: str, port: int, ttl_ms: int = 30_000) -> str:
        """Create a lease and return the ID needed to change it."""
        check_name(name)
        check_endpoint(ip, port)
        check_ttl(ttl_ms)
        header = self._request(f"CLAIM {name} {ip} {port} {ttl_ms}")
        match = re.fullmatch(r"OK LEASE ([a-f0-9]{32})", header)
        if not match:
            raise WriteReplyError("invalid lease reply")
        return match[1]

    def lookup(self, name: str) -> Endpoint:
        """Read an endpoint without following it or asserting its identity."""
        check_name(name)
        header = self._request(f"LOOKUP {name}")
        match = re.fullmatch(
            r"OK AT ([0-9.]{7,15}) ([1-9][0-9]{0,4}) ([1-9][0-9]{0,6})", header
        )
        if not match or int(match[3]) > 3_600_000:
            raise ProtocolError("invalid lookup reply")
        try:
            check_endpoint(match[1], int(match[2]))
        except ValueError as exc:
            raise ProtocolError("invalid endpoint in lookup reply") from exc
        return Endpoint(match[1], int(match[2]), int(match[3]))

    def renew(self, name: str, lease: str, ttl_ms: int = 30_000) -> None:
        check_name(name)
        check_lease(lease)
        check_ttl(ttl_ms)
        if self._request(f"RENEW {name} {lease} {ttl_ms}") != "OK":
            raise WriteReplyError("invalid renewal reply")

    def drop(self, name: str, lease: str) -> None:
        check_name(name)
        check_lease(lease)
        if self._request(f"DROP {name} {lease}") != "OK":
            raise WriteReplyError("invalid withdrawal reply")
