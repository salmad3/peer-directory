"""Manage endpoint leases in a peer directory."""

import argparse
import json
import ssl
import sys
from dataclasses import asdict

from . import Client, ProtocolError, ServerError
from .transport import connection_options

RECOVERY = {
    "claim": "If the reply was lost, the lease may remain active until it expires.",
    "renew": "Check the remaining time. Repeating a renewal can extend the lease again.",
    "drop": "Check the listing. A later claim has a different lease ID.",
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    connection_options(parser)
    commands = parser.add_subparsers(dest="command", required=True)
    claim = commands.add_parser("claim", help="register an available name")
    claim.add_argument("name")
    claim.add_argument("ip")
    claim.add_argument("port_number", type=int, metavar="port")
    claim.add_argument("--ttl-ms", type=int, default=30_000)
    lookup = commands.add_parser(
        "lookup", help="read an endpoint and its remaining time"
    )
    lookup.add_argument("name")
    renew = commands.add_parser("renew", help="extend your current lease")
    renew.add_argument("name")
    renew.add_argument("lease")
    renew.add_argument("--ttl-ms", type=int, default=30_000)
    drop = commands.add_parser("drop", help="withdraw your current lease")
    drop.add_argument("name")
    drop.add_argument("lease")
    args = parser.parse_args()
    try:
        client = Client(
            host=args.host,
            port=args.port,
            token_file=args.token_file,
            tls=args.tls,
            ca=args.ca,
        )
        if args.command == "claim":
            result = {
                "lease": client.claim(args.name, args.ip, args.port_number, args.ttl_ms)
            }
        elif args.command == "lookup":
            result = asdict(client.lookup(args.name))
        elif args.command == "renew":
            client.renew(args.name, args.lease, args.ttl_ms)
            result = {"renewed": args.name}
        else:
            client.drop(args.name, args.lease)
            result = {"dropped": args.name}
        print(json.dumps(result))
    except (ServerError, ProtocolError, OSError, ValueError) as exc:
        print(f"{args.command}: {exc}", file=sys.stderr)
        # A TLS close or a reset can arrive after the server commits. A
        # failed certificate check happens before the client sends a request.
        uncertain = (
            isinstance(
                exc,
                (
                    TimeoutError,
                    ConnectionResetError,
                    ConnectionAbortedError,
                    BrokenPipeError,
                    ProtocolError,
                ),
            )
            or (
                isinstance(exc, ssl.SSLError)
                and not isinstance(exc, ssl.SSLCertVerificationError)
            )
            or (isinstance(exc, ServerError) and exc.code == "IO")
        )
        if uncertain and args.command in RECOVERY:
            print(RECOVERY[args.command], file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
