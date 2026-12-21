# Manage a lease

A publisher claims a name and keeps the returned lease ID. Readers look
up the name to get its IPv4 address, port and remaining lifetime.
Only the issuing principal with the current ID can renew or drop a lease.

For two TLS endpoints, configure a [fallback route](client-failover.md).
The client can repeat a read through the other route. Once it begins
sending a mutation, the caller must resolve any uncertainty.

Run the commands at the repository root with Python 3.10 or newer.
Replace `7001` with the port in the server's `READY` line. The token
file holds the original 64 lowercase hex digits, with an optional final
newline. Use a regular file owned by your account, set mode `0600` or
`0400` and pass its path directly. The client refuses symlinks.

```sh
directory() {
    python3 -m client --port 7001 --token-file "$HOME/.config/directory.key" "$@"
}
lease=$(directory claim reports 127.0.0.1 8010 --ttl-ms 60000 |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["lease"])')
directory lookup reports
```

The shell variable `lease` holds the ID from the first JSON response.
Specify the full duration at each renewal. The default is 30 seconds.

```sh
directory renew reports "$lease" --ttl-ms 60000
directory drop reports "$lease"
```

## When ownership changes

If the claim reply is lost, a second claim may return `TAKEN`. The
publisher can wait for expiration and claim again. A server restart
clears every lease. After a `MISSING` or `STALE` response, discard the old
ID. A new publisher may already hold the name.

The client never resends a submitted mutation. If a renewal reply
is lost, check the remaining time. A second renewal starts a new interval
at the server. A delayed drop can still withdraw that renewed lease.

The `remaining_ms` field describes the moment the server processed the
lookup. Time passes in transit, and the publisher can withdraw early.
Check that the endpoint is allowed and authenticate the peer before
sending it data. The directory client never connects to a returned
address.

## Connections and errors

Plaintext is limited to `127.0.0.1` and `::1`. Use a trusted machine
for loopback. For a remote TLS proxy add `--host peers.example.org --tls`
before the subcommand. Use `--ca path/to/root.pem` to enable TLS with
a private trust store. The client verifies the server name and certificate.
A failed request exits with status 1 and writes a diagnostic to standard
error.

```python
from pathlib import Path
from client import Client

directory = Client(port=7001, token_file=Path.home() / ".config/directory.key")
lease = directory.claim("reports", "127.0.0.1", 8010, ttl_ms=60_000)
try:
    print(directory.lookup("reports"))
    directory.renew("reports", lease, ttl_ms=60_000)
finally:
    directory.drop("reports", lease)
```

Python callers can inspect `ServerError.code` for server errors.
Malformed replies raise `ProtocolError`, while local validation and
transport failures raise `ValueError` or `OSError`.
