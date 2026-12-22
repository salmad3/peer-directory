# Keep a lease through an ingress failure

Configure both TLS proxies to reach the same directory and enforce the
same tenant permissions. Switching proxies preserves a live lease while
the writer remains available. A [backup restore](restore.md) clears
leases and requires a fresh claim.

```sh
directory() {
    python3 -m client --host peers-a.example.org --port 7443 \
        --fallback peers-b.example.org 7443 --timeout 10 \
        --ca /etc/directory/roots.pem --token-file "$HOME/.config/directory.key" "$@"
}
directory lookup reports
```

In Python, pass `fallback=("peers-b.example.org", 7443)` and `timeout=10`
to the [client](client.md). Use `--tls` for the system trust store or
`--ca` for a PEM bundle that covers both proxies. The client verifies
each proxy against its own hostname before sending credentials. A
certificate verification failure stops the request.

## When the connection fails

Each command gets one deadline, ten seconds by default. Resolution,
TCP, TLS and the reply share that budget. With a fallback, the first
route gets half the time to connect or complete a lookup. The second
can use whatever remains.

If a connection fails before sending, the client can send any command
through the second proxy. Once it starts a write, it allows the full
remaining budget for acknowledgment and never replays it. The client
can repeat a `LOOKUP` once after a lost reply or an explicit
`ERR NOROUTE` from the proxy. Other server errors and malformed headers
stop the operation.

The client prefers the other route on its next command after a transport
failure on the first. A new CLI invocation starts with `--host`.

## Recover a lost acknowledgment

The CLI prints recovery guidance when the server may have committed a
write. In Python, check `getattr(error, "outcome_unknown", False)` on the
original exception. A failure during DNS resolution or the TLS handshake
precedes the write.

| Command | What to do |
| --- | --- |
| `CLAIM` | A lease may exist. `LOOKUP` returns the endpoint and remaining time but cannot recover the lease ID. Wait for expiration before claiming again. |
| `RENEW` | Check the listing and remaining time. Renewing again can extend the lease a second time. |
| `DROP` | Check the listing. Another publisher may already hold the name. Discard the old ID after a `STALE` or `MISSING` response. |

Allow time for both connection attempts before the renewal deadline.
The remaining lifetime in a lookup describes the instant the server
processed it. Transit and retries consume part of that time.
