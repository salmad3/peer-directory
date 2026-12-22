# Peer directory

A publisher registers an IPv4 address and port under a name. Readers
can look up that name until the lease expires or the publisher withdraws
it. The C, Go and Rust servers keep each tenant’s listings separate.

[Lease protocol](docs/directory.md) · [Client](docs/client.md) · [Operations](docs/operations.md) · [Replication](docs/cluster.md) · [Load test](docs/scale.md)

## When a publisher changes ports

The original index waited for a receipt after returning a search result.
If the reader disappeared, the next publisher’s registration could be
mistaken for that receipt. Here the lookup ends with the reply, and each
new claim gets a fresh lease ID.

| Operation | Directory state |
| --- | --- |
| Claim `reports` at port 7010 | The publisher receives lease A. |
| Drop A and claim `reports` at port 7011 | The same publisher receives lease B. |
| Retry the delayed drop for A | The server returns `ERR STALE`. Readers still find port 7011. |

A renewal keeps its lease ID. The server checks the principal and ID
under the tenant lock, so a delayed operation for a previous lease
cannot change the new listing.

## Try a handoff

Use a C17 compiler, Make, pkg-config, OpenSSL 3 development headers
and Python 3.10 or later. Run from the repository root. The setup
command requires a new directory.

```sh
make c
python3 tools/provision.py build/lab north/publisher
build/c-server 9101 build/lab/accounts - 8
```

In another terminal at the same root, claim and replace a listing. The
second attempt to drop the old lease should return `STALE`. The lookup
should still return port 7011.

```sh
peer_directory() {
    python3 -m client --port 9101 --token-file build/lab/keys/north/publisher.key "$@"
}
lease=$(peer_directory claim reports 127.0.0.1 7010 |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["lease"])')
peer_directory drop reports "$lease"
peer_directory claim reports 127.0.0.1 7011
if ! peer_directory drop reports "$lease"; then
    peer_directory lookup reports
fi
```

## How much does another tenant's traffic matter?

A reader looked up one name while two writers in a different tenant
withdrew and reclaimed listings. In the C runs, the median p95 lookup
time rose from 0.146 ms alone to 0.246 ms with the writers active.
Filling their table to 4,096 entries moved it to 0.230 ms. The
[experiment](docs/churn.md) shows all three implementations and checks
that every expired slot can be reused.

## Run several servers on one shard

A publisher can claim a name through C, renew it through Go and withdraw
it through Rust. The three servers share a PostgreSQL writer. The lease
and its ownership checks survive application restarts and promotion of the
synchronous standby.

Run `make verify-ha` to [exercise failover](docs/cluster.md). The drill
stops each server, changes the database writer under load and checks every
acknowledged write. The [operations guide](ops/README.md) covers HAProxy
routing, replay lag and alerts. The [traffic driver](bench/sustain.md)
measures latency from each scheduled arrival.

A lost claim reply can leave a listing live. The [network drill](docs/hosts.md)
checks that case during a partition. The [restore drill](docs/restore.md)
verifies backed-up listings offline, clears them and rejects old lease IDs
after publishers register again.

The [client](docs/client-failover.md) can renew an existing lease
through a second ingress. After [recovery from archived WAL](docs/site-recovery.md),
a withdrawn endpoint can reappear. The directory clears restored leases
before accepting new claims.

## Recovery under load

The directory and the [file service](https://github.com/salmad3/resumable-file-transfer)
passed [three of nine trials](docs/replication-waits.md#repeat-trials-after-promotion)
on one Mac with a shared SSD. They passed twice in a row, short of
our target of three consecutive passes.

After standby promotion, each client scheduled 40 workflows per second
for five minutes across 10,000 tenants. Each service had to complete
12,000 workflows and verify its restore. The final trial ended with 317
missed starts across both clients.

In trial 7 the directory recovered all 10,000 tenant generations and
cleared the old leases. The file backup failed for an unknown reason.
In trial 8 the directory client received 50 empty replies.
[Fault tests](docs/replication-waits.md#where-the-replies-went) reproduced the symptom when all routes closed. The logs cannot
establish which writes committed. A complete `ERR NOROUTE` now
identifies a command that never reached an application server.

Performance across independent hosts remains unverified. The separate
[writer loss test](docs/under-load.md#abrupt-writer-loss-during-traffic)
covers requests in flight during failover.

## Verify the implementations

On each push, [GitHub Actions](.github/workflows/verify.yml) runs a
15-second replication workload. The paired trials run separately.
The [scheduling analysis](docs/isolation.md) explains how the clients
count missed starts.

```sh
make test-c     # Include the deterministic lease clock
make ports      # Build C, Go and Rust
make compare    # Compare replies with an independent model
make verify     # Include fault injection, sanitizers and Go race detection
```

The [verification guide](docs/verification.md) covers toolchains, TLS and
the [10,000-tenant trial](docs/scale.md). With the companion file server,
[run all nine pairings](docs/paired.md) to discover and download a file.

The standalone directory keeps leases in memory. A restart
clears every listing. Treat published endpoints as untrusted input and
authenticate the peer separately before exchanging data.
