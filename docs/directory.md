# Who can withdraw a listing?

In the original peer index, a search returned the publisher’s address.
The server then waited for a download receipt on the same socket it used
for registrations. If the reader disconnected, the next publisher’s
registration could be mistaken for that receipt.

Here a lookup ends with the address. The directory never waits for a
download. A reader can disappear mid-transfer without affecting another
peer’s right to register or renew a listing.

## Follow a lease through a handoff

A listing belongs to one principal inside one tenant. Any principal in
that tenant can look it up. The owner needs the lease ID to renew or
withdraw it. Consider a publisher moving to a different port.

| Event | Result |
| --- | --- |
| Alice claims `tides` on port 7010. | The directory returns ID A. |
| Bob looks up `tides` in the same tenant. | He sees the address, port and remaining time. |
| Alice drops A, then claims `tides` on port 7011. | She receives a new ID B. |
| A delayed retry of the first drop arrives. | The directory returns `ERR STALE`. Port 7011 stays listed. |
| Bob tries to renew B using his own credential. | The directory returns `ERR STALE`, even with the correct ID. |

Each claim gets a fresh 128-bit ID. A renewal keeps the current
ID. It sets the deadline relative to the time the server processes the
renewal. A retry can therefore move the deadline again. A delayed drop
for that same ID can still cancel a renewed lease. Serialize updates for
a single claim if their order matters.

## Commands

Each line below omits the credential prefix and final LF. A request uses
a fresh connection. Names contain 1 to 64 lowercase ASCII letters, digits,
underscores or hyphens. Use four decimal IPv4 octets, ports from 1 to
65535 and lifetimes from 100 to 3600000 milliseconds. Decimal fields
have no signs or leading zeros. An ID contains 32 lowercase hex digits.

| Command | Success |
| --- | --- |
| `CLAIM name ip port ttl_ms` | `OK LEASE id` |
| `LOOKUP name` | `OK AT ip port remaining_ms` |
| `RENEW name id ttl_ms` | `OK` |
| `DROP name id` | `OK` |

The directory checks command syntax before lease state. Malformed commands
return `ERR BAD`. A live name returns `ERR TAKEN` on claim, even when the
same owner retries or the tenant is full. A new name returns `ERR FULL`
when every slot holds a live lease. A missing or expired name returns
`ERR MISSING` on lookup, renewal or withdrawal. Owner and ID checks apply
only to live leases. A failed owner or ID check returns `ERR STALE`.

If the claim reply is lost, a lookup cannot recover its ID. Wait for the
lease to expire before trying again. Choose the initial lifetime with
this failure in mind. Renew well ahead of expiry. A successful
`RENEW` returns `OK`. Only `LOOKUP` reports the time remaining at the
server, rounded up to the next millisecond.
The endpoint may disappear before a reader connects. Treat it as
publisher-supplied data and check it against local routing policy.

## Expiry and capacity

The [replicated directory](cluster.md) stores leases in PostgreSQL and
uses the writer’s wall clock. The rest of this section describes standalone
servers.

Each tenant has a separate lock. Under that lock the server samples a
monotonic clock, checks the lease and copies the reply. It releases the
lock before writing to the socket. A lease expires at its deadline.
Restarting the process removes every listing. The server ignores the
`ROOT` argument because it keeps all leases in memory. Pass `-` in that
position. Some operating systems pause the monotonic clock during
suspend. Expiration follows the server clock, so a wall clock can show
a longer interval.

If a Rust worker panics while holding a tenant lock, the server returns
`ERR IO` on further requests to that tenant. Restart the process after
investigating the failure. A restart requires every publisher to register
again.

The [C table](../c/directory_table.h) keeps a sorted array per tenant.
Lookup and renewal use binary search. Inserting or removing a record can
move the rest of the array. It grows on demand up to the configured
lease limit. If the array fills, a claim checks whether any records could
have expired before growing the array or returning `ERR FULL`. A shorter
renewal brings that check forward. Expired data can occupy allocated
memory until a later claim reuses it. The array retains its peak capacity
until shutdown.

On the reference arm64 build, one C lease occupies 192 bytes. A tenant
that reaches 4,096 entries retains 768 KiB of lease storage. If all
10,000 tenants reached that size, the arrays alone would occupy about
7.3 GiB. The [load test](scale.md) used one entry per tenant. Size each
shard for peak occupancy and leave room for the runtime and sockets.

The Go and Rust servers use a hash table per tenant. They check each
record’s deadline on access and can reclaim expired records in one pass
when a tenant reaches its limit. None of the servers sweep every tenant
to process one claim.

[Clock tests](../tests/directory_clock.c) advance time explicitly and compare
the C table with a direct array indexed by key. The [Go](../go/service_test.go)
and [Rust](../rust/src/service.rs) tests check renewal, handoff and the
deadline boundary with explicit timestamps. [Socket tests](../tests/test_directory.py)
exercise the original missing receipt, delayed withdrawals, overlapping
credentials, concurrent claims and restart. They also compare replies with
a model of two tenants sharing the same set of names.

To check that the C tests can detect a regression, run
`python3 tests/mutations.py`. It first compiles and runs the original
clock test. In a temporary directory it then changes one rule at a time,
including the expiry comparison, rounding, reclamation, owner and lease ID
checks. Each run must fail at the expected assertion. A compiler error or
an unrelated crash fails the experiment.

For a cross-language check, run `make compare`. The
[comparison](../tests/compare.py) fills a tenant’s only slot and submits
the same commands to all three servers. A Python model predicts each
reply from the command syntax, the occupied name and the caller’s
identity. The test checks that the original listing survives.

Before filling the slot, each server also runs through 32 successive
handoffs. The test checks renewals, reader lookups and withdrawals.
It compares the returned endpoint and the range of valid lifetimes,
since each process generates its own IDs and samples its own clock.
