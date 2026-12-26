# Verify lease handoffs across tenants

Use [fleet.py](../bench/fleet.py) to measure how often a client can hand
a name to a new endpoint while other tenants change registrations.
Each command opens a fresh TLS 1.3 connection. HAProxy can route a lookup
or withdrawal to a different server than the one that issued the lease.

Use [client checkpoints](checkpoints.md) to retain progress through a
failed metrics scrape or a broken tunnel. The [paired trial](concurrent.md)
compares this workload with the companion service active and idle.

A client claims a unique name for 60 seconds and checks that a neighboring
tenant cannot find or withdraw it. The client renews for 30 seconds and
reads back the endpoint. After withdrawing the lease, the client claims
the same name on a different port. The server must issue a new lease ID
and reject a delayed withdrawal that carries the old ID.

The client checks that the successor still resolves, withdraws it and
confirms that the name is absent. Both positive lookups must return
the expected address and port. The driver bounds remaining lifetime
by the granted duration and the time since it sent the request.
Only a handoff that passes every check contributes to `verified_handoffs`.

## Run on one machine

The example schedules 40 handoffs per second for five minutes across
10,000 tenants. A successful run opens 132,000 connections. The driver
requires enough arrivals to reach every tenant. Use an empty database
and allow space for PostgreSQL WAL even though clients withdraw leases.
This trial measures churn. At most one lease per worker remains active
during a successful run. See the [churn study](churn.md) for tests with
a populated directory.

Install the [cluster dependencies](cluster.md) and OpenSSL. Run from
the repository root as an unprivileged user.

```sh
make ha
python3 -B bench/fleet_tests.py
python3 -B bench/fleet.py local --tenants 10000 --rate 40 \
  --seconds 300 > build/fleet.json
```

Local mode starts three PostgreSQL processes, the C, Go and Rust servers,
the monitor, HAProxy and NGINX. They share one machine and its resources
with the load generator. The driver removes its temporary cluster on exit.

## Run from a separate client

Use an isolated test deployment you control. Generate fresh credentials
outside the checkout in a private location. The directory must be new.

```sh
python3 -B bench/fleet.py provision --tenants 10000 \
  --directory "$HOME/fleet-lab"
```

Install `manifest` on each [server](cluster.md#configure-the-writer) and
`probe.key` on the [monitor](../ops/README.md). Keep `accounts` on the
load generator. Both token files need mode 0600 and must belong to the
user reading them. The last manifest row reserves a separate probe tenant.

Terminate TLS in front of HAProxy and restrict access to the test client.
Replace the example IP and CA path below. The driver accepts 127.0.0.1
or an RFC 1918 IPv4 address on an unprivileged port. The certificate must
include the listener's IP address in its subject alternative names.

```sh
python3 -B bench/fleet.py run --host 10.10.0.2 --port 9443 \
  --ca-file /etc/fleet-lab/ca.crt --accounts "$HOME/fleet-lab/accounts" \
  --rate 40 --seconds 300 > fleet.json
```

Local mode requires HAProxy to count every command exactly once and
route traffic to each language. For the same check with `run`, provide
`--proxy-metrics 9111` if the dedicated exporter is reachable on the
generator's loopback interface. Otherwise verify the per-server counters
on the proxy host separately. Aggregate counts cannot identify which
server handled an individual step.

Discard the test cluster and credentials when finished. A second run
against that cluster inherits its state.

## Separate the scheduler from workers

On Linux, add `--isolate-dispatch` to `fleet.py run` when the client
can use CPUs 0, 1 and 2. The scheduler takes CPU 2. Workers and the
checkpoint writer use CPUs 0 and 1. The client reads back the masks
at startup and again at drain. A missing thread or a changed mask
fails the run. The report records the final masks in `dispatch_affinity`.
The client reports Python’s thread switch interval in `thread_switch_ms`
and leaves it unchanged.

Compare `arrival_delay_ms` with `dispatch_ms`. The first measures how late
the scheduler was when it decided whether to admit a workflow. The
second measures how long an admitted workflow waited from its scheduled
time until a worker started. A full queue can reject an on-time arrival.

For each slot, `wake_lag_ms` measures the delay before the scheduler
checks completed work. It includes any overrun from the previous slot.
Then `collection_ms` covers scanning the queue, checking worker results
and releasing finished slots. Both delays count toward the 50 ms limit.
For the first miss, the report gives the paired values in nanoseconds.

The scheduler now submits eligible work before adding the collected
results to the totals and interval reports. It finishes that accounting
before the next checkpoint. If accounting runs past the next fixed
arrival, the overrun appears in the next wake delay. Older runs included
accounting in `collection_ms`. Compare overall arrival delays across
versions.

## Interpret a run

The driver rotates tenants in order and schedules starts independently of
completions. It uses 16 workers by default. The driver drops an arrival if
the scheduler is over 50 ms late or the number of unfinished sequences
reaches twice the worker count. Every drop, bad reply, refusal or
timeout fails the run. A command has five seconds and the full sequence
has 15 seconds from its scheduled start. The driver never retries a
failed command. A missing reply can leave a write with an unknown outcome.

Check the exit status and `passed` before comparing rates. `tenant_successes`
counts distinct tenants with at least one verified sequence. The
30-second intervals group results by scheduled start. `workflow_ms`
includes dispatch delay and all attempted steps, including failures.
Dropped arrivals remain in `scheduled` and have no latency sample.

Rates use the longer of the schedule and the elapsed time including
any work still in flight at the end. Compare `dispatch_ms`, generator
CPU time and per-step latency before attributing delays to the servers.
Tenant count measures the population reached over the run. Use
`--workers` to vary client concurrency.
