# Does a full tenant slow down its neighbor?

Two tenants register the same name at different ports. One tenant looks
up that name. Two writers in the other tenant repeatedly withdraw and
reclaim disjoint sets of names. A lookup that returns the writers’ port
fails the run.

## What the reader saw

The reader’s latency rose when the writers started. Filling the writers’
table had a smaller effect. Each value below is the median of the 95th
percentiles from three runs. Increasing the table from 64 to 4,096 leases
shifted that median by at most 0.022 ms. The direction varied across
implementations.

| Server | Reader alone | Writers with 64 leases | Writers with 4,096 leases |
| --- | ---: | ---: | ---: |
| C | 0.1456 ms | 0.2460 ms | 0.2297 ms |
| Go | 0.1325 ms | 0.2654 ms | 0.2632 ms |
| Rust | 0.1070 ms | 0.2230 ms | 0.2450 ms |

The slowest measured lookup took 72.3 ms during the smaller writer
workload on Rust. Timing from the client leaves the cause of that delay
unresolved.

## How the load changes

The reader first makes 1,024 requests alone. The writers then rotate 64
active names while the reader continues. In the next phase the writers
rotate those same names in a table with 4,032 additional live leases.
The full table holds 4,096 entries between rotations and can dip to
4,094 while both writers hold vacant slots.

Each loaded phase has 16 windows. The three client threads start each
window together. The reader makes 64 lookups. Each writer drops and
reclaims 32 names. A thread waits for its own reply before sending
another request, so a delayed reply reduces offered load. A barrier
aligns the starts of windows without forcing individual calls to overlap.

## When all leases expire

In a separate phase the writers’ tenant renews each lease for 250 ms.
Early leases can expire while later ones are still renewing. The harness
waits 350 ms after the final reply, then claims 4,096 different names
without first looking up or dropping any expired name.
The harness verifies that every old name is absent, every replacement
resolves, an additional claim fails with `ERR FULL` and the other tenant
still has its original endpoint.

All three implementations reclaimed every slot in every repetition.
The first claim after the pause took 0.49 to 1.24 ms across the nine
processes. Median latency for subsequent claims ranged from 0.085 to
0.113 ms. The first request includes the cost of resuming after an idle
period as well as reclaiming expired entries.

## Reproduce the measurements

From the repository root, build all three servers and run the
[experiment](../bench/churn.py) on a quiet host.

```sh
make ports
python3 -B bench/churn.py > build/churn.json
```

On an arm64 Mac with 14 logical CPUs, each repetition started a fresh
process for each server in turn. The starting language rotated across runs.
The key sequence and phase order stayed fixed, so warming and elapsed
time can affect the comparison. The [recorded results](../bench/churn.json)
include sample sizes, nearest-rank percentiles and maxima for each
repetition.

Timing starts before the Python client opens a loopback connection and
ends after it reads the reply through EOF. Client scheduling, TCP setup,
authentication and server work all contribute. The trial uses no TLS or
retries. It exercises a tenant at its lease limit with three clients.
It does not establish a throughput ceiling or a latency guarantee.
