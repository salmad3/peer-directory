# What happens when tenants share a server?

Each implementation ran once with 10,000 tenant credentials. All three
completed the workload without a retry. A separate burst released 1,000
readers on distinct connections. The server returned the expected result
to every reader on the first attempt in each run.

[Raw measurements](../bench/scale.json) · [Driver](../bench/scale.py) · [Checks](../bench/workload.py)

## Workload

Each tenant claims `reports` under the same principal name with a distinct
port. After all 10,000 claims, each tenant renews and reads its listing
twice. A wrong port, invalid remaining life or rejected renewal fails the
run. The long lease keeps expiry out of this test. The [churn
experiment](churn.md) measures what happens when a full table expires.

The driver runs 32 closed-loop client threads on the same machine as the
server. Each request opens a TCP connection on loopback. Latency includes
connection setup, the response body and connection close. The driver
computes the nearest-rank percentiles separately for each phase.
Throughput covers both phases and includes client scheduling and checks.

| Server | Claim p99 | Renew and look up p99 | Requests/s | Elapsed |
| --- | ---: | ---: | ---: | ---: |
| C | 6.98 ms | 7.52 ms | 8,713 | 5.74 s |
| Go | 7.84 ms | 8.07 ms | 8,051 | 6.21 s |
| Rust | 10.77 ms | 7.58 ms | 8,412 | 5.94 s |

## A burst of readers

The driver opens 1,000 sockets and sends one authenticated read per
tenant, withholding the last LF. While those headers remain incomplete,
another tenant issues a complete read. The driver then sends all missing
line endings in a loop. It checks each reply against the expected
tenant. Only an explicit `ERR BUSY` on a read qualifies for a retry.
A disconnect or an unexpected reply fails the run. The burst falls
outside the throughput figures above.

| Server | Independent read | Send all line endings | Collect all first replies |
| --- | ---: | ---: | ---: |
| C | 0.75 ms | 4.83 ms | 32.75 ms |
| Go | 0.66 ms | 5.29 ms | 32.94 ms |
| Rust | 0.51 ms | 4.92 ms | 31.45 ms |

Both burst intervals start when the driver begins releasing the readers.
The server can complete early reads while later ones are still arriving.
The service has 32 workers. The test keeps 1,000 connections open and
places their requests close together.

## Reproduce the trial

Run the following command with a descriptor limit of at least 4096
and room for fresh temporary data.

```sh
make bench BENCH_ARGS="--tenants 10000 --workers 32 --rounds 2 --headers 1000"
```

The recorded runs used macOS 27.3 on Apple silicon with 14 logical CPUs,
Python 3.14, Go 1.27.4 and Rust 1.99.1. The C build used the system
compiler and OpenSSL 3.6.2. The memory sample in the JSON is the resident
set after the workload. Peak usage can be higher.

Each result describes a short run on a shared development machine. Client
and server compete for CPU. Idle time between requests depends on response
time. The runs exclude TLS, physical networks and failover. They establish
that the tested workloads completed. Production sizing needs a traffic
distribution, sustained arrival rates and service objectives.
