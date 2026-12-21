# Sustained TCP load

Use a disposable test store and dedicated tenants. The driver opens a
fresh connection to `127.0.0.1` for each command. For a replicated test,
point it at the local proxy and give all servers the same account
manifest. Keep the probe tenant separate from the load tenants.

For [the replicated drill](../docs/cluster.md), add `--tls` to
`cluster/exercise.py` to measure traffic through NGINX and HAProxy.
When invoking the driver directly, pass `--ca-file PATH` to require
TLS 1.3 and verify the certificate for `127.0.0.1`. Each timed request
then includes the handshake. Pass `--proxy-metrics PORT` on a dedicated
HAProxy listener to record per-server session counts during measurement.
Keep unrelated traffic off that listener.

## Run a local baseline

From the repository root, create fresh credentials and start one server.
The server reads a manifest of digests. The driver needs a separate file
containing one raw token per tenant.

```sh
make c
python3 -B - <<'PYTHON'
from pathlib import Path
from tools.provision import private_file, provision

root = Path("build/load")
provision(root, [f"load{i}/test" for i in range(128)])
with private_file(root / "tokens") as stream:
    for key in sorted((root / "keys").glob("*/test.key")):
        stream.write(key.read_text())
PYTHON
build/c-server 9101 build/load/accounts - 128
```

In another terminal, run the driver. For a larger trial supply 2 to
4,096 distinct tokens in a file you own with mode `0600`. Each line
contains 64 lowercase hexadecimal characters followed by LF.

```sh
python3 -B bench/sustain.py --port 9101 --accounts build/load/tokens \
    --seconds 180 --rate 150 --workers 16 > build/sustain.json
```

## What the driver checks

Setup claims `reports` in every tenant with a different loopback port
and checks each endpoint. The timed run alternates `LOOKUP` and
`RENEW` for each tenant. Every lookup must match that tenant's address
and port and return a positive lifetime of at most one hour. Every
renewal uses the lease ID returned at setup and must succeed.

The driver withdraws its own leases after the timed run. An interrupted
run or an unreachable server can leave leases for up to one hour. Let
them expire or start with fresh tenants. A new run stops if a claim
already exists.

## Read the report

Requests follow a fixed schedule independent of response times. The
driver drops arrivals if the scheduler falls over 50 ms behind or if
the number of queued and active requests reaches twice the worker count.
The driver allows five seconds from each scheduled arrival to finish
the request and makes no retries during the timed run.

The JSON includes totals and ten-second intervals grouped by scheduled
arrival. Setup and teardown fall outside the measurements.

- `attempted` counts scheduled arrivals. `sent` counts worker attempts,
  including failed connections. The difference is `dropped`.
  `drop_reasons` distinguishes late scheduling from a full queue.
- `ok`, `rejections` (busy or full), `deadlines`, `errors` (transport,
  empty reply or I/O failure) and `mismatches` sum to `sent`.
- `lag_ms` measures the wait until a worker starts. `latency_ms` includes
  that wait and all outcomes through completion. `ok_latency_ms` covers
  successful checks only. Percentiles use nearest rank. Empty samples
  produce `null`.
- `operations` counts attempts by command. `elapsed_seconds` includes
  the time needed to finish outstanding work.

Exit status 0 means every scheduled check passed. Status 1 indicates a
drop or failed check. Status 2 indicates a driver, setup or cleanup failure.
Loopback measurements exclude traffic over the external network.
