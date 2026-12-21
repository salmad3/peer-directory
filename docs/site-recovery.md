# Recover the directory after the archive falls behind

A publisher withdraws an endpoint just before the archive receiver
fails. The last complete log segment still contains the old listing.
Keep the directory offline until you have checked the restored listings
and removed every lease.

## Run the rehearsal

Use the [replicated build](cluster.md#try-a-writer-failure) and the
[backup tools](restore.md#run-the-drill). Include `pg_receivewal` from
the same PostgreSQL installation on `PATH`. Run as an unprivileged user.

```sh
make ha
python3 -B cluster/site_recovery.py
```

The [drill](../cluster/site_recovery.py) creates two private directories
on one machine. It starts [`pg_receivewal`](https://www.postgresql.org/docs/16/app-pgreceivewal.html)
before the base backup. The receiver flushes the write-ahead log (WAL)
as it arrives. The source waits for its designated standby to apply each
write and can acknowledge a client while the archive lags.

After verifying the backup, the controller issues a write and closes
the WAL segment containing it. A named recovery point goes into the next
segment. The drill uses a fresh database on timeline 1 and restores only
complete segments through the named point. Recovery across prior timeline
changes also requires the corresponding history files.

This short run uses no replication slot. If a receiver falls behind,
the source can recycle WAL before the receiver fetches it. For continuous
archiving, provision a [physical replication slot](https://www.postgresql.org/docs/16/warm-standby.html#STREAMING-REPLICATION-SLOTS),
set a retention budget with `max_slot_wal_keep_size` and monitor slot
status and free space. A lost segment can require a new base backup.

## Interrupt the archive

The client records a successful operation in a journal outside the
source directory. Once the receiver has flushed the change to a
`.partial` file, the controller kills the receiver. The client records
another successful operation before shutdown. The test client syncs each
journal entry and syncs the parent directory when it creates the file.
The servers provide no off-site receipt store.

The controller stops every source database and removes the source
directory. It verifies the backup and archived segment digests before
PostgreSQL [pauses replay](https://www.postgresql.org/docs/16/runtime-config-wal.html#RUNTIME-CONFIG-WAL-RECOVERY-TARGET)
at the target. The controller forces an immediate restart while paused.
Both attempts must stop at the recorded log position with identical data.
A missing or altered journal blocks promotion.

After promotion, the controller resets the temporary recovery settings,
restarts the database and checks that `restore_command` and
`recovery_target_name` are empty. It reconciles the receipts before
starting the servers.
Reads and writes must fail until a new synchronous standby joins.

Separate restore attempts omit a required segment, damage a WAL header
and flip a byte inside a known record payload. `pg_ctl` can report
success as soon as replay starts. Each damaged copy must stop with a
PostgreSQL log entry that says recovery ended before the target. Any
unrelated failure invalidates the run.

## Invalidate restored leases

The [directory checks](../cluster/site_receipts.py) compare the entire
roster against publisher receipts. Two tenants use the same key. The
first claim predates the backup and the second arrives after it. Recovery
must preserve the owner, address, port, generation and granted lifetime
for each listing.

The partial segment contains a withdrawal. The source later acknowledges
a new claim after the receiver stops. Both operations fall outside the
recovery point. The [offline purge](../cluster/restore_checks.py) clears
the entire roster, including the untouched tenant's listing. Publishers
must claim their names again. C, Go and Rust reject the old lease ID and
accept renewals with the new ID. The fresh standby must contain only the
renewed listing.

During an outage, record missing changes separately from leases cleared
deliberately. Check clock synchronization before accepting new claims.
A publisher needs a fresh lease even when its old listing survived replay.

## Interpret the result

Require a zero exit status and the final JSON report.
`acknowledged_in_partial` names the change excluded by the decision to
use complete segments. `acknowledged_after_disconnect` names the change
that never reached the receiver. Both operations received complete
replies. The drill leaves no pending requests at shutdown.

`marker_to_cut_ms` measures the time between confirmation of the named
recovery point and the start of source shutdown. `archive_disconnect_to_cut_ms`
starts later, when the receiver exits. Asynchronous shipping places no
upper bound on how many acknowledged writes a real outage could lose.

Both recovery timers start when the controller begins shutting down
the source. `cut_to_verified_replay_ms` ends at the first offline inventory
check. `cut_to_proxy_write_read_ms` includes the forced restart and new
standby, ending when a read through HAProxy confirms a new write.
The report breaks out the time spent repeating the recovery check
(`forced_restart_and_recheck_ms`) and testing refusals before the
standby joins (`refusal_checks_ms`).

The source and recovery copy share a disk, network and power supply.
For a regional test, store backups and WAL independently, fence the old
site before promotion and repeat the checks with its network unreachable.
Include detection, archive retrieval and client rerouting in the timing.
