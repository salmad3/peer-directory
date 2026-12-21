"""Keep a live directory entry for every tenant through the handoff run."""

import re
from concurrent.futures import ThreadPoolExecutor


def prepare(app, accounts):
    def claim(item):
        index, token = item
        reply = app.request(
            "proxy",
            f"CLAIM resident 192.0.2.10 {10000 + index % 40000} 3600000",
            token=token,
        )
        if not re.fullmatch(rb"OK LEASE [0-9a-f]{32}\n", reply):
            raise AssertionError("resident lease was not acknowledged")

        generation = reply.split()[2].decode("ascii")
        return (
            f"fleet{index}|resident|192.0.2.10|{10000 + index % 40000}|{generation}|t"
        )

    with ThreadPoolExecutor(8) as pool:
        return set(pool.map(claim, enumerate(accounts.read_text().splitlines())))


def inventory(writer, workload, roster):
    rows = writer.query("""SELECT tenant,key,host(address),port,generation,
        expires>statement_timestamp()
        FROM directory.lease WHERE tenant LIKE 'fleet%'""").splitlines()
    if len(rows) != workload["tenants"] or set(rows) != roster:
        raise AssertionError("resident lease roster differs from client receipts")
    return {"live_leases_after_churn": len(rows), "matched_generations": len(roster)}


def after_restore(replica, workload):
    # Recovery invalidates every endpoint, including the untouched tenants.
    assert (
        replica.query("SELECT count(*) FROM directory.lease WHERE tenant LIKE 'fleet%'")
        == "0"
    )
    return {"restored_fleet_leases": 0}
