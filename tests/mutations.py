"""Compile single-fault copies and require the specific failing assertion."""

import os
import re
import shlex
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TABLE = Path("c/directory_table.h")
TEST = Path("tests/directory_clock.c")

# Name, unique expression, replacement, expected assertion in the clock test.
FAULTS = [
    (
        "serve at expiry",
        "now >= d->items[i].expires",
        "now > d->items[i].expires",
        "find_lease(&d, a.key, deadline) == NULL",
    ),
    (
        "round down lifetime",
        "1 + (live->expires - now - 1) / NS_PER_MS",
        "(live->expires - now) / NS_PER_MS",
        "remaining_ms(&a, deadline - NS_PER_MS - 1) == 2",
    ),
    (
        "reclaim one tick late",
        "now >= d->reap_after",
        "now > d->reap_after",
        "claim_lease(&d, &b, deadline) == APPLIED",
    ),
    (
        "ignore shorter renewal",
        "note_deadline(d, item->expires);",
        "",
        "claim_lease(&d, &c, 1200) == APPLIED",
    ),
    (
        "ignore owner",
        "strcmp(item->owner, request->owner)",
        "0",
        "change_lease(&d, DROP, &other, 201) == STALE",
    ),
    (
        "ignore generation",
        "CRYPTO_memcmp(item->id, request->id, sizeof item->id - 1)",
        "0",
        "change_lease(&d, DROP, &first, 202) == STALE",
    ),
]


def run(work, source, compiler):
    (work / TABLE).write_text(source, encoding="utf8")
    subprocess.run(compiler, cwd=work, check=True, timeout=30)
    return subprocess.run(
        [work / "clock"],
        cwd=work,
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )


def main():
    cc = shlex.split(os.environ.get("CC", "cc"))
    pkg = shlex.split(os.environ.get("PKG_CONFIG", "pkg-config"))
    flags = subprocess.check_output(
        [*pkg, "--cflags", "--libs", "libcrypto"], text=True
    )
    compiler = [
        *cc,
        "-std=c17",
        "-Wall",
        "-Wextra",
        "-Wpedantic",
        "-Werror",
        str(TEST),
        "-o",
        "clock",
        *shlex.split(flags),
    ]
    source = (ROOT / TABLE).read_text(encoding="utf8")
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        (work / TABLE.parent).mkdir()
        (work / TEST.parent).mkdir()
        shutil.copyfile(ROOT / TEST, work / TEST)
        baseline = run(work, source, compiler)
        baseline.check_returncode()
        if baseline.stdout != "Lease deadlines and 20000 model transitions passed\n":
            raise RuntimeError("baseline test did not complete")
        for name, old, new, assertion in FAULTS:
            if source.count(old) != 1:
                raise RuntimeError(f"{name}: expected one injection site")
            result = run(work, source.replace(old, new), compiler)
            signature = rf"tests/directory_clock\.c:[0-9]+: {re.escape(assertion)}\n"
            if result.returncode != 1 or not re.fullmatch(signature, result.stderr):
                raise RuntimeError(f"{name}: unexpected test result {result!r}")
            print(f"Rejected fault '{name}' at {assertion}")


if __name__ == "__main__":
    main()
