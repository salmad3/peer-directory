"""Race live adapters for a single tenant slot and reclaim it twice."""

import re
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from itertools import cycle
from threading import Barrier

from lab import wait_for
from stack import LANGUAGES, LIMIT
from support import NEIGHBOR


def generation(reply):
    match = re.fullmatch(rb"OK LEASE ([0-9a-f]{32})\n", reply)
    if not match:
        raise AssertionError("expected lease generation")
    return match[1].decode()


def check_limits(app):
    call = partial(app.request, token=NEIGHBOR)

    def claim(lang, name):
        return call(lang, f"CLAIM {name} 127.0.0.1 7000 600000")

    reserved = {}
    for lang, i in zip(cycle(LANGUAGES), range(LIMIT - 1)):
        name = f"reserved-{i}"
        reserved[name] = generation(claim(lang, name))

    gate = Barrier(len(LANGUAGES), timeout=5)

    def compete(lang):
        gate.wait()
        return claim(lang, lang)

    with ThreadPoolExecutor(len(LANGUAGES)) as pool:
        replies = dict(zip(LANGUAGES, pool.map(compete, LANGUAGES), strict=True))
    winners = [name for name, reply in replies.items() if reply != b"ERR FULL\n"]
    assert len(winners) == 1, "exactly one new lease should fit"
    name = winners[0]
    lease = generation(replies[name])
    for lang in LANGUAGES:
        if lang != name:
            assert call(lang, f"LOOKUP {lang}") == b"ERR MISSING\n"
    # Renewal consumes no slot. Dropping and reclaiming the same name must
    # invalidate the old generation even while the tenant is full.
    assert call("c", f"RENEW {name} {lease} 600000") == b"OK\n"
    assert call("go", f"DROP {name} {lease}") == b"OK\n"
    renewed = generation(claim("rust", name))
    assert call("c", f"DROP {name} {lease}") == b"ERR STALE\n"
    assert claim("go", "extra") == b"ERR FULL\n"

    assert call("rust", f"RENEW {name} {renewed} 100") == b"OK\n"
    wait_for(
        lambda: call("go", f"LOOKUP {name}") == b"ERR MISSING\n",
        "shortened lease did not expire",
        seconds=4,
    )
    reserved["extra"] = generation(claim("c", "extra"))
    assert claim("rust", name) == b"ERR FULL\n"
    for lang, (name, lease) in zip(cycle(reversed(LANGUAGES)), reserved.items()):
        assert call(lang, f"DROP {name} {lease}") == b"OK\n"
