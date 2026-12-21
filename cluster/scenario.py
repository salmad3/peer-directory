"""Race publishers, then carry the winning lease across writer promotion."""

import re
import time
from concurrent.futures import ThreadPoolExecutor

from stack import LANGUAGES
from support import NEIGHBOR, OTHER

SCHEMA = "directory"


class Scenario:
    read = "LOOKUP published"

    def __init__(self, app):
        self.app = app

    def validate(self, reply):
        match = re.fullmatch(rb"OK AT 127\.0\.0\.1 (\d+) (\d+)\n", reply)
        if not match or int(match[1]) != self.port or not 0 < int(match[2]) <= 600000:
            raise AssertionError("wrong listing or lifetime")

    def check(self, lang):
        self.validate(self.app.request(lang, self.read))

    def prepare(self):
        call = self.app.request

        def claim(i):
            return call(LANGUAGES[i], f"CLAIM published 127.0.0.1 {7010 + i} 600000")

        with ThreadPoolExecutor(3) as pool:
            responses = list(pool.map(claim, range(3)))
        assert responses.count(b"ERR TAKEN\n") == 2
        i = next(
            i
            for i, r in enumerate(responses)
            if re.fullmatch(rb"OK LEASE [0-9a-f]{32}\n", r)
        )
        self.lease = responses[i].split()[2].decode()
        self.port = 7010 + i
        for lang in LANGUAGES:
            self.check(lang)
            assert call(lang, self.read, token=NEIGHBOR) == b"ERR MISSING\n"
            assert (
                call(lang, f"DROP published {self.lease}", token=OTHER)
                == b"ERR STALE\n"
            )
        # Simulate a backward clock step without changing the host clock.
        self.app.lab.a.query(
            "UPDATE directory.lease SET expires = clock_timestamp() + interval '2 hours' WHERE key = 'published'"
        )
        for lang in LANGUAGES:
            assert call(lang, self.read).endswith(b" 600000\n")
        assert call("go", "CLAIM brief 127.0.0.1 7000 100").startswith(b"OK LEASE ")
        time.sleep(0.2)
        assert call("rust", "LOOKUP brief") == b"ERR MISSING\n"

    def missing_during_pause(self, lang, token):
        assert (
            self.app.request(lang, "DROP missing " + "0" * 32, token=token)
            == b"ERR MISSING\n"
        )

    def during_pause(self, lang, i):
        assert self.app.request(
            lang,
            f"CLAIM item{i} 127.0.0.1 {7020 + i} 600000",
            token=self.app.writers[i],
        ).startswith(b"OK LEASE ")

    def after_promotion(self):
        call = self.app.request
        for i, lang in enumerate(LANGUAGES):
            assert call(lang, f"LOOKUP item{i}", token=self.app.writers[i]).startswith(
                f"OK AT 127.0.0.1 {7020 + i} ".encode()
            )
        assert call("rust", f"RENEW published {self.lease} 600000") == b"OK\n"
        assert call("c", f"DROP published {self.lease}") == b"OK\n"
        old = self.lease
        reply = call("go", f"CLAIM published 127.0.0.1 {self.port} 600000")
        assert reply.startswith(b"OK LEASE ")
        self.lease = reply.split()[2].decode()
        assert call("rust", f"DROP published {old}") == b"ERR STALE\n"

    def refuse(self, lang):
        assert self.app.request(lang, f"DROP published {self.lease}") == b"ERR IO\n"

    def mutation(self, index):
        return f"CLAIM sample{index} 127.0.0.1 {8000 + index} 600000", b""

    def reconcile(self, lang, token, index, ack):
        reply = self.app.request(lang, f"LOOKUP sample{index}", token=token)
        if not ack and reply == b"ERR MISSING\n":
            return False
        assert re.fullmatch(
            rf"OK AT 127\.0\.0\.1 {8000 + index} [1-9][0-9]*\n".encode(), reply
        )
        if ack:
            assert re.fullmatch(rb"OK LEASE [0-9a-f]{32}\n", ack)
            lease = ack.split()[2].decode()
            assert (
                self.app.request(
                    lang, f"RENEW sample{index} {lease} 600000", token=token
                )
                == b"OK\n"
            )
        return True
