"""Use the same name and principal in every tenant and check distinct endpoints."""

import re


def publish(i, send):
    reply = send(f"CLAIM reports 127.0.0.1 {10000 + i} 3600000")
    match = re.fullmatch(rb"OK LEASE ([0-9a-f]{32})\n", reply)
    if not match:
        raise AssertionError("claim failed")
    return match[1].decode()


def read(i):
    def valid(line):
        pattern = rb"OK AT 127\.0\.0\.1 %d [1-9][0-9]*\n" % (10000 + i)
        return re.fullmatch(pattern, line) and int(line.split()[-1]) <= 3600000

    return "LOOKUP reports", valid


def verify(i, count, lease, rounds, send):
    command, valid = read(i)
    for _ in range(rounds):
        if send(f"RENEW reports {lease} 3600000") != b"OK\n":
            raise AssertionError("renewal failed")
        if not valid(send(command)):
            raise AssertionError("wrong tenant, expiry or malformed reply")
