"""Discover a file server on loopback and verify the exact bytes downloaded."""

import argparse
import hashlib
import importlib.util
import itertools
import os
import secrets
import sys
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LANGUAGES = ("c", "go", "rust")
LOCAL = "127.0.0.1"
PAYLOAD = bytes(range(256)) + b"\x00"


def load(name, path):
    # Both projects call their Python package "client". Load each from its
    # trusted checkout under a distinct name, including its relative imports.
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@contextmanager
def running(server_class, binary):
    accounts = [
        (secrets.token_hex(32), "archive", role) for role in ("publisher", "reader")
    ]
    with server_class(binary=binary, accounts=accounts) as server:
        paths = {}
        for secret, _, role in accounts:
            path = server.root.parent / f"{role}.token"
            path.touch(mode=0o600, exist_ok=False)
            path.write_text(secret + "\n", encoding="ascii")
            paths[role] = path
        yield server, paths


def matches(endpoint, server):
    return (
        endpoint.ip == LOCAL
        and endpoint.port == server.port
        and server.proc.poll() is None
    )


@contextmanager
def expect_error(api, code):
    try:
        yield
    except api.ServerError as exc:
        if exc.code != code:
            raise
    else:
        raise AssertionError(f"expected ERR {code}")


def transfer(peer_api, file_api, index, peer_tokens, store, file_tokens):
    publisher = peer_api.Client(port=index.port, token_file=peer_tokens["publisher"])
    reader = peer_api.Client(port=index.port, token_file=peer_tokens["reader"])
    uploader = file_api.Client(port=store.port, token_file=file_tokens["publisher"])
    source = store.root.parent / "source.bin"
    source.write_bytes(PAYLOAD)
    digest = hashlib.sha256(PAYLOAD).hexdigest()
    expected = file_api.Status(digest, len(PAYLOAD), "done")
    if uploader.put(source) != expected:
        raise AssertionError("unexpected upload status")

    # The digest is also a valid directory key. No file token or lease ID
    # appears in a lookup reply.
    first = publisher.claim(digest, LOCAL, store.port)
    endpoint = reader.lookup(digest)

    # The directory can advertise another port. The downloader must reject it.
    wrong = reader.claim("other", LOCAL, index.port)
    advertised = publisher.lookup("other")
    if not matches(advertised, index):
        raise AssertionError("lookup changed the advertised endpoint")
    if matches(advertised, store):
        raise AssertionError("accepted a different loopback port")
    reader.drop("other", wrong)

    if not matches(endpoint, store):
        raise RuntimeError("refusing an unexpected file server")
    downloader = file_api.Client(
        host=endpoint.ip, port=endpoint.port, token_file=file_tokens["reader"]
    )
    destination = index.root.parent / "received.bin"
    if (
        downloader.get(digest, destination) != expected
        or destination.read_bytes() != PAYLOAD
    ):
        raise AssertionError("the received file differs from the original")

    publisher.drop(digest, first)
    with expect_error(peer_api, "MISSING"):
        reader.lookup(digest)
    second = publisher.claim(digest, LOCAL, store.port)
    with expect_error(peer_api, "STALE"):
        publisher.drop(digest, first)
    if not matches(reader.lookup(digest), store):
        raise AssertionError("a delayed withdrawal changed the new listing")
    publisher.drop(digest, second)
    with expect_error(peer_api, "MISSING"):
        reader.lookup(digest)


def binaries(root):
    paths = {lang: root / "build" / f"{lang}-server" for lang in LANGUAGES}
    for path in paths.values():
        if not path.is_file() or not os.access(path, os.X_OK):
            raise SystemExit(f"Missing {path}. Run make ports in {root}.")
    return paths


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--file-transfer",
        type=Path,
        default=ROOT.parent / "resumable-file-transfer",
        help="trusted resumable-file-transfer checkout with all three servers built",
    )
    files = parser.parse_args().file_transfer.resolve()
    indexes = binaries(ROOT)
    stores = binaries(files)
    support = load("paired_support", ROOT / "tests/support.py")
    peer_api = load("paired_peers", ROOT / "client/__init__.py")
    file_api = load("paired_files", files / "client/__init__.py")

    for peer, storage in itertools.product(LANGUAGES, repeat=2):
        with (
            running(support.Server, indexes[peer]) as (index, peer_tokens),
            running(support.Server, stores[storage]) as (store, file_tokens),
        ):
            transfer(peer_api, file_api, index, peer_tokens, store, file_tokens)
        print(
            f"directory={peer} files={storage} verified {len(PAYLOAD)} bytes and lease handoff"
        )


if __name__ == "__main__":
    main()
