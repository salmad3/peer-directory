# Discover a file and verify the last byte

The old sender padded its last block to 256 bytes. A file containing every
possible byte followed by one extra zero could arrive as 512 bytes. The
[paired example](../examples/transfer.py) sends that 257-byte file through
each combination of directory and file server. It checks the length, the
SHA-256 digest and the bytes on disk.

## Run both services

Clone [resumable-file-transfer](https://github.com/salmad3/resumable-file-transfer)
beside `peer-directory`. Use checkouts you trust because the example loads
both Python clients and starts the compiled servers. Run these commands
from `peer-directory`.

```sh
make -C ../resumable-file-transfer ports
make paired
```

For a different location, set `FILE_TRANSFER` to the path of the other
checkout.

```sh
make -C /path/to/resumable-file-transfer ports
make paired FILE_TRANSFER=/path/to/resumable-file-transfer
```

Each pairing starts fresh processes on temporary loopback ports. The
publisher and reader share a tenant and use separate credentials for
each service. Both accounts can read and write files. The directory
restricts lease changes to the owner.

## What the reader checks

The publisher uploads the file and uses its digest as the directory key.
The reader looks up that name and registers another name pointing to
the directory itself. The registration must succeed before the download
starts, while the reader has no receipt to send.

The reader rejects the second listing because it points to the wrong port.
Before using its file credential, the reader checks the discovered
address and port against the file server that the example started and
confirms the process is still running. This check assumes a trusted
local machine. A remote deployment needs its own routing policy and
authenticated transport.

After the download, the publisher withdraws the listing and registers the
same name again. A delayed withdrawal carrying the previous ID must return
`ERR STALE`. The reader must still find the new listing until its owner
removes it.

Each passing pair prints a line like this one.

```text
directory=c files=rust verified 257 bytes and lease handoff
```

The process exits on the first failed check and cleans up both servers
and their temporary files. A complete run covers all nine pairings of the
C, Go and Rust implementations.
