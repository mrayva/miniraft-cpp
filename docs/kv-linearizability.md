# KV linearizability under process faults

`tools/faults/kv_linearizability.py` complements the [Maelstrom
checks](maelstrom.md) with real processes: five durable `kv` servers on
localhost (`--durable --snapshots 50 --election-timeout-ms 300`), ten concurrent
clients, and a nemesis that

- kills one or two servers with SIGKILL and restarts them from disk,
- pauses a server with SIGSTOP and resumes it,
- partitions one or two servers from the rest.

Every server reaches every peer through its own TCP proxy (each server's
`--node` list names proxy ports for its peers), so a partition cuts both
proxies of each pair across the split and drops their connections. Clients
connect to server ports directly, as in Jepsen.

```sh
cmake --build build --target kv
tools/faults/kv_linearizability.py --seconds 60 --seed 1
tools/faults/kv_linearizability.py --binary path/to/asan/examples/kv --keep
```

Clients write unique values and read with consistent (quorum-confirmed) reads.
Keys rotate every 5 s, as Jepsen's independent keys do, which keeps each
history small. Each key's history is checked with a Wing-Gong/Lowe search with
memoization, the algorithm Porcupine uses. A write that times out, loses its
connection or returns an error that may still commit is treated as possibly
applied; a failed read is discarded. Before reporting, the script corrupts one
read in the busiest history and requires the checker to reject it. Exit status
0 means every key was linearizable, no server exited unexpectedly, and no
server log has a sanitizer report.

The `Linearizability` workflow (`.github/workflows/linearizability.yml`) also
runs this harness nightly and on demand for 60 s. Its seed is the run number
followed by the attempt, printed in the log; a `seed` input replays a given
schedule. Server logs are uploaded when it fails.

## Results (2026-11-30)

| Seed | Build | Seconds | Operations | ok | info | fail | Faults | Result |
|---|---|---|---|---|---|---|---|---|
| 1 | release | 60 | 16804 | 16743 | 29 | 32 | 3 kills, 5 partitions, 1 pause | linearizable |
| 2 | release | 60 | 17252 | 17174 | 34 | 44 | 3 kills, 2 double kills, 3 partitions, 1 pause | linearizable |
| 3 | release | 60 | 16483 | 16370 | 49 | 64 | 1 kill, 4 double kills, 4 partitions, 1 pause | linearizable |
| 4 | ASan | 30 | 8640 | 8612 | 16 | 12 | 4 kills, 1 pause | linearizable |

A direct check confirmed that partitions bite: with server 1 isolated, a
write through it timed out while one through the majority committed, and after
healing writes through server 1 committed again.

## Limits

One machine, so no clock skew and no real packet loss or delay; partitions are
clean cuts. Membership changes, learners and the idempotent client are not
exercised, and power loss is not simulated (SIGKILL keeps the page cache).
