# Maelstrom linearizability checks

[Maelstrom](https://github.com/jepsen-io/maelstrom) is Jepsen's workbench: it
runs each node as a process speaking JSON over stdin and stdout, simulates the
network between them, injects faults, and checks the recorded client history
with Jepsen's checkers. `examples/maelstrom.cpp` is a miniraft node for its
`lin-kv` workload (read, write and compare-and-swap on integer keys), checked
for linearizability per key with Knossos. Its state machine is the kv
example's `TKv`: writes and compare-and-swap are kv transactions and reads are
range reads ([KV revisions and transactions](kv-revisions.md)).

```sh
cmake --build build --target maelstrom
tools/maelstrom/run.sh                       # 5 nodes, 60 s, partitions
tools/maelstrom/run.sh --reads leader        # reads without leadership confirmation
tools/maelstrom/run.sh -- --time-limit 120 --nemesis-interval 5
```

The script downloads Maelstrom 0.2.4 on first use (Java 11 or later), writes
results to `build/maelstrom/store/latest`, and exits 0 only when the workload
and exception checkers pass. Maelstrom also draws latency plots with gnuplot;
without it the overall verdict reads `:unknown`, which the script ignores.

The `Linearizability` workflow (`.github/workflows/linearizability.yml`) runs
the consistent and log read modes nightly and on demand, with an optional
`time_limit` input, and uploads the Maelstrom store when a check fails.

## What the node does

- `TRaft` and `TRequestProcessor` run unchanged. Raft messages, including
  forwarded client commands, travel base64-encoded in
  `{"type":"raft","data":...}` bodies, in the frame format of the TCP transport.
- Client operations go through `TRequestProcessor::OnCommandRequest`, so
  forwarding from followers, admission and the read path are the ones under
  test. `--reads` picks the read path: `consistent` (the default) confirms
  leadership with a quorum, `leader` reads on the leader without that check
  (documented as possibly stale while two leaders overlap), and `log` commits
  reads through the log.
- `--election-timeout-ms` (default 300) scales the other timings as
  `examples/kv.cpp` does.
- Errors are reported conservatively: a failed read, or a write refused before
  it reached the log, is a definite failure (code 11); any other write error is
  indefinite (code 0), since the entry may still commit.

## Results (2026-11-30)

Five nodes, 60 s, 50 operations per second, partitions every 10 s (majority
rings and isolated nodes):

| Reads | Operations | ok | fail | info | Linearizable |
|---|---|---|---|---|---|
| consistent | 2998 | 2104 | 839 | 55 | yes |
| leader | 2948 | 2093 | 828 | 27 | yes |
| log | 2987 | 2165 | 804 | 18 | yes |

`fail` is mostly compare-and-swap on a different value or a missing key, as
the workload intends. One passing run of `leader` reads does not make them
safe; the checker found no stale read in this schedule.

## Limits

Maelstrom covers the consensus core and request processing only: nodes keep
in-memory state, are never killed or restarted, and do not use the TCP/TLS
transport, durable storage, snapshots or membership changes. The
[KV fault harness](kv-linearizability.md) covers crashes, pauses and partitions
of real processes on durable storage; Jepsen itself would add clock skew. The
[correctness baseline](correctness-baseline.md) lists what these checks cover
and what remains open.
