# What limits KV write throughput (2026-12-14)

The question was whether miniraft would gain from upstream coroio's threaded
execution or from its io_uring poller. A kv server runs one poller thread
(`main`), the Raft worker (`raft-worker`) and, with asynchronous storage, the
durable publisher (`raft-publish`). This note records which of these, or the
disk, limits write throughput.

## Setup

`tools/bench/kv_write_bench.py` at `2d4ddb8`, RelWithDebInfo build, three
replicas and the clients on one machine (AMD Ryzen 9 7900X, WSL2, kernel
6.18). The settings were async storage, closed-loop clients spread over 4
processes (`--client-procs 4`), a 2 s warm-up, 8 s measured, and 2 repeats
(ranges below). `--cpu` reports each thread's share of one core over the
measured interval. The io_uring server is the same source built with
`-DMINIRAFT_KV_POLLER=TUring`.

```
B="tools/bench/kv_write_bench.py --binary build/examples/kv --modes async --cpu \
   --client-procs 4 --warmup 2 --seconds 8 --repeats 2"
$B --workdir /dev/shm/kvbench/plain --shapes 128x1,256x4,32x100 \
   --variant epoll= --variant-binary uring=build-uring/examples/kv
$B --workdir /dev/shm/kvbench/tls --shapes 128x1,256x4,32x100 --tls
$B --workdir ~/.cache/miniraft-bench-pollers --shapes 128x1,256x4
$B --workdir ~/.cache/miniraft-bench-pollers-tls --shapes 128x1,256x4 --tls
```

The client processes never used more than about 36% of a core each, so the
Python clients did not limit any result below.

## Without fsync (tmpfs)

| Shape | Poller | TLS | Writes/s | p50 ms | Leader threads, % of a core |
| --- | --- | --- | ---: | ---: | --- |
| 128x1 | epoll | no | 28,822–32,183 | 4.0–4.3 | main 95–97, raft-worker 20–21 |
| 128x1 | io_uring | no | 16,642–17,015 | 7.7–8.1 | main 64–65, raft-worker 10 |
| 128x1 | epoll | yes | 24,087–24,786 | 5.0–5.2 | main 96–97, raft-worker 19 |
| 256x4 | epoll | no | 34,458–34,762 | 29.1–29.3 | main 100, raft-worker 28 |
| 256x4 | io_uring | no | 21,035–21,147 | 49.2–49.8 | main 93–94, raft-worker 37 |
| 256x4 | epoll | yes | 29,259–30,036 | 33.5–34.5 | main 100, raft-worker 25–26 |
| 32x100 | epoll | no | 34,570–36,592 | 65.7–67.4 | main 84–86, raft-worker 76–79 |
| 32x100 | io_uring | no | 7,814–10,554 | 136–175 | raft-worker 100, main 93–97 |
| 32x100 | epoll | yes | 5,935–5,981 | 214–221 | raft-worker 100, main 79–80 |

With storage out of the way, the poller thread is the limit: about 35,000
writes/s with `main` at 95–100% of a core, and about 30,000 with TLS. The
Raft worker uses a quarter of a core at these rates.

The 32x100 shape (3,200 writes outstanding) is beyond what the leader admits.
Every run had error replies: about 50,000 with epoll and 300,000–440,000 with
io_uring or TLS. These were not broken down by code; the leader's `Overloaded`
admission rejection is the likely cause. When the worker is saturated
(io_uring, TLS), throughput collapses, so this shape measures overload
behaviour, not capacity.

## With fsync (ext4)

| Shape | TLS | Writes/s | p50 ms | Leader threads, % of a core |
| --- | --- | ---: | ---: | --- |
| 128x1 | no | 3,316–3,362 | 37.7–37.8 | main 11–12, raft-worker 3 |
| 128x1 | yes | 3,255–3,296 | 38.0–39.0 | main 14–15, raft-worker 3 |
| 256x4 | no | 21,340–22,582 | 44.1–47.1 | main 66–67, raft-worker 44–46 |
| 256x4 | yes | 18,785–18,805 | 54.6–55.9 | main 63–68, raft-worker 37–38 |

On a disk, the limit is fsync whenever each client has one write
outstanding. The servers are nearly idle at about 3,300 writes/s, as in the
2026-12-03 measurement in [storage-off-event-loop-design.md](storage-off-event-loop-design.md).
With 1,024 writes outstanding, more writes share each fsync and throughput
reaches about 22,000 writes/s with no thread saturated.

## io_uring

The fork's `TUring` (`TPollerDrivenSocket`) reached 50–65% of epoll's
throughput at the same or lower poller CPU. It also cannot run with TLS: the
TLS layer needs reads and writes with deadlines, which `TPollerDrivenSocket`
lacks. A TLS connection fails with "TLS transport does not support
deadline-aware writes", so no leader is elected.

## Conclusion

Neither upstream feature is worth porting for throughput now. io_uring is
slower here and would need deadline support before it could carry TLS.
Spreading connections over several poller threads (upstream's threaded
execution) could raise the roughly 35,000 writes/s ceiling without fsync.
On a disk that ceiling is reached only with about 1,000 writes outstanding,
and even then the servers are not saturated. Revisit if a workload needs more
than about 20,000 durable writes/s from one leader.

## Profile and fixes (2026-12-15)

A perf profile of the leader at 256x4 on tmpfs showed that both threads
spent most of their time on bookkeeping. Perf ran with `-e task-clock
--user-callchains --call-graph dwarf`, the servers started under it: at
`perf_event_paranoid=2` it cannot attach to a running process or record
kernel call chains.

- Poller thread: `DrainNodes` took 78% of it. Every finished pipelined job
  (`FinishPipelinedJob`) drained every node, about 258 here, nearly all client
  connections. Each idle node destroyed its finished drain coroutine and
  started a new one that found the queue empty. Socket writes were about 12%.
- Raft worker: `TRequestProcessor::ExpireRequests` took 60% of it.
  `PruneRequests` runs on nearly every request path and scanned all pending
  admissions (about 1,000) for a passed deadline.

The fixes:

1. Admissions are also kept in a set ordered by deadline
   (`AdmissionDeadlines`), so expiry returns at once when the earliest
   deadline is in the future and otherwise visits only expired admissions.
2. `TNode::Drain` starts a drain coroutine only when `HasQueuedMessages` is
   set. The flag is set when `Send` queues a message and cleared only where
   the queue is emptied under its mutex, so a stale value costs at most one
   empty drain.
3. `FinishPipelinedJob` schedules one drain for the next loop step
   (`ScheduleDrain`, via `Poller.Yield()`) instead of draining after each
   job. A burst of jobs completed in one step is answered by one pass over
   the nodes.

Afterwards the scan is about 3% of the poller thread. The rest is per-message
work: a `send` or `recv` per message, framing, allocation and handing
requests to the worker. `ExpireRequests` no longer shows in the worker's
profile.

Same commands as above, alternating master (`0df8a31`, before) and the fixed
build (after) within each of 3 repeats:

| Storage | Shape | TLS | Before, writes/s | After, writes/s | Raft worker, % of a core |
| --- | --- | --- | ---: | ---: | --- |
| tmpfs | 128x1 | no | 26,106–27,260 | 27,469–28,417 | 20–21 → 21–22 |
| tmpfs | 256x4 | no | 28,135–29,521 | 32,688–34,986 | 26–34 → 22 |
| tmpfs | 32x100 | no | 5,059–12,489 | 37,646–39,441 | 94–100 → 22 |
| tmpfs | 256x4 | yes | 27,670–30,312 | 31,119–32,555 | 26–34 → 20–21 |
| ext4 | 128x1 | no | 3,264–3,326 | 3,040–3,299 | 4 → 3–4 |
| ext4 | 256x4 | no | 20,970–23,174 | 20,374–23,154 | 43–46 → 14 |

The poller thread is still at 93–100% on tmpfs, so the ceiling moved only as
far as per-message I/O allows: 15–20% at 256x4. The overloaded shape changed
most. Before, the worker saturated and throughput collapsed. After, 32x100
runs at the poller's ceiling, with 11,000–49,000 error replies instead of
236,000–302,000. On ext4 throughput is unchanged, as fsync still sets it, and
the worker uses a third of the CPU it did. In the first ext4 run the fixed
build's p99 at 128x1 was higher (50–63 ms against 43–46). A rerun with the
variant order reversed gave 42–45 ms for both builds, apart from one 52 ms
run of the fixed build: disk jitter.
