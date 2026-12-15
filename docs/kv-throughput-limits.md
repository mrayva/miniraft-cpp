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
