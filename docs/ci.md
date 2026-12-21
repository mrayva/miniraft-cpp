# CI

Four GitHub Actions workflows run here:
- `c-cpp.yml` (C/C++ CI) builds and tests on pushes and pull requests to
  `master`.
- `correctness.yml` (Consensus correctness) runs on every push and pull
  request: the tests in Debug and Release, a full build under ASan and UBSan,
  and libFuzzer.
- `coverage.yml` measures [coverage](coverage.md).
- `linearizability.yml` runs nightly: the [KV fault harness](kv-linearizability.md)
  (also under ThreadSanitizer), power losses on LazyFS, [Maelstrom](maelstrom.md),
  TLC checks of the [TLA+ model](../formal/README.md) and long fuzzing.

## Known intermittent failures

A failure that a rerun of the same commit passes is recorded here with what
was learned, so a repeat can be compared with it.

### `test_sql_membership_admin_mutual_tls` under ASan (2026-12-17)

The `sanitizers` job of Consensus correctness on `master` failed once (run
50129030166, after #115, which changed only a doc). After a fourth SQL node
was added over mutual TLS, `kv --admin status` did not show the four-voter
configuration settled within 60 seconds. The test took 93 seconds.

- The rerun of the job passed, and so did every Consensus correctness run
  since.
- The test passed 56 times locally under the same ASan and UBSan build, 16 and
  then 40 copies at once on 24 CPUs. It passed 20 more times on GitHub runners
  (4 jobs of 5 repeats, run 50827234327), in 35 to 66 seconds each.
- That is 1 failure in 77 runs. The failure left no evidence of its cause, so
  it is not known whether it relates to the shorter
  [leadership expiration](leadership-expiration.md) default (#110) or only to
  a slow runner.
- Since #116 a failure prints the last admin status and the last 200 lines of
  each node's log. A repeat should start from those.

Other failures of the same kind:
- 2026-12-21: the nightly `kv-faults-power-loss (1, 1, large-image-staged)`
  job failed in `apt-get update` (run 50783185222). The Microsoft package
  repository on the runner image answered 403 Forbidden. The other jobs of
  that run installed their packages, and the rerun passed.
