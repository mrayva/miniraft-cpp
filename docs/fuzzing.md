# Fuzzing

`fuzz/` holds libFuzzer targets for the code that reads bytes a peer
controls. They build only with clang and `-DMINIRAFT_BUILD_FUZZERS=ON`, and the
library itself should be instrumented too:

```sh
CXX=clang++ cmake -S . -B build/fuzz -DMINIRAFT_BUILD_FUZZERS=ON -DBUILD_TESTING=OFF \
  -DCMAKE_CXX_FLAGS="-fsanitize=fuzzer-no-link,address,undefined"
cmake --build build/fuzz --target fuzzers
build/fuzz/fuzz/fuzz_make_seeds build/fuzz/corpus
build/fuzz/fuzz/fuzz_install_snapshot build/fuzz/corpus/install_snapshot -max_total_time=300
```

| Target | Input | Checks |
|---|---|---|
| `fuzz_snapshot_decode` | a snapshot image, trailing CRC repaired | `DecodeSnapshot` does not crash; a decoded image re-encodes to an equal snapshot |
| `fuzz_configuration_entry` | a configuration entry payload, CRC repaired | `DecodeConfigurationEntry` does not crash; a decoded record round-trips |
| `fuzz_message_reader` | bytes from a peer connection | `TMessageReader` and `ValidateMessageTree`, the path every received RPC takes |
| `fuzz_install_snapshot` | scenario, leader, term, snapshot index and term, flags, then an image | an InstallSnapshot request to a follower in one of four membership states (bootstrap only, pending joint entry, committed joint entry, finalized change) on durable storage in `/dev/shm`: the RPC checks, `ProbeSnapshotMetadata` and installation; afterwards the commit index is within the log, the voter set is not empty, and any installed snapshot validates |

The images get a repaired checksum so that mutations reach the parsers rather
than failing the CRC. `fuzz_make_seeds` writes valid images, entries and frames
of each kind as starting corpora. The Consensus correctness workflow builds the
targets with ASan and UBSan and runs each for 60 seconds on every push. The
Linearizability workflow's `fuzz-long` job runs each for 15 minutes nightly
(the `fuzz_seconds` input sets it for a manual run), keeping each target's
corpus in the Actions cache so coverage accumulates between runs. Crashing
inputs are uploaded as artifacts, and the run's `report` job lists a failed
fuzz job with the others.

Results (2026-12-01, 3-4 minutes each): no crash or sanitizer report in about
5 million `DecodeSnapshot`, 7 million configuration-entry, 2.6 million
message-reader and 580,000 InstallSnapshot inputs. The first InstallSnapshot
run stopped on a harness bug: in-memory `TState` does not persist a commit
index, which membership changes need, so the target uses durable storage.
