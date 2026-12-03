# Snapshots beyond 256 MiB: design

Status: proposed (2026-12-03). Closes the remaining NuRaft parity gap for large
application state listed in the [capability matrix](capability-matrix.md):
"end-to-end streaming or logical-object snapshots for large application
state".

## Where things stand

Most of the streaming machinery exists ([streamed snapshot design](snapshot-streaming-design.md)):

- applications can capture from an immutable range-readable source
  (`IStreamingSnapshotRsm::OpenSnapshotSource`) or an incremental writer
  (`IStreamingSnapshotWriterRsm`) instead of one `std::string`;
- an application-generation reference lets both durable backends store only
  snapshot metadata in their sidecars, with the payload in an
  application-owned immutable generation (`IApplicationSnapshotGenerationRsm`);
- the negotiated manifest transfer (`INSTALL_SNAPSHOT_RANGE_REQUEST`) sends
  metadata, payload and checksum as separate phases with 64-bit offsets, and on
  Linux a receiver with `SnapshotStagingDirectory` writes payload ranges
  straight to a namespaced staging file with a durable, resumable cursor;
- `IStagedSnapshotRsm` validates and installs from the received source without
  materializing it (the SQL example does).

What remains is a **hard 256 MiB ceiling** (`TSnapshot::MaxStreamedBytes`, the
default per-node limit being 128 MiB) and a set of costs that grow with the
image and are paid on the Raft worker or on the wire. NuRaft has no fixed
ceiling: its snapshots are sequences of application-defined logical objects
(`read_logical_snp_obj` / `save_logical_snp_obj`), so a large store such as a
RocksDB checkpoint ships as its files.

## Goal

- Multi-gigabyte snapshots (target: 64 GiB tested, 64-bit throughout), for
  applications that opt in.
- No Raft-worker stall that grows with the image: elections, heartbeats and
  replication continue while a large snapshot is captured, published,
  transferred and installed.
- Transfer throughput limited by bandwidth, not by the round-trip time.
- Memory bounded independently of the image size.
- Logical objects: an application can ship a snapshot made of several files
  without first concatenating them into one image.
- No change to Raft's safety argument: a snapshot remains one immutable image
  identified by index, term, membership metadata, length and digest, published
  in the order the existing design requires.

## What blocks larger images today

1. **The ceiling is a constant checked in about 30 places**: capture, the
   versioned encoder and decoders (`snapshot.cpp`), both durable backends'
   recovery (`durable.cpp`, `persist.cpp`), the transfer manifest, and the
   install budget (`TSnapshotInstallBudget::DefaultMaxBytes`). Most of the
   arithmetic is 64-bit, but several paths use `size_t`, `std::string` or
   map a whole file, and MRFTS012–MRFTS022 are documented as "images up to
   256 MiB"; each check needs auditing rather than a bigger constant.
2. **Size-proportional work on the Raft worker:**
   - capture reads the complete source in 64 KiB steps to prove it readable,
     inside `CompactShared`;
   - `ValidateApplicationSnapshotGenerationReference` hashes the whole payload
     with SHA-256 (`snapshot.cpp`, around line 626). `TDurableState` calls it
     in `PreparePublication`, which runs on the Raft worker even with
     asynchronous publication, and again during recovery;
   - without a generation resolver, `TDurableState` copies the whole image into
     its sidecar, and a snapshot publication drains the asynchronous queue and
     writes synchronously (phase 3 of
     [storage off the event loop](storage-off-event-loop-design.md));
   - the receiver validates the wire checksum over the whole staged mapping
     before installing.
3. **Memory:** a receiver without file staging keeps the payload in the
   snapshot heap budget (256 MiB by default), and RSMs without a source-based
   installer materialize the image.
4. **Transfer pacing:** chunks are at most 64 KiB and stop-and-wait, so
   throughput is at most 64 KiB per round trip: about 64 MB/s at 1 ms, but
   1.3 MB/s across a 50 ms WAN link, where 10 GiB would take over two hours.
5. **One byte image:** an application whose state is several files must
   produce one concatenated, immutable image, which usually means a full copy.

## Proposal

### A. A large-image mode, negotiated and opt-in

A new capability bit, `SnapshotTransferLarge`, next to
`SnapshotTransferManifest` and the durable-resume bits. A node advertises it
only if it can handle a large image end to end without materializing:

- a configured staging directory and namespace (payload ranges go to disk);
- an RSM implementing source-based install (`IStagedSnapshotRsm` from a
  source) and an application-generation lifecycle with a resolver for its
  durable backend, so neither the sidecar nor the heap holds the payload.

Above the existing 256 MiB, images use the manifest transfer only, to peers
advertising the bit, up to a per-node `TLogLimits::MaxLargeSnapshotImageBytes`
(64-bit; no compile-time ceiling beyond the platform's offset limits). Below
it, every path stays as it is. Compaction readiness already blocks on voters
without snapshot-install support; it would also report voters that cannot
accept the configured image size.

### B. Size-proportional work leaves the Raft worker

- **Capture:** the readability scan and digest move to a snapshot task on a
  separate thread. `CompactShared` becomes two-step for large images: start
  capture (opens the source, records index and term), then finish once the
  task reports length and SHA-256, through `TRaftServer`'s serialized-task
  path. Raft keeps serving meanwhile; a leader change or a newer snapshot
  cancels the task.
- **Digest once:** the application-generation reference carries the SHA-256
  computed at capture (or at receive, as the payload arrives). Publication
  trusts the reference produced by that computation instead of rehashing it
  on the worker; recovery verifies it on the snapshot thread before Raft
  starts, as today but off the poller where the embedding allows.
- **Durable publication:** with a resolver the sidecar is metadata-only, so the
  synchronous snapshot write is small. Large-image mode requires it.
- **Receive:** the rolling CRC and SHA-256 are updated as each staged range is
  written, so the final check needs no second pass over the file.

### C. Windowed transfer

The range request keeps its 64-bit offsets. A negotiated
`SnapshotTransferWindow` lets the sender keep up to W chunks in flight
(default 16) of up to 1 MiB each, so throughput approaches W MiB per round
trip. The receiver writes each range at its offset into the staging file,
acknowledges the highest contiguous durable offset (the cursor rule is
unchanged: never acknowledge ahead of synced data), and ignores duplicates of
ranges it already holds. Out-of-window or conflicting ranges are rejected as
today. Outgoing frames stay charged to the snapshot heap category, so W times
the chunk size is bounded by the existing budget.

### D. Logical objects

A composite payload format on top of the byte range, so Raft's core is
unchanged:

- `TCompositeSnapshotSource` (sender): a table of contents (object names,
  lengths and per-object SHA-256), followed by the objects' bytes, each read
  from its own immutable source, for example the files of a RocksDB checkpoint
  or SQLite backup.
- `ICompositeSnapshotInstaller` (receiver): callbacks for object begin, data
  ranges and end, fed by the staging path as ranges become contiguous, so the
  application writes each object directly into its own staging generation.
  Validation runs per object, and the image digest still covers everything.

This matches NuRaft's logical-object model in capability (an application ships
its files without concatenating them) while keeping a single image identity
for Raft.

## Safety

Raft-level semantics do not change: a snapshot remains one immutable image
with a boundary, membership metadata, length and digest; the receiver
publishes the application generation durably before Raft's manifest, and
acknowledges only after installation, as the existing lifecycle requires.
Windowed transfer changes only how the staging file fills: the acknowledged
cursor still never runs ahead of durable data. The new risks are resource and
liveness ones (disk exhaustion, long tasks racing leader changes), which the
phases below test explicitly.

## Phases

1. **Measure.** A synthetic file-backed RSM (`test/large_snapshot_rsm.h`) that
   produces an N GiB source and installs from a source, and a benchmark that
   reports, for 1, 4 and 16 GiB images: Raft-worker stall times (capture,
   publication, install), transfer throughput at 0, 10 and 50 ms RTT
   (the KV harness's `--netem` profiles), and peak RSS. This fixes the numbers
   the later phases must improve, with the ceiling lifted only in the test
   build.
2. **Off-worker work (B).** Capture task, digest carried in the generation
   reference, rolling receive digest. Exit: worker stalls independent of image
   size in the phase 1 benchmark.
3. **Windowed transfer (C).** Capability bit, receiver out-of-order staging,
   cursor rule unchanged. Exit: 50 ms RTT throughput within a factor of two of
   the link bandwidth.
4. **Large-image mode (A).** Audit every `MaxStreamedBytes` check, the
   `SnapshotTransferLarge` bit, readiness reporting, `MaxLargeSnapshotImageBytes`.
   Exit: a 64 GiB snapshot compacts, transfers, survives receiver and sender
   restarts mid-transfer, and installs, in the KV harness's membership mode.
5. **Logical objects (D).** Composite source and installer, used by the SQL
   example (database plus WAL files) or a RocksDB-style example.

## Verification plan

- **Simulation:** windowed transfers with dropped, duplicated and reordered
  ranges, leader changes and compaction during transfer; the existing
  invariants plus "no acknowledged offset exceeds durable staged data".
- **Crash tests:** at each staging write, cursor publication and generation
  publication with W > 1 in flight; recovery resumes from the durable
  contiguous prefix.
- **Fuzzing:** the composite table-of-contents decoder and the windowed range
  handler (`fuzz/fuzz_install_snapshot.cpp`).
- **KV harness:** a `--large-snapshots` mode using the synthetic RSM with
  power loss and netem.
- **Mutation checks:** acknowledging the highest received offset instead of the
  contiguous durable one; skipping the per-object digest; trusting a
  generation reference whose digest was not computed from the bytes.

## Open questions

- Whether phase 2's capture task should share `TDurableState`'s I/O thread or
  run on its own, so a long digest does not delay log publications.
- Whether the window should adapt to the measured bandwidth-delay product
  instead of a fixed W.
- Whether recovery may skip rehashing a generation the application vouches
  for (for example a file system with checksums), trading startup time for
  trust in the application.
