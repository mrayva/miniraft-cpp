# Snapshots beyond 256 MiB: design

Status (2026-12-07): phases 1 to 3 done; phase 4 (large-image mode, opt-in, up to 255 GiB) implemented and run nightly with a 300 MiB image, but its exit test, a 64 GiB image, has not been run; phase 5 (logical objects) not started. Proposed 2026-12-03; the sections below record each phase as it went. Closes the remaining NuRaft parity gap for large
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

When this design was written, what remained was a **hard 256 MiB ceiling**
(`TSnapshot::MaxStreamedBytes`, the default per-node limit being 128 MiB) and a
set of costs that grow with the image and are paid on the Raft worker or on the
wire. (Update 2026-12-07: outside large-image mode that ceiling still holds;
the opt-in large-image mode of phase 4 lifts it to 255 GiB, `TSnapshot::MaxLargeBytes`.) NuRaft has no fixed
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

Phase 1 found three more (see "Phase 1 results"): with a staging directory,
capture copies the application's immutable source into a staging capture
file; the receiver syncs about six times per 64 KiB range; and the tick that
starts a transfer computes the image CRC over the whole payload. The first
and third are fixed (see "Phase 2 progress").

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
acknowledges the highest contiguous received offset (syncs are batched; see
"Phase 3 progress"), and ignores duplicates of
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
Windowed transfer changes only how the staging file fills: the durable cursor
still never runs ahead of synced data, and range acknowledgements are flow
control, not durability. The new risks are resource and
liveness ones (disk exhaustion, long tasks racing leader changes), which the
phases below test explicitly.

## Phases

1. **Measure** (done, see "Phase 1 results"). A synthetic file-backed RSM
   (`test/large_snapshot_rsm.h`) and `tools/bench/large_snapshot_bench.cpp`,
   measured up to the current ceiling; every cost is linear in the image size,
   so the larger sizes are extrapolated rather than run with a lifted ceiling.
2. **Off-worker work (B).** Capture task, digest carried in the generation
   reference, rolling receive digest and CRC, and capture that retains an
   immutable, unmetered source instead of copying it into staging (done).
   Compaction's own steps after capture (see "Phase 2 progress") are the
   larger stalls: CRC at compaction, validation through the application's
   installer, and the sidecar copy or generation hash. Exit:
   worker stalls independent of image size in the phase 1 benchmark.
3. **Windowed transfer (C).** Syncs batched per few MiB instead of per
   64 KiB range, and a capability bit with several ranges in flight (both
   done, see "Phase 3 progress"); the receiver still takes ranges in order
   and reports a gap instead of staging out of order. Exit: 0 ms RTT
   throughput near the disk's
   sequential write rate, and 50 ms RTT within a factor of two of the link
   bandwidth.
4. **Large-image mode (A).** Audit every `MaxStreamedBytes` check, the
   `SnapshotTransferLarge` bit, readiness reporting, `MaxLargeSnapshotImageBytes`.
   Exit: a 64 GiB snapshot compacts, transfers, survives receiver and sender
   restarts mid-transfer, and installs, in the KV harness's membership mode.
5. **Logical objects (D).** Composite source and installer, used by the SQL
   example (database plus WAL files) or a RocksDB-style example.

## Phase 1 results (2026-12-03)

`tools/bench/large_snapshot_bench.cpp` runs three in-process `TRaft` nodes on
`TDurableState`, each with `NLargeSnapshot::TLargeSnapshotRsm`
(`test/large_snapshot_rsm.h`): a KV state machine whose snapshot is a separate
file-backed image of any size, captured as an unmetered range source and
installed from a range source (copied and checked into a new image file).
Node 3 is isolated while the leader compacts, then receives the image over the
manifest transfer into its staging directory. Messages are delivered one at a
time and every Raft call is timed, with a tick after each delivery as
`TRaftServer` does; each size runs in a forked child. Transfer time at an RTT
is the measured processing time plus one RTT per range request, exact for the
stop-and-wait sender. `sidecar` stores the payload in the durable sidecar;
`generation` adds the application-generation lifecycle (the leader hard-links
its image; the receiver copies and hashes) and a metadata-only sidecar.
A 1 MiB run is the `test_large_snapshot_bench` ctest.

Results on the development machine (WSL2, ext4 on a virtual disk, about 2 ms
per fsync), images in the page cache:

| Storage | Image MiB | Capture ms (app) | Leader longest call ms | Install call ms (app) | Range requests | Receiver s | MB/s at 0 / 10 / 50 ms | Peak RSS / anonymous MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| sidecar | 32 | 282 (50) | 52 | 278 (45) | 514 | 5.2 | 6.4 / 3.2 / 1.1 | 37 / 2 |
| sidecar | 64 | 517 (82) | 104 | 536 (88) | 1,026 | 10.5 | 6.2 / 3.2 / 1.1 | 69 / 2 |
| sidecar | 128 | 1,016 (166) | 208 | 1,083 (229) | 2,050 | 21.7 | 6.1 / 3.1 / 1.1 | 133 / 2 |
| sidecar | 255 | 1,918 (257) | 416 | 2,031 (404) | 4,082 | 42.8 | 6.1 / 3.2 / 1.1 | 260 / 2 |
| generation | 32 | 552 (226) | 52 | 651 (332) | 514 | 6.9 | 4.8 / 2.7 / 1.0 | 37 / 2 |
| generation | 64 | 1,188 (544) | 104 | 1,632 (999) | 1,026 | 15.1 | 4.3 / 2.6 / 1.0 | 69 / 2 |
| generation | 128 | 2,121 (890) | 207 | 1,680 (492) | 2,050 | 21.8 | 6.0 / 3.1 / 1.1 | 133 / 2 |
| generation | 255 | 2,735 (309) | 411 | 3,350 (961) | 4,082 | 43.9 | 6.0 / 3.1 / 1.1 | 260 / 2 |

"App" is the share spent in the RSM's own callbacks; the application numbers
in `generation` mode vary between runs with the virtual disk's sync latency.

What they show:

- **Transfer is limited by syncs, not the network.** At zero RTT a transfer
  moves about 6 MB/s at every size. An 8 MiB transfer made 765 `fsync` /
  `fdatasync` calls for 128 payload ranges (about six per 64 KiB: payload,
  cursor file, directories), 1.59 s of its 1.74 s. RTT then adds one round
  trip per 64 KiB: 3.1 MB/s at 10 ms and 1.1 MB/s at 50 ms, so 255 MiB takes
  44 s on a LAN and about 4 minutes at 50 ms. Windowing alone (C) would not
  help a LAN; syncs must be batched too.
- **Capture copies the source.** With `SnapshotStagingDirectory` set,
  `CaptureSnapshot` (`snapshot.cpp`) copies the application's immutable source
  into a staging capture file and charges the staging quota, instead of
  retaining the source. (Phase 2 timed the steps: the copy itself is only
  about 0.25 ms/MiB in the page cache; the "capture" column is all of
  `CompactShared`, whose later steps dominate.) Because the default staging
  quota is process-wide, a captured
  image above half the quota also blocks any receive in the same process: the
  benchmark's receiver rejected every image above 128 MiB at offset 0 until
  each node got its own `SnapshotStagingBudget`. Embedders running several
  nodes or groups per process should configure separate budgets.
- **Starting a transfer reads the image.** The leader's longest call is the
  tick that starts a transfer: `PrepareSnapshotEncoding` computes the CRC over
  the whole payload, 1.6 ms/MiB (416 ms at 255 MiB). Each later range costs
  the leader well under a millisecond.
- **Install is the largest stall.** The receiver's final (checksum) call
  verifies the staged image, prepares the application install and publishes
  durably: 2.0 s at 255 MiB with a sidecar (the payload is copied into it) and
  3.4 s with generations (the application copies and hashes, then Raft hashes
  again).
- **Memory is already bounded.** Peak anonymous memory is 2 MiB at every size;
  RSS grows with the image only through touched pages of mapped files.

Extrapolated linearly to 64 GiB on this machine: capture about 8 minutes and
install about 9 to 14 minutes of Raft-worker stall, and about 3 hours of
transfer on a LAN. These are the numbers phases 2 and 3 must remove.

## Phase 2 progress

**Capture retains unmetered sources (2026-12-03).** `CaptureSnapshot` now
keeps an application source that implements `ISnapshotSourceHeapUsage` and
reports zero heap bytes, even when a staging directory is configured; sources
that may hold heap are still copied to disk. Such a capture charges neither
the heap nor the staging budget
(`test_unmetered_range_source_is_retained_without_staging`), so a large
captured image no longer blocks receives that share a process-wide staging
quota, and the image is no longer stored twice on disk.

Timing each step of `CompactShared` at 128 MiB shows where compaction's worker
stall actually goes (ms, sidecar / generation):

| Step | Before | After |
| --- | ---: | ---: |
| `CaptureSnapshot` (staging copy before, a validating read after) | 31 / 31 | 8 / 8 |
| `PrepareSnapshotEncoding` (whole-image CRC) | 207 / 207 | 208 / 204 |
| Validation through the application's installer | 166 / 145 | 171 / 810 |
| Application generation preparation | 0 / 326 | 0 / 327 |
| Durable publication (sidecar copy and sync, or the reference's SHA-256) | 592 / 669 | 592 / 685 |

The validation and generation rows are mostly the synthetic RSM's own copy
and hash, and vary with the virtual disk's sync latency. Rerunning the
benchmark with the change:

| Storage | Image MiB | Capture ms (app) | Leader longest call ms | Install call ms (app) | MB/s at 0 / 10 / 50 ms | Peak RSS / anonymous MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| sidecar | 32 | 267 (46) | 52 | 267 (46) | 6.4 / 3.2 / 1.1 | 37 / 2 |
| sidecar | 64 | 485 (76) | 102 | 526 (92) | 6.3 / 3.2 / 1.1 | 69 / 2 |
| sidecar | 128 | 960 (153) | 204 | 1,003 (201) | 6.2 / 3.2 / 1.1 | 133 / 2 |
| sidecar | 255 | 1,901 (304) | 408 | 1,974 (378) | 6.2 / 3.2 / 1.1 | 260 / 2 |
| generation | 32 | 358 (39) | 51 | 447 (129) | 6.0 / 3.1 / 1.1 | 37 / 2 |
| generation | 64 | 697 (89) | 104 | 866 (247) | 6.1 / 3.2 / 1.1 | 69 / 2 |
| generation | 128 | 1,412 (152) | 207 | 1,676 (480) | 6.0 / 3.1 / 1.1 | 133 / 2 |
| generation | 255 | 2,632 (288) | 410 | 3,329 (965) | 6.0 / 3.1 / 1.1 | 260 / 2 |

**The payload is checksummed once (2026-12-03).** The image CRC covers
format-specific metadata followed by the payload, so `TRaft` now keeps a CRC
of the payload alone (`SnapshotPayloadChecksum`), tied by a weak pointer to
the snapshot object it was computed from, and derives each peer format's
image checksum from it with `Crc32Combine` (zlib's `crc32_combine`) without
reading the payload again (`test_snapshot_checksum_derives_from_payload_checksum`).
Compaction also keeps the default encoding it computed, so starting a transfer
no longer reads the image: the leader's longest call fell from 408 ms to
10-14 ms at 255 MiB, flat across sizes. Compaction itself still reads the
payload once on the worker.

Installer validation at compaction stays. It has guarded compaction since the
first `Compact`: a node does not discard its log prefix for an image its own
application cannot load. Its cost belongs to the application's installer.
The synthetic RSM copies the whole image in `PrepareSnapshotInstallation`,
but an installer can validate cheaply and copy in `Install`. Skipping
validation, or making it optional, is a safety trade-off left to a decision.

**Raft's own compaction cost (2026-12-03).** The synthetic RSM now
validates the image it just captured the way a real application would: it
recognises its own current image (same index and size), checks the first and
last 1 MiB blocks and installs nothing new. Received images are still copied
and fully checked at preparation; moving that copy into `Install()` was
rejected because the receiver's `Install()` runs after Raft has published the
snapshot, where a failure terminates the process. Application time during
compaction fell to 2-11 ms, so what remains is Raft's:

| Storage | Image MiB | Compaction ms (app) | Leader longest call ms | Install call ms (app) |
| --- | ---: | ---: | ---: | ---: |
| sidecar | 32 | 218 (3) | 9 | 270 (45) |
| sidecar | 64 | 417 (3) | 9 | 497 (84) |
| sidecar | 128 | 810 (2) | 9 | 973 (166) |
| sidecar | 255 | 1,596 (3) | 15 | 1,910 (330) |
| generation | 32 | 326 (6) | 9 | 426 (114) |
| generation | 64 | 617 (6) | 9 | 855 (252) |
| generation | 128 | 1,220 (11) | 10 | 1,691 (495) |
| generation | 255 | 2,413 (6) | 15 | 3,309 (959) |

The steps at 128 MiB (ms, sidecar / generation): capture 8 / 8, payload CRC
206 / 206, validation 3 / 3, generation preparation 0 / 322 (Raft's SHA-256
of the reference; the application only hard-links), durable publication
593 / 668 (the sidecar copy and syncs, or the SHA-256 again in
`TDurableState::InstallRaftSnapshot` and the resolver's check). Raft therefore
reads a sidecar image twice and copies it once (6.3 ms/MiB), and reads a
generation image three or more times (9.5 ms/MiB). Extrapolated to 64 GiB,
that is about 7 and 10 minutes of worker stall. Transfer throughput is
unchanged.

**A generation is hashed once by Raft (2026-12-03).** `TRaftInstallSnapshotPermit`
now records the generation reference and snapshot object that Raft checked in
`PrepareApplicationSnapshotGeneration`, and `TDurableState`, `TDiskState` and
`TState` skip their own SHA-256 when `permit.VerifiedGeneration` matches
exactly; any other reference is still hashed. Only `TRaft` can construct the
permit, and both of its callers (compaction and a received snapshot) fill it.
The resolver's check of the published generation file stays: it reads the
application's file, not the captured image, and catches an application that
published different bytes from those it described before recovery would
(`test_generation_compaction_hashes_the_image_once` bounds compaction's image
reads at four passes plus the application's check). Generation mode:

| Image MiB | Compaction ms (app) | Install call ms (app) |
| ---: | ---: | ---: |
| 32 | 258 (7) | 378 (130) |
| 64 | 466 (6) | 701 (251) |
| 128 | 899 (7) | 1,359 (484) |
| 255 | 1,738 (10) | 2,707 (995) |

Compaction is now 6.8 ms/MiB (was 9.5), and the receiver's install also lost
its second hash (2.7 s at 255 MiB, was 3.3 s).

Compaction still stalls the worker for time linear in the image. To remove
that, phase 2 still has to:
- move the remaining payload CRC pass off the worker, into the capture task;
- move the sidecar copy, the generation digest and the resolver's check to the
  capture task.

## Phase 3 progress

**Staging syncs are batched (2026-12-03).** The receiver used to sync the
payload, write and sync a new cursor file, and sync the staging directory
after every 64 KiB range, about 10 ms per range here. It now publishes the
cursor once per `SnapshotStagingSyncBytes` (4 MiB by default; 0 restores
per-range publication), at the end of the payload, for every metadata range,
and before a pre-vote drops the in-memory transfer. Ranges in between are
acknowledged as received. This relaxes the old rule that the receiver never
acknowledges a range before it is durable; that rule protected nothing Raft
relies on, because after a receiver restart the leader starts again at offset
zero and the receiver answers with its durable cursor
(`test_manifest_snapshot_receive_syncs_once_per_batch`). The durable cursor
itself still never runs ahead of synced payload, and the per-publication
crash and I/O-failure tests run with per-range publication. A node also no
longer syncs its staging directory when a cleanup removed nothing: the leader
did so on every tick, about two syncs per range it sent.

| Storage | Image MiB | Receiver s (was) | MB/s at 0 / 10 / 50 ms RTT (was) |
| --- | ---: | ---: | ---: |
| sidecar | 32 | 0.38 (5.2) | 80 / 6.0 / 1.3 (6.4 / 3.2 / 1.1) |
| sidecar | 128 | 1.37 (21.7) | 94 / 6.1 / 1.3 (6.1 / 3.1 / 1.1) |
| sidecar | 255 | 2.76 (42.8) | 94 / 6.1 / 1.3 (6.1 / 3.2 / 1.1) |
| generation | 128 | 1.76 (21.8) | 74 / 6.0 / 1.3 (6.0 / 3.1 / 1.1) |
| generation | 255 | 3.44 (43.9) | 76 / 6.0 / 1.3 (6.0 / 3.1 / 1.1) |

A LAN transfer is now about 15 times faster, and the receiver spends about
11 ms per MiB. With any real RTT the stop-and-wait sender is the limit: 64 KiB
per round trip is 6.5 MB/s at 10 ms and 1.3 MB/s at 50 ms. That is what the
windowed sender must remove.

**Windowed sender (2026-12-03).** Peers negotiate `SnapshotTransferWindow`
(capability bit 5 of the connection probe). To such a peer the leader keeps up
to `TLogLimits::SnapshotTransferWindow` manifest ranges in flight (32 by
default, 2 MiB), each with its own sequence number and marked `Windowed`. The
receiver still accepts ranges only in order. For a windowed range beyond its
received offset (an earlier one was lost or reordered) it answers success with
that offset instead of rejecting the transfer, and the leader resends from it.
A reply that covers its range advances the acknowledged offset, and stale
replies never move it back. With no acknowledgement for an RPC timeout the
leader resends from the acknowledged offset; this covers a lost tail, which
no later range reveals. A receiver with no transfer yet still rejects a range
past offset zero, which restarts the transfer as before.

On the node transport, windowed ranges use their own outbound queue class:
first in, first out, up to 64 messages. Before this, every Raft queue class
kept only its newest message, which is right for stop-and-wait but would have
dropped all but the last range of a window.

`test_windowed_snapshot_transfer_survives_loss_duplication_and_reordering`
runs 25 seeded transfers with random loss, duplication and reordering in both
directions, and two deterministic cases:
- a range lost inside the first window must cause no rejection (this fails if
  the receiver rejects gaps);
- a whole lost window must be resent before the transfer would idle out (this
  fails without the timeout resend).

The real-network smoke tests (`test_install_snapshot_cli`, `test_learner_cli`)
negotiate the window. The benchmark's `--window` option models a pipelined
transfer as max(P, N * RTT / W) + RTT:

| Storage | Image MiB | MB/s at 0 / 10 / 50 ms, window 32 | Stop-and-wait |
| --- | ---: | ---: | ---: |
| sidecar | 32 | 81 / 79 / 39 | 79 / 6.0 / 1.3 |
| sidecar | 128 | 95 / 94 / 41 | 93 / 6.1 / 1.3 |
| sidecar | 255 | 96 / 96 / 42 | 95 / 6.1 / 1.3 |
| generation | 32 | 69 / 67 / 39 | 64 / 5.9 / 1.3 |
| generation | 128 | 76 / 75 / 41 | 74 / 6.0 / 1.3 |

At 10 ms RTT the transfer is now limited by processing; at 50 ms by the
window: 32 x 64 KiB per round trip is about 42 MB/s. A larger window (or
larger ranges) would raise the WAN figure, bounded by the snapshot-heap
budget charged for frames in flight. Range requests stayed at the minimum
(no resends), and peak anonymous memory rose from 2 to 4 MiB.

Fault runs (2026-12-03): the KV harness gained `--value-bytes` (images of
about 2 MiB) and `--snapshot-transfer-window`, and counts the InstallSnapshot
traffic its proxies forward. Netem seeds 1-3 and LazyFS power-loss seeds 1-3,
each at window 32 and at window 1, plus two `--sync-storage` power-loss seeds at
window 32, all passed. Each run moved 18-37 MiB of snapshot data, and
at window 32 62-401 windowed ranges. No regression against window 1. See
`docs/kv-linearizability.md`.

**Transfer format across reconnects (2026-12-03).** Those runs also sent many
legacy chunks, and up to 82 manifest ranges per run without the window. A
reconnecting transport reports no manifest support while it is disconnected
or probing, and after a failed probe it falls back to the legacy format for
up to 5 s. The leader then switched formats in the middle of a transfer. That
lost the window for the rest of it and dropped images above 128 MiB as
"oversized". Now:
- `ISnapshotTransferResumeNode::SnapshotTransferCapabilitiesPending()` (on
  `TNode`: disconnected or probing) makes the leader send no snapshot data.
- A transfer that sent ranges keeps them. Over a legacy-fallback connection it
  waits, and idle expiry (30 s) ends the wait if the peer really lost range
  support. A legacy transfer switches to ranges, windowed if the peer
  allows it, once the peer supports them.
- While waiting, the leader sends the boundary AppendEntries probe it sends
  oversized peers, so the follower keeps leader contact.
- The window-fill loop stops at the first chunk that is not a windowed range.
  Before, a non-windowed chunk was the same chunk on every call, and the loop
  sent it until the send budget ran out (4,081 copies in the unit test).

`test_snapshot_waits_for_pending_transport_capabilities` fails without each
of the first three. Netem and power-loss seeds 1-3 with `--value-bytes 60000`
all passed:

| Run | Legacy share of snapshot frames, before / after | Non-windowed ranges, before / after |
| --- | ---: | ---: |
| netem 1 | 51% / 30% | 6 / 0 |
| netem 2 | 54% / 48% | 0 / 0 |
| netem 3 | 39% / 26% | 0 / 0 |
| power loss 1 | 45% / 43% | 82 / 0 |
| power loss 2 | 69% / 68% | 60 / 0 |
| power loss 3 | 62% / 52% | 11 / 0 |

The remaining legacy chunks were whole transfers that started on a
legacy-fallback connection. Logging every legacy chunk showed all of them on
such connections, nearly all to peers that had answered probes before. Their
probes had failed with the connection, and behind the harness's proxies that
happens whenever the peer is down. On loopback, a 2 MiB legacy transfer
finishes well within a fallback, so shortening the fallback alone barely
helped. `TNode` now treats a peer as known (`KnownProbingPeer`) after it
answers a probe:
- For a known peer, a legacy fallback is reprobed after 0.5 s
  (`KnownPeerLegacyFallback`), not 5 s.
- `SnapshotTransferCapabilitiesPending()` stays true over that fallback, so
  the leader waits instead of starting a legacy transfer.
- A failed probe proves nothing, since an outage and an old peer closing the
  connection look the same. So "known" lapses 60 s after its probes start
  failing (`KnownPeerProbeMemory`); a downgraded peer then gets the full
  legacy fallback. A probe that times out on a live connection counts as
  such a failure. Until 2026-12-31 it cleared "known" at once, since the peer
  could be an old binary ignoring it. But a peer that was stopped, or is
  working through a backlog after a freeze, also answers late. pg_miniraft
  saw one answer 0.3 s past the 5 s timeout and then wait out a full 5 s
  fallback before it was reprobed. A downgraded peer is still found within
  the 60 s memory.

`test_known_peer_legacy_fallback_is_short` covers the short fallback, the
pending state and the 60 s bound.
`test_known_peer_whose_probe_times_out_is_forgotten_after_the_memory`
covers a timeout on a live connection, before and after the memory runs out.

| Run | Legacy share of snapshot frames: format kept / short fallback / known peers wait |
| --- | ---: |
| netem 1 | 30% / 25% / 0% |
| netem 2 | 48% / 53% / 0% |
| netem 3 | 26% / 28% / 21% |
| power loss 1 | 43% / 49% / 0% |
| power loss 2 | 68% / 52% / 16% |
| power loss 3 | 52% / 42% / 17% |

All passed, as did a 60 s ThreadSanitizer run with large values: 626 windowed
ranges, no legacy chunks and no reports.

What remains comes from probes that time out on live connections. Temporary
logging of why each legacy chunk's connection fell back, over netem seed 3 and
power-loss seeds 2 and 3, found:
- Netem seed 3 (two pause-leader faults and one pause): all 22 legacy chunks
  the proxies saw went over fallback connections whose probe had timed out
  on a live connection. A paused server accepts the connection but does not
  answer, which is what an old peer that ignores probes does too, so this
  fallback stays.
- Power-loss seeds 2 and 3: no legacy chunks reached a peer.
- Every run also wrote 4-8 legacy chunks into connections whose probe had
  just failed with the connection. They were queued before the break, and
  the proxies never forwarded them.

**Window size (2026-12-03).** Phase 4 is meant to start from a 1 GiB image,
but `TSnapshot::MaxStreamedBytes` (256 MiB) still refuses it: the benchmark
reports "Application snapshot size bound exceeds the Raft snapshot limit".
Lifting that limit is phase 4's own work. So the window was sized at 255 MiB,
in the benchmark's model and on real TCP.

The model (`large_snapshot_bench --window W`, MB/s at RTT 0 / 10 / 50 / 100 ms):

| Window | sidecar | generation | Peak anonymous MiB |
| ---: | ---: | ---: | ---: |
| 1 | 91 / 6.1 / 1.3 / 0.7 | 76 / 6.0 / 1.3 / 0.6 | 2 |
| 32 | 93 / 93 / 42 / 21 | 56 / 55 / 42 / 21 (install noise) | 4 |
| 64 | 96 / 95 / 83 / 41 | 76 / 76 / 75 / 41 | 6 |
| 128 | 96 / 96 / 94 / 81 | 77 / 76 / 75 / 74 | 10 |
| 256 | 96 / 96 / 94 / 93 | 75 / 74 / 74 / 73 | 18 |

A transfer runs at the receiver's processing rate (about 95 MB/s) once
W x 64 KiB per round trip covers it: W >= 72 at 50 ms, W >= 145 at 100 ms.
In a 1 GiB transfer the processing share grows in proportion and the window
term stays the same, so the window needed does not change.

On real TCP, `tools/bench/snapshot_catchup.py` runs three kv servers in a
network namespace with netem delay on loopback. It times how long a restarted
follower takes to serve the last of 1,000 x 60 KB values (60 MB) after
catching up by snapshot. Times include about 2.7 s of startup and leader
contact (the 0 ms rows):

| RTT | Window 1 | Window 32 | Window 128 | Window 256 |
| ---: | ---: | ---: | ---: | ---: |
| 0 ms | | 2.5, 2.9 s | 2.8, 2.8 s | 2.9, 2.4 s |
| 50 ms | 47.9 s | 4.7, 4.1, 4.4 s | 3.3, 3.3, 3.6 s | 3.3, 3.6 s |

Net of startup, window 32 moves the 60 MB in about 1.4-2 s (30-43 MB/s) and
window 128 in about 0.6 s, as fast as with no delay. Window 256 adds nothing
at 50 ms. Temporary counters showed no gap replies or timeout resends in these
transfers.

These runs need the loopback MTU set to 1500 (`LO_MTU=1500`). At loopback's
64 KiB MTU, the receiver's default 128 KiB buffer holds about one segment.
TCP receive autotuning grows that buffer from what the application read in
the last round trip, so it stayed near one segment per round trip
(`ss -tinm` showed `rb152283` on the receiving socket). Every window then ran
at about 2 MB/s at 50 ms, and window 128 measured slower than 32. Plain TCP
with 1 MB reads reached 57 MB/s on the same link, so real links with
Ethernet MTUs should not see this.

Decision: the default `TLogLimits::SnapshotTransferWindow` is now 128 (8 MiB
per transfer, charged to the snapshot heap budget). The node transport's
per-peer queue of windowed ranges (`MaxQueuedWindowMessages`) grew from 64 to
256: a leader sends its whole window at once, and with the old cap half of a
128-range burst would have been refused and resent. The kv example accepts
`--snapshot-transfer-window` up to 256. KV fault runs (netem and power-loss
seeds 1-3, `--value-bytes 60000`) at the new default all passed.

## Phase 4 audit (2026-12-03)

`TSnapshot::MaxStreamedBytes` (256 MiB) appears in 33 checks. The image
format is not one of the limits: metadata stores the payload size in 8 bytes,
and every wire field that carries a size or offset is 64-bit
(`TInstallSnapshotRangeRequest`, `TInstallSnapshotResponse::NextOffset`,
the legacy `TotalBytes`, the stage record, the compaction certificate's
`MaxSnapshotBytes`). The constant serves as a hard ceiling in five roles:

| Role | Sites | Large mode |
| --- | --- | --- |
| Format validation | `snapshot.cpp`: `Validate` (73-95), `EncodeSnapshotMetadata` (370), `PrepareSnapshotEncoding` (787), `PrepareSnapshotTransferManifest` (845), `CopySnapshotEncodingRange` (860), manifest decode (933), legacy decode (961), `DecodeSnapshotBacked` (1094), `TSnapshot::DataSize` (594), `TApplicationSnapshotSource` (479), `TSnapshotImageMap` (440), `CaptureSnapshot` (1129) | Replace with a new hard ceiling, `TSnapshot::MaxLargeBytes`; per-node limits enforce the rest. The streamed magics already mark images above `MaxBytes`, so no new format is needed. |
| Wire validation | `raft.cpp`: range converter (2875-2879), InstallSnapshot request (3067), response `NextOffset` (3126) | Same ceiling. A range request above `MaxStreamedBytes` is accepted only when this node advertises large mode. |
| Limit negotiation | `raft.cpp`: `LocalAppendCapabilityBits` (33), `LocalSnapshotReceiveLimit` (2173), configuration barrier format limit (4562), limits check (1868); `compaction_certificate.cpp` (52) | The AppendEntries padding cannot carry the limit; see below. |
| Durable storage | `durable.cpp`: external snapshot identity (501) and map (554), state-file map (295); `persist.cpp`: generation map (406), `TDiskState` load (575) | The state file keeps its bound. Sidecars and generations map the image, so they need only the new ceiling. `TDiskState` reads the whole image into a `std::string`, so it must refuse large mode. |
| Receiver stage record | `raft.cpp`: `RestoreIncomingSnapshot` (1412, 1445) | Same ceiling. |

**Limit negotiation is the real constraint.** A receiver advertises its limit
in `TAppendEntriesResponse::Padding`: 64 KiB units in bits 10-28 (bits 29-31
are capability flags), which tops out just under 32 GiB. Worse,
`LocalAppendCapabilityBits` passes the limit as `uint32_t(maxSnapshotBytes)`,
which wraps at 4 GiB: a 4 GiB limit would advertise 0, "accepts nothing".
Today's 256 MiB ceiling hides this. The configuration barrier's limit field
(bits 0-28, 64 KiB units) reaches 32 TiB and the certificate stores 8 bytes,
so those two are fine.

**Beyond `MaxStreamedBytes`.** Large mode also needs:
- A staging directory. Without one, the receiver keeps the payload in the
  snapshot heap budget (256 MiB).
- Source-backed capture (an unmetered `ISnapshotSource`) and a source-backed
  installer (`IStreamingSnapshotInstallRsm` or a generation), not
  `TSnapshot::Data`.
- `TDurableState`. Generations avoid the sidecar's second copy of the image.
- The single CRC32 over the image, computed once per generation, takes about
  a minute for 64 GiB, and CRC32 is weak for that much data. The generation
  digest (`TSnapshotDigest`) could replace it in the manifest, verified per
  batch as the receiver stages.

**Proposal.**
1. `TSnapshot::MaxLargeBytes`, a hard ceiling (255 GiB, within what item 4
   can advertise), replaces
   `MaxStreamedBytes` in the format, wire and storage checks above.
   `MaxStreamedBytes` stays the ceiling for nodes not in large mode.
2. `TLogLimits::MaxLargeSnapshotImageBytes`, 0 by default (off). Setting it
   above `MaxStreamedBytes` enables large mode and requires a staging
   directory, `TDurableState`, and an application with source-backed capture
   and install. `TRaft` refuses the combination otherwise, as it does for
   `MaxSnapshotImageBytes` today.
3. A transport capability bit, `SnapshotTransferLarge` (bit 6 of the
   connection probe), says the peer understands large-mode range requests.
   Large images also require `SnapshotTransferManifest` and
   `SnapshotTransferWindow`.
4. A padding bit, `SupportsLargeSnapshotUnits` (bit 28), switches the size
   field (bits 10-27) to 1 MiB units: up to 256 GiB. An older leader decodes
   bit 28 as a larger limit, still capped by its own maximum, which is the
   rule bits 29-31 already rely on. `LocalAppendCapabilityBits` takes the
   limit as `uint64_t` and saturates instead of wrapping.

   Done (2026-12-03): `SupportsLargeSnapshotUnits`, a 64-bit
   `EncodeSnapshotMaxBytes` that rounds down and saturates at
   `MaxEncodedSnapshotBytes` (256 GiB - 1 MiB), `TSnapshot::MaxLargeBytes`
   (255 GiB, not yet enforced), and static asserts that both the padding and
   the configuration barrier can carry it.
   `test_snapshot_size_negotiation_large_units` checks every limit class
   against today's decoder and an older one. Below 16 GiB the encoding is
   unchanged, and nothing yet advertises more than 256 MiB.

**Large-mode configuration (2026-12-03).** Items 2 and 3 are in place as
configuration only; no image may exceed `MaxSnapshotImageBytes` yet.
- `TLogLimits::MaxLargeSnapshotImageBytes` (0, off, by default). `TRaft`
  rejects a value not above `MaxStreamedBytes` or above `MaxLargeBytes`.
  It also rejects large mode without a staging directory, or with a state
  backend that does not implement `ILargeSnapshotState`. That is a new
  optional interface, kept separate from `IState` for its ABI, and only
  `TDurableState` implements it, since it maps sidecars and generations
  instead of reading them into memory.
- `TRequestProcessor` rejects an application without range-readable capture
  (`IStreamingSnapshotRsm`), or without source-backed install
  (`IStreamingSnapshotInstallRsm` or `IApplicationSnapshotGenerationRsm`).
- `TRaft::SupportsLargeSnapshots()`, and the `SnapshotTransferLarge` probe
  bit (6). Every node asks for it, and a server answers it only in large
  mode. `TNode::SupportsSnapshotTransferLarge()` reports it to Raft through
  `ISnapshotTransferResumeNode`, which nothing reads yet.

`test_large_snapshot_mode_requires_file_backed_setup` covers each rejection
and accepts both synthetic RSMs (range source with streaming install, and
generations). `test_node_lifecycle` covers the probe bit, and
`test_server_grants_snapshot_capabilities_only_when_supported` covers the
server's answer: durable resume only with a staging directory, large only in
large-image mode.

**Format ceiling (2026-12-03).** The image format stores the payload length
in 64 bits, so 256 MiB was a policy limit, not a format one. The 15 checks in
`snapshot.cpp` now use `TSnapshot::MaxLargeBytes` as the format limit. They
guard arithmetic and consistency on images some caller has already admitted,
and none allocates by image size. The in-memory decode copy stays bounded by
`MaxBytes`, and the metadata by `MaxBytes`. `CaptureSnapshot` accepts limits
up to `MaxLargeBytes`, but above `MaxStreamedBytes` only with a staging
directory. Per-node admission is unchanged: `TRaft` still captures and
receives at most `MaxSnapshotImageBytes` (no more than 256 MiB), and
`raft.cpp`, `durable.cpp`, `persist.cpp` and `compaction_certificate.cpp`
still check `MaxStreamedBytes`. Moving those to the node's ceiling is next.

**Receive side (2026-12-03).** `TRaft::SnapshotImageCeiling()` is
`MaxLargeSnapshotImageBytes` in large-image mode, otherwise
`MaxStreamedBytes`. It now bounds the range validation
(`NormalizeSnapshotTransferRange`), whole-request manifest validation, the
`NextOffset` of a transfer response, and the durable resume record. For
manifest transfers, `LocalSnapshotReceiveLimit` uses the larger of
`MaxSnapshotImageBytes` and the large limit, still bounded by the heap and
staging budgets. That limit is what the AppendEntries padding advertises, so
a large-mode node advertises more than 256 MiB in 1 MiB units. A leader's
configuration barrier caps a peer's advertised limit at `MaxLargeBytes`
only when the peer negotiated `SnapshotTransferLarge`, otherwise at
`MaxStreamedBytes`. It still starts from the leader's own
`MaxSnapshotImageBytes`, so certificates stay at 256 MiB or less.

`test_large_mode_follower_accepts_manifest_above_streamed_maximum` sends a
257 MiB manifest to two durable followers with staging that differ only in
the large limit. The normal one refuses the first range; the large one
receives and installs the image. Reverting either the range validation or
the receive limit makes it fail.

**Restart (2026-12-03).** `TDurableState` at first refused to reopen the
installed image ("Invalid durable snapshot identity"). Both disk backends now
accept snapshot images up to `TSnapshot::MaxLargeBytes`, since they map image
files rather than read them:
- in `durable.cpp`, the manifest's recorded size, the external image check,
  and `TReadOnlyMap` for snapshot images (load, `HasImage`, migration). It
  takes the bound as a parameter, so the state file and log sidecars keep
  `MaxStreamedBytes`;
- in `persist.cpp`, `TSnapshotGenerationMap`. Its non-Linux fallback reads
  the image into memory and keeps `MaxStreamedBytes`.

The receive test now reopens the follower's state and reads the last byte of
the recovered 257 MiB image. `test_disk_backends_recover_versioned_large_snapshots`
runs both backends at 128 MiB + 1 and at 257 MiB. Reverting either backend's
change fails it.

**Capture and compaction (2026-12-03).** `TRaft::LocalSnapshotImageLimit()`
is `MaxSnapshotImageBytes`, raised to `MaxLargeSnapshotImageBytes` in large
mode. It is now the capture limit in `CompactShared`, the starting value of
the per-voter minimum that compaction checks the image against, and the
starting value of the configuration barrier's certified limit. Outside large
mode it equals `MaxSnapshotImageBytes`, so nothing changes there.
- A normal voter advertises at most `MaxStreamedBytes`, so compacting a
  larger image fails ("Snapshot exceeds the maximum size accepted by an
  active voter") until that voter leaves the voter set. This is the check
  that already guarded the 128 MiB to 256 MiB step. It runs after capture,
  so a blocked compaction still captures the image once.
- In large mode `LocalSnapshotSizeLimit()`, which a follower compares a
  barrier's certified limit against, is the manifest receive limit. Without
  that, a large-mode follower would reject a barrier above 256 MiB and could
  not compact at all.
- `compaction_certificate.cpp` accepts voter limits up to `MaxLargeBytes`.
  They are stored in 64 bits.

`test_large_mode_leader_compacts_above_streamed_maximum` compacts a 300 MiB
image on a durable large-mode leader in three setups:
- the other voter advertises 1 GiB: it succeeds;
- the other voter advertises 256 MiB: it is refused, and nothing is installed;
- that node is only a learner: it succeeds.

Reverting the capture limit fails the test.
`test_compaction_certificate_carries_large_voter_limits` round-trips a
certificate with 1 GiB and `MaxLargeBytes` voter limits, and rejects
`MaxLargeBytes + 1`.
`test_large_mode_follower_accepts_large_configuration_barrier` checks the
barrier side: a large-mode follower accepts a barrier certifying 1 GiB, and a
normal follower, or one whose large limit is smaller, rejects it. Reverting
the `LocalSnapshotSizeLimit` change fails it.

**End to end (2026-12-03).** The kv example takes
`--large-snapshot-image-bytes N`, which needs the staging options and not
`--idempotent`, and sets a staging budget of 2N. Two library changes came
out of running it:
- Large mode also accepts `IStreamingSnapshotWriterRsm` as capture. Large
  mode requires a staging directory, so the writer's output goes to a
  staging file, as a range source's would. `TStreamingKv` qualifies.
- A compaction refused because a voter's limit is too small now throws
  `TCompactionDeferred` instead of `std::logic_error`. A voter renegotiating
  its connection briefly certifies only 128 MiB, so the refusal is a wait.

The kv RSM itself had capped snapshots at 128 MiB. It now bounds writer
capture and streamed install by `MaxLargeBytes`, while `SaveSnapshot` and
`LoadSnapshot`, which materialize the image, keep `MaxBytes`.
`kv_linearizability.py --large-image 300` replicates a 300 MiB image to a
restarted node over real TCP in 2-5.5 s, and stays linearizable under faults
(`docs/kv-linearizability.md`).

`CompactShared` computes the voters' minimum limit before capturing. When the
application's `SnapshotSizeUpperBound()` already exceeds it, compaction
defers without capturing; otherwise the exact check on the encoded image
still runs after capture. An application with no bound still captures once
per refused attempt. `test_large_mode_leader_compacts_above_streamed_maximum`
counts capture calls: none when a bounded application is refused, at least
one when an unbounded one is.

**Under netem (2026-12-03).** `--netem --large-image 300`, 60 s, seeds
2100001, 2150001 and 2200001 (what a `netem-large-image` CI entry at offset
2100000 would run):
- 2100001 and 2150001 pass. n3 caught up from about 310 MiB in 3.5 s and
  6.5 s.
- 2200001 fails the catch-up check. n3 died advertising 128 MiB, so the
  certificate that lets a new leader compact while n3 is down holds 128 MiB
  for it. The barrier, meanwhile, caps the disconnected n3 at `MaxBytes`.
  Compaction stalled at 124 MiB.

The cause is the directional receive budget. A follower advertises its
manifest receive limit only while its own connection to the leader has
negotiated manifests (`OnAppendEntries`). A large compaction holds the Raft
worker for seconds, connections drop and renegotiate, and whatever the
follower last advertised is what the certificate keeps. Likewise the barrier
caps any voter without a negotiated connection, including one that is down,
at `MaxBytes`. Both are safe, since the log is kept and n3 replays it, but
they keep a large-mode cluster from compacting while any voter is away.
Resolved below by judging the budget by route.

Found on the way and fixed:
- `TDurableState` could not reopen a log sidecar above 256 MiB, although
  `Publish()` writes one up to `INT64_MAX`. A log grows that large whenever
  compaction is deferred, in normal mode too, and every restart then
  aborted. `TReadOnlyMap` now defaults to the writer's bound;
  `test_tdurablestate_reopens_log_above_streamed_maximum`.
- The deferral message names the image size, the limit, and where the limit
  came from (a voter this term, its certificate entry, the barrier, or this
  node's own limit).
- The harness warms up 63 MiB with every server up before stopping n3, uses
  a 3 s election timeout in this mode, restarts n3 only once the leader's
  snapshot exceeds 256 MiB, counts only transfers to n3, and caps its
  top-up at 1.5 times the target.

**Receive budget by route (2026-12-03).** The receive budget is no longer
judged only by the follower:
- A follower still advertises its manifest receive limit only after its
  route to the leader negotiates manifests. While that route is down or
  renegotiating (`SnapshotTransferCapabilitiesPending()`), it now keeps
  advertising what the route last negotiated (`TRaft::ManifestRouteTo`),
  defaulting to legacy. A dropped connection no longer turns into a 128 MiB
  certificate entry.
- The leader caps every voter's advertised or certified limit by its own
  route to that voter (`TRaft::PeerRouteSnapshotLimit`): `MaxBytes` without
  manifests, `MaxStreamedBytes` with manifests but not large images,
  `MaxLargeBytes` with both. It does so in `CompactShared` too, not only in
  the barrier. A route that is down or negotiating is unknown and leaves
  the voter's limit standing. A voter advertises more than `MaxBytes` only
  if it can receive manifests, and a sender waits for negotiation instead of
  falling back to legacy chunks. A transport without
  `ISnapshotTransferResumeNode` is never pending, so its
  `SupportsSnapshotTransferManifest()` stays authoritative.
- A leader's own certificate entry is its manifest receive limit. Later
  leaders cap it by their route like any other.

The barrier therefore no longer caps a down voter at `MaxBytes`.
`test_configuration_barrier_respects_each_voters_manifest_capability`
passes unchanged; only its comment changed. New tests:
- `test_follower_keeps_manifest_limit_while_route_renegotiates`: nothing
  negotiated, manifests, renegotiating, then legacy. Making the pending case
  report legacy fails it.
- `test_large_mode_leader_compacts_above_streamed_maximum`: a leader with a
  streamed-only or legacy route refuses a 300 MiB image even though the
  voter advertises 1 GiB, and one whose route is pending accepts it.

With this rule all three netem seeds pass: n3 caught up from 302–310 MiB
in 3.5–9.5 s. The remaining 128 MiB deferrals are brief, while a route is
still known only as legacy. The `netem-large-image` entry (offset 2100000)
is in the scheduled Linearizability workflow.

**kv checkpoint export off the event loop (2026-12-03).** kv's
`CheckpointLoop` used to compact inside `WithSerializedRaft`, on the event
loop, and then run `TSnapshotStore::Save` there too. Now:
- it compacts with `RunSerializedRaftTask`, as sql does, so network I/O and
  timers continue, though Raft callbacks still wait for the capture;
- it exports on a thread of its own (`std::async`), polling for completion
  every 20 ms. The snapshot is immutable, its sources read with `memcpy` or
  `pread`, and the loop runs one export at a time.

With the servers' default 300 ms election timeout (`--election-timeout-ms
300`) all three netem seeds pass. n3 caught up from 259.6, 310.7 and
257.6 MiB in 3.0, 3.5 and 6.0 s, with no failed checkpoints. Elections
remain more frequent: seed 2100001 reached term 16, against term 9 for the
same seed without large images. The harness keeps a 3 s timeout by default
in large-image mode.

**Where compaction spends the Raft worker (2026-12-03).** `TRaft` now
records per-phase timings of its last successful compaction
(`LastCompactionTimings()`), and kv logs them with its export time:

    Checkpoint 5396: 300 MiB, Raft worker 2152 ms (bound 0, capture 109,
    encode 497, validate 118, install 1426), export 683 ms

From one `--netem --large-image 300` run (seed 2100001; five servers on one
disk, so syncs contend), 23 checkpoints:

| Image | Raft worker | capture | encode | validate | install | export (own thread) |
|---|---|---|---|---|---|---|
| 62 MiB | 545–576 ms | 27 | 103 | 42 | 372–400 | 180–200 |
| 123 MiB | 1034–1041 ms | 55 | 208–210 | 81 | 687–690 | 301–361 |
| 190 MiB | 1503–1557 ms | 79–86 | 317–319 | 117 | 988–1035 | 461–562 |
| 256 MiB | 1905–2037 ms | 96–101 | 431–433 | 108–110 | 1262–1391 | 582–622 |
| 300 MiB | 2152–2290 ms | 108–112 | 495–497 | 118–190 | 1426–1507 | 662–683 |

Two outliers at 300 MiB: one install of 7356 ms, and one encode of
1839 ms. Both are probably contended syncs and page-cache reads.

Capture is not the cost: `TKv::WriteSnapshot` sorts and streams 300 MiB in
about 110 ms, 5% of the time. A copy-on-write view of the application state
would save only that. Time grows linearly at about 7 ms per MiB, and goes to
two phases that each re-handle the whole image:
- **Install, about 65%.** `TDurableState::InstallValidatedSnapshot` copies
  the encoded image (`CopySnapshotEncodingRange`) from the staging capture
  file into the store's snapshot sidecar, then syncs it.
- **Encode, about 23%.** `EncodeLocalSnapshot` reads the image back to
  checksum it.

kv's standalone checkpoint export is a third copy, now on its own thread.

Design, in order of payoff:
1. **Adopt the capture file instead of copying it.** The capture already
   writes a complete payload to a staging file. `TDurableState` could write
   its header and configuration metadata to a small sidecar and keep the
   payload where it is, linking it into the state directory (`linkat`, as
   `durable.cpp` already does for staged installs). Alternatively it could
   reference it as the generation storage mode does (the bench's `--storage
   generation`). One sync of the payload during capture would remain. This
   removes about 1.4 s of 2.2 s.
2. **Checksum while capturing.** `TCaptureSink` sees every byte, so it can
   compute the payload CRC as it writes and hand it to the encoding. That
   removes the 0.5 s read-back.
3. **Move the remaining sync off the worker.** With async publication the
   staging file's sync can complete on the I/O thread before the snapshot is
   installed, as log publication already does.
4. **Only then a copy-on-write capture**, worth about 0.1 s at 300 MiB.

With 1 and 2 a 300 MiB compaction would hold Raft for about 0.25 s, below
the 300 ms election timeout. That is what the extra elections at 300 ms
(term 16 against 9) need.

**Checksum while capturing: done (2026-12-03).** A source can implement
`ISnapshotDataChecksum` (`miniraft/snapshot.h`) to report the CRC-32 of its
whole payload, and `SnapshotPayloadChecksum` then uses it instead of reading
the payload. `TSnapshotCaptureFile` updates a running CRC as it appends.
That covers every reader of a staged capture, not only compaction: durable
publication (`TDurableState::ExecutePublication`) and kv's checkpoint
export also called `PrepareSnapshotEncoding` and read the image back.
`test_incremental_snapshot_capture_uses_disk_staging_quota` checks the
value against a checksum of the payload; a wrong value fails it with
"Snapshot checksum mismatch".

Same run and seed as above, around 300 MiB (ms):

| Phase | Before | After |
|---|---|---|
| capture | 108–112 | 580–581 |
| encode | 495–497 | 0 |
| validate | 118–190 | 119–174 |
| install | 1426–1507 | 915–1084 |
| Raft worker | 2152–2290 | 1671–1785 |
| export (own thread) | 662–683 | 160–261 |

The CRC is now computed once instead of three times. Its cost moved from
encode into capture, since `TChecksum` is a byte-at-a-time table loop at
roughly 650 MB/s. Install still copies and syncs the image. Next, in order:
- adopt the capture file in `TDurableState` (item 1 above, about 0.9 s);
- a faster CRC-32 (slicing-by-8, or the carry-less multiply instructions),
  which would take most of the remaining 0.47 s out of capture.

**Slicing-by-8 CRC-32: done (2026-12-03).** `TChecksum::Update`
(`miniraft/snapshot_codec.h`) folds eight bytes per step through eight
compile-time tables derived from `Crc32Table`. It handles the tail byte by
byte and assembles bytes explicitly, so the result does not depend on byte
order or alignment. On 300 MiB at `-O2` it takes 82 ms, against 464 ms for
the byte-wise loop, with the same result.
`test_crc32_slicing_matches_bytewise` compares the two:
- every length up to 64 at offsets 0–7;
- 200 random lengths and offsets, each split into two updates.

Swapping two of the slice tables fails it.

Same run and seed, around 311 MiB (ms):

| Phase | Byte-wise CRC | Slicing-by-8 |
|---|---|---|
| capture | 580–581 | 210–216 |
| validate | 119–174 | 101–138 |
| install | 915–1084 | 1076–1158 |
| Raft worker | 1671–1785 | 1424–1476 |
| export (own thread) | 160–261 | 192–301 |

Install is now about 75% of the time. It copies the image into the snapshot
sidecar, computes a SHA-256 of it (`snapshotDigest` in
`TDurableState::ExecutePublication`), and syncs it. Adopting the capture
file (item 1) remains the large step.

### Design: adopting the capture payload in `TDurableState` (2026-12-03)

Implemented the same day; see "Payload adoption: results" below and
[durable state](durable-state.md#adopted-snapshot-payloads-mrftd010). Two
points of the design changed:
- Snapshot images are always written synchronously, even with asynchronous
  publication, after the queue drains. The "async ≈ 0" row below does not
  apply.
- The stages are `PayloadFileSynced` and `PayloadRenamed`.

sql is unaffected: its snapshots carry an application-generation
reference, whose sidecar is already metadata-only, and adoption gives way to
it.

**What install costs now.** `TDurableState::ExecutePublication` writes the
whole encoded image (metadata, payload, CRC) to
`<state>.snapshot.<index>.<term>.tmp`, hashing it with SHA-256 as it goes.
It then syncs the file, renames it, syncs the directory, and records length
and digest in the manifest. Measured on 300 MiB on the test machine
(`-O2`, data in memory):

| Step | ms |
|---|---|
| SHA-256 (`TSha256DigestBuilder`, portable) | 721–726 |
| write | 66–79 |
| fsync | 49–53 |

The digest dominates, not the copy. Recovery pays it again: `TDurableState`
maps the sidecar and recomputes its SHA-256, as does `HasImage` when it
checks an alternate image. Adopting the file without changing the binding
would save only about 120 ms. So the design changes both what is stored
and how it is bound.

**What is stored.**
- The payload is the capture's staging file, linked into the state
  directory as `<state>.payload.<index>.<term>`. It is immutable from then
  on and is never copied.
- The snapshot sidecar becomes metadata-only (`SnapshotMetadataOnly`, as the
  application-generation mode already writes). It is a few KiB, so its
  SHA-256 binding stays and costs nothing.
- The manifest gains a payload record: length, and the CRC-32 the capture
  already computed (`ISnapshotDataChecksum`). It has no SHA-256.

**Why CRC-32 is enough for the payload.** The manifest's digest detects
accidental mismatch: a torn write, a stale image under the alternate name,
a file from another index. It does not defend against tampering, because
anything that can rewrite the payload can rewrite the manifest. A
uniquely named, write-once file, checked for exact length and CRC-32,
detects those accidents. The snapshot encoding already relies on CRC-32
for the same purpose. Should a cryptographic binding be wanted anyway, the
alternative is SHA-256 computed during capture with the CPU's SHA
extensions (x86 SHA-NI, ARMv8 crypto), estimated at 4–5 times the portable
speed. That would keep about 150 ms on the worker per 300 MiB, and it
needs a runtime-dispatched implementation in the core library.

**Publication order** (each step is a new `EStage` for the crash tests):
1. `PayloadSynced`: `fsync` the capture's file descriptor.
2. `PayloadLinked`: `linkat("/proc/self/fd/N", AT_SYMLINK_FOLLOW)` to
   `<payload>.tmp`, then `renameat` to the final name, replacing any
   unreferenced leftover from a crash.
3. The metadata sidecar is written, synced and renamed as today.
4. One directory sync covers both names, then the manifest is published.
5. After the manifest, the previous payload and sidecar are unlinked, as
   the previous sidecar is today.

The capture file sits in the staging directory. `linkat` cannot cross
filesystems, so on `EXDEV`, or for a source that is not a capture file,
publication falls back to copying. It needs no digest pass even then,
since the CRC is known. With asynchronous publication, steps 1–5 run on
the I/O thread, so the Raft worker pays only capture and validation.

**What the store needs from the source.** A new optional interface next
to `ISnapshotDataChecksum`, for example `ISnapshotDataFile` with
`int FileDescriptor() const`, implemented by `TSnapshotCaptureFile`.
`TIncomingSnapshotFile` (received transfers, `raft.cpp`) can implement it
later, so followers adopt installed images too. The staging quota lease
moves with the file: it is released when the snapshot that retains the
source is released, as today.

**Recovery.** When a manifest has a payload record:
- open `<payload>`, require a regular file of exactly the recorded length,
  and map it (`TReadOnlyMap`, `MaxLargeBytes`) as the snapshot's
  `DataSource`;
- check its CRC-32 with the slicing-by-8 loop, about 80 ms per 300 MiB
  instead of about 720 ms of SHA-256;
- decode the metadata sidecar as today, then combine the two. The image
  checksum comes from `Crc32Combine`, without reading the payload again.

On open, payload and sidecar files that the manifest does not name are
removed, along with any `.tmp`.

**Tests.**
- `test_crash_at_every_publication_boundary` and its async variant gain the
  two new stages. A crash after linking but before the manifest recovers
  the previous snapshot, and the new payload is removed as unreferenced.
  A crash after the manifest but before cleanup recovers the new snapshot,
  and the previous files are removed.
- Recovery rejects a payload with one flipped byte (CRC), one truncated or
  extended by a byte (length), or a missing one. Each fails with a
  distinct message.
- An injected `EXDEV` takes the copy path and recovers the same snapshot.
- A store written before this change still opens unchanged.
- The kv harness (`--large-image`, power loss) covers the end-to-end path.

**Compatibility.** The payload record is a new manifest magic, so an older
binary refuses the store cleanly ("unknown durable format") rather than
misreading it. The library keeps its current behaviour unless
`TDurableState::TOptions{.AdoptSnapshotPayload = true}` is set, as with
asynchronous publication. kv and sql turn it on whenever a snapshot
staging directory is configured. Reading payload records is always
supported, so turning the option off later only stops new adoptions.
Downgrading a store that used it needs the offline converter
(`docs/legacy-disk-state-migration.md`) extended to write the image back
into one sidecar.

**Expected effect** at 300 MiB, on the Raft worker:

| Phase | Now (ms) | Expected (ms) |
|---|---|---|
| capture | ~210 | ~210 |
| validate | ~120 | ~120 |
| install, sync publication | ~1100 | ~60–100 (sync and link) |
| install, async publication | ~1100 | ~0 |
| Raft worker total | ~1450 | ~0.33–0.43 s |

Startup verification drops from about 720 ms to about 80 ms, and the
second full copy of the image disappears from disk. What remains is
capture and validation, about 330 ms. Of that, `PrepareApplicationSnapshotInstallation`
parses the whole image to validate it. A capture produced locally by the
application's own writer could skip that, which would bring the worker
under the 300 ms election timeout.

**Payload adoption: results (2026-12-03).** `TOptions::AdoptSnapshotPayload`
is in place, and kv enables it whenever `--snapshot-staging-dir` is given.
New tests in `test_durable`:
- `test_durable_adopts_staged_snapshot_payload`: the payload is linked (the
  same inode) or copied, the sidecar is under 4 KiB, the manifest is
  MRFTD010, and with the option off nothing changes (MRFTD009).
- `test_durable_adopted_payload_follows_snapshot_replacement`: a newer
  adopted snapshot removes the previous payload, and a materialized one
  returns the store to MRFTD009.
- `test_durable_rejects_damaged_adopted_payload`: a missing payload, one
  shorter or longer by a byte, or one with a flipped byte each refuse to
  open.
- `test_adopted_payload_crash_at_every_publication_boundary`: 13 stages,
  linking and copying.

Skipping the recovery CRC check, or the cleanup of unreferenced payloads,
fails these tests.

`--netem --large-image 300`, 60 s: seeds 2100001, 2150001 and 2200001 pass
with the default 3 s timeout, and 2100001 also with 300 ms. Checkpoints
around 300–311 MiB (ms):

| Phase | Before adoption | Adopted, typical | Adopted, outliers |
|---|---|---|---|
| capture | ~210 | 194–219 | 262 |
| validate | ~120 | 63–184 | |
| install | ~1100 | 107–152 | 237–919, and 2118–4368 |
| Raft worker | ~1450 | 405–516 | up to 4757 |

What install has left is mostly syncing the payload. The outliers are those
syncs on a disk shared by five servers, with several hundred MiB dirty at
once. At 300 ms, seed 2100001 reached term 10, against 16 before adoption
and 9 without `--large-image`. Startup verification is a CRC pass (about
80 ms per 300 MiB) instead of SHA-256.

**Received images are adopted too (2026-12-03).** After
`DecodeSnapshotTransferManifest` verifies a manifest transfer's
CRC(metadata, payload) against the manifest, the receiver wraps its staged
file in `TVerifiedIncomingPayload` (`raft.cpp`). That source reports the
file's descriptor and the payload CRC. CRC-32 is linear, so that CRC is
`checksum ^ Crc32Combine(crc(metadata), 0, payload length)`, with no pass
over the payload. A resumable transfer stages its payload under a name,
and Linux cannot link a file whose last name is gone. So the early
`DiscardIncomingSnapshot(true)` now keeps the staged payload's name until
installation ends; the stage record is still removed. After a crash in
between, the dormant-stage check removes the payload as one without a
stage record.

`test_follower_adopts_received_snapshot_payload` covers this. A durable
follower receives a manifest transfer, and the test checks that:
- its payload file is the staged file's inode;
- the staging name is gone;
- the sidecar is under 4 KiB;
- the reported CRC matches the payload;
- the store recovers the snapshot.

Discarding the staged name early fails it on the inode check, because
storage falls back to copying. A wrong derived CRC aborts an earlier
large-mode test with "Snapshot checksum mismatch". In a `--netem
--large-image 300` run (seed 2100001, pass), all five nodes held a payload
file and a 60-byte sidecar, n3 included. The kv smoke helpers
(`snapshot_boundary` in `test/smoke_kv_checkpoints.py` and
`test/smoke_idempotent_kv_client.py`) now read MRFTD010. A follower that
adopts its first received image made `test_learner_cli` wait forever on a
manifest version they did not know.

**Power loss with large images (2026-12-03).** `--power-loss --large-image
300` (LazyFS), 60 s, seeds 2100001, 2150001 and 2200001 all pass. Each node
held a 2 GiB LazyFS cache, up from 512 MB, in this mode.

| Seed | Power losses | n3 catch-up | Transfers above 256 MiB | Operations |
|---|---|---|---|---|
| 2100001 | 3 (two servers each) | 295.4 MiB in 3.5 s | 3 | 9047 |
| 2150001 | 4 | 274.4 MiB in 2.5 s | 8 | 10555 |
| 2200001 | 3 (two servers each) | 293.9 MiB in 7.0 s | 3 | 7610 |

At the end every node's manifest was MRFTD010, with a payload file of about
300 MiB and a 60-byte sidecar. No server logged a payload error or exited
unexpectedly, so every restart after a power loss recovered from an adopted
payload. One node held a leftover `.payload.<index>.<term>.tmp`, an
interrupted copy, which its next open removes.

These runs use the copy fallback, not linking. LazyFS is a FUSE filesystem
without `O_TMPFILE`, and capture stages into one, so the staging directory
stays off the LazyFS mount. Storage on the mount then gets `EXDEV` from
`linkat` and copies, checking the CRC. A first attempt with staging on the
mount failed every capture ("Operation not supported"). The link path's
crash boundaries are covered by `test_adopted_payload_crash_at_every_publication_boundary`
instead. Deployments need a staging directory that supports `O_TMPFILE`
(ext4, xfs, btrfs, tmpfs), on the state directory's filesystem for
linking.

The harness also printed a traceback when reporting a failure on a
pseudo-key such as `<large-image transfer>`, which has no history. It now
reports it.

**Follow-up (2026-12-03).**
- **Nightly power-loss entry.** The `kv-faults-power-loss` matrix gains a
  `large-image` entry (`--large-image 300`, seed offset 45000, once per
  night). Five 2 GiB LazyFS caches take about 10 GiB of the runner's
  16 GiB. (Reduced to 1 GiB on 2026-12-04; see below.)
- **Startup check of the staging directory.** kv and sql check
  `--snapshot-staging-dir` at startup with
  `TRaft::TLogLimits::SnapshotStagingDirectoryProblem`: it must exist, be a
  directory, and accept an `O_TMPFILE`. An unsuitable directory now stops
  the server with one message instead of failing every checkpoint. On a
  LazyFS mount:

      --snapshot-staging-dir: cannot create an unnamed staging file (O_TMPFILE)
      in .../mnt: Operation not supported; its filesystem does not support
      O_TMPFILE (use ext4, xfs, btrfs or tmpfs)

  `test_snapshot_staging_directory_problem_is_reported` covers a missing
  directory, a regular file, and `/proc`, which refuses `O_TMPFILE`.

**Skipping validation of the node's own image (2026-12-03).** Before
publishing, compaction decoded the image the local application had just
written, through `PrepareApplicationSnapshotInstallation`, and threw the
result away. That took about 120 ms per 300 MiB on the Raft worker. It
only catches a bug in the application's own encoder: followers and restarts
validate every image they install anyway. The new
`TLogLimits::TrustLocalSnapshotImages` flag skips that decode. It is off
in the library by default. kv turns it on, and `--validate-local-snapshots`
turns validation back on; the checkpoint log then prints `validate
skipped`.

`--netem --large-image 300`, seeds 2100001 and 2150001, both pass. Raft
worker time per checkpoint:

| Image | Before (validate on) | Now (validate skipped) |
|---|---|---|
| about 300 MiB, typical | 405–516 ms | 307–413 ms |
| about 300 MiB, fsync outlier | 1–4.8 s | 1.2 s |
| about 120–250 MiB | | 214–353 ms |

What's left is capture (about 200 ms per 300 MiB, the application writing
its image) and install (about 100–200 ms, mostly the payload fsync).
`test_trusted_local_snapshot_image_skips_compaction_validation` checks that
the flag skips only the installer call, and that compaction still
publishes the same image with the same checksum. Ignoring the flag fails
it.

**Where install time goes (2026-12-03).**
`TDurableState::LastSnapshotPublicationTimings()` records how long each
snapshot publication spends between its stages. It also records the queue
drain before the publication (asynchronous mode) and the removal of
replaced files after it. kv prints these on a second checkpoint log line.
`--netem --large-image 300`, seeds 2100001 and 2150001, about 300 MiB:

| Step | Before | With early writeback |
|---|---|---|
| payload fsync and link | 60–240 ms | 4–10 ms |
| five other fsyncs (sidecar, log, directory, manifest, manifest directory) | about 5 ms each | about 5 ms each |
| removing the replaced payload (unlink of about 300 MiB) | 25–60 ms | 25–70 ms |
| install, typical | 105–319 ms | 48–86 ms |
| capture, typical | 200–214 ms | 200–330 ms |
| Raft worker, typical | 307–532 ms | 245–403 ms |

**Early writeback.** The payload fsync was most of install: capture
filled the page cache in about 200 ms, and the fsync then waited for the
whole 300 MiB to reach the disk. `TSnapshotCaptureFile` now calls
`sync_file_range(SYNC_FILE_RANGE_WRITE)` on each completed 8 MiB of the
capture. That starts writeback without waiting, so the fsync at adoption
waits only for the tail. Capture slows by up to about 100 ms, because its
writes now compete with writeback. The net gain on the Raft worker is
about 60–130 ms per checkpoint. The call is advisory and the fsync still
reports any error, so durability is unchanged.

**Outliers are disk contention.** Five nodes on one disk checkpoint and
export 300 MiB at once. The 1–6 s checkpoints come from:
- **Queue drain (0.6–1.7 s):** waiting for queued log appends to sync
  before the synchronous snapshot publication.
- **A payload or other fsync (1–2 s).**
- **Unlinking the replaced payload:** 842 ms once.

The fsync can't move off the Raft worker entirely: the manifest may name
the payload only once the payload is durable, and snapshot publication is
synchronous. Moving it would make snapshot publication asynchronous like
log publication, which is a larger change. Removing the replaced payload
needs no such ordering. It could go to the publisher thread or a
background thread.

`test_durable_snapshot_publication_timings` checks that the record is
filled in both publication modes and that log-only publications leave it
alone. Leaving stage timing on after a snapshot publication fails it.

**Replaced files are removed on the publisher thread (2026-12-03).** In
asynchronous mode, a snapshot publication no longer unlinks the payload,
sidecar and log generation it replaced on the caller's thread. It queues a
removal-only item for the publisher thread instead. The item writes
nothing, completes no ticket, does not count as a write, and never folds
with log publications.

Two things keep this safe:
- **No deleting a reused name.** A rewrite at the same boundary alternates
  between the primary name and `.alt`, so a name can come back. Every
  snapshot publication drains the queue first, so a queued removal runs
  before a later publication can reuse a name it removes.
- **Crashes.** A crash before the removal runs leaves orphans, which the
  next open removes.

Synchronous mode is unchanged.

`--netem --large-image 300`, seeds 2100001 and 2150001, both pass:
- `remove replaced` is 0 ms on every checkpoint, down from 25–70 ms (once
  842 ms).
- Typical install is 26–88 ms.
- Every node ended with exactly one log, payload and sidecar.

`--power-loss --large-image 300`, seed 2100001, passes with three
power losses of two servers each. The only extra file was n1's
`.payload.<index>.<term>.tmp`, an interrupted copy that the next open
removes.

`test_durable_async_removes_replaced_snapshot_files_on_publisher` (manual
execution) checks that:
- the replaced files are still there when the install returns;
- they are gone once the queued item runs;
- the item is not a write and does not advance the ticket;
- after a crash in between, reopening removes them.

Removing synchronously again fails it, and so does a queued item that
removes nothing.

**Snapshot files are written while the queue drains (2026-12-03).** In
asynchronous mode, a snapshot publication now writes, syncs and renames
its payload and sidecar before `WaitDurable()`. Only the log generation
and the manifest wait for queued log publications. This is safe for two
reasons:
- **No clobbering.** `WriteSnapshot` is set only when the new sidecar name
  differs from the published one, so a queued manifest never names a file
  being written. Until the manifest is renamed, the new files are orphans
  that recovery removes.
- **The directory sync still precedes the manifest.** The one sync after
  the log rename covers the earlier renames too.

Name reuse needs a guard. A queued removal could delete a name the new
publication reuses (the `.alt` alternation at one boundary). So the
publication drains first whenever its sidecar or payload name is among
`PendingRemovals`, the names that queued removals will delete. Through
the public API that cannot happen today: only `BindVotersFromTrustedHistory`
rewrites a boundary, once per process. So the guard is defensive and has
no test. Stage timing now records only the timing thread's stages,
because the publisher thread stages queued publications meanwhile.

`test_durable_async_writes_snapshot_files_before_queue_drain` (manual
execution, stage hook) checks the order:
- the payload and sidecar renames come before a queued append's stages;
- the log generation follows that append's sync;
- the publication ends with the manifest directory sync;
- the store recovers.

Writing the snapshot files after the drain again fails it.

`--netem --large-image 300` (seeds 2100001 and 2150001) and
`--power-loss --large-image 300` (seeds 2100001 and 2200001, three
two-server power losses each) all pass. Every node ended with one log,
payload and sidecar. Storage time per checkpoint was 19–86 ms. However,
`queue drain` was 0 ms on every checkpoint in these runs: none hit the
disk contention behind the earlier 0.2–1.7 s drains. So they show the
change is safe, not how much it shortens a long drain. At best it
overlaps the payload and sidecar syncs (typically 10–30 ms, 1–2 s under
contention) with the drain.

**Longer runs (2026-12-03).** `--netem --large-image 300 --seconds 120`,
seeds 2100001–2100005, all pass: 154 checkpoints, 95 of them at least
250 MiB.

| Measure | min | median | p95 | max |
|---|---|---|---|---|
| queue drain (ms) | 0 | 0 | 0 | 19 |
| install, Raft wall clock (ms) | 20 | 41 | 495 | 3214 |
| Raft worker, images of 250 MiB or more (ms) | 216 | 299 | 563 | 3484 |

Queue drain was nonzero in only 4 checkpoints, at most 19 ms. Before
pre-writing, 0.2–1.7 s drains appeared in a few checkpoints per pair of
60-second runs. Raft's wall-clock install equals the sum of storage's
stages to within 9 ms in every checkpoint. So the queued log publications
finished during the payload fsync, and the drain then had nothing left to
wait for: it was hidden, not shortened. These runs are not the ones
measured before, and disk contention varies between runs. So this is
strong evidence rather than a controlled comparison.

Every checkpoint above 300 ms (9 of 154) is the payload fsync, 0.4–3.2 s,
despite early writeback. Several are the same index on several nodes at
once: for example checkpoint 2141, 122 MiB, about 1.9 s on n1, n4 and n5,
with n2 doing the same at index 2136. The harness runs five nodes on one
disk, and they compact at nearly the same index, so their fsyncs queue
behind each other. With a disk per node, as deployed, those outliers
should mostly go away. Removing the fsync from the Raft worker entirely
needs asynchronous snapshot publication.
Remaining worker time per 300 MiB is about 200 ms of capture (sort and CRC),
about 120 ms of validation, and the payload sync.
5. Readiness: `TCompactionMembershipReadiness` gains
   `ActiveVotersWithoutLargeSnapshotSupport`, next to its lists of voters
   without snapshot or application install support, so an operator can see
   why a large image is not compacted.

Exit (unchanged): a 64 GiB snapshot compacts, transfers, survives receiver
and sender restarts mid-transfer, and installs, in the KV harness's
membership mode. That needs a 64 GiB synthetic image in
`test/large_snapshot_rsm.h` and about 200 GiB of free disk.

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
- **Random power-loss sequences:** `test_durable` with
  `MINIRAFT_POWER_LOSS_FIRST_SEED=N MINIRAFT_POWER_LOSS_SEEDS=M` runs seeds
  N to N+M-1. Seeds 101 to 2500 pass (2026-12-05).

## Open questions

- Whether phase 2's capture task should share `TDurableState`'s I/O thread or
  run on its own, so a long digest does not delay log publications.
- Whether the window should adapt to the measured bandwidth-delay product
  instead of a fixed W.
- Whether recovery may skip rehashing a generation the application vouches
  for (for example a file system with checksums), trading startup time for
  trust in the application.

## Design: asynchronous compaction publication (2026-12-03)

**Status (2026-12-04): the store side is implemented, opt-in, and no
application uses it yet.** `TDurableState::TOptions::AsyncCompaction`
(with `AsyncPublication`) routes a `CompactShared` install, marked by
`TRaftInstallSnapshotPermit::LocalCompaction()`, to
`InstallLocalCompaction`:
- The current view takes the snapshot at once.
- A writer thread writes the payload and sidecar, with no ticket.
- Manifests keep naming the published snapshot, its certificate and its
  generation reference. Their log count still includes the compacted
  entries, which the old generation holds.
- The first publication after the files are written carries the switch,
  as a new log generation of the retained suffix.
  `PublishPendingSnapshot()` makes one on an idle store.
- A second compaction, a received snapshot, a suffix replacement and the
  destructor each wait for the files and switch first.
- The store falls back to the synchronous path for a compaction that
  carries an application generation reference, and when a full log rewrite
  is already due.

The unit tests (item 1 below) are in `test/test_durable.cpp`
(`test_async_compaction_*`). The Raft test (item 2) is
`test_leader_commits_during_async_compaction` there: a follower cannot
compact without the leader's configuration barrier, so it uses a one-voter
leader. After `CompactShared`, its next entry commits once that entry's own
publication is durable, before phase 1 runs.

`examples/kv` takes `--async-compaction`, and the harness passes it on with
the same flag. The checkpoint loop calls `PublishPendingSnapshot()` every
second while a compaction is pending, and logs "published in the
background after N ms" when the switch lands.

**Harness, 2026-12-04:** `--power-loss --large-image 300`, seeds
2100001-2100003, each with and without `--async-compaction`. All six runs
are linearizable. Figures are per-checkpoint medians from the servers'
logs:

| Arm | Checkpoints | Raft worker | Capture | Install |
| --- | --- | --- | --- | --- |
| Synchronous (baseline) | 25 / 29 / 26 | 2,714 / 769 / 2,520 ms | 366 / 242 / 355 ms | 1,468 / 545 / 1,757 ms |
| `--async-compaction` | 27 / 26 / 28 | 213 / 227 / 295 ms | 211 / 226 / 294 ms | 0 / 0 / 0 ms (max 8) |

- **Install leaves the Raft worker.** It drops from 0.5-1.8 s, under
  LazyFS, to 0-8 ms, so the worker figure is now the capture, as item 4
  expected.
- **Background publication.** Files and switch took 3.0-5.0 s at the
  median and 11 s at most. Some compactions are switched by a write or by
  the next compaction before the idle tick sees them, so fewer switches are
  logged than checkpoints.
- **Worst cases are now the capture:** up to 7.3 s, while the disk is
  contended.
- **Write latency, `--netem --large-image 300 --latency`:** same seeds,
  acknowledged writes only.

  | Seed | Synchronous p50 / p99 / max | Asynchronous p50 / p99 / max | Writes of 1 s or more |
  | --- | --- | --- | --- |
  | 2100001 | 53 / 1,397 / 1,896 ms | 77 / 317 / 1,362 ms | 39 vs 5 |
  | 2100002 | 79 / 752 / 1,972 ms | 84 / 1,172 / 1,803 ms | 9 vs 16 |
  | 2100003 | 68 / 1,575 / 1,983 ms | 88 / 1,043 / 1,660 ms | 17 vs 12 |

  No consistent effect. Netem's delays, losses and partitions dominate the
  tail: the synchronous install is only about 40 ms at the median without
  LazyFS. Measuring checkpoint stalls needs either latency sampled near
  each checkpoint or a run without netem.
- **Write latency near checkpoints, `--large-image 300 --latency`
  without netem:**
  - **How "near" is decided:** kv logs when each compaction began, on the
    monotonic clock. The harness counts a write as near if it was called
    within 2 s of any server's checkpoint start, and compares those writes
    with the rest.

  | Seed | Near: writes, p99, at 1 s or more (sync / async) | Elsewhere: p99, at 1 s or more (sync / async) |
  | --- | --- | --- |
  | 2100001 | 305, 1,321 ms, 17 / 216, 1,148 ms, 3 | 378 ms, 3 / 1,469 ms, 27 |
  | 2100002 | 112, 1,342 ms, 8 / 89, 431 ms, 0 | 855 ms, 12 / 950 ms, 13 |
  | 2100003 | 212, 1,293 ms, 27 / 77, 1,688 ms, 3 | 180 ms, 2 / 175 ms, 5 |

  - **Writes of 1 s or more near a checkpoint fall from 52 of 629 (8.3%)
    to 6 of 382 (1.6%).** The synchronous arm's p90 near checkpoints
    reaches 1,178 ms on seed 2100003. Its median install is only about
    40 ms, so the stall is the cluster checkpointing together, not one
    node's install.
  - **Away from checkpoints the arms are alike,** except on seed 2100001,
    where the asynchronous run has 27 slow writes elsewhere. These are
    the harness's faults (restarts and the large-image catch-up), not
    checkpoints.
  - **Fewer writes land near a checkpoint with async compaction,** since
    fewer stall there. So the split is indicative, not a controlled
    experiment.

**CI, 2026-12-04 (run 47346412148, commit 5dfbec4):** one nightly-style
run of each power-loss large-image entry, `--large-image 300 --latency`,
on a GitHub runner under LazyFS. The figures come from the harness's
checkpoint summary line:

| Entry | Seed | Checkpoints | Raft worker median / max | Install median / max | Near-checkpoint writes of 1 s or more | Result |
| --- | --- | --- | --- | --- | --- | --- |
| `large-image-sync-compaction` | 55521 | 22 | 1,773 / 7,375 ms | 1,339 / 5,300 ms | 5 of 582 | PASS |
| `large-image` (async) | 45521 | 25 | 2,196 / 6,020 ms | 0 / 7 ms | 7 of 747 | FAIL (liveness) |

- **Install leaves the Raft worker in CI too:** 1.3 s at the median
  synchronously, under 10 ms asynchronously. This matches the local
  table.
- **The asynchronous worker figure is all capture: 1.2-6.0 s.** That is
  five to ten times the local 211-294 ms. Synchronously the capture is
  about 0.4 s at the median (worker minus install). The likely cause is
  the previous checkpoint's writer thread and kv's export competing with
  the capture for the runner's two vCPUs and the FUSE disk. This is not
  proven.
- **19 of 25 asynchronous checkpoints were still unpublished when their
  export finished.** They published 5.2 s after the export began at the
  median, and 13.5 s at most. Locally 11 of 37 were, at 2.3 s.
- **The asynchronous run failed the large-image gate.** No transfer above
  256 MiB reached n3 within 300 s of its restart (the largest seen was
  193 MiB). Every key was still linearizable. n3 was the leader during
  the warm-up, so the preload's `kill(3)` removed the leader. After
  restarting, n3 spent minutes in connection churn (broken pipes, resets)
  before installing an image at index 5445. Leaders later deferred
  checkpoints on voter 3's 128 MiB limit, from the compaction certificate
  and from the current term. The same seed passed locally in 3.0 s. The
  Dec 4 scheduled run, on 18a4e21 with seed 45511, passed with a 2.5 s
  transfer.

**CI, 2026-12-04 (run 47354470906, commit 5e96f96):** the harness now
stops n4 instead of n3 when n3 leads after the warm-up. Both entries hit
that case.

| Entry | Seed | Checkpoints | Raft worker median / max | Install median / max | Near-checkpoint writes of 1 s or more | Result |
| --- | --- | --- | --- | --- | --- | --- |
| `large-image-sync-compaction` | 55531 | 23 | 1,933 / 16,551 ms | 1,061 / 3,893 ms | 11 of 747 | PASS (n4 caught up in 3.0 s) |
| `large-image` (async) | 45531 | 22 | 3,513 / 9,432 ms | 0 / 1 ms | 0 of 60 | FAIL (liveness) |

- **Leader loss was not the cause.** With the leader kept up, the
  asynchronous run failed the same way again.
- **What the logs show:** from n4's restart onward, the leader logged
  "Snapshot at index 4342 is 260228342 bytes, more than peer 4 accepts
  (134217728 bytes)". It also deferred its own checkpoints on "limit
  134217728 from voter 4 (this term)". That limit is the legacy cap for a
  connection without the manifest protocol, not n4's own limit. n4's links
  churned with resets for minutes, and it caught up only after a new
  leader was elected.
- **Local reproduction:** freezing the harness's proxies for 70 s, so every
  live peer link stalls past the 5 s capability-probe timeout, gives the
  same signature and the same failure. Holding the lagging server down
  for 70 s with links running does not: it caught up in 7.5 s.
- **So the failure needs links to stall for more than 5 s.** After that,
  the leader keeps a restarted peer on the legacy path for minutes. On CI
  the stall source is not identified yet. Candidates:
  - **kv's checkpoint loop:** it calls `WithSerializedRaft` on the poller
    thread, which waits for the Raft worker. Asynchronous captures there
    take 3-9 s.
  - **LazyFS stalls,** which would pause a whole server.
- **A restart crash, in `kv-faults (netem-large-snapshot, 2)`, seed
  1950531.** n2 was killed and aborted on restart with "Snapshot is
  outside the committed retained configuration history".
  - **Cause:** kv exports a checkpoint to its own store before durable
    storage switches to it in the background. After a crash, the store can
    therefore be ahead of the commit index durable storage recovers.
    Synchronously the switch came first, so under `--durable` kv never
    restored from its store.
  - **Fix:** kv now skips such a checkpoint at startup and rebuilds from
    durable state.
  - **Regression test:** `test/smoke_kv_checkpoints.py` rolls durable
    state back behind a newer checkpoint store and checks that startup
    skips the checkpoint.

**CI, 2026-12-04 (run 47362756628, commit ea92f95):** kv's checkpoint
loop now reaches Raft state through `RunSerializedRaftTask` on the Raft
worker, not `WithSerializedRaft` on the poller thread. Both entries again
had n3 leading after the warm-up, so n4 lagged.

| Entry | Seed | Checkpoints | Raft worker median / max | Install median / max | Lagging server caught up | Result |
| --- | --- | --- | --- | --- | --- | --- |
| `large-image-sync-compaction` | 55541 | 22 | 2,019 / 7,017 ms | 776 / 3,427 ms | 2.5 s (257 MiB) | PASS |
| `large-image` (async) | 45541 | 21 | 2,966 / 5,067 ms | 0 / 0 ms | 12.2 s (306 MiB) | PASS |

- **The asynchronous entry passed** after failing in the two runs before.
  One pass does not prove the poller stall was the cause.
- **The asynchronous capture is still slow on CI:** a median of 3 s,
  against about 0.2 s locally under LazyFS.
- **Not from overlapping writes.** In the two failed runs' server logs, 42
  of 47 captures began with no background publication pending, and still
  took 1.2-9 s. The five that overlapped were not slower.
- **Next measurements:** the harness's checkpoint summary now reports
  capture times directly. A second line gives the runner's lowest
  available memory and highest swap use during the run. LazyFS keeps
  unsynced data in a 2 GiB cache per server, and asynchronous publication
  leaves more data unsynced at once.

**CI, 2026-12-04 (run 47366324304, commit 10f7c4b):** both entries pass.
n3 led after the warm-up in both, so n4 lagged.

| Entry | Capture median / max | Install median / max | Lowest available memory | Most swap used |
| --- | --- | --- | --- | --- |
| `large-image-sync-compaction` | 526 / 1,738 ms | 1,623 / 9,749 ms | 1,396 MiB | 3,072 MiB |
| `large-image` (async) | 1,825 / 5,392 ms | 0 / 1 ms | 197 MiB | 0 MiB |

- **Both runners were out of memory headroom.** The asynchronous one got
  down to 197 MiB available, apparently without swap. The synchronous one
  kept 1.4 GiB free by swapping 3 GiB.
- **The LazyFS caches are the bulk of it.** Without eviction
  (`apply_eviction=false`), each cache fills to its cap. Locally, with
  seed 45541, the five LazyFS processes peaked at about 12 GiB of RSS in
  both modes, and the kv servers at 3.3-4.0 GiB. That is the whole of a
  16 GiB runner.
- **The hypothesis then: the slow capture is memory pressure.** The
  staging file that capture writes is off the LazyFS mount, but it
  competes for the page cache with everything else on the runner. The next
  run refuted it (below).
- **Fix: a 1 GiB cache per server in large-image mode.** Peak LazyFS RSS
  halves to about 6.3 GiB in both modes. Seeds 45541 (asynchronous and
  `--sync-compaction`), 2100001 and 2150001 pass, each lagging server
  catching up in 2.0-3.0 s. Local capture times are unchanged, at
  186-191 ms median.

**CI, 2026-12-04 (run 47369732597, commit e02efe6, 1 GiB caches):** both
entries pass.

| Entry | Capture median / max | Install median / max | Lowest available memory | Most swap used | Lagging server caught up |
| --- | --- | --- | --- | --- | --- |
| `large-image-sync-compaction` | 682 / 1,740 ms | 1,194 / 2,719 ms | 6,189 MiB | 1 MiB | 3.5 s |
| `large-image` (async) | 3,006 / 4,968 ms | 0 / 1 ms | 6,008 MiB | 0 MiB | 7.0 s |

- **The runners now keep about 6 GiB free.**
- **The asynchronous capture is not faster.** Memory pressure was not its
  cause, so the earlier conclusion was wrong. Asynchronously capture
  stays 4-5 times slower than synchronously on CI. Locally the two are
  the same.
- **Remaining candidate: CPU.** A GitHub runner has 2 vCPUs for five
  servers and five LazyFS daemons. With background compaction, one
  server's capture can run while other servers' background writers copy
  their 300 MiB payloads from staging into LazyFS (FUSE, without
  `O_TMPFILE`, so a copy rather than a link). Synchronously those copies
  happen inside each server's install, while that server's Raft worker is
  blocked. This is not measured yet.
- **The CPU count alone does not reproduce it.** Locally, with LazyFS and
  seed 45541, the whole harness was pinned to two CPUs with
  `taskset -c 0,1`. Capture was 262 ms at the median asynchronously and
  209 ms synchronously, not four to five times slower. The remaining
  difference from CI is the disk.
- **New measurement:** the harness now also reports each run's CPU: the
  average busy share, the seconds at 95% busy or more, the average and
  highest I/O-wait share, and the highest 1-minute load. On a 2-vCPU
  runner these show directly whether captures wait on the CPU or the
  disk.

**CI, 2026-12-04 (run 47372544185, commit 65dba11):** both entries pass.

| Entry | Capture median / max | Install median / max | CPU busy (average) | I/O wait average / max | Lowest available memory |
| --- | --- | --- | --- | --- | --- |
| `large-image-sync-compaction` | 2,902 / 6,029 ms | 632 / 1,884 ms | 21% | 48% / 87% | 5,731 MiB |
| `large-image` (async) | 2,930 / 6,221 ms | 0 / 1 ms | 17% | 47% / 97% | 5,963 MiB |

- **Capture on CI is disk-bound, in both modes.** The runners have 4
  CPUs, not 2. No second reached 95% busy, while I/O wait averaged 47-48%
  and peaked at 87-97%.
- **The gap between the modes was variation between runners.** This time
  the synchronous capture was as slow as the asynchronous one: 2.9 s at
  the median in both.
- **What asynchronous compaction does on CI:** install leaves the Raft
  worker, 0-1 ms against 0.6-1.6 s at the median. Capture is unaffected
  by the mode. It costs whatever writing a 300 MiB staging file costs on
  the runner's disk.
- **Locally the disk is fast,** so capture takes about 0.2 s. That is why
  local runs never showed it.

Library default: off. kv turns it on with asynchronous storage, and the
nightly `large-image-sync-compaction` entry keeps the synchronous path
covered.

**Capture held in memory (2026-12-04).** The staging write was the one
size-proportional cost left on the Raft worker, so capture can now keep
the image in memory instead:
- **The application opts in** by marking its `ISnapshotSource` as
  `ISnapshotSourceRetainable`, an immutable source that is cheap to keep.
- **The heap budget decides.** In staging mode `CaptureSnapshot` tries to
  reserve the source's `HeapBytes()` on the snapshot heap budget without
  throwing. On success it keeps the source, marked
  `ISnapshotDataHeldCapture`, and writes no staging file. Otherwise it
  stages as before.
- **Durable storage writes the payload.** With `AdoptSnapshotPayload`, a
  held capture is adopted like a staged file, but copied rather than
  linked. With `AsyncCompaction` the copy runs on the compaction writer
  thread. At the switch the store serves the snapshot from the written
  payload file, as recovery would, and the memory and its charge go once
  no transfer or export still holds the old source. Synchronous
  compaction writes it on the worker and keeps the source until the next
  snapshot.
- **The checksum is computed once,** on the worker when the snapshot is
  encoded. It is a memory read, about 0.1 s for 300 MiB locally, against a
  file write that took 2.9 s on CI.
- **kv** shares immutable values between its map and the image
  (`shared_ptr<const string>`), so `TStreamingKv::OpenSnapshotSource`
  costs a sort of the keys. It enables this in large-image mode with
  asynchronous compaction, and sizes the heap budget (and the process
  budget it draws on) to one image at `MaxLargeSnapshotImageBytes`. The
  image's `HeapBytes()` is its full size: every value it shares may be
  overwritten in the map, leaving the image as its only holder.
- **Locally,** the 300 MiB large-image run's capture fell from a median of
  201 ms to 0 ms. The Raft worker's total fell from 202 ms to about
  100 ms, which is now the checksum. Under LazyFS power loss, kv's peak
  RSS was 3.5 GiB, against 3.1 GiB in synchronous mode.
  `test_retainable_source_under_budget_skips_staging` covers capture,
  switch, recovery and the over-budget fallback.

**CI, 2026-12-04 (run 47380404107, commit 9a73877):** both entries pass.

| Entry | Capture median / max | Raft worker median / max | Install median / max | I/O wait average / max |
| --- | --- | --- | --- | --- |
| `large-image` (async, held capture) | 0 / 1 ms | 102 / 143 ms | 0 / 0 ms | 39% / 99% |
| `large-image-sync-compaction` (staged) | 2,986 / 7,492 ms | 3,834 / 10,040 ms | 650 / 2,965 ms | 44% / 98% |

- **Capture left the Raft worker.** It took 2,930 / 6,221 ms in run
  47372544185 and now takes 0 / 1 ms. What remains on the worker, about
  0.1 s, is the payload checksum. It reads memory, so it costs on CI what
  it costs locally.
- **The disk write moved to the compaction writer thread.** 13 of 27
  checkpoints were still unpublished when their export finished. They were
  published a median of 3.8 s, and at most 11.3 s, after export began.
- **The synchronous entry is unchanged,** at 3.0 s median capture, because
  kv keeps captures in memory only with asynchronous compaction. Its Raft
  worker median is 37 times the asynchronous entry's.

**The checksum leaves the worker too (2026-12-04).** The worker's
remaining 0.1 s was the payload CRC, computed to encode the snapshot. A
held capture now defers it:
- **Compaction** sizes the encoding with a placeholder checksum. The size
  does not depend on it. It caches no transfer encoding, so a transfer
  that starts before the payload is written encodes the image then, and
  computes the checksum on the worker only in that case.
- **The writer thread** computes the CRC as it copies the payload and
  records it in the pending publication's manifest fields and on the
  source (`ISnapshotDataHeldCapture::RecordPayloadChecksum`). If a
  transfer computed it first, the copy must match.
- **Synchronous compaction** still computes it when the publication is
  prepared, on the worker.
- **Locally,** the Raft worker's median per checkpoint fell from about
  100 ms to 1 ms, max 4 ms under LazyFS power loss.

**CI, 2026-12-04 (run 47385890714, commit fc2a013):** all three
large-image entries pass.

| Entry | Raft worker median / max | Capture median / max | Install median / max | I/O wait average |
| --- | --- | --- | --- | --- |
| `large-image` (async) | 2 / 6 ms | 0 / 3 ms | 0 / 5 ms | 38% |
| `netem-large-image` (async) | 1 / 4 ms | 0 / 2 ms | 0 / 2 ms | 55% |
| `large-image-sync-compaction` | 6,320 / 23,799 ms | 3,671 / 16,666 ms | 941 / 7,132 ms | 54% |

- **No size-proportional work is left on the Raft worker** with
  asynchronous compaction. Its median was 102 ms in run 47380404107 and
  about 3 s before held capture. The disk work moved to the writer thread:
  in the netem entry, 14 of 27 checkpoints were published after their
  export finished, at most 13.1 s after export began.
- **The synchronous path stalls the worker for as long as the disk
  takes.** This runner's disk was busier than in run 47380404107 (54%
  against 44% I/O wait), and capture went from 3.0 s to 3.7 s at the
  median. The worst checkpoint held the worker for 23.8 s, and the entry
  still passed. That is why kv defaults to asynchronous compaction, and
  why the synchronous entry stays in the nightly run (once per night) as
  coverage of the library default, not as a latency baseline.

**Memory on CI, 2026-12-04 (run 47387947634, commit f32ab60):** all three
large-image entries pass. The harness now reports each server's peak RSS
(`VmHWM`) across its restarts.

| Entry | Peak RSS per server (MiB) | Highest | Sum | Lowest available |
| --- | --- | --- | --- | --- |
| `large-image` (async, held capture) | n1 612, n2 1,213, n3 1,212, n4 1,212, n5 644 | 1,213 | 4,893 | 5,865 MiB |
| `large-image-sync-compaction` (staged) | n1 1,304, n2 656, n3 656, n4 1,044, n5 849 | 1,304 | 4,509 | 5,936 MiB |
| `netem-large-image` (async, held capture) | n1 679, n2 681, n3 1,349, n4 863, n5 679 | 1,349 | 4,251 | 12,263 MiB |

- **The held image does not raise the per-server peak.** The highest
  server peaks at 1.2-1.35 GiB in every entry, about one image above the
  map. The synchronous entry reaches the same level when a server
  installs a received image.
- **It adds about one image to the cluster total.** The asynchronous
  power-loss entry's five servers used about 380 MiB more than the
  synchronous entry's. That is within the variation between runs: the
  netem entry, also asynchronous, used less than both.
- **The image is held only until its payload is written.** That took a
  median of 1.2 s and at most 5.4 s after export began (16.1 s under
  netem), and the peaks did not grow with it.
- **The runner keeps headroom:** at least 5.9 GiB available and no swap
  in either power-loss entry, with LazyFS caching unsynced data.

**The fallback under budget pressure (2026-12-04).** kv's
`--snapshot-heap-bytes` (the harness's `--snapshot-heap-mib`) lowers the
held-capture budget. Locally, at 256 MiB with 300 MiB images, the 62 and
136 MiB checkpoints were still held (0 ms capture). Every full-size one
was staged: 188-287 ms, a median of 201 ms as before held capture. A
60 s LazyFS power-loss run with the same budget passed, at a median of
208 ms and a max of 626 ms.

CI runs the fallback nightly as `large-image-staged` (`--snapshot-heap-mib
256`). The harness's second checkpoint line covers images above 256 MiB
alone: on CI the preload takes 20-60 s, so most checkpoints are of smaller
images, which are still held.

| Run | Entry | Captures above 256 MiB | Capture median / max | I/O wait average |
| --- | --- | --- | --- | --- |
| 47396404994 | `large-image-staged` | 12 | 6,121 / 7,793 ms | 50% |
| 47396404994 | `large-image-sync-compaction` | 15 | 789 / 2,252 ms | 23% |
| 47412334010 | `large-image-staged` | 13 | 2,495 / 7,343 ms | 44% |
| 47412334010 | `large-image-sync-compaction` | 10 | 4,563 / 5,538 ms | 51% |
| 47412334010 | `large-image` (held) | 14 | 1 / 10 ms | 15% |

- **Staging costs about the same in both modes.** The order of the two
  staged entries flipped between runs, following each runner's I/O wait.
- **A local check confirms it under the same disk.** With writes limited to
  50 MB/s (a `systemd-run` scope with `IOWriteBandwidthMax` on the work
  directory's disk), staged captures took a median of 284 ms with
  asynchronous compaction and 327 ms with synchronous compaction. The
  synchronous entry's Raft worker median was 18.5 s, almost all install.

**A stranded response reader (fixed 2026-12-04, commit 1a39949).** The
first throttled staged run failed: the lagging server never received the
large image. Leaders logged that it accepted only 134,217,728 bytes, the
cap for a connection without manifest support.
- **What happened.** On the last leader, the legacy-fallback connection
  to the lagging server expired and was shut down. The writer failed on
  it ("Broken pipe") before the response reader saw the shutdown, and
  reconnected at once. That replaced the socket under the reader.
- **Why the reader never woke.** coroio does not resume a coroutine
  waiting on a descriptor that is closed (`RemoveEvent`). The reader
  stayed suspended and still counted as active, so none replaced it.
- **The effect.** The lagging server answered the next probe 1 ms after
  it was sent; the leader never read the reply. Every later probe timed
  out on the live connection, the peer stayed legacy-only, and its
  AppendEntries replies went unread too (match index 0).
- **The fix.** A write failure on a live connection with an active reader
  shuts the socket down instead; the reader's read fails and its recovery
  reconnects. `test_write_failure_does_not_strand_the_response_reader`
  fails without the fix and passes with it.
- **Scope.** Any peer connection can hit this, not only large images: it
  needs a write to fail before the reader notices the same broken
  connection. The throttled disk made that timing likely.
- **New logging.** The transport now logs each capability probe (sent,
  answered, timed out, failed, skipped for legacy fallback, fallback
  ended, answered by the peer) with monotonic timestamps that the peers'
  logs share. That located the stall.
- **Checks.** The throttled staged run passed after the fix, and all 27
  jobs of CI run 47412334010 passed.

The design as decided before the code:

**Goal.** In asynchronous mode, a local compaction should cost the Raft
worker only its capture. Today `TRaft::CompactShared` waits for the
snapshot publication: the payload and sidecar fsyncs, the log rewrite and
the manifest. That is 20–90 ms typically and 0.4–3.2 s under disk
contention (see "Longer runs" above).

**Scope.** Only compaction by the local application (`CompactShared`).
The following stay synchronous, for these reasons:
- **Follower snapshot installs.** The application's state jumps to the
  snapshot when it installs. An application that persists its own applied
  index could then be durably ahead of a store that crashes back to the
  previous snapshot, and startup rejects that ("Application progress
  exceeds recovered Raft log" in `TRaft::RestoreAppliedIndex`). Installs
  are also bounded by the network, not by the fsync.
- **Snapshots with an application generation reference** (sql). The
  application activates the new generation after storage installs it and
  may then delete the old one, so the manifest naming the new generation
  must be durable first.
- **Synchronous mode**, the library default, is unchanged.

Compaction changes how the store holds the replicated state, not the
state itself: the snapshot covers only committed entries that are already
durable in the current log generation. So a crash before the new manifest
lands is harmless. Recovery finds the previous snapshot and the full log,
and removes the new files as orphans.

### Why not queue the snapshot publication as one item

Tickets are totally ordered and the queue runs in order. A queued snapshot
publication with its own ticket would hold back the durable ticket of
every later mutation until its payload fsync ends. Every append
acknowledgement, vote and leader commit after a compaction would wait as
long as the Raft worker waits today. The stall would move from the worker
to commit latency.

### Two phases

1. **Files, in the background, with no ticket.** The store records a
   *pending compaction* and hands `WriteSnapshotFiles` (payload and
   sidecar: write, sync, rename) to a background task. Nothing waits for
   it, and it does not block the publication queue. Log publications keep
   appending to the current generation, and their manifests still name the
   previous snapshot.
2. **Switch, as an ordinary queued publication.** When the files are
   ready, the next publication prepared on the Raft worker includes the
   switch. It names the new sidecar and payload (with the digest from
   phase 1), rewrites the retained suffix into a new log generation, and
   starts a new batch, as a new generation does today. Its cost is the
   log rewrite plus the manifest, about 20–30 ms of fsyncs, on the
   publisher thread. Only acknowledgements queued behind it wait for that
   much. A store with no traffic still needs a nudge to switch:
   - the background task calls the completion callback;
   - `TRaftServer`'s `FollowDurability` job then calls a new
     `IState::PublishPendingSnapshot()` (a no-op by default) on the
     worker.

### What the store reports during a pending compaction

| Query | Answer | Why |
|---|---|---|
| `GetSnapshot()`, `SnapshotIndex`, `Get(i)` | The new snapshot; entries it covers are gone | Raft and the application already moved on. The image is readable from the capture file, which the pending compaction keeps alive |
| Manifest fields (snapshot index and term, image size and digest, payload, log count, log generation) | The previous snapshot's, and every entry since it | Only what is on disk may be named. The current generation still holds the compacted entries |
| `DurableIndex()` | Unchanged by the compaction | The compacted entries stay durable in the current generation until the switch replaces it with the same suffix. Unlike a suffix replacement, the switch never lowers it |
| `MutationTicket()` / `DurableTicket()` | Phase 1 takes no ticket. The switch takes the ticket of the publication that carries it | Later acknowledgements wait only for the cheap switch |

The store keeps two snapshot views: the *current* one (memory, served)
and the *published* one (named in manifests). Today they are always
equal. `PreparePublication` uses the published view for manifest fields
and the current view for everything else. The switch makes them equal
again.

### Serving a snapshot that is not yet durable

A leader may send the new snapshot to followers during phase 1. It holds
only committed entries, so a follower installing it, and acknowledging
only once its own store is durable, is safe even if the leader then
crashes back to the previous snapshot. That leader still has the
compacted entries in its log and can serve them again. kv's checkpoint
export reads the same capture file and is unaffected.

### What must wait

- **Another compaction.** At most one is pending. A second
  `CompactShared` waits for the pending one's switch to be queued, which
  bounds staging to one extra image. The kv checkpoint loop compacts at
  most once per interval, so this rarely waits.
- **A suffix replacement (new log generation) or a follower snapshot
  install.** These first complete the pending compaction (phase 1, then
  the switch), then drain as today. Their manifests would otherwise have to
  describe a log the current view no longer holds. Both are rare, and
  neither happens to a stable leader.
- **Shutdown.** The destructor waits for phase 1, queues the switch, then
  drains as today. Abandoning phase 1 would also be safe, since recovery
  removes the orphans, but draining keeps restarts cheap.
- **A name pending removal.** The existing `PendingRemovals` guard
  applies to phase 1 as it does to pre-writing.

### Raft changes

- `CompactShared` returns once the store has recorded the pending
  compaction. `LastCompactionTimings().Install` becomes the time to
  prepare it.
- Log truncation in memory is unchanged: Raft already drops the prefix
  at install. Nothing in Raft assumes `SnapshotIndex` is durable after
  `CompactShared`, because the durable index and tickets already carry
  durability.
- `TRaftServer::FollowDurability` calls `PublishPendingSnapshot()` after
  releasing durable messages.

### Verification plan

1. **Unit tests** (`test/test_durable.cpp`, manual execution):
   - during a pending compaction, `GetSnapshot()` is new while the manifest
     on disk names the previous snapshot;
   - appends during phase 1 complete their tickets without waiting for it;
   - the switch is folded into the next publication and carries the right
     digest;
   - `PublishPendingSnapshot()` switches an idle store;
   - a second compaction, a suffix replacement and a destructor each
     complete a pending compaction first;
   - a crash at every stage of phase 1 and of the switch recovers either
     snapshot with the full log.
2. **Raft test** (`test/test_compaction.cpp`): after `CompactShared` on an
   asynchronous store, a follower append acknowledgement is released
   without waiting for phase 1.
3. **TLA+.** `JointConsensus.tla` assumes `Durability => ~Snapshots`.
   Add a durable snapshot index that lags the in-memory one, where a crash
   restores the durable index and the durable log. Then check
   `CommittedNeverChange` and `LeaderCompleteness` with both enabled, as a
   new `tlc-durability` configuration.
4. **Harness:**
   - `--netem --large-image 300` and `--power-loss --large-image 300`
     with the usual seeds;
   - the Raft worker figure should drop to about the capture time;
   - append latency should show no fsync-length stalls after
     checkpoints.

### Rejected alternatives

- **One queued snapshot publication:** commit latency stalls behind its
  fsync, as explained above.
- **Folding log appends into the old generation while a queued snapshot
  publication waits:** this breaks the rule that a batch never spans a
  generation, for little gain over two phases.
- **Moving capture off the worker** (copy-on-write application
  snapshots): it would cut the remaining ~200–300 ms. But it needs
  application support. It is separate work, which this design does not
  block.
