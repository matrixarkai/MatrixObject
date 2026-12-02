# Star foreground operations at growing corpus sizes

## Native log corpus benchmark

```sh
MATRIXOBJECT_CORPUS_SEED_DIR=/dev/shm cargo test --locked --release --all-features --lib \
  measure_native_log_at_growing_corpora -- --ignored --nocapture --test-threads=1
```

The benchmark compares one local replica at 1,024, 8,192 and 32,768 sealed
4 KiB chunks. Each size runs 512 reads over the corpus and 512 synchronized
appends to a separate tail. It reports p50, p95 and p99 store-call latency and
append-file growth. The optional Linux seed directory speeds up setup. The
fixture is copied and synchronized on the test's temporary filesystem before
timing. Use a disk-backed `TMPDIR` to measure durable appends.

```sh
MATRIXOBJECT_CORPUS_SEED_DIR=/dev/shm cargo test --locked --release --all-features --lib \
  measure_native_all_member_append_at_growing_corpora -- --ignored --nocapture --test-threads=1
```

The all-member benchmark uses three journal-backed replicas over loopback TCP
and the native data-plane append transport, up to 131,072 sealed chunks per
replica. Server bind time and the first tail probe per replica are measured
outside the steady-state samples. At each corpus size it times 256
fresh 4 KiB appends and an exact retry of each append. Success requires all
three confirmations. It reports latency separately for fresh appends and
retries, and verifies the combined growth of the three tail files. Metadata
lease acquisition and object publication are outside the measured interval.
After the append samples, it also times 32 fresh durable initializations per
replica, issuing one initialization RPC at a time.
On Linux, the benchmark samples process `write_bytes` around the append and
initialization phases. The append value includes the interleaved retries and
all three replicas. This is kernel storage write accounting and excludes data
written internally by the device. For a meaningful result, run the filtered
benchmark alone with a disk-backed `TMPDIR`.
The benchmark also sends the same logical byte count in 64 independently
acknowledged 16 KiB records to measure the effect of payload size on write
amplification. This phase follows the 4 KiB records on the same tail.

One WSL ext4 run before startup recovery, with 256 fresh 4 KiB appends and 256 exact retries at
each size, reported the following latencies in milliseconds:

| Sealed chunks per replica | Fresh p50 | Fresh p95 | Fresh p99 | Retry p99 | First tail probe range |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,024 | 4.43 | 5.54 | 6.28 | 0.41 | 0.85–1.10 |
| 8,192 | 4.19 | 5.44 | 6.47 | 0.35 | 5.00–6.54 |
| 32,768 | 2.69 | 5.07 | 5.56 | 0.37 | 17.93–20.05 |
| 131,072 | 3.60 | 5.55 | 8.73 | 0.88 | 99.59–129.81 |

Across all four sizes, kernel write accounting measured 6.00× amplification
for 4 KiB records and 3.75× for 16 KiB records, summed across the three
replicas. The first probe cost grows with the storage ownership registry.
Steady-state p95 stayed within 0.49 ms across the sweep, while the highest
fresh and retry p99 values occurred at 131,072 chunks.

With existing ownership history recovered before a publication-enabled replica
begins serving, initial probes at 131,072 chunks took 0.30–0.67 ms. The same
replicas took 113–177 ms to bind, including recovery. This moves the replay
cost to startup. Replay still scales with registry size.
Read-only replicas with existing native ownership also attempt recovery at
startup. A failed native recovery on a read-only replica leaves unrelated
page service available. Maintenance mode retains lazy recovery.

A later sweep with reusable dirty-chunk tracking and stack storage for a
single idle sync handle measured 4.31–4.43 ms p50 and 5.20–6.07 ms p95
for fresh 4 KiB appends across all four corpus sizes. At 131,072 chunks, p99
was 6.55 ms. The highest p99 in this sweep was 18.99 ms at 8,192 chunks.
Kernel write accounting stayed at 6.00× across the sweep.

```sh
cargo test --locked --release --all-features --lib \
  measure_native_same_tail_group_amplification -- --ignored --nocapture --test-threads=1
```

This Linux benchmark uses one native log store and its deferred sync path.
It compares one sync per 4 KiB append with one sync per group of four distinct
4 KiB appends, while checking the same final durable prefix in both cases.
On WSL ext4, grouping four appends reduced the sync count from 256 to 64
and kernel write accounting from 2,097,152 to 1,327,104 bytes for 1 MiB of
payload (2.00× to 1.27× per replica). This measures a group already admitted
to the store and does not include time waiting for a group to form.

## Native publication corpus benchmark

```sh
cargo test --locked --release --all-features --lib \
  measure_native_fresh_chunk_write_amplification -- --ignored --nocapture --test-threads=1
```

This Linux benchmark initializes, appends to, and seals 256 fresh chunks of
each payload size on one local replica. WSL ext4 kernel write accounting reported:

| Payload per chunk | Initialization bytes | Append bytes | Seal bytes | Total / logical |
| ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 5,292,032 | 2,097,152 | 1,048,576 | 8.05× |
| 16 KiB | 5,296,128 | 5,242,880 | 1,048,576 | 2.76× |
| 64 KiB | 5,296,128 | 17,825,792 | 1,048,576 | 1.44× |

Initialization represents 63% of the measured data-replica writes at 4 KiB.
Its absolute cost is about 20 KiB per chunk at every tested payload size. The
4 KiB ratio corresponds to roughly 24.14× for three replicas, before
metadata-voter writes.
The benchmark also runs 256 fresh 4 KiB chunks with the append deferred until
the seal flush. The shared flush reduced total writes from 8.05× to 7.05× per
replica, saving 4 KiB per chunk. Native staged writes can use the same flush
when all replicas advertise support and the caller knows the chunk will seal.
Using data-only syncs for the two ownership files produced the same byte
counts on WSL ext4. The benchmark retains full file syncs on that path.

```sh
MATRIXOBJECT_NATIVE_PROCESS_CHECKPOINT_BYTES=67108864 cargo test --locked --release \
  --all-features --lib measure_native_publication_at_growing_catalogs -- \
  --ignored --nocapture --test-threads=1
```

This loopback workload runs three data replicas and three metadata voters in
separate processes. It measures single-chunk 4 KiB sealed publications at 128,
1,024, and 4,096 existing objects, with 256 samples per size. The metadata
checkpoint threshold matches the metaserver default. The read phase includes
pin acquisition, range read, and pin release and follows the publication
samples. On Linux, process `write_bytes` deltas report storage writes charged
to the data replicas and metadata voters during the publication interval.
Follower work may finish after the sampled interval, and the counters exclude
device-internal writes.

One WSL loopback run on ext4 with parallel allocation probes reported the
following latencies in milliseconds. Each row contains 32 measured publications.

| Existing objects | Allocate p50 | Allocate p95 | Write p50 | Write p95 | Total p50 | Total p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 3.59 | 5.30 | 26.68 | 34.42 | 39.50 | 46.74 |
| 1,024 | 3.72 | 4.12 | 21.04 | 29.21 | 34.89 | 44.75 |
| 4,096 | 4.22 | 5.46 | 29.86 | 34.26 | 45.39 | 51.58 |

Each sample window recorded 3,170,304 data-replica write bytes and 1,277,952
metadata-voter write bytes for 131,072 logical bytes (33.94× total). The write
phase had the highest median latency at every size. A single run with 32
samples per size is insufficient to establish flat tail latency.

A subsequent run used `write_sealed_chunk`, which shares the final append
and seal flush when all three replicas support it. Each window recorded
2,777,088 data-replica bytes and 1,277,952 metadata-voter bytes per 131,072
logical bytes. This reduced total amplification from 33.94× to 30.94× at
every size. Total p95 was 86.35, 65.27, and 48.81 ms, respectively. The runs
show substantial timing variation across equivalent catalog sizes.

The 256-sample run below used the same combined path. Publication latencies
are in milliseconds. Each window published 1 MiB of logical payload.

| Starting objects | Total p50 | Total p95 | Total p99 | Max | Total write amplification |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 42.22 | 59.29 | 81.90 | 159.33 | 30.94× |
| 1,024 | 40.86 | 52.24 | 95.66 | 115.52 | 30.92× |
| 4,096 | 41.56 | 56.30 | 83.22 | 232.14 | 30.93× |

The sample medians were within 1.37 ms and p99 did not rise monotonically
with the catalog size. The 232 ms maximum at 4,096 objects motivates repeated
runs and finer timing within the write phase before drawing tail conclusions.

The next 256-sample run timed the staged-write phases separately. Latencies
are in milliseconds, with each cell reporting p50 / p99.

| Starting objects | Route and connect | Initialize | Capability probe | Append and seal |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 0.62 / 1.21 | 30.32 / 42.87 | 0.21 / 0.57 | 4.20 / 7.72 |
| 1,024 | 0.54 / 1.18 | 24.82 / 42.39 | 0.22 / 0.58 | 2.89 / 8.25 |
| 4,096 | 0.70 / 1.18 | 29.00 / 46.39 | 0.24 / 0.55 | 3.28 / 7.58 |

Replica initialization dominated the staged-write median and p99 at every
size. These timings include the client waiting for all three replicas.

With one-flush creation negotiated for single-record sealed writes, the same
benchmark reported the following. Latencies are in milliseconds.

| Starting objects | Total p50 | Total p95 | Total p99 | Data write amplification | Total write amplification |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 45.32 | 54.39 | 59.41 | 18.15× | 30.41× |
| 1,024 | 43.57 | 49.81 | 57.56 | 18.15× | 29.37× |
| 4,096 | 48.55 | 62.28 | 67.37 | 18.16× | 27.94× |

The data replicas wrote 12 KiB less per 4 KiB publication than in the
preceding 256-sample run. Metadata-voter write counts varied by window.
The `write_append` timing now includes creation and sealing on this path,
and there is no standalone `write_initialize` RPC.

Set `MATRIXOBJECT_NATIVE_PAIRED_PUBLICATION=1` to alternate one-flush and
separate publication within each catalog window. Each mode gets 128 samples.
Set `MATRIXOBJECT_NATIVE_EXTENDED_CATALOG=1` to add a window starting at
8,192 existing objects.
The I/O counters are sampled around each publication, so asynchronous
metadata-voter work can be charged to the next publication or fall between
samples. The data replicas acknowledge their writes before publication returns.

On Linux, also set `MATRIXOBJECT_NATIVE_MEASURE_ALLOCATIONS=1` to count
allocation and reallocation requests on the benchmark thread during the
staged write. The byte count sums requested sizes, including the new size
of each reallocation. Replica and metadata processes, other threads, and
the begin, allocate, publish, and read phases are outside this measurement.
Across all three catalog windows, the measured client staged write made
133 allocation requests totaling 35,781 bytes per object with one flush,
versus 139 requests totaling 36,248 bytes with separate requests.
Reducing the three staged-write connection buffers from 8 KiB to 512 bytes
reduced those totals to 12,741 and 13,208 requested bytes, respectively.
The call counts and byte totals stayed constant across all three catalog
windows. The smaller buffer is used for native storage control and staged
writes. Long-lived tail writer and pinned reader connections retain the
default buffer.
Storing small fan-out replies inline removed six allocation requests per
staged write in both modes. One-flush writes then measured 127 requests and
12,393 requested bytes, and separate writes measured 133 requests and 12,773
bytes at each catalog size.
After inline control request encoding, both modes measured 124 requests and
12,335 bytes per staged write, constant from 128 through 8,192 objects.

The paired WSL ext4 run reported the following end-to-end latencies in
milliseconds. Each latency cell lists one-flush / separate publication.

| Starting objects | p50 | p95 | p99 | Data write amplification | Total write amplification |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 48.97 / 57.05 | 63.07 / 72.09 | 71.45 / 104.21 | 18.14× / 24.16× | 28.09× / 33.99× |
| 1,024 | 46.26 / 54.96 | 55.64 / 65.70 | 61.41 / 92.14 | 18.14× / 24.16× | 27.89× / 34.10× |
| 4,096 | 35.75 / 41.08 | 49.27 / 53.68 | 95.24 / 59.75 | 18.16× / 24.16× | 27.94× / 33.89× |

One-flush publication reduced data writes and p50/p95 at every size. Its p99
was higher at 4,096 objects. Each p99 is the second-highest sample in its
window, so repeated runs are needed to characterize that tail.

A repeat with the same interleaving did not reproduce the p99 regression.
At 4,096 objects, one-flush publication measured 37.27/52.48/74.21 ms
at p50/p95/p99, compared with 44.69/59.96/100.16 ms for separate requests.
One-flush p99 was 46.66 ms at both smaller catalog sizes. The two runs
agree on lower median and p95 versus separate publication, and they disagree
on which path has the lower p99 at the largest size.

The extended run at 8,192 objects measured 38.69/51.35/56.05 ms at
p50/p95/p99 with one flush and 46.29/56.34/62.10 ms with separate requests.
Total write amplification was 28.09× and 33.78×, respectively. One-flush
p99 ranged from 56.05 to 73.00 ms across the four sizes in this run.

An interference run set `MATRIXOBJECT_NATIVE_PROCESS_CHECKPOINT_BYTES=1048576`.
During the sweep, one voter's WAL shrank from 1,049,250 to 277,327 bytes
while the workload advanced, confirming that the run exercised compaction.
At 4,096 objects, one-flush publication measured 50.56/82.03/132.68 ms at
p50/p95/p99 and wrote 7,213,056 metadata bytes for 524,288 logical bytes in
its window. The prior 64 MiB run measured 44.30/55.20/73.00 ms at the same
catalog size. Replica writes remained 18.16×. The runs did not correlate
individual latency samples with checkpoint activity, so the gap cannot be
assigned to checkpoints alone.

A traced repeat at the 1 MiB threshold used
`MATRIXOBJECT_NATIVE_TRACE_CHECKPOINTS=1` to match foreground checkpoint
spans on all three metadata voters to timed publications. Across 12
checkpoints, foreground snapshot capture took 0.025–3.980 ms and installation
took 9.78–32.28 ms. The pinned MatrixRaft runtime rewrites and syncs the WAL
on the consensus worker during installation. In the 4,096-object window,
three installs overlapped three distinct publications. The two one-flush
samples took 85.86 and 93.44 ms, below that mode's 98.07 ms p95. The
separate-request sample took 108.00 ms, below its 117.42 ms p95. No timed
publication above its mode's p95 overlapped a traced foreground checkpoint
span. The trace does not cover background checkpoint encoding or I/O, and
overlap does not establish how much time a caller spent waiting for a voter.

For a newly appended record that is sealed in the same operation, the
replica writes the caller's bytes directly to the log and seals with the
rolling CRC. This removes a temporary resident copy of the final record.
For a fresh 4 KiB object across three replicas, that is 12 KiB of payload
allocation removed by construction. The record layout, flush, and
published-prefix checks are unchanged. A Linux syscall trace shows one
vectored write for the final record header, payload, and seal footer,
followed by one file sync. The initialization record has its own write.

Fresh sealed creation now includes the initialization record in that same
vectored write. A Linux syscall trace of the create path showed one write
with four buffers, followed by one file sync. The recovery test truncates
the resulting file at every byte boundary and verifies that retry restores
the original bytes.

An extended run with this write path used a 64 MiB metadata checkpoint
threshold and 128 samples per mode at each size. Both modes used 121
client allocation requests and 12,311 requested bytes per staged write
at all four sizes. This includes the removal of three member-name
allocations since the earlier 124-request measurement. Latencies below
are in milliseconds and each cell lists one-flush / separate publication.

| Starting objects | p50 | p95 | p99 | Total write amplification |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 54.93 / 66.40 | 69.53 / 88.28 | 88.85 / 118.68 | 27.91× / 33.92× |
| 1,024 | 55.73 / 66.44 | 65.56 / 74.95 | 71.35 / 77.84 | 27.93× / 33.89× |
| 4,096 | 54.08 / 64.85 | 64.63 / 74.66 | 74.43 / 76.74 | 27.88× / 33.97× |
| 8,192 | 38.44 / 44.37 | 49.72 / 57.32 | 58.15 / 63.00 | 28.05× / 34.13× |

Data writes ranged from 18.14× to 18.16× with one flush and were
24.16× with separate requests. Both modes became faster in the final
window. The largest one-flush sample there was 105.93 ms. The sequential
sweep cannot distinguish a corpus effect from changing host conditions
across windows. The paired comparison switches the entire publication
path, so it does not isolate the latency effect of the vectored write.

The interleaved benchmark prefills two independent six-process clusters
with 128 and 8,192 objects. It alternates which cluster publishes first
in each of 256 adjacent pairs. Both use the one-flush publication path.
Paired deltas are large minus small for each adjacent pair and are sorted
independently of the per-cluster latencies.

| Starting objects | Publication p50/p95/p99 (ms) | Replica write p50/p95/p99 (ms) |
| ---: | ---: | ---: |
| 128 | 43.20 / 55.51 / 62.53 | 28.94 / 39.06 / 45.53 |
| 8,192 | 43.44 / 56.77 / 77.50 | 29.66 / 39.46 / 46.99 |
| Paired difference | +0.69 / +15.81 / +28.81 | -0.17 / +12.98 / +19.74 |

Publication p95 was 2.3% higher at the large size and p99 was 24% higher.
The longest large-corpus publication took 361.80 ms, while no large-corpus
replica write exceeded 59.35 ms. At least 302.45 ms of that publication fell
outside the replica write phase. The cohorts use independent processes,
so this result controls for test order and reduces host drift across
samples while leaving process-specific noise and checkpoint interference
to be measured separately.

A repeat recorded each phase of the five slowest publications per cohort.
End-to-end p95 was 61.16 ms at 128 objects and 62.86 ms at 8,192.
The largest sample at 8,192 took 546.15 ms, including 501.65 ms in
final publication and 35.48 ms in replica write. Final publication
includes group routing, replica verification, and metadata commit.
Its large-corpus p99 was 9.32 ms. The second-slowest sample spent
84.48 ms of its 100.41 ms in replica write. The two outliers show
different sources of delay within the same window.

A subsequent run split final publication into route lookup, replica
verification, and the metadata commit RPC. At 8,192 objects, one
135.44 ms publication spent 93.95 ms waiting for the metadata commit
RPC, 0.76 ms on routing, and 0.29 ms on replica verification. The
slowest publication took 138.04 ms, including 106.88 ms in replica write.
Across the large-corpus window, final-publication route lookup and replica
verification peaked at 2.35 ms and 0.62 ms, respectively. End-to-end
p95 was 52.27 ms at 128 objects and 50.98 ms at 8,192, while p99 rose
from 66.56 to 114.31 ms. The client-side commit timing includes transport,
consensus, and reply handling. The earlier 501.65 ms final-publication
stall did not recur in this run.

Native publication now borrows the prior manifest and moves the replacement
into the catalog. This removes deep manifest copies during preparation and
apply. Replay, generation, and image-size checks use the same catalog rules
as other publication paths. The client allocation counts above do not
measure these metadata-server savings.

A Linux allocation benchmark measured native state apply with shared draft
roots, one 4 KiB sealed extent, and physical replica bindings. The same
harness ran on `3a91ad63` before the manifest-copy changes and on
`825d9d2e` after them. Each row was identical across 128 repetitions.

| Existing objects | Operation | Allocation requests before / after | Requested bytes before / after |
| ---: | --- | ---: | ---: |
| 128 | Create | 55 / 23 | 4,472 / 3,436 |
| 128 | Replace | 82 / 31 | 6,205 / 4,319 |
| 8,192 | Create | 57 / 25 | 5,880 / 4,844 |
| 8,192 | Replace | 84 / 33 | 7,613 / 5,727 |

The larger catalog adds two allocations and 1,408 requested bytes under
the same shared-root setup in both revisions. The measured scope starts
with an owned manifest and ends when native state apply returns. It
excludes RPC encoding, consensus durability, and reply handling.

Sharing the object key across the prior-manifest lookup, catalog insertion,
and stage-owner removal cut another ten allocation requests and 132 bytes
per apply in the same benchmark. At 8,192 objects the totals were 15 requests
and 4,712 bytes for create and 23 requests and 5,595 bytes for replace.
The 128-object totals were 13 requests and 3,304 bytes for create and 21
requests and 4,187 bytes for replace.

The native outcome check now prepares the catalog entry against a borrowed
catalog. Apply installs the entry only after the stage and lease checks
succeed. Speculative metadata batches roll back the affected entry and
its catalog revision using the same entry-level undo as log publication.
This removes the catalog root clones from these two paths. A concurrent
checkpoint can still hold a shared root.

The native outcome benchmark measured 32 sealed creates per catalog size
with an unshared catalog before each operation. It compares `37e7cfb9`
with `b63a950b`. Values are mean allocation requests and requested bytes
per operation.

| Existing objects | Validation requests / bytes, before → after | Apply requests / bytes, before → after |
| ---: | ---: | ---: |
| 128 | 67 / 5,502 → 40 / 2,620 | 67 / 5,502 → 41 / 2,916 |
| 8,192 | 69 / 6,910 → 40 / 2,620 | 69 / 6,910 → 41 / 2,916 |

This isolates native outcome validation and application. It excludes
batch rollback, the Raft journal, checkpoint overlap, and network latency.

Two further interleaved runs compared the revision before the catalog-root
change (`37e7cfb9`) with the current outcome path (`a874701a`). Both
used the 64 MiB metadata checkpoint threshold and 256 pairs.

| Revision | Starting objects | Publication p95 / p99 (ms) | Maximum commit RPC (ms) |
| --- | ---: | ---: | ---: |
| Before | 128 | 51.21 / 56.06 | 8.41 |
| Before | 8,192 | 50.00 / 60.46 | 488.84 |
| After | 128 | 64.99 / 77.39 | 11.09 |
| After | 8,192 | 65.40 / 100.18 | 19.49 |

The baseline's 488.84 ms commit repeated at pair 172, where prior runs
also saw a commit or final-publication stall. The current run did not
reproduce it. Its three slowest large-corpus requests each spent over
75 ms in the replica write phase. Metadata voter file-read counters
stayed constant during sampling in the current run. The runs were
sequential across revisions, so the change in maximum commit time is
observational. The earlier stall's cause is still unconfirmed.

The interleaved run at `46abac89`, after the replica write and path
changes, used the same 64 MiB checkpoint threshold and 256 pairs.

| Starting objects | Publication p50 / p95 / p99 (ms) | Replica write p50 / p95 / p99 (ms) | Maximum commit RPC (ms) |
| ---: | ---: | ---: | ---: |
| 128 | 58.46 / 103.33 / 156.70 | 38.41 / 71.16 / 109.18 | 27.78 |
| 8,192 | 60.11 / 107.01 / 118.04 | 39.67 / 68.35 / 80.74 | 28.99 |

The median paired difference in total latency was +1.37 ms. The five
slowest large-corpus samples spent 64–86 ms of their 116–125 ms in
replica write. The large-corpus p99 was lower in this run and higher in
the preceding run. This run does not isolate the replica changes from
host conditions across revisions.

```sh
cargo test --locked --release --all-features --lib \
  measure_native_publication_apply_allocations -- --ignored --nocapture
```

```sh
MATRIXOBJECT_NATIVE_PROCESS_CHECKPOINT_BYTES=67108864 cargo test --locked --release \
  --all-features --lib measure_native_publication_at_interleaved_catalogs \
  -- --ignored --nocapture
```

An extended sweep at `6ea2e2fb` measured 74 client allocation requests
and 7,216 requested bytes per staged write in both modes, constant from
128 to 8,192 starting objects. The earlier 121-request, 12,311-byte
measurement included the second Star route validation pass. At 8,192
objects, total write amplification was 27.95× with one flush and 33.95×
with separate requests. Publication p95/p99 at that size were
155.80/169.17 ms and 170.70/182.38 ms, respectively. Both modes slowed
in the final window. The sequential sweep cannot separate catalog growth
from changing host conditions.

The standalone Star inventory check, measured separately on an already
decoded three-member route, dropped from 40 allocation requests and 4,645
requested bytes to 6 requests and 72 bytes. The comparison ran the prior
catalog normalization and the borrowed validation on the same fixture
for 128 iterations each. It excludes protobuf decoding and network I/O.
Comparing the canonical socket display directly against the input removed
the remaining six requests. The same harness measured zero allocation
requests for borrowed validation and 34 requests for catalog normalization
using the shared endpoint check.

The paired benchmark at `da5ed37b` also counted allocations across the
whole client publication and disk writes across each six-process cohort.
The 256 one-flush publications per cohort used a 64 MiB metadata
checkpoint threshold. The allocation scope includes begin, allocation,
replica write, and final publication.

| Starting objects | Client requests / bytes per object | Total write amplification | Publication p50 / p95 / p99 (ms) |
| ---: | ---: | ---: | ---: |
| 128 | 231 / 16,230 | 28.262× | 102.57 / 127.52 / 215.44 |
| 8,192 | 231 / 16,266 | 28.234× | 103.50 / 163.53 / 303.40 |

The large cohort again stalled at pair 172. That publication took 1,381.70
ms, including 1,282.48 ms in the metadata commit RPC. Four other
large-corpus outliers spent 182–256 ms in replica writes. Allocation and
amplification held steady in this run while tail latency rose.

Set `MATRIXOBJECT_NATIVE_TRACE_WORKER=1` on the paired benchmark to record
wall-clock spans for the five slowest client requests and voter work
phases lasting at least 20 ms. The test logs Raft Ready handling as phase 3,
checkpoint publication as phase 5, request handling as phase 6, and
application outcome handling as phase 9. A matching span identifies where
the worker spent time. File sync and scheduler delays can both appear
in the Raft Ready phase.

The traced run reproduced the large-corpus stall at pair 172. The
publication took 557.17 ms, including 498.89 ms in the metadata commit
RPC. The three voters recorded 452, 469, and 496 ms in Raft Ready
handling during that request. Their process file-read counters stayed
at 17 calls and 12,055 bytes throughout sampling, so this occurrence
had no observed cold WAL scan. These spans leave WAL writes and syncs,
resident log eviction, and scheduling delay within Ready handling.

Two diagnostic runs used a 512-object starting cohort and reduced the
metadata resident log cache. With a 512 KiB cache, all three large-cohort
voters opened the cold WAL reader after 527 chunk creates and before the
next one. With a 640 KiB cache, the same transition occurred after 659
creates. The maximum WAL sync durations within 50 ms of the first reader
open were 4.16 ms and 5.94 ms. This locates the cache boundary without
reproducing the long delay at the default 8 MiB cache size.

The test-only variables `MATRIXOBJECT_NATIVE_TEST_LARGE_CORPUS` and
`MATRIXOBJECT_NATIVE_TEST_LOG_CACHE_BYTES` reproduce these reduced
boundary experiments.

A diagnostic repeat put both fixture clusters on Linux tmpfs, retained
the default 8 MiB log cache, and traced WAL opens and syncs. The large
cohort again stalled at pair 172. Its metadata commit RPC took 391.08 ms
and its voters spent 377–389 ms in Raft Ready handling. All three voters
opened their first read-only WAL handle during that publication as the
resident cache first evicted history. The longest WAL sync within 50 ms
of the first open took 0.068 ms. The stall persists without a disk-backed
fixture and is concentrated around the initial eviction. The trace does
not measure the eviction loop and the in-memory log compaction separately.

A separate tmpfs run instrumented the pinned Raft dependency directly
and ran without syscall tracing. At the same pair 172 the commit RPC
took 3.90 ms. Cache accounting took 27–33 μs per voter, opening the reader
and releasing the cache lock took 6–7 μs, and compacting resident entries
took 1.62–1.80 ms. Whole-publication p99 was 5.09 ms at 128 objects
and 5.22 ms at 8,192. A single-voter synthetic replay on tmpfs also
completed its first 8 MiB eviction in under 1 ms. The hundreds-of-ms
stall is therefore intermittent even at the same cache position.
These are diagnostic runs on a memory-backed filesystem, so their latency
and write counters do not characterize production durability on disk.

With the same instrumentation on WSL ext4, pair 172 took 1,338.05 ms,
including 1,257.09 ms in the metadata commit RPC. Per-voter cache
accounting took 25.49–27.79 ms, and opening the reader and releasing the
cache lock took 0.04–2.08 ms. The synchronous resident-log compaction of
the prefix up to index 12,625 took 1,198.97–1,218.91 ms. This accounts
for most of the observed delay. The run passed all 256 pairs with no
change to the pinned dependency's eviction policy.

An isolated prototype limited each normal Ready refresh to evicting 256
resident log entries. Both runs used WSL ext4 and the same paired fixture
with 256 publications per cohort and a 64 MiB checkpoint threshold.

| Eviction policy | Starting objects | Publication p95 (ms) | Publication p99 (ms) | Publication max (ms) |
| --- | ---: | ---: | ---: | ---: |
| Original | 128 | 103.69 | 113.24 | 115.93 |
| Original | 8,192 | 105.37 | 139.62 | 1,338.05 |
| Capped | 128 | 47.43 | 52.15 | 55.36 |
| Capped | 8,192 | 46.68 | 51.89 | 103.73 |

The first eviction still occurred during pair 172. Compaction took
55.56–68.41 ms across the three metadata voters, and the metadata commit
took 69.75 ms. The next eviction took 6.13–8.90 ms per voter, and no
later publication exceeded the first eviction's latency. Both cohorts
averaged 231 client allocation calls per publication and total write
amplification was 27.92× and 27.96×, respectively. Small-cohort latency
also changed substantially between runs despite having no cache eviction,
so the absolute latency differences include run-to-run variation.

The merged build at `e44dfa2e` and the pre-update baseline at `e6c21e7a`
each completed the same fixture on one WSL ext4 runner. The merged build
ran first. Each cohort measured 256 publications of 4 KiB after prefill.

| Revision | Starting objects | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Client calls / bytes per object | Total write amplification |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | 128 | 80.27 | 159.00 | 481.81 | 684.85 | 231 / 16,230 | 28.207× |
| Baseline | 8,192 | 81.80 | 148.13 | 376.09 | 1,403.56 | 231 / 16,266 | 28.230× |
| Merged | 128 | 36.76 | 48.54 | 56.80 | 63.95 | 226 / 15,644 | 27.926× |
| Merged | 8,192 | 36.94 | 46.43 | 50.05 | 54.29 | 226 / 15,680 | 27.949× |

The merged build used five fewer client allocation calls and 586 fewer
requested bytes per publication at both sizes. Replica write bytes matched
between revisions within each cohort, and metadata voters wrote 288 KiB
less per cohort. The longest baseline publication spent 999.49 ms in the
replica write phase, and both baseline cohorts saw slower writes. This
variation limits how much of the between-run latency difference can be
attributed to the code changes.

The same release binaries completed a second run on the same runner,
this time with the baseline first.

| Revision | Starting objects | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Client calls / bytes per object | Total write amplification |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline | 128 | 71.52 | 87.33 | 92.92 | 98.31 | 231 / 16,230 | 27.949× |
| Baseline | 8,192 | 71.12 | 88.88 | 95.33 | 103.29 | 231 / 16,266 | 27.961× |
| Merged | 128 | 37.89 | 80.53 | 88.09 | 93.08 | 226 / 15,644 | 27.926× |
| Merged | 8,192 | 36.47 | 79.83 | 89.04 | 95.09 | 226 / 15,680 | 27.953× |

The merged build's p99 varied across runs but stayed within 7 ms between
the two corpus sizes in each run. The allocation savings repeated exactly.
Write amplification stayed within 0.03× across corpus sizes on the merged
build, and the difference versus baseline varied across runs.

A release-mode run with phase allocation counters extended the large
cohort to 16,384 starting objects. It used WSL ext4, a 64 MiB metadata
checkpoint threshold, and 256 publications per cohort.

| Starting objects | Publication p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | Allocation calls per publication | Total write amplification |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 39.14 | 84.19 | 96.31 | 121.45 | 226 | 27.930× |
| 16,384 | 38.83 | 83.72 | 95.91 | 150.48 | 226 | 27.965× |

Both cohorts recorded 21 allocation calls for begin, 82 for allocation,
34 for replica write, and 89 for final publication. The slowest
large-cohort sample spent 125.63 ms of its 150.48 ms in the replica
write phase. An earlier attempt hit a replica response deadline during
prefill and produced no samples.

After reusing decoded route strings in the client, allocation calls fell
from 226 to 217 per publication at both 128 and 16,384 starting objects.
Chunk allocation fell from 82 to 76 calls and final publication from 89
to 86. The disk-backed run measured publication p99 at 62.72 and
63.44 ms, with total write amplification of 27.926× and 27.945×.

A local comparison ran compact commit records and the ordinary journal
on the same release binary and WSL ext4 runner. Both completed 256
publications per cohort. Allocation counts remained at 217 in all four
cohorts.

| Journal | Starting objects | Publication p95 (ms) | p99 (ms) | Max (ms) | Total write amplification |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ordinary | 128 | 47.40 | 56.31 | 87.91 | 27.922× |
| Ordinary | 16,384 | 48.14 | 55.53 | 64.95 | 27.961× |
| Compact commit records | 128 | 46.83 | 69.63 | 93.64 | 27.855× |
| Compact commit records | 16,384 | 46.80 | 82.05 | 101.85 | 27.895× |

Compact records saved 68 KiB of metadata writes per cohort. The
candidate ran first, and its slowest large-cohort sample spent 88.91 ms
in the replica write phase. The six-process restart test passed with
compact records enabled. The ordinary journal remains the default.

The interleaved corpus fixture also accepts
`MATRIXOBJECT_NATIVE_SEPARATE_PUBLICATION=1` to sample separate
initialization, append, and seal. Prefill uses combined creation in
both modes. A sequential comparison used the same release binary and
ext4 runner, with the separate mode first.

| Mode | Starting objects | Publication p95 (ms) | p99 (ms) | Allocation calls per publication | Total write amplification |
| --- | ---: | ---: | ---: | ---: | ---: |
| Separate | 128 | 53.95 | 69.34 | 217 | 33.941× |
| Separate | 16,384 | 54.10 | 68.26 | 217 | 33.969× |
| Combined | 128 | 225.19 | 280.81 | 217 | 27.957× |
| Combined | 16,384 | 248.90 | 306.66 | 217 | 27.988× |

Combined creation reduced replica writes by 6 MiB per 256-publication
cohort. Both cohorts ran substantially slower in the second run,
including their metadata commit phase. The sequential measurements
establish the observed write savings and leave the latency difference
between modes unresolved.

A subsequent release run alternated combined and separate writes in
the same sampling window at each corpus size. For each mode, half of
the pairs ran the small cohort first and half ran the large cohort first.
Each row contains 256 publications from a single WSL ext4 run.

| Mode | Starting objects | Publication p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Combined | 128 | 39.63 | 54.40 | 69.06 | 71.90 |
| Combined | 16,384 | 39.47 | 56.91 | 67.96 | 96.14 |
| Separate | 128 | 45.61 | 59.54 | 68.88 | 79.97 |
| Separate | 16,384 | 46.87 | 61.93 | 78.78 | 107.61 |

Combined publication kept p99 within 1.10 ms across the two corpus
sizes, with a higher maximum in the large cohort. Both cohorts averaged
217 allocation calls over the two modes. The process write counters
cover the mixed window, so the mode-specific write comparison is the
sequential run above.

The same alternating fixture completed at 32,768 starting objects
with 256 publications per mode and corpus size. This run used WSL
ext4 and a 64 MiB metadata checkpoint threshold.

| Mode | Starting objects | Publication p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Combined | 128 | 45.24 | 94.14 | 105.51 | 123.76 |
| Combined | 32,768 | 45.08 | 91.28 | 108.72 | 122.35 |
| Separate | 128 | 51.32 | 108.29 | 134.62 | 370.53 |
| Separate | 32,768 | 52.94 | 108.77 | 135.31 | 145.67 |

Both cohorts averaged 217 allocation calls per publication across the
two modes. Mixed-window write amplification was 30.939× at 128 and
30.967× at 32,768. The process counters aggregate both modes.

A follow-up used the same prefilled clusters for four windows of 128
publications per cohort, in the order combined, separate, separate,
combined. Each window sampled the process write counters independently.

| Mode | Starting objects | Samples | Allocation calls per publication | Total write amplification |
| --- | ---: | ---: | ---: | ---: |
| Combined | 128 | 256 | 217 | 27.945× |
| Combined | 32,768 | 256 | 217 | 27.969× |
| Separate | 128 | 256 | 217 | 33.938× |
| Separate | 32,768 | 256 | 217 | 33.930× |

Combined creation saved 6 MiB of replica writes at each corpus size.
At 32,768 objects, total write amplification fell by 17.6%. The
alternating run above provides the latency comparison.

At 4,096 objects, the write phase had a p95/p99 of 34.19/81.08 ms with one
flush and 37.05/42.18 ms with separate requests. The combined creation RPC
itself reached 80.53 ms at p99, while route and connection setup and capability
negotiation each stayed below 1 ms at p99. Even adding the maximum observed
begin, allocation, and final publish durations gives only 29.36 ms. The two
slowest overall samples therefore each spent at least 65.88 ms in the write
phase. This isolates the tail to the replica write path at this sample size.

A diagnostic run traced successful replica `fsync` and `fdatasync` calls with
`strace -f -y -T -e trace=fsync,fdatasync` from process startup through the
4,096-object window. This trace includes fixture construction and adds
overhead, so these durations are for syscall attribution rather than
end-to-end latency comparison.

| Sync target | Calls | p99 (ms) | Max (ms) | Calls at or above 20 ms |
| --- | ---: | ---: | ---: | ---: |
| Ownership registry | 26,115 | 9.21 | 51.73 | 24 |
| Temporary anchor | 26,115 | 9.55 | 60.92 | 22 |
| Ownership directory | 26,118 | 9.34 | 63.74 | 30 |
| Chunk file | 13,056 | 9.88 | 43.20 | 22 |
| Chunk directory | 13,062 | 8.55 | 54.09 | 10 |

Each target had stalls over 40 ms. Ownership reservation and completion
account for six of the eight sync calls on the fresh replica path.

An experiment prepared `anchor.pending` before syncing the registry and kept
both file syncs before the rename. Four alternating local fresh-chunk runs
recorded identical write counts. Elapsed times were 21.92 and 20.45 seconds
with the existing ordering, and 22.47 and 20.35 seconds with early preparation.
The existing ordering was retained.

To test a mixed rollout, point `MATRIXOBJECT_NATIVE_LEGACY_TEST_BIN` at a
protocol-5 library test binary built before combined append and seal support.
The fixture runs one data replica from that binary and checks that all three
replicas take the separate seal path and that the published bytes read back.

```sh
MATRIXOBJECT_NATIVE_LEGACY_TEST_BIN=/path/to/legacy-test-binary \
  cargo test --locked --release --all-features --lib \
  native_sealed_publication_falls_back_with_one_legacy_replica -- --ignored --test-threads=1
```

## Historical page API measurements

The commands and results below describe retired page APIs at the cited revisions.

The corpus workload measures fixed-size data requests against journal-backed
Star replicas. Background page count and manifest extent count are different
variables: the append traffic measurements in `the retired page-granular guides`
vary the latter. Neither bounded messages nor a small correctness run establish
flat latency at large stored-data volumes.

## Run

Use Linux/WSL and the existing shared Cargo target directory. From the repository
root, first validate the workload:

```sh
cargo test --locked --all-features --test network_metadata_consensus \
  star_corpus_workload -j1 -- --test-threads=1 --nocapture
```

The explicit release sweep is:

```sh
cargo test --locked --release --all-features --test network_metadata_consensus \
  measure_star_reads_writes_and_appends_as_corpus_grows -j1 \
  -- --ignored --test-threads=1 --nocapture
```

Record `git rev-parse HEAD`, build profile, host CPU/memory limits and
`getconf CLK_TCK` beside the output. Do not compare results from different
durability settings as the same workload.

## Configuration and isolation

Each background-size case starts three metadata voters and three separate,
journal-backed Star data processes. Each replica is limited to 256 MiB of page
payload and 65,536 pages. The workload preserves `N=3, W=3, R=1`, default data
server worker counts and durable journal synchronization. Setup uses bounded
batches of at most 32 writes, with three acknowledgements checked for every page.

The release sweep uses 1,024, 8,192 and 32,768 background pages, each containing
4 KiB and a distinct chunk identity: 4, 32 and 128 MiB per replica. Background
identities and foreground append identities use disjoint volumes. Each case runs
1, 8 and 32 clients with 128
operations per client, then restarts all six processes. Three fresh-fixture
repetitions rotate the background-size order. The ordinary test uses 8/256 background pages,
1/2 clients and four operations per client to validate the instrumentation and
recovery without running the performance sweep in every test invocation.

The timed operations are:

- Reads of complete 4-KiB background pages, spread across the page index and
  verified against the expected payload.
- Fresh 4-KiB writes to distinct page identities.
- 4-KiB appends to one private page per client, starting from a 4-KiB page.
  Starting length and append count are identical at every background size.

Reads sample the entire background index; the potential read working set grows
with the corpus. Cache hit rates can therefore differ. A fixed-working-set sweep
is a separate follow-up, not a conclusion that can be drawn from these rows.

Connections, capability negotiation, warm-up writes and allocation of the
starting pages occur before measurement. Read payload checks and mutation
acknowledgement checks are included in the individual latency samples. Failed
operations fail the workload; they are not omitted to inflate successful QPS.
Readiness and start waits are bounded so a failed client cannot leave the
coordinator waiting indefinitely.

Generated foreground pages remain present until that case ends. The phase order
and prior foreground traffic are identical for matching phases at each background
size. `stored_pages_before` reports the actual count, checked equal on all three
replicas; `background_pages` identifies only the seeded corpus. Each new
background-size case uses fresh processes and journals. Corpus files are removed
when its fixture ends, including failure cleanup.

## Output and correctness checks

Each `STAR_CORPUS` row reports operation, background pages and payload bytes,
the `group_commit` setting,
actual stored-page count before timing, clients, completed operations, replication
thresholds, phase elapsed time, QPS, p50/p95/p99 operation latency, aggregate
data-process CPU ticks and aggregate growth of the three data journals.
The one-minute host load average is recorded before and after each phase;
record other active workloads as well. These readings do not isolate the host
or turn a run with competing builds into an uncontended measurement.

CPU ticks are read from the data processes' Linux user/system counters. They
exclude client CPU and cannot be interpreted as milliseconds without `CLK_TCK`.
Phase QPS includes coordinator release and joining the workers; operation
percentiles measure the checked RPC call. Setup and restart are outside both.

Reads must add zero data-journal bytes. Successful writes must account for at
least three payload copies in the journals. The upper bound scales with the
number and size of suffixes, preventing whole growing pages from being journaled
on every append. After restart, the workload checks first/last background pages
and sampled acknowledged write/append pages directly on every replica, including
the original prefix and every appended byte in each selected page.

## Peer recovery release results

Source `81f2045`, built in release mode with all features, passed 81 phases,
141,696 checked operations and nine complete six-process restart checks. All
three data nodes used peer recovery with `N=3, W=3, R=1`. At 32 clients, medians
across the three repetitions were:

| Background pages | Read QPS | Fresh-write QPS | Page-append QPS | Median phase append p99 (ms) |
|---|---:|---:|---:|---:|
| 1,024 | 55,102 | 219.82 | 189.39 | 751.833 |
| 8,192 | 37,607 | 193.79 | 176.93 | 624.867 |
| 32,768 | 25,562 | 172.81 | 256.36 | 220.852 |

The percentile column is a median of phase percentiles, not a pooled-request p99.
Aggregate data-process CPU for these append phases was 1.92–2.47 ms per operation.
Reads added no data-journal bytes. Each 32-client write phase added 51,523,194
bytes to the three journals; each append phase added 51,903,264 bytes, independent
of background size and repetition, for 4,096 operations of 4 KiB each.

The 16-CPU WSL host had other workloads active, with load averages of 5.71–11.62.
The earlier XOR-profile run had different recovery work and higher contention.
These runs do not isolate the append optimization's contribution or establish
flat tail latency. Growing read working sets and independent journal syncs still
need separate profiling; checkpoints and repair interference remain unmeasured.

## Paired journal synchronization sweep

[Shared Star journal synchronization](star-journal-synchronization.md) adds an
explicit on/off control. The paired release workload uses the same executable,
peer-recovery profile, worker count and `N=3, W=3, R=1` for both modes:

```sh
cargo test --locked --release --all-features --test network_metadata_consensus \
  measure_star_shared_sync_at_growing_corpora -j1 \
  -- --ignored --test-threads=1 --nocapture
```

It rotates the three corpus sizes across three repetitions and reverses each
corpus's first mode between repetitions. Each mode starts fresh metadata and data
processes and runs 1/32 clients with 128 operations per client. The 18 fixtures
produce 108 phases, 228,096 checked operations and 18 full-cluster restart checks.
The ordinary correctness test also runs both modes. Compare matching modes and
corpus sizes; inspect host load and variability before attributing a difference
to journal synchronization. Reads and mutations remain separate timed phases.

### Sustained read measurement

The short sweep uses only 128 reads per client. Use the sustained read workload
when investigating smaller read-throughput differences:

```sh
cargo test --locked --release --all-features --test network_metadata_consensus \
  measure_star_sustained_reads_with_shared_sync -j1 \
  -- --ignored --test-threads=1 --nocapture
```

It performs 8,192 verified reads per client at 1,024 and 32,768 background pages,
with 1 and 32 clients, three repetitions and alternating mode order. Twelve fresh
fixtures produce 24 phases, 3,244,032 checked reads and 12 full-cluster restart
checks. Read working sets grow with the corpus; this is not a fixed-hot-set test.

Phase timing ends after every client completes its operations. Client connections
remain alive until elapsed time, data-process CPU and journal sizes are sampled;
connection teardown, thread joins and percentile aggregation follow measurement.
RPC latency samples cover each operation, including response validation. CPU
ticks cover the three data processes; client CPU is not included.

### Completed paired measurements

The idle-executor implementation at source `5c94b8b` passed the 108-phase paired
release sweep in 1,015.91 seconds. Journal growth was identical for each matched
mode pair. At 32 clients, medians across three repetitions were:

| Background pages | Append QPS, individual sync | Append QPS, shared sync | Append phase p99, individual/shared (ms) |
|---|---:|---:|---:|
| 1,024 | 190.38 | 326.54 | 369.860 / 192.114 |
| 8,192 | 247.87 | 370.14 | 404.853 / 159.915 |
| 32,768 | 265.68 | 395.40 | 422.394 / 142.660 |

These short phases included client cleanup in QPS timing. They showed higher
append throughput, but not universal latency improvement: fresh-write phase p99
at 32 clients worsened at 1,024 and 32,768 pages, and short read results were
mixed. The host was shared with other workloads, with load averages 5.95–15.65.

Source `a10ec8d`, rebased onto `59255ae`, passed the sustained-read workload in
258.59 seconds: all 24 phases, 3,244,032 checked reads and 12 full-cluster restart
checks. Every read phase added zero journal bytes. Load averages were 4.36–15.41.
For each corpus/client count, compare corresponding enabled/disabled phases
within a repetition, then take the median of the three ratios:

| Background pages | Clients | Median paired QPS ratio | Paired QPS ratio range | Median paired phase p99 ratio |
|---|---:|---:|---:|---:|
| 1,024 | 1 | 1.001 | 0.850–1.092 | 0.923 |
| 1,024 | 32 | 1.048 | 0.779–1.133 | 0.938 |
| 32,768 | 1 | 0.999 | 0.945–1.083 | 1.001 |
| 32,768 | 32 | 0.979 | 0.852–1.374 | 1.038 |

A ratio above one means higher QPS or higher latency respectively. These paired
results do not establish a read-throughput improvement or a consistent large
read regression. Variability remains substantial, especially at 32 clients.
Keep the per-repetition results rather than dividing separately computed medians.
Neither measurement establishes flat latency under checkpoints, repair, larger
corpora or end-to-end owned-object operations.

## Foreground checkpoint interference

Measure one foreground checkpoint during a fixed-suffix append phase:

```sh
cargo test --locked --release --all-features --test network_metadata_consensus \
  measure_star_append_checkpoint_interference_as_corpus_grows -j1 \
  -- --ignored --test-threads=1 --nocapture
```

Each fresh fixture seeds its background with checkpoints disabled, restarts the
three data nodes, and enables checkpointing at their restored journal length plus
128 KiB. Setup is below this additional allowance; the timed 128 appends cross
it. The interval exceeds all timed append bytes, so at most one checkpoint can
run on each data node. Controls restart the same way with checkpoints disabled.
The workload asserts an initial outcome journal and records each replica's first
transition to a checkpoint image immediately after the corresponding RPC. The
checkpoint header must change only once, detecting an unexpected second image.

Three corpus sizes, three rotated repetitions and alternating mode order produce
18 phases, 2,304 checked appends and 18 full-cluster restart checks. Replication
is N=3/W=3/R=1 with peer recovery, shared journal synchronization and four data
workers. The fixture explicitly removes inherited checkpoint and WAL zero-fill
settings; the latter would invalidate physical file length as an outcome-byte
position. The ordinary CI case uses 256 background pages and 64 appends per mode.

`STAR_CHECKPOINT` reports RPC p50/p95/p99, maximum latency, the slowest operation,
and maximum RPC latency at an observed checkpoint transition. A single pause can
be absent from p99 in a 128-operation phase. Per-operation journal probes follow
the RPC sample but are included in phase elapsed time and QPS. Data-process CPU
excludes the client and probes. `/proc/<pid>/io` provides aggregate `wchar`
(system-call write bytes, including socket replies) and `write_bytes` (kernel
storage write accounting); neither measures device-internal NAND writes.
Journal size before/after is reported separately because compaction can shrink
the file while causing substantial write traffic.

Every append requires all three acknowledgements. After the timed phase, all six
processes restart. Each data node must recover the complete foreground prefix,
every appended byte, the exact stored head, and sampled background pages. This
workload measures checkpoint interference; adding it does not move checkpoint
work off the foreground lock or establish flat append latency.

### Checkpoint interference results

Source `3771fb3` passed all 18 release phases, 2,304 acknowledged appends and
18 full-cluster restart checks in 241.71 seconds. The 16-CPU WSL host had load
averages 1.97–3.75. All nine enabled phases observed exactly one checkpoint
image per data node; their slowest RPC coincided with a checkpoint transition.
Medians across three phase repetitions were:

| Background pages | Control maximum RPC (ms) | Checkpoint-triggering RPC (ms) | Syscall write ratio | Kernel storage write ratio |
|---|---:|---:|---:|---:|
| 1,024 | 19.016 | 110.580 | 28.04 | 31.05 |
| 8,192 | 8.028 | 587.916 | 197.39 | 200.41 |
| 32,768 | 4.293 | 2,189.538 | 778.13 | 781.15 |

The ratios divide the three data processes' write-byte deltas by the timed
512 KiB of logical append payload. They charge a complete checkpoint rewrite to
that short window, not to all writes since the preceding checkpoint, so they are
not steady-state amplification. Controls measured 3.09 syscall write bytes and
6.09 kernel storage write bytes per payload byte at every corpus size.

At 32,768 pages, median phase p99 was 10.737 ms while the median checkpoint RPC
was 2,189.538 ms; the largest observed pause was 2,341.001 ms. Aggregate data CPU
per timed append rose from 1.33 ms in the control to 43.75 ms with its checkpoint
charged to the phase. These measurements contradict flat append latency when
foreground checkpoints run. They do not quantify concurrent read interference.

Moving serialization alone off the lock is insufficient: a captured page map
retains shared payload handles and can force a growing foreground page to copy.
A replacement needs a consistent durable journal cut, bounded foreground capture
and installation, and crash recovery that preserves outcomes written after the
cut. Validate large-prefix appends during an active checkpoint, persistence
failures, interruption and repair overlap before claiming the pause is removed.

## Interpretation and remaining measurements

Source inspection identified two different costs to profile. The general standalone
RPC path in `src/cluster/replica_rpc_server.rs::apply_locked` captures page state
before mutation and uses `PageOutcome::between` afterward. The latter validates
page states and compares the complete prefix while selecting patches. A retained
payload handle can also force a copy when that page is mutated. This work scales
with the touched page's length, not the number of unrelated stored pages. The
local object-store journal transaction path is separate; improvements there do
not establish the same optimization in the standalone RPC path.

[Journaled Star append preparation](journaled-star-appends.md) now selects a
suffix-only decision for exact appends to validated pages in peer-recovery mode.
The corpus fixture and the three-member bring-up script select this profile;
single-copy standalone defaults retain local XOR recovery. Record the profile when
comparing runs. The general mutation path still handles other page shapes.

When configured, standalone journal checkpoints capture and serialize a complete
replica image from the foreground-locked service. That work scales with the
stored corpus. The current workload leaves this optional checkpoint policy off;
a separate interference phase must measure it before any flat tail-latency claim.

The bounded append decision preserves conditional state checks, read integrity,
physical-byte accounting and fail-closed persistence, with byte-compatible
outcomes. Re-run fixed-suffix tests at increasing page lengths independently of
the background corpus sweep. Background checkpoint work needs a safe journal
cut and recovery protocol before it can leave the foreground lock.

These are data-plane RPCs. The metadata voters run, but object selection, staged
ownership, manifest publication and read-session acquisition are not timed.
`Append` denotes appending inside one data page, not a completed public object
append. The workload does not establish storage-chunk rollover semantics.

The initial workload does not measure network bytes, server allocation counts,
client CPU, checkpoint interference, repair interference or TemporalStore
integration. Add those as separately labeled phases. Keep manifest prefix width
fixed in a subsequent end-to-end owned-append corpus sweep, and vary width in a
separate sweep. Hardware-specific latency and multi-host throughput require
different evidence from local WSL processes.

Investigate corpus-proportional foreground scans, copies or serialization before
claiming flat append latency. Ordered-index lookup can grow logarithmically.
Background checkpoints and repair must have their own tail-latency measurements;
disabling durability or lowering W is not a foreground optimization at the same
contract.
