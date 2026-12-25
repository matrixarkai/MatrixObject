# Shared Star journal synchronization

Journal-backed standalone nodes share a durable synchronization across mutation
requests already offered by their bounded request executors. Each mutation still
has its own versioned binary protobuf outcome. Every successful response follows
the synchronization covering its outcome, including a due checkpoint. The
replication thresholds remain the client's `N=3, W=3, R=1`.

## Configuration

Group commit is always on for a standalone durable journal. In-memory nodes and
Raft groups retain their existing execution paths. The startup line reports
the effective `group_commit=true` or `group_commit=false` for the node's storage.

Deferred completion is the default for every standalone journal, segmented or
single-file, in the library and in the `chunkserver` binary; startup reports
`deferred_completion=true`.
Set `MATRIXOBJECT_REPLICA_DEFERRED_COMPLETION=false` to opt out. In-memory and
Raft nodes have no journal group and report `deferred_completion=false`.
Programmatic callers can set `ReplicaNodeOptions::journal_deferred_completion`,
which defaults to `true` (`false` is the opt-out). The journal queue holds at most 64
requests; every queued request retains its originating connection's input-byte
reservation. Executors return after submission instead of waiting for sync.
The same request, mutation and aggregate byte limits apply to each group, with
no batch-fill timer. Full queues apply backpressure. Replies still follow durable
sync; abandoned work closes its pending connection without acknowledging success.
The mode uses the configured executor count and replication thresholds.

## Admission and completion

By default, the writer accepts offered requests through a rendezvous channel. It does not
maintain another buffered queue of payloads; waiting executors retain their
existing connection-buffer charges. A group contains at most 64 requests and
64 mutations, counting entries inside conditional batches. Its aggregate encoded
input payload is at most the configured frame limit, 8 MiB by default. An offered
request that would exceed a group bound is held for the next group. Requests
are not split across groups.

The writer drains available offers without a batch-fill delay. When the service
is idle and no offers are outstanding, a request mutates and synchronizes on its
current executor. Contended requests join the writer; new requests do not bypass
an existing backlog. Measure low-concurrency latency as well as throughput.

The service lock covers ordered mutation, outcome append and synchronization.
Reads, repair and checkpoint installation cannot observe an unsynchronized group.
Responses are released after this durable completion point. Client disconnection
can leave a committed operation unconfirmed; clients must preserve that uncertainty.

Groups are not transactions. Sequence and state conditions retain their existing
per-request behavior. A refused request does not cancel other admitted requests;
a conditional batch can retain successful entries preceding its first refusal.
A group containing only refusals performs no journal synchronization.

An append or synchronization failure fences the node and prevents successful
responses from the group. Later reads and writes are refused until restart.
Failed service state cannot be published through deferred checkpoint completion.
The existing journal recovery protocol determines which unconfirmed outcomes
survived; no successful reply is issued on the assumption that a future sync
will persist its bytes.

## Write traffic accounting

`RemoteReplicaClient::journal_write_statistics` requests version-3 binary protobuf
status. `checkpoint_journal_with_write_statistics` starts a checkpoint with the
same status version. Versions 1 and 2 keep their existing wire encoding.
Segmented journals return `OutcomeWriteStatistics`; legacy journals return no
write counters. This does not change the persisted outcome format.

The counters cover successfully synchronized records since this journal was
opened. They separate foreground batch counts, decision counts, record bytes and
payload bytes from checkpoint record bytes, payload bytes and metadata bytes.
Checkpoint payloads include relocation and bulk installation. Record bytes include
envelopes and sector padding, excluding file initialization and manifests. They
are storage record traffic, not device I/O; compare them with kernel counters to
account for physical writes and cleanup. Replica totals must include every replica.

Sample with quiescent writers and completed maintenance when measuring a complete
interval. Sampling can wait behind an append. `checked_delta` rejects different
per-open identities, decreasing counters and saturated values, so a restart or
counter overflow cannot silently produce an interval result. Counters do not
include uncertain appends whose synchronization failed; a failed workload is not
a complete amplification measurement. Foreground decisions per batch measure
outcome packing, including decisions inside conditional batches.

## Copy admission and reclamation

Maintenance still retires wholly unreachable files. It defers copying live
records while committed journal record bytes fit within twice a conservative
live-payload byte estimate. Once that budget is exceeded, the existing rotating
candidate selection and bounded copying run normally. The candidate must still
be at least half obsolete; the per-attempt payload-copy limit remains 8 MiB.
Segment sizing, retention triggers, reader protection and checkpoint publication
rules are unchanged.

The estimate uses incremental physical byte unions, subtracting complete distinct
metadata records. Shared payload ranges are counted once; overlapping metadata
can only reduce the estimate. Metadata alone cannot inflate the payload budget.
The decision avoids a corpus-wide scan on the ordinary indexed path. The byte
budget is a copy-admission condition, not a promise that disk occupancy never
exceeds twice live payload: foreground writes, checkpoint emission and pending
retirement can temporarily add bytes before subsequent maintenance.

## Validation and measurement

The `shared_sync` library tests cover ordered batch/digest replies, independent
refusals, one synchronization for multiple admitted requests, reply withholding,
append and sync failure, failed-state checkpoint refusal, idle completion,
worker shutdown and request/mutation/byte group bounds. The existing TCP allocation
regression measures warm 4-KiB appends through a 64-MiB page prefix with this path
enabled. The process workload verifies writes and recovery with the setting both
enabled and disabled.

The [paired corpus sweep](star-corpus-scale.md#paired-journal-synchronization-sweep)
uses the same release executable and durability settings for both modes, rotates
corpus order and alternates mode order. Report QPS, phase latency percentiles,
CPU, journal bytes and host contention with each result. Synchronization sharing
reduces barrier frequency under load; it does not reduce the required three
payload copies or remove per-outcome journal framing.

Legacy journal checkpoints serialize a complete image while holding the foreground
lock. Segmented journal checkpoints capture state and fold dirty index paths in a
background worker. Pinned snapshots can require payload copy-on-write, and general
overwrites still scan page data. Checkpoint and repair interference require their
own measurements before claiming flat tail latency.

### Ownership batching delay

Set `MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US` to request a short wait before a queued native create when another mutation is already offered. The default is zero and the maximum is 1,000 microseconds. The worker waits before acquiring the replica lock. Idle requests keep their immediate path. The setting applies to standalone replicas with a local journal.

The following RAM-backed ext4 runs used 16,384 starting objects and eight
writers with 512 timed publications per setting. Each pair ran both settings
on the same fixture. Block-device accounting excludes the catalog prefill.

| Workload | Run order | Block amplification at 0 µs | Block amplification at 750 µs | Publication p95 at 0 µs | Publication p95 at 750 µs |
| --- | --- | ---: | ---: | ---: | ---: |
| Publication only | 0, 750 | 122.383× | 115.756× | 24.303 ms | 24.305 ms |
| Publication only | 750, 0 | 123.186× | 116.684× | 24.257 ms | 21.060 ms |
| Four metadata clients | 0, 750 | 127.014× | 125.820× | 22.595 ms | 24.564 ms |
| Four metadata clients | 750, 0 | 128.033× | 125.447× | 25.151 ms | 24.530 ms |

The delay reduced measured block writes in both orders. The p95 effect varied
with workload and run order. With four metadata clients, each client completed
64 position reads and 64 pin open/close cycles during the publication phase in
both modes and orders.

The same release fixture ran both orders on an ext4 loop device backed by a
Windows disk. Each configuration started at 16,384 objects with four
concurrent metadata clients. One publisher issued 64 timed publications and
eight publishers issued 512.

| Publishers | Run order (µs) | Block amplification at 0 µs | Block amplification at 750 µs | Publication p95 at 0 µs | Publication p95 at 750 µs |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 0, 750 | 187.047× | 187.766× | 157.241 ms | 216.027 ms |
| 1 | 750, 0 | 718.891× | 189.062× | 435.251 ms | 223.522 ms |
| 8 | 0, 750 | 127.043× | 123.658× | 573.797 ms | 498.147 ms |
| 8 | 750, 0 | 128.084× | 125.805× | 764.747 ms | 475.137 ms |

With eight publishers, 750 µs dwell reduced block writes by 2.66% in the
forward order and 1.78% in reverse. Process write amplification fell by 1.14%
and 0.32%, respectively. Publication p99 moved from 632.580 ms to 544.293 ms
in the forward order and from 1,858.888 ms to 586.779 ms in reverse. Host-wide
full I/O stalls occupied approximately 20.5% of the sampled reverse zero-dwell
window, so the size of the tail-latency change remains sensitive to host load.

Single-publisher block amplification and p95 moved in opposite directions
across the two orders. The unusually high reverse zero-dwell block count came
with process write amplification of 40.391×, compared with 41.172× at 750 µs.
These measurements do not establish a single-publisher benefit. Validate the
setting with the production storage and workload before enabling it.

A separate six-leg host-backed ext4 run started at 128 objects per leg.
It used one release executable, segmented journals, eight publishers and
four concurrent metadata clients. Each leg completed 512 timed publications.
The table shows deltas against zero dwell in the same order.

| Run order | Dwell | Block write amplification | Replica process write amplification | Publication p95 | Publication p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Forward | 500 µs | −0.29% | −3.31% | −12.92% | −19.91% |
| Forward | 1,000 µs | −3.03% | −3.47% | −12.95% | −14.75% |
| Reverse | 500 µs | −2.11% | −3.92% | −0.29% | −2.48% |
| Reverse | 1,000 µs | −0.42% | −3.09% | +2.49% | +1.01% |

All six legs recorded exactly 58,464 client allocation calls and 2,788,808
requested heap bytes. Both dwell settings reduced block and replica process
write amplification in both orders. The 1,000 µs tail improvement did not
repeat in reverse order. Full host I/O stalls ranged from 23.04% to 28.07% of
the sampled publication-adjacent windows. Mean loop-device write completion
varied from 0.865 to 1.014 ms.

To run the benchmark with four metadata clients, set
`MATRIXOBJECT_NATIVE_CONCURRENT_PREFILL_OBJECTS=16384` and
`MATRIXOBJECT_NATIVE_CONTROL_CLIENTS=4`. Run
`measure_concurrent_native_publication` as an ignored release test with a
dedicated ext4 fixture, and set `MATRIXOBJECT_REPLICA_OWNERSHIP_DWELL_US` for
each run. On Linux, `MATRIXOBJECT_NATIVE_TEST_BLOCK_IO=1` enables fixture
block-device accounting.

Set `MATRIXOBJECT_REPLICA_PIPELINED_FRESH_HANDOFF=true` before starting a
standalone replica to opt into pipelined fresh sealed writes. The replica can
persist the current batch's Ready transition and the queued successor's
reservation in one durable anchor. Acknowledgements for the current batch
follow durable publication of that anchor. The successor is staged afterward.
The opt-in is disabled by default.

With pipelined handoff enabled, set
`MATRIXOBJECT_REPLICA_EARLY_READY_ANCHOR_WRITEBACK=true` to start writeback for the
reusable spare anchor before the blocking ownership registry sync on Linux.
The replica still waits for the registry and spare anchor to sync before
publishing the anchor and acknowledging the batch. Early writeback defaults
to off.

In the local fast-commit comparison at 16,384 objects, the opt-in lowered
median paired p50 by 8.7 ms and p95 by 7.7 ms, while workload-device writes
increased 3.3%. Latency improved in four of five pressure-matched pairs
and rose in one. See [the writeback comparison](https://github.com/matrixarkai/MatrixObject/pull/1173)
for the workload settings and recovery tests.

## Production replica writer on ext4 fast commit

Select `ext4-fast-commit-1k-heavy` for a 1 KiB fast-commit candidate with
128 KiB background writes, wider metadata responders, and pipelined replica
handoff. Use a separate pressure device, `syncs_per_second=200`,
`pressure_workers=8`, `scale_pairs=6`, and the server-default checkpoint
profile for the heavier 12-executor comparison.

Select `ext4-fast-commit-1k-heavy-indexed` to run that profile with the
stage-index allocation API. The benchmark reports the selected allocation
path and records client allocation counts in its result artifact.

The Native publication disk pressure workflow supports the
`ext4-fast-commit` filesystem selection. It compares standard ext4 and ext4
fast commit on dedicated workload images with ordered data and write barriers
enabled. Select a separate pressure device so both arms share the same
background workload. The benchmark uses the production replica writer and
persistent metadata peer streams in both arms.

The [12-executor run](https://github.com/matrixarkai/MatrixObject/actions/runs/51472163940)
used four background sync workers, a target of 200 syncs per second, eight
publishers, and a 64 MiB metadata checkpoint interval. Each measured window
contained 512 publications. A pair qualified when both windows achieved at
least 198 syncs per second and differed by at most one sync per second.

| Paired comparison | Qualified pairs | Median p50 change | Median p95 change | Median device-write change |
| --- | ---: | ---: | ---: | ---: |
| Standard ext4 to fast commit, 128 starting objects | 6 | −1.57 ms | −2.73 ms | −19.63% |
| Standard ext4 to fast commit, 16,384 starting objects | 5 | −3.22 ms | −3.52 ms | −22.08% |
| 128 to 16,384 starting objects on standard ext4 | 5 | +1.61 ms | +0.62 ms | +4.19% |
| 128 to 16,384 starting objects on fast commit | 6 | +0.41 ms | −0.10 ms | −0.07% |

At 16,384 objects fast commit reduced p50, p95, and device writes in every
qualified filesystem pair. In the fast-commit scale pairs, p50 changes ranged
from −3.68 to +0.77 ms and p95 changes from −5.93 to +0.39 ms. The largest
remaining device-write increase in a fast-commit scale pair was 8.50%.

To reproduce this profile, dispatch the workflow with
`filesystem=ext4-fast-commit`, `separate_pressure_device=true`,
`syncs_per_second=200`, `pressure_workers=4`, `scale_pairs=6`, and
`metadata_checkpoint_profile=server-default`. The result artifact includes
workload-device counters, pressure windows, and the ext4 fast-commit
statistics.

## Deferred replica handoff under disk pressure

Two hosted Linux runs compared the handoff opt-in against the standard writer
on the same ext4 fast-commit workload device. Both arms used deferred replica
completion, 12 replica executors, eight publishers, a 64 MiB metadata checkpoint
interval, and four background workers targeting 200 syncs per second. All six
pairs in each comparison met the pressure criteria above. Each leg measured
512 publications. [First run](https://github.com/matrixarkai/MatrixObject/actions/runs/51512833510)
and [repeat](https://github.com/matrixarkai/MatrixObject/actions/runs/51514644067).

| Paired comparison | Run | Median p50 change | Median p95 change | Median device-write change |
| --- | --- | ---: | ---: | ---: |
| Enable handoff at 16,384 objects | First | −0.43 ms | −1.08 ms | −2.10% |
| Enable handoff at 16,384 objects | Repeat | −0.75 ms | −0.75 ms | −0.89% |
| Scale enabled handoff from 128 to 16,384 objects | First | −0.07 ms | −0.85 ms | +1.14% |
| Scale enabled handoff from 128 to 16,384 objects | Repeat | +0.14 ms | −0.14 ms | +0.47% |
| Add 25 µs coalescing delay at 16,384 objects | Delay comparison | −0.40 ms | −0.73 ms | +0.66% |

The delay comparison kept handoff and deferred completion enabled in both arms.
All three hosted runs recorded 47,850 client allocation calls per publication
window. The default coalescing delay remains zero. [Delay comparison](https://github.com/matrixarkai/MatrixObject/actions/runs/51514756253).

A traced local run with handoff enabled had median scale changes of −8.21 ms
at p50 and −9.48 ms at p95 across four pressure-matched pairs. At 16,384 objects,
handoff increased median device writes by 1.88% against the local baseline
across five matched pairs. The handoff setting remains opt-in.
[Local benchmark report](https://github.com/matrixarkai/MatrixObject/issues/1086#issuecomment-8022579664).

Replicated metadata nodes can set `MATRIXOBJECT_META_WIDE_RESPONDERS=true`
before startup to allow up to four request responders per I/O loop. The
default two I/O threads can then run eight responders per metadata node.
The existing responder budget still reduces the per-loop count as the number
of I/O threads grows. The setting defaults to off.

The hosted responder comparison enabled replica handoff and deferred
completion in both arms. It used the same 12-executor pressure profile above.
All six pairs at 16,384 objects lowered p50, p95, and device writes with four
responders per loop. [Hosted comparison](https://github.com/matrixarkai/MatrixObject/actions/runs/51521665508).

| Paired comparison | Qualified pairs | Median p50 change | Median p95 change | Median device-write change |
| --- | ---: | ---: | ---: | ---: |
| Two to four responders per loop, 16,384 starting objects | 6 | −4.20 ms | −6.34 ms | −12.19% |
| Four responders per loop, 128 to 16,384 starting objects | 6 | +0.78 ms | +0.12 ms | +0.16% |

The wider pool reduced responder queue p50 by 1.09 ms and p95 by 2.98 ms
at 16,384 objects. The local comparison at the same corpus size lowered
median p95 by 5.27 ms and median device writes by 1.04%, with p95 rising in
two of five matched pairs. [Local comparison](https://github.com/matrixarkai/MatrixObject/issues/1086#issuecomment-8023512676).

## Combined replica and metadata publication settings

A [hosted comparison](https://github.com/matrixarkai/MatrixObject/actions/runs/51585378076)
tested standard ext4 with the default responder and handoff settings against
ext4 fast commit with pipelined replica handoff and wider metadata responders.
Both profiles used 12 replica executors, eight publishers, two metadata I/O
threads, deferred completion, the server-default metadata checkpoint interval,
and drained restores. Four background workers targeted 200 syncs/s.

| Paired comparison | Matched pairs | Median p50 change | Median p95 change | Median device-write change |
| --- | ---: | ---: | ---: | ---: |
| Standard to combined profile at 128 objects | 5 | −2.250 ms | −4.702 ms | −33.115% |
| Standard to combined profile at 16,384 objects | 6 | −3.002 ms | −5.297 ms | −36.823% |
| Combined profile from 128 to 16,384 objects | 5 | +0.255 ms | −0.099 ms | +0.845% |

At 16,384 objects, all six pairs improved p50, p95, and device writes.
Client allocations held at 46,842 calls per 512 publications in all 24
windows. The hosted scale changes were comparable in magnitude to those in an
[identical-settings control](https://github.com/matrixarkai/MatrixObject/actions/runs/51576986333).
In the [WSL comparison](https://github.com/matrixarkai/MatrixObject/issues/1086#issuecomment-8032507024),
which used the fixture checkpoint interval, the combined profile reduced
device writes in all six large-corpus pairs, while p50 and p95 rose in
all three matched scale pairs. Flat latency across environments remains unverified.

## Warm publication latency across catalog sizes

The optimized metaserver at commit `c0df2cb6` ran against fresh clusters at
three catalog sizes in both orders. Each cluster used three metadata voters,
three memory-backed storage replicas, and the same tenant admission limits.
Under saturated load, eight competing writers ran alongside the foreground
client. Each window warmed up for 64 iterations before timing 256
foreground 4 KiB publications. Every run verified the final payload.

| Run order | Objects | Saturated publish p95 | Saturated publish p99 |
| --- | ---: | ---: | ---: |
| Ascending | 128 | 8.056 ms | 8.971 ms |
| Ascending | 16,384 | 8.122 ms | 8.957 ms |
| Ascending | 32,768 | 7.586 ms | 8.275 ms |
| Descending | 128 | 7.020 ms | 7.624 ms |
| Descending | 16,384 | 7.354 ms | 7.723 ms |
| Descending | 32,768 | 7.927 ms | 9.422 ms |

At 16,384 objects, saturated p95 stayed within 5% of the 128-object
measurement in both orders. At 32,768 objects it fell by 5.8% in the
ascending order and rose by 12.9% in the descending order. Saturated p99 at
32,768 objects moved by −7.7% and +23.6%, respectively. These results leave
latency at 32,768 objects sensitive to run order. With normal checkpoint
cadence and tracing enabled, all six runs recorded zero checkpoint phases.
The memory-backed workload leaves durable-storage latency and latency
during checkpoint work open.
