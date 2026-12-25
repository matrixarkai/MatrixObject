# Erasure-coded stripes across Star members

A replicated page costs three copies: the payload floor is 3.0000x of logical bytes. An
erasure-coded page costs `(data + redundancy) / data`: with three members, two data units and one
XOR redundancy unit per stripe group, **1.5x**, and it survives the loss of any one member.

This page says what exists, how the client works, and what is deliberately not done yet.

## What exists

| Part | State |
|---|---|
| Layout arithmetic, XOR redundancy unit, one-unit rebuild (`EcStripeLayout`, `reconstruct_stripe_unit`) | In the tree |
| Striped write and read inside one process (`MatrixChunkService`) | In the tree. Its replicas share an address space; no member in another process sees a unit |
| Client-side encode and decode over chunk server processes (`cluster::StripedReplicaSet`) | **In the tree with this page** |
| Degraded read (a member down, restarted empty, or short) | With this page |
| Repair of a member from the others | With this page |
| Manifest marker for an erasure-coded extent | Not done. Designed below |
| Capability bit for that marker | Not defined, not raised. A deliberate decision |
| Wiring into the object write and read path | Not done |
| Per-stripe version that closes the torn-write window | Not done |

Two things that look related are not:

- `chunk_ec_parity_from_data` is a per-page XOR sidecar kept on the SAME member as the page. It is
  redundancy inside one copy, and `LOCAL_RECOVERY=peers` drops it. It does nothing for a page whose
  bytes are spread over members.
- `RemoteReplicaSet::repair_chunk` copies a quorum-agreed whole page over the members that differ.
  On a striped page every member differs by design, so it cannot be used. `StripedReplicaSet::repair`
  is the striped equivalent.

## Addressing

Every member holds exactly one unit of every stripe group, so member `r` stores group `g`'s unit at
its own page offset `g * unit_bytes`. A member's page is dense: one unit per group, no holes. Which
unit of the group a member holds rotates with `g`, so the redundancy unit is not always on the same
member and no member carries every write.

A partly written last group stores only the bytes written: the redundancy unit of a group is as long
as the group's first data unit, and bytes past the end of a short unit are zero.

## The client

`StripedReplicaSet` holds one connection per member and no quorum.

- **The caller owns the logical length.** Members do not know a page is striped, and a short unit is
  indistinguishable from a lost one, so every call carries the page's length, which the object
  manifest owns. A member that returns fewer bytes than that length implies, or `NotFound`, or an
  error, has lost that unit.
- **`write(page, offset, data, old_len)`** overwrites or appends and never leaves a hole. Every
  member must be reachable; otherwise it is refused before anything is sent, because a write
  acknowledged by fewer members would spend the one loss the layout tolerates. Old data units are
  read only for a group the write does not entirely cover. The new redundancy unit is recomputed from
  the group's data units, and each member gets one contiguous write for the whole span of groups.
- **`read(page, offset, len, logical_len)`** fetches the data units and touches redundancy only when a
  unit is lost. The lost unit is rebuilt and counted (`reconstructed_units`). Two lost units in one
  group are `Corruption`, never invented bytes.
- **`repair(page, member, logical_len)`** excludes the member from the decode, rebuilds every unit it
  should hold from the others (data units from the rest of the group, redundancy units by recomputing
  from the data) and overwrites its page in bounded batches. The member may be new, restarted empty or
  stale: its old content is never consulted.

Cost of an append is bounded by the groups the write touches, not by how many objects exist.
`measure_append_latency_by_corpus_size` in `tests/striped_pages_across_members.rs` measures it.

## Limits, stated

- **A torn write.** Within a group, data is written before redundancy. A writer that dies between
  leaves that group's redundancy stale until the same write is repeated (a repeat is idempotent, since
  it recomputes the group from its data units). Reads that lose no unit never read redundancy and are
  unaffected, but a degraded read of that group in that window would rebuild wrong bytes. Closing it
  needs a per-stripe version on the members.
- **Silent corruption** on a member that still answers is not detected by XOR. The object's page
  digest in its manifest is what catches it; the read path above this client verifies it.
- **One redundancy unit only.** Two lost members lose data; the client says so.
- **Writes need every member.** There is no degraded write.
- **Pages only grow** through this client: no truncate, no write past the end.

## Manifest marker and capability (designed, not built)

A paged extent is valid today only with `flags == CHUNK_FLAG_SEALED`, and every existing reader
refuses any other flag. So an erasure-coded extent needs a new flag (`CHUNK_FLAG_ERASURE_CODED`)
plus the layout carried on the extent (data units, unit bytes; one redundancy unit), and a new
cluster feature bit that metadata admission checks before it will publish a flagged manifest. The bit
must not be added to the supported set, or raised, until the cluster's owner decides to: raising a
feature cannot be undone. The existing bits `1 << 2`, `1 << 4` and `1 << 5` are not touched.

## Operating it

Nothing in a running cluster uses this client yet. It is a library type for a writer that talks to the
members of one Star directly; a cluster is unchanged.
