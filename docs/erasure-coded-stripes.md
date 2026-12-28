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
| Manifest marker for an erasure-coded extent (`CHUNK_FLAG_ERASURE_CODED`, stripe unit in the flags) | In the tree. See "Manifest marker and capability" |
| Capability bit for that marker (`FEATURE_ERASURE_STRIPES`, `1 << 20`) | In the tree, raised by the metadata leader by default |
| Object read path (`read_chunk_object_range`, `verify_chunk_object_range`) through `StripedReplicaSet`, degraded reads included | In the tree |
| New-object write through `StripedReplicaSet` (opt in with `ObjectWriteOptions::erasure_unit_bytes`) | In the tree. Not the default yet |
| Range overwrite of an erasure-coded object | In the tree |
| Append to an erasure-coded object | In the tree |
| Per-stripe version that closes the torn-write window | In the tree: every unit carries the version of the write that stored it |
| Background repair of a member that restarted empty or missed a page | In the tree: the door runs it (`MATRIXOBJECT_EC_REPAIR_INTERVAL_MS`, `MATRIXOBJECT_EC_REPAIR_PAGES_PER_ROUND`) |

Two things that look related are not:

- `chunk_ec_parity_from_data` is a per-page XOR sidecar kept on the SAME member as the page. It is
  redundancy inside one copy, and `LOCAL_RECOVERY=peers` drops it. It does nothing for a page whose
  bytes are spread over members.
- `RemoteReplicaSet::repair_chunk` copies a quorum-agreed whole page over the members that differ.
  On a striped page every member differs by design, so it cannot be used. `StripedReplicaSet::repair`
  is the striped equivalent.

## Addressing

Every member holds exactly one unit of every stripe group, so member `r` stores group `g`'s unit at
its own page offset `g * (unit_bytes + 8)`. A member's page is dense: one slot per group, no holes.
A slot is an 8-byte little-endian version followed by the unit, stored in one member call. Which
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

- **A torn write.** Within a group, data is written before redundancy, and every unit carries the
  version of the write that stored it (one version per write call, later than any version the write
  read). A writer that dies in between leaves units of a group at two versions. A read never mixes
  them: if two of the three units share a version, those are the group's state and the third is
  rebuilt from them (the old write if the writer died after one unit, the new write if it died after
  two); if no two agree, as when a data member is down and the redundancy unit is older, the read is
  refused with an error. A repeat of the interrupted write is idempotent and brings the group to one
  version. A read whose data units agree does not read redundancy, so a stale redundancy unit is only
  noticed by a read that needs it. The background repair compares page lengths and does not find it.
- **Silent corruption** on a member that still answers is not detected by XOR. The object's page
  digest in its manifest is what catches it; the read path above this client verifies it.
- **One redundancy unit only.** Two lost members lose data; the client says so.
- **Writes need every member.** There is no degraded write.
- **Pages only grow** through this client: no truncate, no write past the end.

## Manifest marker and capability

A paged extent used to be valid only with `flags == CHUNK_FLAG_SEALED`. It may now also carry
`CHUNK_FLAG_ERASURE_CODED` (8), which says the extent's pages are not copied to every member of its
group: each member holds a different unit of every stripe group, two data units and one XOR
redundancy unit. Everything else about the extent is the logical page's: `length`, `chunk_offset`
and the digest are those of the page, as for a replicated extent.

- **The layout is in the flags.** Bits 8 to 15 hold the base-2 logarithm of the stripe unit (9 to 19,
  that is 512 B to 512 KiB); `erasure_flags(unit_bytes)` builds the flags and
  `ChunkExtent::erasure_unit_bytes()` reads them back. The group is always three members, two data
  units and one redundancy unit, so nothing else needs recording. A flag without a valid unit, a unit
  without the flag, an extent that is not sealed, and a log extent with the flag are all refused.
- **A page holds a whole number of stripe groups.** `page_bytes` must be a multiple of
  `2 * unit_bytes`, so no group straddles two pages.
- **Admission.** A publication that names an erasure-coded extent is refused when it is decided, on
  the leader, unless the group has raised `FEATURE_ERASURE_STRIPES` (`1 << 20`). An entry already
  committed is applied whatever the bit says, so a restart replays what the group committed.
- **Raising the bit.** Nothing in the metadata group raised a feature bit by itself before; an
  operator declared and raised each one. This is a default-raise mechanism scoped to this one bit.
  The leader declares the bit for itself (adding it to what it had declared) and, once every journal
  reader (voters, outgoing voters, learners, incoming learners) has declared it, proposes the
  ordinary raise through the log. A follower cannot propose, so it declares through the metadata API,
  and it finds the other voters' API addresses in the peer list it already has:
  `MATRIXOBJECT_METASERVER_RAFT_PEERS=1@raft1@api1,2@raft2@api2,3@raft3@api3`. A peer list written
  the old way (`id@raft_address`, no API address) still works, but then a voter declares only while
  it leads, so a group whose leader never changes would not raise the bit until the operator declares
  for the others. The API address rides in the peer list because the Raft peer wire is a separate
  protocol that carries no client frames and has no way to forward a proposal to the leader.
  `MATRIXOBJECT_METASERVER_ERASURE_AUTO_RAISE=0` leaves the bit to an operator. The state machine is
  unchanged: it still refuses a raise that names a reader that has not declared, and a voter or
  learner that has not declared a raised bit cannot join.
- **Bits `1 << 2`, `1 << 4` and `1 << 5` are not touched.** This mechanism never raises them.
- **Reading.** An object read or integrity check fetches each page of an erasure-coded extent from the
  three members of the extent's group through `StripedReplicaSet` (the group must be a fixed
  three-member group) and checks the pages against the manifest's digests like any other extent. A
  member that is down is rebuilt from the other two; two down is an error, never other bytes. Each
  read connects to the members for that extent; connections are not cached yet.
- **Writing a new object.** `ObjectWriteOptions::erasure_unit_bytes = Some(unit)` makes a whole-object
  write store every page as stripe units across the three members of a fixed three-member group
  (`page_bytes` a multiple of twice the unit), flag the extents erasure-coded, and publish. The
  publication is refused unless the group has raised `FEATURE_ERASURE_STRIPES`. The default is `None`
  (copies); nothing turns erasure coding on by itself yet. A striped page write reaches all three
  members before the publication. A writer that dies between the data units and the redundancy unit
  leaves a group at two versions, which reads handle as described under the torn write above.
- **Overwriting a range.** An overwrite rewrites the extents it touches whole, onto fresh pages, and
  publishes the new stripe map one generation later; untouched extents are reused as they are. The
  rewritten extents keep the coding of the ones they replace, whatever `erasure_unit_bytes` says,
  except that naming a different coding is refused, as is a range that spans extents of different
  coding. The bytes around the range are read back (rebuilding a down member if need be) and rewritten
  with it. The replaced pages are not freed by this change.
- **Freeing pages.** The pages an overwrite replaces and the pages of a deleted object are freed by the
  ordinary reclaim sweep, on all three members. A page whose members hold different bytes by design has
  no quorum head to discard against, so the sweep discards each member's first-write copy on its own;
  a member that cannot be reached makes the sweep report an error for that page and try again later.
- **Appending.** An append writes new extents after the last one, onto fresh pages, and publishes
  them one generation later; the extents already there are reused. The new extents keep the coding of
  the object (the stripe unit its extents share, or copies). Naming a different coding in
  `erasure_unit_bytes` is refused, and so is an object whose extents differ in coding.

## Operating it

Erasure coding is opt-in per write (`ObjectWriteOptions::erasure_unit_bytes`); a cluster that never
asks for it is unchanged.

**Repair needs no call.** Every `object_server` runs an erasure repair loop beside its reclaim loop.
A round walks the catalog's listing from where the last round stopped, reads the manifests of at most
`MATRIXOBJECT_EC_REPAIR_OBJECTS_PER_ROUND` objects (default 512, 1 to 65536), stops reading further
objects once `MATRIXOBJECT_EC_REPAIR_PAGES_PER_ROUND` erasure-coded pages are found (default 256,
1 to 65536), and rebuilds the unit of a member whose copy is not the length it must be: a member that
restarted empty or missed the page. At the end of the listing the next round starts again at the
beginning. The round repeats every
`MATRIXOBJECT_EC_REPAIR_INTERVAL_MS` (default 300000, 1000 to 86400000). A value out of range stops
the door at startup. The rules it keeps:

- One member of a page is rebuilt at a time. A page with two members behind has nothing to rebuild
  from and is reported as skipped.
- Only pages a live manifest names are touched, and the object's manifest is read again just before a
  rebuild, so the pages of an object deleted or replaced meanwhile are left alone.
- A member that cannot be reached is not repaired: the page is skipped and tried in the next round.
- The check is the page's length on each member, one head request per member. It does not find a
  stale redundancy unit or flipped bytes inside a member; those need a scrub that reads the units,
  which does not exist yet.
- A round reads a bounded number of manifests, so its cost to the metadata plane does not grow with
  the catalog; the time to visit every object does: `objects / objects_per_round` intervals. At the
  defaults a catalog of 99,000 objects is covered in about 194 rounds, which is about 16 hours.
