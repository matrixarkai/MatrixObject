# Cluster-backed S3 gateway

`object_server` serves the replicated object plane: a metadata quorum plus chunk groups running as
separate processes, reached through the cluster SDK (`RemoteMetaClient::write_object`,
`append_object`, `read_object`, `read_object_range`, `delete_object`, `list_manifests`).
Configure `MATRIXOBJECT_CLUSTER_META` for one metadata group, or
`MATRIXOBJECT_CLUSTER_SHARD_MAP` for independent groups. The process refuses to start without either,
and refuses to accept both.

This door answers the S3 verbs a shared-log client needs, and the rest of what an S3 client
commonly uses (copy, multipart, batch delete, conditional requests, delimiter listings). Every
verb it does not serve is answered with an S3 `NotImplemented` error, so a client that probes can
fall back and nothing returns a plausible-looking wrong answer.

## Independent metadata groups

A single bucket can distribute its names over independent groups without enlarging any group's
catalog image. Set `MATRIXOBJECT_CLUSTER_SHARD_MAP` to a UTF-8 map file, at most 256 KiB:

```text
slots 4096
shard a 0-2047 127.0.0.1:25100,127.0.0.1:25101,127.0.0.1:25102
shard b 2048-4095 127.0.0.1:25200,127.0.0.1:25201,127.0.0.1:25202
bucket corpus key
```

```sh
export MATRIXOBJECT_CLUSTER_SHARD_MAP="$HOME/config/object-shards.txt"
export MATRIXOBJECT_CLUSTER_META_GROUP=1
export MATRIXOBJECT_BUCKET=corpus
object_server
```

Each shard is a separate metadata quorum with its own chunk groups and durable storage. Metadata
endpoints cannot be repeated between shards. Startup also refuses a data endpoint advertised by
more than one group. Operators must keep those ownership domains disjoint, including when changing
node rosters: independent reclaimers must never manage the same chunk storage. Raft group identifiers
may be the same in different processes; `MATRIXOBJECT_CLUSTER_META_GROUP` applies to each quorum.
The gateway reaches every group before listening and runs reclaim, erasure repair and configured
roster heartbeats for every group.

The map uses the existing stable hash and slot rules in `net::shard_router`. Its slot count, routing
modes, endpoints and ownership must remain immutable while data exists. The process reads it once;
changing a map is not an online migration protocol. There are at most 64 groups. Buckets default to
whole-bucket routing; `bucket corpus key` distributes the names of `corpus` across its groups.
Bucket records and other reserved objects also follow the same deterministic routing.

For a key-routed bucket, LIST requests merge ordered manifest pages from every group. Only the
smallest requested page is retained, plus the current group's page: scratch space is bounded by
two pages of at most 32 summaries, independent of the number of resident objects. An exclusive key
cursor resumes the same merge. Tombstones remain in these internal pages and the existing S3 layer
filters them, applies prefixes and delimiters, and returns continuation tokens. A failed or invalid
group reply fails the entire listing; it never becomes a successful partial namespace. This is not
a snapshot across concurrent writes in different groups.

Each group retains its 100,000-name and encoded-image bounds, including tombstones and reserved
records. Distribution can increase total capacity, but a skewed key set can still fill one group.
No catalog limit or binary protobuf outcome format changes in this mode. Chunk metadata still names
its ordinary page/block data, and Star write acknowledgement thresholds are unchanged.

Retained-version aliases may share extents only inside one group. An alias whose source and target
hash to different groups is refused before publication, because separate reclaimers cannot track
shared ownership. Consequently versioning on key-routed buckets is not fully supported yet.
Ordinary copies read and write bytes through the existing chunk plane rather than creating an
unsafe cross-group alias. Whole-bucket routing preserves the single-group versioning path.

## Writing through the loss of a chunk server

A standalone (Star) group acknowledges a write only when all three members do, so it takes new
placement only while all three are healthy. With one group, losing a chunk server leaves reads
working and refuses new writes. With two or more groups, new writes and appends are placed in a
group that is still complete once the metadata server has expired the lost member
(`MATRIXOBJECT_METASERVER_HEARTBEAT_TTL_MS`, 15 seconds by default); until then a write that picks
the group with the lost member fails and can be retried. `examples/star_catalog` writes any number
of groups.

## Verbs served

| S3 request | SDK call |
|---|---|
| `PUT /{b}/{k}` | `read_manifest` for the expected generation, then `write_object` |
| `PUT /{b}/{k}` + `x-amz-write-offset-bytes: N` | offset check against the manifest length, then `append_object` (first append: `write_object` with no expected manifest) |
| `GET /{b}/{k}` | `read_object` |
| `GET /{b}/{k}` + `Range: bytes=a-b` | `read_object_range` straight away; clamping, open-ended and suffix ranges read the manifest first |
| `HEAD /{b}/{k}` | `read_manifest`; length in `x-amz-object-size` |
| `DELETE /{b}/{k}` | `delete_object` (tombstone generation); absent key answers 204 |
| `GET /{b}?list-type=2` (`prefix`, `start-after`, `continuation-token`, `max-keys`, `delimiter`) | `list_manifests` pages of 32, tombstones skipped; a `delimiter` folds keys into `CommonPrefixes` and counts each prefix toward `max-keys` |
| `PUT /{b}/{k}` + `If-Match` | the object must exist and be that version (etag `"gen-N"`, or `*`), else 412 |
| `GET`/`HEAD /{b}/{k}` + `If-None-Match` / `If-Match` | decided from the manifest's etag before any data is read: 304 / 412 |
| `PUT /{b}/{k}` + `x-amz-copy-source` | `copy_object_atomic` on the SDK plane: the destination names the source's extents, no data moves; the destination's generation is the compare-and-swap |
| `POST /{b}?delete` | one `delete_object` per key; an absent key is reported deleted |
| `POST /{b}/{k}?uploads`, `PUT ?partNumber=&uploadId=`, `POST ?uploadId=`, `DELETE ?uploadId=`, `GET ?uploadId=`, `GET /{b}?uploads` | multipart, below |
| `GET /` | the buckets that have a record, in order |
| `DELETE /{b}` | 409 `BucketNotEmpty` while any live object remains, else 204 and the bucket's record is removed |
| `GET /{b}?acl`, `GET /{b}/{k}?acl`, `GET /{b}/{k}?tagging` | fixed answers: private to the owner, no tags |
| `PUT /{b}`, `HEAD /{b}` | create and read the bucket's record; a request to a bucket with no record is refused with `NoSuchBucket` |
| `GET /{b}?location` | answered without a cluster call |
| `GET /healthz` | one `list_manifests` call |

Buckets that are created and configured, object attributes (content type, metadata, tags), object lock, quotas,
CORS, lifecycle rules, versioning (`versionId`, `versions`) and the change feed are described in
[gateway-buckets-and-object-features.md](gateway-buckets-and-object-features.md). Refused with `NotImplemented`: ACL changes,
`UploadPartCopy`, the bucket policy as an access rule (it is stored and read back, not evaluated). `If-None-Match: *`
on a PUT is honoured.

### Multipart uploads

An upload in progress is a set of ordinary objects under the reserved prefix `.multipart/`: a
record `.multipart/<id>/meta` (the target key and the time it began) and one object
`.multipart/<id>/<part number>` per part. Keys under the prefix are not served as objects and are
not listed. `CompleteMultipartUpload` validates the claimed parts as S3 does (ascending, each
named once, each etag the part the upload holds: `InvalidPartOrder`, `InvalidPart`), reads them,
and publishes ONE object under the target key, so the target appears whole or not at all, then
removes the parts and the record. Abort removes them. The assembled object is built in memory and
is bounded by the gateway's whole-object limit (`MATRIXOBJECT_MAX_BODY_BYTES`); a larger
completion is refused with 400 and the upload stays usable. A part's etag is its object's
generation, so uploading a part again replaces it and invalidates the old etag. Parts that could
not be removed after a completion are invisible and are removed by a later abort.

## What the retired embedded door answered, and where each is tested now

The embedded store had its own HTTP door. The cluster gateway answers the same S3 requests over chunk objects.
Each row says what happens now and which test proves it against real metadata and chunk processes (the same
scenarios also run against a fake plane in the gateway's unit tests, so a plane cannot change a verb's meaning).

| request | now | tested end to end by |
|---|---|---|
| `PUT`, `GET`, `HEAD`, `DELETE` of an object | served | `a_chunk_object_round_trips_through_a_star_quorum_and_a_wrong_digest_fails_its_read` (Star), `chunk_objects_over_raft_groups_survive_leader_loss_races_appends_and_total_restart` (Raft, through the client) |
| append (`x-amz-write-offset-bytes`) and its attempt-id resolve | served | the same Star test (append, wrong offset, resolve landed / ambiguous / absent, fence, retry lands once) |
| append through the loss of one data node | served by `append_chunk_object_with_failover` | `a_chunk_write_and_append_switch_groups_when_a_member_of_the_chosen_group_stops` |
| `Range` (closed, open-ended, suffix) | served | `the_s3_door_over_chunk_objects_serves_listing_conditions_copy_batch_multipart_and_ranges` |
| `ListObjectsV2` with prefix, delimiter, paging | served | the same test |
| `If-Match`, `If-None-Match` on writes and reads | served | the same test |
| copy (`x-amz-copy-source`) | served: the bytes are copied and the copy does not follow the source | the same test |
| `POST ?delete` (batch delete), `DELETE` of a bucket (409 while objects remain) | served | the same test |
| multipart upload (create, part, list, complete, abort) | served | the same test |
| `GET /healthz` | served | the same test |
| buckets (create, head, list, delete) and their configuration: versioning, tags, CORS, policy, lifecycle, object lock, quota, change feed | served: a bucket is a replicated record | `the_s3_door_over_chunk_objects_creates_configures_lists_and_deletes_buckets`, `bucket_configuration_is_stored_read_back_and_removed` |
| object content type, metadata, tags; retention and legal hold; object lock enforcement | served: attributes are fields of the manifest | `an_object_carries_its_content_type_metadata_and_tags_until_it_is_overwritten`, `a_retention_or_legal_hold_refuses_overwrite_and_delete_and_only_governance_can_be_bypassed`, `the_s3_door_over_chunk_objects_keeps_attributes_locks_versions_quotas_and_a_change_feed` (real processes) |
| versioning: `versionId`, `?versions`, delete markers | served: a replaced manifest is kept under a hidden key that names the same pages | `versioning_keeps_what_an_overwrite_or_a_delete_replaces_and_serves_each_version` and the real-process test above |
| quotas | served: soft across gateways, see the feature guide | `a_quota_refuses_the_write_that_would_pass_it_and_counts_an_overwrite_once` |
| CORS rules and preflight | served | `cors_rules_answer_a_preflight_and_dress_a_cross_origin_response` |
| lifecycle (expiration, noncurrent expiration, abandoned uploads) | served by a timed pass in the door | `a_lifecycle_pass_expires_old_objects_under_the_prefix_and_leaves_locked_ones`, `a_noncurrent_expiration_removes_old_versions_and_an_expiration_leaves_a_marker` |
| change feed | served: opt-in per bucket, at most once per mutation | `a_bucket_that_opts_in_keeps_an_ordered_change_feed_read_by_cursor_and_trimmed_by_the_consumer` |

The Raft and Star group modes both carry chunk objects; the Star tests run against real chunk servers, the Raft test
against a Raft group of three voters per group. The features above run through the same chunk plane in both modes.
Their real-process test runs on a Star group; a Raft-group run of the feature test is not written yet.

## Mapping

* Bucket and key are passed to the SDK unchanged, so the same names work through either door.
  The SDK validates them (`validate_bucket`, `validate_key`); a refusal is `InvalidArgument`.
* An object is a manifest of immutable page extents published by compare-and-swap on its
  generation. Delete publishes a tombstone generation; the key can be written again on top
  of it.
* An append is an offset condition plus a CAS. The gateway reads the manifest (or uses a small
  per-key cache), refuses with 412 when the offset is not the end, and otherwise calls
  `append_object` with that manifest as `expected`. If another writer got in first the SDK
  refuses with a precondition error, the gateway drops its cached manifest, re-reads and
  re-evaluates: the offset now either still matches (retry) or no longer does (412, which the
  client answers by re-reading the length). The `x-amz-object-size` in the reply is the length
  the published manifest reports, so a receipt always says where the bytes landed.
* Concurrent appends to one object are serialised by the client, not hidden by the gateway. A writer
  that loses the race is refused with 412 and told the object's new length, and retries at it. The
  gateway never turns that refusal into a success because bytes equal to the append's are present: two
  writers appending identical bytes at one offset leave one copy, and only the attempt's own extents
  (its attempt id) say that it landed.
* An unconfirmed publication is not retried and not reported as success: it answers 503 with
  the SDK's own words.
* Listing walks the bucket's manifest catalog in key order from the beginning (the SDK takes
  an exclusive `after` key, not a prefix), skips tombstones, and stops at the first key past the
  prefix. A bucket with very many tombstones before the prefix therefore costs pages.

## Limits that surface as errors

* An object holds at most 4096 extents. Every append adds at least one extent, so a log made
  of small appends stops at about 4096 appends. The gateway checks this before writing any
  page and answers `400 InvalidRequest` naming the extent count; it does not work around it.
* A catalog holds at most 100,000 objects and a manifest at most 1 MiB.
* Whole-object GET reads the entire object into the gateway before answering.
* The gateway is unauthenticated: anything that can reach its port can read, overwrite and delete.

## Running it for real

* **Tests.** `tests/node_regime/cluster_gateway_processes.rs` starts three metadata voters,
  three chunk servers and the gateway as separate processes and drives every served verb over
  HTTP, then kills the metadata leader and checks that writes, appends and reads continue.
  Run it with
  `cargo test --features metadata-consensus --test network_metadata_consensus cluster_gateway_processes`.
* **Transport security.** The gateway reaches the metadata and chunk servers over mutual TLS
  when `MATRIXOBJECT_CLIENT_TLS_CA_CERT`, `MATRIXOBJECT_CLIENT_TLS_CERT` and
  `MATRIXOBJECT_CLIENT_TLS_KEY` are set (built with the `api-tls` feature). Its own listener is
  plaintext and unauthenticated: bind it to loopback or put it behind something that protects
  the network.
* **Startup.** It refuses to bind until a metadata endpoint answers, and prints
  `object_server listening on ADDR pid=PID ... backend=cluster` once it is serving.
  `GET /healthz` makes one metadata call, so it reports the cluster and not just the listener.
* **Not yet covered.** Data-node failure through the gateway, a metadata checkpoint setting,
  request authentication, and streaming of large whole-object reads.

## Reclaiming the pages no manifest names

A door stores objects as chunk manifests, and the pages of a
deleted object, of an overwritten generation and of a writer that died before publishing are named by no
manifest. The door runs a sweep that frees them, in a thread of its own process, with no setting needed:

| variable | default | meaning |
|---|---|---|
| `MATRIXOBJECT_RECLAIM_GRACE_MS` | `3600000` | a page must stay unnamed this long before it is freed; 60000 to 604800000. Keep it longer than a write takes from its first page to its publication |
| `MATRIXOBJECT_RECLAIM_INTERVAL_MS` | a quarter of the grace | time between rounds, 1000 up to the grace |

The sweep always runs. A value that is out of range or not a number is refused, never replaced by the default.

Known limits:

* **N doors make N scans.** No door is elected to sweep. Every door that runs one reads the page inventory of
  every group and the whole chunk catalog each round. That is safe, because a discard is conditional on the
  page still having its first-write sequence and the catalog is read again just before each one, but it is
  repeated work. Electing one sweeper is a follow-up.
* **A restart delays freeing, never advances it.** What a sweeper has seen is in memory, so a restarted door
  starts every grace clock again.
* **Data directories from earlier builds are not supported.** This build stores and reads chunk objects
  only, and there is no migration. The metadata plane refuses to load a catalog image or an outcome written in
  an earlier format, by name, so the sweep's live set (the chunk catalog) is the whole set of named pages.
* **The digest check is integrity, not access control.** A manifest that names a page keeps it alive;
  publishing assumes trusted cluster clients.

## Concurrency

The SDK client takes `&mut self`, so the gateway keeps a small pool of metadata connections and
lends one to each request. Accept threads serve one connection at a time, so `MATRIXOBJECT_THREADS` bounds concurrent clients.

## Appends that may have landed: attempt ids

An append whose reply was lost (a timeout, a reset, a consensus deadline, a killed gateway) may or may not be in the
object. The gateway answers "did my append land?" by the attempt, never by the bytes: two writers that append identical
bytes at one offset leave one copy, and a byte comparison would tell both that theirs landed.

* An append may carry `x-amz-attempt-id`, 32 hex characters (16 random bytes) chosen by the client once per attempt and
  reused on every retry of that attempt. The gateway echoes it. A malformed id is a 400.
* Every attempt allocates its own pages, so the extents it publishes are its identity: the committed manifest holds
  them if and only if the attempt landed, even if later appends followed. When an append's outcome is unknown, the
  gateway checks that identity; it answers 200 only when the attempt's extents are in the manifest.
* `POST /bucket/key?append-resolve&attempt=<id>&offset=O&length=N[&sha256=<hex>]` settles an attempt later and answers
  `landed`, `absent` or `ambiguous` in `x-append-resolution`. `absent` is returned only after the attempt is fenced: the
  object is published again unchanged at the next generation, so a late copy of the attempt is refused, and the client
  may retry it as a new append. `ambiguous` means bytes equal to the append's are at that range but this gateway cannot
  prove they are this attempt's (it never saw the attempt, for instance after a restart); it is never reported as
  `landed`. The `attempt` parameter is required; `sha256` is optional evidence about the bytes.
* An append with an unknown outcome that the gateway cannot decide is a 409 `AppendAmbiguous` with
  `x-amz-append-state: ambiguous` and `x-amz-object-size`. The client decides from its own record of the length it last
  acknowledged: a client that is the object's only writer can, because the length then proves the bytes are its own.
* The gateway remembers the last 4096 attempts. After a restart it remembers none, so an attempt it served before is
  `ambiguous` or `absent` afterwards, never `landed`.
