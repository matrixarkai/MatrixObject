// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Objects written erasure-coded across the three members of their group: a new object, then range
//! overwrites of it, and appends to it. Each is published with the erasure-stripe bit raised, read
//! whole, read with a member down, and read after every member restarts.
use super::*;
use matrixobjectstore_rs::cluster::{
    ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity, ObjectWriteOptions, ReplicaClientOptions,
};
use matrixobjectstore_rs::ObjectError;

const UNIT: usize = 1024;
const PAGE: usize = 4096;

fn bytes(length: usize, salt: usize) -> Vec<u8> {
    (0..length).map(|index| (index * 31 + salt) as u8).collect()
}

/// A metadata group with the erasure-stripe bit raised and three chunk servers forming one group.
struct Cluster {
    metadata: Group,
    endpoints: Vec<String>,
    journals: Vec<std::path::PathBuf>,
    chunks: Vec<Option<NodeProcess>>,
    client: RemoteMetaClient,
    replica: ReplicaClientOptions,
}

impl Cluster {
    fn new() -> Self {
        Self::sized(4096, 1 << 28)
    }

    /// A cluster whose chunk group admits `max_pages` pages and `capacity_bytes` bytes.
    fn sized(max_pages: u64, capacity_bytes: u64) -> Self {
        // the leader raises the bit by itself once every voter declares it
        ERASURE_AUTO_RAISE.with(|flag| flag.set(1));
        let reservations: Vec<_> = (0..3).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect();
        let endpoints: Vec<String> =
            reservations.iter().map(|listener| listener.local_addr().unwrap().to_string()).collect();
        let members: Vec<String> = (1..=3).map(|id| format!("stripe-{id}")).collect();
        let catalog = ChunkGroupCatalog::new(vec![ChunkGroupConfig {
            placement_id: "stripe-group".into(),
            failure_domain: "rack-a".into(),
            identity: Some(ChunkGroupIdentity {
                version: 3,
                group_id: 1,
                node_id: 1,
                capacity_bytes,
                max_pages,
                voters: vec![1, 2, 3],
                peer_endpoints: Vec::new(),
                bootstrap_voters: Vec::new(),
                bootstrap_id: 0,
            }),
            api_endpoints: endpoints.clone(),
            member_ids: members.clone(),
        }])
        .unwrap();
        let metadata = Group::with_catalog(None, None, Some(catalog.to_bytes().unwrap()));
        ERASURE_AUTO_RAISE.with(|flag| flag.set(0));
        let journals: Vec<_> = (0..3).map(|index| metadata.root.join(format!("stripe-{index}.log"))).collect();
        drop(reservations);
        let mut cluster = Self {
            client: metadata.client(metadata.leader()),
            metadata,
            endpoints,
            journals,
            chunks: Vec::new(),
            replica: ReplicaClientOptions {
                read_timeout: Duration::from_secs(10),
                write_timeout: Duration::from_secs(10),
                connect_timeout: Duration::from_millis(500),
                ..Default::default()
            },
        };
        cluster.chunks = (0..3).map(|index| Some(cluster.start(index))).collect();
        for member in &members {
            cluster.client.heartbeat_placement_node(member, 0, capacity_bytes, false, true, wall_ms()).unwrap();
        }
        wait_for_bit(&cluster.metadata, 1 << 20, Duration::from_secs(40));
        cluster
    }

    fn start(&self, index: usize) -> NodeProcess {
        processes::start(
            env!("CARGO_BIN_EXE_chunkserver"),
            &[
                ("MATRIXOBJECT_REPLICA_ADDR", &self.endpoints[index]),
                ("MATRIXOBJECT_REPLICA_JOURNAL", self.journals[index].to_str().unwrap()),
            ],
        )
    }

    fn restart_all(&mut self) {
        for chunk in &mut self.chunks {
            drop(chunk.take());
        }
        for index in 0..3 {
            self.chunks[index] = Some(self.start(index));
        }
    }

    fn options(&self, unit: Option<usize>) -> ObjectWriteOptions {
        ObjectWriteOptions {
            page_bytes: PAGE,
            target_groups: 1,
            erasure_unit_bytes: unit,
            replica: self.replica.clone(),
            ..Default::default()
        }
    }

    /// The object as stored: whole, with a member down, and after every member restarts.
    fn assert_reads(&mut self, key: &str, expected: &[u8]) {
        let options = self.options(None);
        assert_eq!(self.client.read_chunk_object("chunk", key, &options).unwrap().1, expected);
        drop(self.chunks[2].take());
        assert_eq!(self.client.read_chunk_object("chunk", key, &options).unwrap().1, expected, "one member down");
        self.restart_all();
        assert_eq!(self.client.read_chunk_object("chunk", key, &options).unwrap().1, expected, "after a restart");
    }
}

#[test]
fn a_new_object_is_written_erasure_coded_published_and_read_back_degraded() {
    let mut cluster = Cluster::new();
    let coded = cluster.options(Some(UNIT));
    let stripe = 4 * PAGE as u64;
    let object = bytes(2 * PAGE + 777, 5);
    let manifest = cluster.client.write_chunk_object("chunk", "coded", None, &object, &coded, stripe).unwrap();
    assert!(manifest.has_erasure_coded_extent());
    assert!(manifest.extents.iter().all(|extent| extent.erasure_unit_bytes() == Some(UNIT as u64)));

    // the member pages are the layout's 1.5x, never three copies
    let stored: u64 = cluster
        .endpoints
        .iter()
        .map(|endpoint| {
            let mut member =
                matrixobjectstore_rs::cluster::RemoteReplicaClient::connect(endpoint, &cluster.replica).unwrap();
            let extent = &manifest.extents[0];
            let chunk = matrixobjectstore_rs::ChunkId::new(extent.volume_id, extent.chunk_id).unwrap();
            (0..4)
                .map(|page| {
                    member
                        .head_chunk(&matrixobjectstore_rs::PageId { chunk_id: chunk.clone(), page_index: page })
                        .map(|head| head.logical_length)
                        .unwrap_or(0)
                })
                .sum::<u64>()
        })
        .sum();
    assert!(stored < 2 * (object.len() as u64 + 128), "members hold {stored} bytes for {} object bytes", object.len());
    cluster.assert_reads("coded", &object);

}

#[test]
fn an_append_to_an_erasure_coded_object_keeps_its_coding_and_reads_back_degraded() {
    let mut cluster = Cluster::new();
    let coded = cluster.options(Some(UNIT));
    let copies = cluster.options(None);
    let stripe = PAGE as u64;
    let mut model = bytes(2 * PAGE + 777, 5);
    let first = cluster.client.write_chunk_object("chunk", "app", None, &model, &coded, stripe).unwrap();
    assert_eq!(first.extents.len(), 3);

    // appended with the default (no) option: the coding is the object's
    let more = bytes(5000, 8);
    let second = cluster.client.append_chunk_object(&first, &more, &copies, stripe).unwrap();
    model.extend_from_slice(&more);
    assert_eq!(second.generation, first.generation + 1);
    assert_eq!(second.length, model.len() as u64);
    assert_eq!(second.extents[..3], first.extents[..], "the extents already there are reused");
    assert!(second.extents.len() > 3);
    assert!(second.extents.iter().all(|extent| extent.erasure_unit_bytes() == Some(UNIT as u64)));

    // appended with the matching option, a few bytes: the last extent is short and still coded
    let tail = bytes(100, 2);
    let third = cluster.client.append_chunk_object(&second, &tail, &coded, stripe).unwrap();
    model.extend_from_slice(&tail);
    assert_eq!(third.length, model.len() as u64);
    assert!(third.extents.iter().all(|extent| extent.erasure_unit_bytes() == Some(UNIT as u64)));
    cluster.assert_reads("app", &model);

    // another coding is refused and the object is untouched
    let other = cluster.options(Some(2 * UNIT));
    let refused = cluster.client.append_chunk_object(&third, b"x", &other, stripe).unwrap_err();
    assert!(matches!(refused.into_error(), ObjectError::InvalidArgument(_)));

    // an object of copies is not turned into stripes by an append, and stays readable
    let plain = bytes(2 * PAGE, 4);
    let stored = cluster.client.write_chunk_object("chunk", "plain", None, &plain, &copies, stripe).unwrap();
    assert!(cluster.client.append_chunk_object(&stored, b"more", &coded, stripe).is_err());
    let kept = cluster.client.append_chunk_object(&stored, b"more", &copies, stripe).unwrap();
    assert!(!kept.has_erasure_coded_extent());
    let mut expected = plain;
    expected.extend_from_slice(b"more");
    assert_eq!(cluster.client.read_chunk_object("chunk", "plain", &copies).unwrap().1, expected);
}

#[test]
fn a_range_overwrite_of_an_erasure_coded_object_keeps_its_coding_and_reads_back_degraded() {
    let mut cluster = Cluster::new();
    let coded = cluster.options(Some(UNIT));
    let copies = cluster.options(None);
    // one extent per page, so an overwrite touches some extents and leaves the others as they were
    let mut model = bytes(3 * PAGE, 9);
    let first = cluster.client.write_chunk_object("chunk", "over", None, &model, &coded, PAGE as u64).unwrap();
    assert_eq!(first.extents.len(), 3);

    // a range inside the middle extent only
    let patch = bytes(900, 77);
    let second = cluster.client.overwrite_chunk_object_range(&first, PAGE as u64 + 100, &patch, &coded).unwrap();
    model[PAGE + 100..PAGE + 1000].copy_from_slice(&patch);
    assert_eq!(second.generation, first.generation + 1);
    assert_eq!(second.extents[0], first.extents[0], "an untouched extent is reused");
    assert_eq!(second.extents[2], first.extents[2], "an untouched extent is reused");
    assert_ne!(second.extents[1], first.extents[1]);
    assert!(second.extents.iter().all(|extent| extent.erasure_unit_bytes() == Some(UNIT as u64)));

    // a range across two extents, written with the default (no) option: the coding is the object's
    let patch = bytes(1500, 3);
    let third = cluster.client.overwrite_chunk_object_range(&second, 2 * PAGE as u64 - 700, &patch, &copies).unwrap();
    model[2 * PAGE - 700..2 * PAGE + 800].copy_from_slice(&patch);
    assert_eq!(third.generation, second.generation + 1);
    assert_eq!(third.extents[0], second.extents[0]);
    assert!(third.extents.iter().all(|extent| extent.erasure_unit_bytes() == Some(UNIT as u64)));
    cluster.assert_reads("over", &model);

    // an object of copies is not turned into stripes by an overwrite, and stays readable
    let plain = bytes(2 * PAGE, 4);
    let stored = cluster.client.write_chunk_object("chunk", "plain", None, &plain, &copies, PAGE as u64).unwrap();
    assert!(!stored.has_erasure_coded_extent());
    assert!(cluster.client.overwrite_chunk_object_range(&stored, 0, b"patch", &coded).is_err());
    let kept = cluster.client.overwrite_chunk_object_range(&stored, 0, b"patch", &copies).unwrap();
    assert!(!kept.has_erasure_coded_extent());
    let mut expected = plain;
    expected[..5].copy_from_slice(b"patch");
    assert_eq!(cluster.client.read_chunk_object("chunk", "plain", &copies).unwrap().1, expected);
}

fn sequence_on_member(endpoint: &str, page: &matrixobjectstore_rs::chunk_reclaim::PageKey, replica: &ReplicaClientOptions) -> u64 {
    let mut member = matrixobjectstore_rs::cluster::RemoteReplicaClient::connect(endpoint, replica).unwrap();
    let id = matrixobjectstore_rs::PageId {
        chunk_id: matrixobjectstore_rs::ChunkId::new(page.volume_id, page.chunk_id).unwrap(),
        page_index: page.page_index,
    };
    member.head_chunk(&id).map(|head| head.write_sequence).unwrap_or(0)
}

#[test]
fn the_pages_an_overwrite_replaces_are_reclaimed_on_all_three_members() {
    use matrixobjectstore_rs::chunk_reclaim::{live_pages_of, Candidates};
    let mut cluster = Cluster::new();
    let coded = cluster.options(Some(UNIT));
    let model = bytes(3 * PAGE, 9);
    let first = cluster.client.write_chunk_object("chunk", "swept", None, &model, &coded, PAGE as u64).unwrap();
    let before = live_pages_of([&first]);
    assert_eq!(before.len(), 3);
    let patch = bytes(900, 77);
    let second = cluster.client.overwrite_chunk_object_range(&first, PAGE as u64 + 100, &patch, &coded).unwrap();
    let after = live_pages_of([&second]);
    let replaced: Vec<_> = before.difference(&after).cloned().collect();
    assert_eq!(replaced.len(), 1, "the overwrite replaced exactly the middle extent's page");
    let page = &replaced[0];
    for endpoint in &cluster.endpoints {
        assert_eq!(sequence_on_member(endpoint, page, &cluster.replica), 1, "every member holds a unit of the replaced page, written once");
    }

    // the first sight starts the clock and frees nothing; once the grace is out the replaced page goes
    let mut candidates = Candidates::new();
    let grace = 1_000;
    let seen = cluster.client.reclaim_sweep(&mut candidates, 0, grace, &coded).unwrap();
    assert!(seen.freed.is_empty());
    let swept = cluster.client.reclaim_sweep(&mut candidates, grace, grace, &coded).unwrap();
    assert_eq!(swept.freed, replaced, "exactly the replaced page is freed: {swept:?}");

    // freed on every member, not on some: a discarded page has moved past its first write on each
    for (index, endpoint) in cluster.endpoints.iter().enumerate() {
        assert_eq!(sequence_on_member(endpoint, page, &cluster.replica), 2, "member {index} has not discarded the replaced page");
    }
    // the live pages are untouched and the object reads back, whole and with a member down
    let mut expected = model;
    expected[PAGE + 100..PAGE + 1000].copy_from_slice(&patch);
    cluster.assert_reads("swept", &expected);

    // the same for a deleted object: every page it named is discarded, on every member
    cluster.client.delete_chunk_object("chunk", "swept").unwrap();
    let live: Vec<_> = live_pages_of([&second]).into_iter().collect();
    let mut watch = Candidates::new();
    let later = 10 * grace;
    let seen = cluster.client.reclaim_sweep(&mut watch, later, grace, &coded).unwrap();
    assert!(seen.freed.is_empty());
    let swept = cluster.client.reclaim_sweep(&mut watch, later + grace, grace, &coded).unwrap();
    let mut freed = swept.freed.clone();
    freed.sort();
    assert_eq!(freed, live, "every page of the deleted object is freed: {swept:?}");
    for page in &live {
        for (index, endpoint) in cluster.endpoints.iter().enumerate() {
            assert_eq!(sequence_on_member(endpoint, page, &cluster.replica), 2, "member {index} has not discarded {page:?}");
        }
    }
    // and a later sweep has nothing left to do
    let idle = cluster.client.reclaim_sweep(&mut watch, later + 10 * grace, grace, &coded).unwrap();
    assert!(idle.freed.is_empty() && idle.unnamed_pages == 0, "{idle:?}");
}

#[test]
fn a_replicated_page_is_discarded_by_quorum_with_a_member_down_and_a_page_a_writer_is_still_filling_is_left_alone() {
    use matrixobjectstore_rs::chunk_reclaim::{live_pages_of, Candidates};
    let mut cluster = Cluster::new();
    let copies = cluster.options(None);
    let grace = 1_000;

    // A REPLICATED object (copies on all three members), deleted, with a member down at the discard.
    // The quorum discard still succeeds there, so the per-member fallback is not what runs.
    let plain = bytes(2 * PAGE, 4);
    let stored = cluster.client.write_chunk_object("chunk", "plain", None, &plain, &copies, PAGE as u64).unwrap();
    assert!(!stored.has_erasure_coded_extent());
    let pages: Vec<_> = live_pages_of([&stored]).into_iter().collect();
    assert_eq!(pages.len(), 2);
    cluster.client.delete_chunk_object("chunk", "plain").unwrap();
    let mut candidates = Candidates::new();
    cluster.client.reclaim_scan(&mut candidates, 0, grace, &copies).unwrap();
    let plan = cluster.client.reclaim_scan(&mut candidates, grace, grace, &copies).unwrap();
    assert_eq!(plan.due_pages().len(), 2);
    drop(cluster.chunks[2].take());
    let applied = cluster.client.reclaim_apply(plan).unwrap();
    assert_eq!(applied.freed.len(), 2, "{applied:?}");
    for page in &pages {
        for endpoint in &cluster.endpoints[..2] {
            assert_eq!(sequence_on_member(endpoint, page, &cluster.replica), 2, "a reachable member discarded {page:?}");
        }
    }
    cluster.chunks[2] = Some(cluster.start(2));
    // the old client still holds connections to the member that was stopped
    cluster.client = cluster.metadata.client(cluster.metadata.leader());

    // A PAGE A WRITER IS STILL FILLING: it is on two members and the writer has not reached the third.
    // The per-member fallback needs every member at its first write, so it leaves this page alone; the
    // sweep goes on to free what follows it (on main this page stopped every sweep); and the writer then
    // reaches the third member and finds all three as it left them.
    let id = matrixobjectstore_rs::PageId {
        chunk_id: matrixobjectstore_rs::ChunkId::new(1, 4242).unwrap(),
        page_index: 0,
    };
    for endpoint in &cluster.endpoints[..2] {
        let mut member =
            matrixobjectstore_rs::cluster::RemoteReplicaClient::connect(endpoint, &cluster.replica).unwrap();
        member.write_chunk(id.clone(), 0, &[7u8; 64]).unwrap();
    }
    let key = matrixobjectstore_rs::chunk_reclaim::PageKey {
        group: "stripe-group".into(),
        volume_id: 1,
        chunk_id: 4242,
        page_index: 0,
    };
    // garbage that comes after it in the sweep: a deleted object of copies
    let later = cluster
        .client
        .write_chunk_object("chunk", "later", None, &bytes(PAGE, 6), &copies, PAGE as u64)
        .unwrap();
    let later_pages: Vec<_> = live_pages_of([&later]).into_iter().collect();
    cluster.client.delete_chunk_object("chunk", "later").unwrap();
    let mut watch = Candidates::new();
    let seen = cluster.client.reclaim_sweep(&mut watch, 10 * grace, grace, &copies).unwrap();
    assert!(seen.freed.is_empty());
    let swept = cluster.client.reclaim_sweep(&mut watch, 11 * grace, grace, &copies).unwrap();
    assert_eq!(swept.freed, later_pages, "the sweep is not stopped by the unfinished page: {swept:?}");
    assert_eq!(sequence_on_member(&cluster.endpoints[0], &key, &cluster.replica), 1);
    assert_eq!(sequence_on_member(&cluster.endpoints[1], &key, &cluster.replica), 1);
    assert_eq!(sequence_on_member(&cluster.endpoints[2], &key, &cluster.replica), 0);

    // the writer reaches the third member: its first write is accepted, and all three are as written
    let mut third =
        matrixobjectstore_rs::cluster::RemoteReplicaClient::connect(&cluster.endpoints[2], &cluster.replica).unwrap();
    third.write_chunk(id.clone(), 0, &[7u8; 64]).unwrap();
    for endpoint in &cluster.endpoints {
        assert_eq!(sequence_on_member(endpoint, &key, &cluster.replica), 1);
    }
}

/// The length of every page of the object's first extent (its data pages and the digest page) on
/// one member, `0` where the member holds nothing.
fn member_page_lengths(endpoint: &str, extent: &matrixobjectstore_rs::chunk_manifest::ChunkExtent, replica: &ReplicaClientOptions) -> Vec<u64> {
    let mut member = matrixobjectstore_rs::cluster::RemoteReplicaClient::connect(endpoint, replica).unwrap();
    let chunk = matrixobjectstore_rs::ChunkId::new(extent.volume_id, extent.chunk_id).unwrap();
    (0..4)
        .map(|page| {
            member
                .head_chunk(&matrixobjectstore_rs::PageId { chunk_id: chunk.clone(), page_index: page })
                .map(|head| head.logical_length)
                .unwrap_or(0)
        })
        .collect()
}

/// A member that comes back EMPTY is rebuilt by the door's own repair loop: nothing calls repair.
#[test]
fn a_member_that_restarted_empty_is_rebuilt_by_the_door_without_a_repair_call() {
    let mut cluster = Cluster::new();
    let coded = cluster.options(Some(UNIT));
    let stripe = 4 * PAGE as u64;
    let object = bytes(2 * PAGE + 777, 9);
    let manifest = cluster.client.write_chunk_object("chunk", "coded", None, &object, &coded, stripe).unwrap();
    let extent = manifest.extents[0].clone();
    let healthy = member_page_lengths(&cluster.endpoints[2], &extent, &cluster.replica);
    assert!(healthy.iter().filter(|length| **length > 0).count() >= 3, "the member holds the object's pages: {healthy:?}");

    // Member 2 loses its disk: the same address comes back with a journal that has nothing in it.
    drop(cluster.chunks[2].take());
    let empty_journal = cluster.metadata.root.join("stripe-2-empty.log");
    cluster.chunks[2] = Some(processes::start(
        env!("CARGO_BIN_EXE_chunkserver"),
        &[
            ("MATRIXOBJECT_REPLICA_ADDR", &cluster.endpoints[2]),
            ("MATRIXOBJECT_REPLICA_JOURNAL", empty_journal.to_str().unwrap()),
        ],
    ));
    let before = member_page_lengths(&cluster.endpoints[2], &extent, &cluster.replica);
    assert!(before.iter().all(|length| *length == 0), "the replacement member is empty: {before:?}");

    // A door runs, as one does in front of any cluster. Nothing is told about the member.
    let meta: Vec<String> = cluster.metadata.nodes.iter().map(|node| node.as_ref().unwrap().endpoint.clone()).collect();
    let group_id = cluster.metadata.client(cluster.metadata.leader()).metadata_group_identity().unwrap().group_id;
    let mut door = processes::start(
        env!("CARGO_BIN_EXE_object_server"),
        &[
            ("MATRIXOBJECT_HTTP_ADDR", "127.0.0.1:0"),
            ("MATRIXOBJECT_BUCKET", "gateway"),
            ("MATRIXOBJECT_THREADS", "2"),
            ("MATRIXOBJECT_CLUSTER_META", &meta.join(",")),
            ("MATRIXOBJECT_CLUSTER_META_GROUP", &group_id.to_string()),
            ("MATRIXOBJECT_CLUSTER_TIMEOUT_MS", "20000"),
            ("MATRIXOBJECT_EC_REPAIR_INTERVAL_MS", "1000"),
        ],
    );
    // What the door says is read as it goes: nothing else drains its stderr, and a failure should show it.
    let door_says = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    {
        let (lines, stderr) = (std::sync::Arc::clone(&door_says), door.child.stderr.take().unwrap());
        std::thread::spawn(move || {
            for line in std::io::BufRead::lines(std::io::BufReader::new(stderr)).map_while(Result::ok) {
                lines.lock().unwrap().push(line);
            }
        });
    }
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let now = member_page_lengths(&cluster.endpoints[2], &extent, &cluster.replica);
        if now == healthy {
            break;
        }
        if Instant::now() >= deadline {
            let said = door_says.lock().unwrap();
            let tail: Vec<_> = said.iter().rev().take(30).rev().cloned().collect();
            panic!("member 2 still holds {now:?}, it should hold {healthy:?}; the door said: {tail:#?}");
        }
        std::thread::sleep(Duration::from_millis(500));
    }

    // The rebuilt unit is the right bytes: lose a different member and the object still reads.
    let options = cluster.options(None);
    drop(cluster.chunks[0].take());
    assert_eq!(cluster.client.read_chunk_object("chunk", "coded", &options).unwrap().1, object, "member 0 down");
    // and every member restarts from its journal
    drop(cluster.chunks[2].take());
    cluster.chunks[0] = Some(cluster.start(0));
    cluster.chunks[2] = Some(processes::start(
        env!("CARGO_BIN_EXE_chunkserver"),
        &[
            ("MATRIXOBJECT_REPLICA_ADDR", &cluster.endpoints[2]),
            ("MATRIXOBJECT_REPLICA_JOURNAL", empty_journal.to_str().unwrap()),
        ],
    ));
    assert_eq!(cluster.client.read_chunk_object("chunk", "coded", &options).unwrap().1, object, "after a restart");
    assert_eq!(member_page_lengths(&cluster.endpoints[2], &extent, &cluster.replica), healthy);
}

/// Member `index` comes back at its address with a journal that has nothing in it.
fn replace_with_an_empty_member(cluster: &mut Cluster, index: usize, journal: &str) {
    drop(cluster.chunks[index].take());
    let journal = cluster.metadata.root.join(journal);
    cluster.chunks[index] = Some(processes::start(
        env!("CARGO_BIN_EXE_chunkserver"),
        &[
            ("MATRIXOBJECT_REPLICA_ADDR", &cluster.endpoints[index]),
            ("MATRIXOBJECT_REPLICA_JOURNAL", journal.to_str().unwrap()),
        ],
    ));
}

/// The bytes a member stores for each of the first four pages of an extent, headers and all.
fn member_page_bytes(
    endpoint: &str,
    extent: &matrixobjectstore_rs::chunk_manifest::ChunkExtent,
    replica: &ReplicaClientOptions,
) -> Vec<Vec<u8>> {
    let mut member = matrixobjectstore_rs::cluster::RemoteReplicaClient::connect(endpoint, replica).unwrap();
    let chunk = matrixobjectstore_rs::ChunkId::new(extent.volume_id, extent.chunk_id).unwrap();
    (0..4)
        .map(|page| {
            let id = matrixobjectstore_rs::PageId { chunk_id: chunk.clone(), page_index: page };
            match member.head_chunk(&id) {
                Ok(head) if head.logical_length > 0 => member.read_chunk(&id, 0, head.logical_length).unwrap().data,
                _ => Vec::new(),
            }
        })
        .collect()
}

/// Several doors run this loop over the same pages. Two that rebuild the same member of the same
/// page at the same moment write the same bytes, because a published page never changes and a
/// rebuild writes the version the other two members agree on.
#[test]
fn two_doors_rebuilding_the_same_member_at_once_leave_it_byte_for_byte_as_it_was() {
    let mut cluster = Cluster::new();
    let coded = cluster.options(Some(UNIT));
    let object = bytes(2 * PAGE + 777, 11);
    let manifest = cluster.client.write_chunk_object("chunk", "coded", None, &object, &coded, 4 * PAGE as u64).unwrap();
    let extent = manifest.extents[0].clone();
    let original = member_page_bytes(&cluster.endpoints[2], &extent, &cluster.replica);
    assert!(original.iter().filter(|page| !page.is_empty()).count() >= 3);

    let mut both_rebuilt = 0;
    for trial in 0..3 {
        replace_with_an_empty_member(&mut cluster, 2, &format!("stripe-2-concurrent-{trial}.log"));
        assert!(member_page_bytes(&cluster.endpoints[2], &extent, &cluster.replica).iter().all(Vec::is_empty));
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let handles: Vec<_> = (0..2)
            .map(|_| {
                let mut door = cluster.metadata.client(cluster.metadata.leader());
                let options = cluster.options(None);
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    door.erasure_repair_round(&mut Default::default(), 512, 256, &options).unwrap()
                })
            })
            .collect();
        let reports: Vec<_> = handles.into_iter().map(|handle| handle.join().unwrap()).collect();
        assert!(reports.iter().all(|report| report.skipped.is_empty()), "{reports:?}");
        assert!(reports.iter().map(|report| report.repaired.len()).sum::<usize>() >= 1, "{reports:?}");
        if reports.iter().all(|report| !report.repaired.is_empty()) {
            both_rebuilt += 1;
        }
        assert_eq!(
            member_page_bytes(&cluster.endpoints[2], &extent, &cluster.replica),
            original,
            "trial {trial}: the member holds what it held before it was lost, versions included"
        );
        // nothing is left to rebuild
        let mut door = cluster.metadata.client(cluster.metadata.leader());
        let again = door.erasure_repair_round(&mut Default::default(), 512, 256, &cluster.options(None)).unwrap();
        assert!(again.repaired.is_empty() && again.skipped.is_empty(), "{again:?}");
    }
    eprintln!("trials in which both doors rebuilt the member: {both_rebuilt} of 3");
    let options = cluster.options(None);
    drop(cluster.chunks[0].take());
    assert_eq!(cluster.client.read_chunk_object("chunk", "coded", &options).unwrap().1, object, "member 0 down");
}

/// A round reads a bounded number of manifests whatever the catalog holds, and the cursor still
/// brings it to every object.
#[test]
fn an_erasure_repair_round_reads_a_bounded_number_of_manifests_and_still_reaches_every_object() {
    let mut cluster = Cluster::new();
    let coded = cluster.options(Some(UNIT));
    let plain = cluster.options(None);
    let stripe = 4 * PAGE as u64;
    let object = bytes(2 * PAGE + 777, 13);
    // "zz" sorts after every plain object: the round has to walk past them to reach it
    let manifest = cluster.client.write_chunk_object("chunk", "zz-coded", None, &object, &coded, stripe).unwrap();
    let extent = manifest.extents[0].clone();
    let healthy = member_page_lengths(&cluster.endpoints[2], &extent, &cluster.replica);
    let mut written = 0;
    let mut grow = |cluster: &mut Cluster, to: usize| {
        while written < to {
            cluster.client.write_chunk_object("chunk", &format!("plain-{written:05}"), None, &bytes(100, written), &plain, stripe).unwrap();
            written += 1;
        }
    };
    let mut door = cluster.metadata.client(cluster.metadata.leader());
    let options = cluster.options(None);
    for catalog in [40usize, 200] {
        grow(&mut cluster, catalog);
        let mut cursor = matrixobjectstore_rs::cluster::ErasureRepairCursor::default();
        let report = door.erasure_repair_round(&mut cursor, 16, 256, &options).unwrap();
        assert_eq!(report.manifests_read, 16, "a catalog of {catalog}: {report:?}");
        assert!(report.listing_calls <= 2, "a catalog of {catalog}: {report:?}");
    }
    // member 2 loses everything; rounds of 16 objects over 201 reach the coded object at the end
    replace_with_an_empty_member(&mut cluster, 2, "stripe-2-bounded.log");
    let mut cursor = matrixobjectstore_rs::cluster::ErasureRepairCursor::default();
    let mut rounds = 0;
    loop {
        rounds += 1;
        let report = door.erasure_repair_round(&mut cursor, 16, 256, &options).unwrap();
        assert!(report.manifests_read <= 16 && report.listing_calls <= 2, "{report:?}");
        if !report.repaired.is_empty() {
            break;
        }
        assert!(rounds <= 14, "201 objects at 16 per round take 13 rounds, and the member is still empty");
    }
    assert_eq!(member_page_lengths(&cluster.endpoints[2], &extent, &cluster.replica), healthy);
    assert!(rounds >= 12, "the coded object is last of 201, so {rounds} rounds of 16 is too few");
}

/// `MEASURE_CORPORA=1000,10000 cargo test --all-features --test network_metadata_consensus
/// measure_erasure_repair_round -- --ignored --exact --nocapture` (the full path of the test)
///
/// What one repair round costs, and what it does to a foreground write, per catalog size.
#[test]
#[ignore = "measurement"]
fn measure_erasure_repair_round_by_catalog_size() {
    let sizes: Vec<usize> = std::env::var("MEASURE_CORPORA")
        .unwrap_or_else(|_| "1000,10000".into())
        .split(',')
        .map(|size| size.trim().parse().unwrap())
        .collect();
    let mut cluster = Cluster::sized(1 << 20, 1 << 36);
    let coded = cluster.options(Some(UNIT));
    let plain = cluster.options(None);
    let stripe = 4 * PAGE as u64;
    cluster.client.write_chunk_object("chunk", "zz-coded", None, &bytes(2 * PAGE + 777, 1), &coded, stripe).unwrap();
    let mut door = cluster.metadata.client(cluster.metadata.leader());
    let options = cluster.options(None);
    let mut written = 0usize;
    let percentile = |mut samples: Vec<f64>, at: f64| {
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        samples[((samples.len() - 1) as f64 * at) as usize]
    };
    let foreground = |cluster: &mut Cluster, salt: usize| -> Vec<f64> {
        (0..200)
            .map(|index| {
                let started = Instant::now();
                cluster
                    .client
                    .write_chunk_object("chunk", &format!("fg-{salt}-{index}"), None, &bytes(4096, index), &plain, stripe)
                    .unwrap();
                started.elapsed().as_secs_f64() * 1000.0
            })
            .collect()
    };
    for (salt, size) in sizes.into_iter().enumerate() {
        let started = Instant::now();
        while written < size {
            cluster.client.write_chunk_object("chunk", &format!("plain-{written:06}"), None, &bytes(100, written), &plain, stripe).unwrap();
            written += 1;
        }
        eprintln!("catalog {size}: filled in {:.1}s", started.elapsed().as_secs_f64());
        // a round at the default bounds, from the start of the catalog, three times
        for round in 0..3 {
            let mut cursor = matrixobjectstore_rs::cluster::ErasureRepairCursor::default();
            let started = Instant::now();
            let report = door.erasure_repair_round(&mut cursor, 512, 256, &options).unwrap();
            eprintln!(
                "catalog {size} round {round}: {:.0} ms, {} manifests read, {} listing calls",
                started.elapsed().as_secs_f64() * 1000.0,
                report.manifests_read,
                report.listing_calls
            );
        }
        // foreground 4 KiB writes with the metadata plane idle, then with rounds running back to back
        let idle = foreground(&mut cluster, salt * 2);
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let rounds = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let background = {
            let mut door = cluster.metadata.client(cluster.metadata.leader());
            let (stop, rounds, options) = (std::sync::Arc::clone(&stop), std::sync::Arc::clone(&rounds), options.clone());
            std::thread::spawn(move || {
                let mut cursor = matrixobjectstore_rs::cluster::ErasureRepairCursor::default();
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    door.erasure_repair_round(&mut cursor, 512, 256, &options).unwrap();
                    rounds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            })
        };
        let busy = foreground(&mut cluster, salt * 2 + 1);
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        background.join().unwrap();
        eprintln!(
            "catalog {size}: foreground write p50 {:.1} ms p99 {:.1} ms idle; p50 {:.1} ms p99 {:.1} ms with {} back-to-back rounds running",
            percentile(idle.clone(), 0.5),
            percentile(idle, 0.99),
            percentile(busy.clone(), 0.5),
            percentile(busy, 0.99),
            rounds.load(std::sync::atomic::Ordering::SeqCst)
        );
    }
}
