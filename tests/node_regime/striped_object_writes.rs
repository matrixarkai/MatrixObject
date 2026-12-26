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
                capacity_bytes: 1 << 28,
                max_pages: 4096,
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
            cluster.client.heartbeat_placement_node(member, 0, 1 << 28, false, true, wall_ms()).unwrap();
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
    let _door = processes::start(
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
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let now = member_page_lengths(&cluster.endpoints[2], &extent, &cluster.replica);
        if now == healthy {
            break;
        }
        assert!(Instant::now() < deadline, "member 2 still holds {now:?}, it should hold {healthy:?}");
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
