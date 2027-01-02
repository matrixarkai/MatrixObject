// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Write the binary chunk-group catalog of standalone three-member groups, for a metadata
//! server to load with `MATRIXOBJECT_METASERVER_CHUNK_GROUPS_FILE`.
//!
//! ```text
//! star_catalog OUT GROUP [GROUP ...]
//! GROUP = PLACEMENT_ID CAPACITY_BYTES MAX_PAGES IP:PORT,IP:PORT,IP:PORT MEMBER_ID,MEMBER_ID,MEMBER_ID
//! ```
//!
//! A standalone group takes new writes only while all three of its members are healthy, so a
//! deployment that has to keep writing through the loss of a chunk server needs at least two
//! groups. Every member and socket belongs to one group only. Every member of a group must be
//! configured with that group's capacity and page limit. Used by
//! `scripts/cluster_gateway_bringup.sh`.

use matrixobjectstore_rs::cluster::{ChunkGroupCatalog, ChunkGroupConfig, ChunkGroupIdentity};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 7 || (args.len() - 2) % 5 != 0 {
        eprintln!("usage: star_catalog OUT (PLACEMENT_ID CAPACITY_BYTES MAX_PAGES EP,EP,EP MEMBER,MEMBER,MEMBER)...");
        std::process::exit(2);
    }
    let groups: Vec<ChunkGroupConfig> = args[2..]
        .chunks_exact(5)
        .zip(1u64..)
        .map(|(fields, group_id)| {
            let endpoints: Vec<String> = fields[3].split(',').map(str::to_string).collect();
            let members: Vec<String> = fields[4].split(',').map(str::to_string).collect();
            let voters: Vec<u64> = (1..=endpoints.len() as u64).collect();
            ChunkGroupConfig {
                placement_id: fields[0].clone(),
                failure_domain: "local".into(),
                identity: Some(ChunkGroupIdentity {
                    version: 3,
                    group_id,
                    node_id: 1,
                    capacity_bytes: fields[1].parse().expect("capacity"),
                    max_pages: fields[2].parse().expect("max pages"),
                    voters,
                    peer_endpoints: Vec::new(),
                    bootstrap_voters: Vec::new(),
                    bootstrap_id: 0,
                }),
                api_endpoints: endpoints,
                member_ids: members,
            }
        })
        .collect();
    let catalog = ChunkGroupCatalog::new(groups).expect("valid standalone groups");
    std::fs::write(&args[1], catalog.to_bytes().expect("encode")).expect("write catalog");
}
