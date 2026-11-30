// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::{metadata_peer_tuning, PACKET_LIMIT};
use matrixraft::peer_runtime::{DurablePeer, PeerOptions};
use std::path::PathBuf;

const WIDTH: usize = 512 * 1024;
const RECORDS: usize = 25;

struct Files(PathBuf);
impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pump(peers: &mut [Option<DurablePeer>], applied: &mut [Vec<u8>]) {
    for _ in 0..1024 {
        let mut packets = Vec::new();
        let mut progress = false;
        for (index, peer) in peers.iter_mut().enumerate() {
            let Some(peer) = peer else { continue };
            if !peer.has_ready() { continue; }
            progress = true;
            packets.extend(peer.process_ready(|_, data| {
                if !data.is_empty() {
                    let expected = applied[index].len() as u8;
                    assert_eq!(data.len(), WIDTH);
                    assert!(data.iter().all(|byte| *byte == expected));
                    applied[index].push(expected);
                }
                Ok(())
            }).unwrap());
        }
        for packet in packets {
            if let Some(peer) = peers[(packet.to - 1) as usize].as_mut() {
                peer.step(&packet.bytes).unwrap();
            }
        }
        if !progress { return; }
    }
    panic!("metadata peers did not drain");
}

#[test]
fn bounded_history_catches_up_a_lagging_follower_and_replays_after_total_restart() {
    let root = std::env::temp_dir().join(format!("metadata-resident-history-{}-{}",
        std::process::id(), std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
    std::fs::create_dir(&root).unwrap();
    let files = Files(root);
    let options: Vec<_> = (1..=3).map(|node_id| PeerOptions {
        node_id, group_id: 37, voters: vec![1, 2, 3],
        wal_path: files.0.join(format!("peer-{node_id}.wal")),
    }).collect();
    let open = |option: &PeerOptions| {
        DurablePeer::open_with_tuning(option.clone(), metadata_peer_tuning(None).unwrap()).unwrap()
    };
    let mut peers: Vec<_> = options.iter().map(|option| Some(open(option))).collect();
    let mut applied = vec![Vec::new(); 3];
    peers[0].as_mut().unwrap().campaign().unwrap();
    pump(&mut peers, &mut applied);
    assert!(peers[0].as_ref().unwrap().is_leader());
    peers[0].as_mut().unwrap().propose(vec![0; WIDTH]).unwrap();
    pump(&mut peers, &mut applied);
    assert!(applied.iter().all(|values| values == &[0]));

    // Keep a quorum writing beyond the resident high watermark while the third voter is down.
    drop(peers[2].take());
    for value in 1..RECORDS as u8 {
        peers[0].as_mut().unwrap().propose(vec![value; WIDTH]).unwrap();
        pump(&mut peers, &mut applied);
    }
    assert!((RECORDS - 1) * WIDTH > PACKET_LIMIT);
    assert!(std::fs::metadata(&options[0].wal_path).unwrap().len() > PACKET_LIMIT as u64);
    assert_eq!(applied[0].len(), RECORDS);
    assert_eq!(applied[1], applied[0]);

    applied[2].clear();
    peers[2] = Some(open(&options[2]));
    for _ in 0..30 {
        peers[0].as_mut().unwrap().tick().unwrap();
        pump(&mut peers, &mut applied);
        if applied[2].len() == RECORDS { break; }
    }
    assert_eq!(applied[2], applied[0]);
    let expected = applied[0].clone();
    drop(peers);

    // A new application must recover the complete history, including the cold prefix.
    let mut peers: Vec<_> = options.iter().map(|option| Some(open(option))).collect();
    let mut recovered = vec![Vec::new(); 3];
    pump(&mut peers, &mut recovered);
    assert!(recovered.iter().all(|values| values == &expected));
}
