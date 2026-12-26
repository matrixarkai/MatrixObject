// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The metadata leader raises `FEATURE_ERASURE_STRIPES` by itself.
//!
//! Before this existed nothing in the metadata group raised a feature bit: an operator declared and
//! raised each one by hand. This is a default-raise mechanism scoped to ONE bit. It never raises
//! `FEATURE_CHUNK_MANIFEST`, `FEATURE_LOG_CHUNK_LEASES`, `FEATURE_FORGET_PREFIX` or any other bit.
//!
//! The leader decides two things, each as an ordinary feature command that is proposed through the
//! log and applied by the existing deterministic state machine (no decision is made at apply):
//!
//! * a declaration for ITSELF, adding the bit to whatever it had declared: a node can only state what
//!   its own build reads, and only the leader can propose;
//! * the raise, once every journal reader (voters, outgoing voters, learners and incoming learners)
//!   has declared the bit. The state machine keeps refusing a raise that names a reader that has not.
//!
//! Both are idempotent. A repeat of a declaration or a raise that is already committed proposes
//! nothing, a leader that loses leadership before its proposal commits leaves a proposal that is
//! either committed once or dropped (the next leader sees the committed state), and the loop never
//! prepares a second batch while an earlier one is pending.
use super::super::features_commands::FeaturesRequest;
use super::super::meta_message::MetaRequest;
use crate::cluster_features::FEATURE_ERASURE_STRIPES;
use crate::MatrixMetaService;
use matrixraft::peer_runtime::MembershipState;
use std::collections::BTreeSet;
use std::time::Duration;

/// How often a leader looks at whether it has to declare or raise.
pub(super) const INTERVAL: Duration = Duration::from_secs(1);

/// The journal readers: every node that applies the log, whatever its role.
fn readers(membership: &MembershipState) -> BTreeSet<u64> {
    membership
        .voters
        .iter()
        .chain(&membership.outgoing_voters)
        .chain(&membership.learners)
        .chain(&membership.next_learners)
        .copied()
        .collect()
}

/// The one command, if any, the leader `node_id` should propose now.
pub(super) fn next_command(
    service: &MatrixMetaService,
    membership: &MembershipState,
    node_id: u64,
) -> Option<MetaRequest> {
    let features = &service.cluster_features;
    if features.has(FEATURE_ERASURE_STRIPES) {
        return None;
    }
    let readers = readers(membership);
    if !readers.contains(&node_id) {
        return None;
    }
    let own = features.declared.get(&node_id).copied().unwrap_or(0);
    if own & FEATURE_ERASURE_STRIPES == 0 {
        return Some(MetaRequest::Features(FeaturesRequest::declare(node_id, own | FEATURE_ERASURE_STRIPES)));
    }
    let everyone = readers
        .iter()
        .all(|reader| features.declared.get(reader).is_some_and(|bits| bits & FEATURE_ERASURE_STRIPES != 0));
    everyone.then(|| MetaRequest::Features(FeaturesRequest::raise(FEATURE_ERASURE_STRIPES, readers.into_iter().collect())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_features::*;
    use crate::cluster::features_commands::prepare;
    use crate::placement_outcome::PlacementOutcome;

    fn membership(voters: &[u64], learners: &[u64]) -> MembershipState {
        MembershipState {
            voters: voters.to_vec(),
            outgoing_voters: vec![],
            learners: learners.to_vec(),
            next_learners: vec![],
            auto_leave: false,
            automatic_learners: vec![],
            witnesses: vec![],
            witness_voting: false,
            nonvoting_witnesses: vec![],
        }
    }

    /// Commit whatever the leader would propose, the way the log does, and say what it was.
    fn commit(service: &mut MatrixMetaService, command: MetaRequest) {
        let MetaRequest::Features(request) = command else { panic!("a feature command") };
        let outcome = prepare(service, &request).unwrap().expect("the command changes something");
        let payload = outcome.to_payload().unwrap();
        PlacementOutcome::from_payload(&payload).unwrap().apply(service).unwrap();
    }

    fn declared(service: &mut MatrixMetaService, voter: u64, bits: u64) {
        let outcome = prepare(service, &FeaturesRequest::declare(voter, bits)).unwrap().unwrap();
        PlacementOutcome::from_payload(&outcome.to_payload().unwrap()).unwrap().apply(service).unwrap();
    }

    #[test]
    fn a_leader_declares_for_itself_then_raises_only_once_every_reader_has_declared() {
        let mut service = MatrixMetaService::new();
        let group = membership(&[1, 2, 3], &[]);
        // leader 1 declares itself first, keeping what it had declared
        declared(&mut service, 1, FEATURE_CHUNK_MANIFEST);
        let command = next_command(&service, &group, 1).unwrap();
        commit(&mut service, command);
        assert_eq!(service.cluster_features.declared[&1], FEATURE_CHUNK_MANIFEST | FEATURE_ERASURE_STRIPES);
        // nothing else to do while voters 2 and 3 have not declared: a leader never declares for them
        assert!(next_command(&service, &group, 1).is_none());
        declared(&mut service, 2, SUPPORTED_FEATURES);
        assert!(next_command(&service, &group, 1).is_none(), "voter 3 has not declared");
        declared(&mut service, 3, SUPPORTED_FEATURES);
        let command = next_command(&service, &group, 1).unwrap();
        commit(&mut service, command);
        assert!(service.cluster_features.has(FEATURE_ERASURE_STRIPES));
        // raised: nothing more is ever proposed, by this leader or the next one
        for node in [1, 2, 3] {
            assert!(next_command(&service, &group, node).is_none());
        }
    }

    #[test]
    fn only_this_bit_is_ever_raised() {
        let mut service = MatrixMetaService::new();
        let group = membership(&[1, 2, 3], &[]);
        for voter in [2, 3] {
            declared(&mut service, voter, SUPPORTED_FEATURES);
        }
        while let Some(command) = next_command(&service, &group, 1) {
            commit(&mut service, command);
        }
        assert_eq!(service.cluster_features.raised, FEATURE_ERASURE_STRIPES);
        for bit in [FEATURE_CHUNK_MANIFEST, FEATURE_LOG_CHUNK_LEASES, FEATURE_FORGET_PREFIX] {
            assert!(!service.cluster_features.has(bit), "bit {bit:#x} must stay unraised");
        }
    }

    #[test]
    fn a_learner_that_has_not_declared_holds_the_raise_back() {
        let mut service = MatrixMetaService::new();
        let group = membership(&[1, 2, 3], &[4]);
        for voter in [2, 3] {
            declared(&mut service, voter, SUPPORTED_FEATURES);
        }
        let command = next_command(&service, &group, 1).unwrap();
        commit(&mut service, command);
        assert!(next_command(&service, &group, 1).is_none(), "learner 4 has not declared");
        declared(&mut service, 4, SUPPORTED_FEATURES);
        let command = next_command(&service, &group, 1).unwrap();
        commit(&mut service, command);
        assert!(service.cluster_features.has(FEATURE_ERASURE_STRIPES));
    }

    #[test]
    fn a_node_outside_the_membership_proposes_nothing() {
        let service = MatrixMetaService::new();
        assert!(next_command(&service, &membership(&[1, 2, 3], &[]), 9).is_none());
    }

    #[test]
    fn a_stale_raise_from_a_leader_that_lost_the_term_changes_nothing_twice() {
        let mut service = MatrixMetaService::new();
        let group = membership(&[1, 2, 3], &[]);
        for voter in [1, 2, 3] {
            declared(&mut service, voter, SUPPORTED_FEATURES);
        }
        let stale = next_command(&service, &group, 1).unwrap();
        let fresh = next_command(&service, &group, 1).unwrap();
        commit(&mut service, fresh);
        // the proposal the old leader left behind is decided again by the new one: nothing to change
        let MetaRequest::Features(request) = stale else { unreachable!() };
        assert!(prepare(&service, &request).unwrap().is_none(), "a repeat of a committed raise proposes nothing");
    }
}
