// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Select a bounded set of expired lease and ownership records, without mutating state.
use super::native_object_commands::NativeObjectRequest;
use crate::native_object_outcome::{
    native_operation::Operation, NativeEmptyStageRetirement, NativePinRelease, NativeStageExpiry,
};
use crate::{MatrixMetaService, ObjectError};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(super) const INTERVAL: Duration = Duration::from_secs(1);
pub(super) const BATCH: usize = 4;

struct LeaseClock {
    observed: Instant,
    epoch_ms: u64,
}

impl LeaseClock {
    fn sample(&mut self, observed: Instant, wall_ms: u64) -> u64 {
        let elapsed = observed.saturating_duration_since(self.observed).as_millis();
        let projected = self.epoch_ms.saturating_add(u64::try_from(elapsed).unwrap_or(u64::MAX));
        if wall_ms > projected {
            self.observed = observed;
            self.epoch_ms = wall_ms;
            wall_ms
        } else {
            projected
        }
    }
}

static LEASE_CLOCK: Mutex<Option<LeaseClock>> = Mutex::new(None);

pub(super) fn now_ms() -> Result<u64, ObjectError> {
    // Serialize both samples so a caller never observes an older monotonic
    // instant after another caller moves the reference pair forward.
    let mut clock = LEASE_CLOCK.lock().unwrap_or_else(|error| error.into_inner());
    let observed = Instant::now();
    let wall_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ObjectError::PreconditionFailed("metadata clock precedes epoch".into()))?
        .as_millis()
        .try_into()
        .map_err(|_| ObjectError::PreconditionFailed("metadata clock exceeds lease range".into()))?;
    Ok(clock.get_or_insert(LeaseClock { observed, epoch_ms: wall_ms }).sample(observed, wall_ms))
}

#[test]
fn lease_clock_keeps_advancing_during_backward_wall_clock_steps() {
    let start = Instant::now();
    let mut clock = LeaseClock { observed: start, epoch_ms: 3_000 };
    assert_eq!(clock.sample(start + Duration::from_micros(500), 3_000), 3_000);
    assert_eq!(clock.sample(start + Duration::from_millis(1), 3_000), 3_001);
    assert_eq!(clock.sample(start + Duration::from_millis(40), 2_025), 3_040);
    assert_eq!(clock.sample(start + Duration::from_millis(100), 2_100), 3_100);
    assert_eq!(clock.sample(start + Duration::from_millis(120), 4_000), 4_000);
    assert_eq!(clock.sample(start + Duration::from_millis(160), 3_910), 4_040);
}

pub(super) fn all_commands(service: &MatrixMetaService, now: u64) -> Vec<super::MetaRequest> {
    let mut leases = super::log_chunk_commands::expired(service, now).into_iter();
    let empty_retirements = service.native_objects.empty_retired_stages().map(
        |(stage_id, expected_retirement)| {
            Operation::ForgetEmptyStage(NativeEmptyStageRetirement { stage_id, expected_retirement })
        },
    );
    let expired_stages = service.native_objects.expired_stages(now).map(
        |(stage_id, expected_revision, expected_expiry)| {
            Operation::ExpireStage(NativeStageExpiry { stage_id, expected_revision, expected_expiry })
        },
    );
    let mut native_stages = empty_retirements.chain(expired_stages);
    let mut native_pins = service.native_objects.expired_pins(now).map(
        |(pin_id, expected_expiry)| Operation::ExpirePin(NativePinRelease { pin_id, expected_expiry }),
    );
    let native_request =
        |operation| super::MetaRequest::NativeObject(NativeObjectRequest::mutation(operation, 0));
    (0..BATCH)
        .filter_map(|index| {
            let preferred_native = match index {
                2 => native_stages.next().or_else(|| native_pins.next()),
                3 => native_pins.next().or_else(|| native_stages.next()),
                _ => None,
            };
            preferred_native
                .map(native_request)
                .or_else(|| leases.next())
                .or_else(|| native_stages.next().or_else(|| native_pins.next()).map(native_request))
        })
        .collect()
}

#[cfg(feature = "metadata-consensus")]
pub(super) fn same_cleanup(left: &super::MetaRequest, right: &super::MetaRequest) -> bool {
    match (left, right) {
        (super::MetaRequest::LogChunk(left), super::MetaRequest::LogChunk(right)) =>
            left.action == super::log_chunk_commands::ACTION_SWEEP && right.action == left.action && left.drops == right.drops,
        (super::MetaRequest::NativeObject(left), super::MetaRequest::NativeObject(right)) =>
            left.operation == right.operation,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_cleanup_expires_a_stage_but_preserves_a_renewed_pin() {
        use crate::native_object_outcome::{NativeObjectChange, NativePinRenewal};
        use crate::native_object_state::NativeReadPin;
        use super::super::{native_object_commands, MetaReply, MetaRequest};

        let mut service = crate::native_object_outcome_tests::service();
        for (operation, now) in crate::native_object_outcome_tests::commands() {
            NativeObjectChange::decide(&service, operation, now)
                .unwrap()
                .apply(&mut service)
                .unwrap();
        }
        let manifest = service.chunk_catalog.iter().next().unwrap().1;
        let open = NativeObjectRequest::mutation(Operation::OpenPin(NativeReadPin {
            bucket: manifest.bucket.clone(),
            key: manifest.key.clone(),
            ..Default::default()
        }), 1000);
        let groups = Default::default();
        let (outcome, reply) =
            native_object_commands::prepare(&service, &groups, &open, 8192, 2000).unwrap();
        let MetaReply::NativeObject(reply) = reply else { panic!("expected pin reply") };
        let pin = reply.pin.unwrap();
        outcome.apply(&mut service).unwrap();

        let mut begin = native_object_commands::tests::begin_request("expired-stage");
        begin.ttl_ms = 1000;
        native_object_commands::prepare(&service, &groups, &begin, 8192, 2000)
            .unwrap().0.apply(&mut service).unwrap();
        assert!(all_commands(&service, 2999).is_empty());
        let selected = all_commands(&service, 3000);
        let [MetaRequest::NativeObject(stage), MetaRequest::NativeObject(expire_pin)] =
            selected.as_slice() else { panic!("expected a staged allocation and a read pin") };
        assert!(matches!(stage.operation, Some(Operation::ExpireStage(_))));
        assert!(matches!(expire_pin.operation, Some(Operation::ExpirePin(_))));

        let renew = NativeObjectRequest::mutation(Operation::RenewPin(NativePinRenewal {
            pin_id: pin.pin_id,
            expected_expiry: pin.expires_at_ms,
            ..Default::default()
        }), 2000);
        native_object_commands::prepare(&service, &groups, &renew, 8192, 2999)
            .unwrap().0.apply(&mut service).unwrap();
        assert!(native_object_commands::prepare(&service, &groups, expire_pin, 8192, 3000).is_err());
        native_object_commands::prepare(&service, &groups, stage, 8192, 3000)
            .unwrap().0.apply(&mut service).unwrap();
        assert!(!service.native_objects.is_staged(&crate::ObjectId::new("bucket", "expired-stage")));
        assert_eq!(service.native_objects.retired_stage_count(), 1);
        assert_eq!(service.native_objects.pin(pin.pin_id).unwrap().expires_at_ms, 4999);
        let cleanup = all_commands(&service, 3000);
        let [MetaRequest::NativeObject(forget)] = cleanup.as_slice() else {
            panic!("expected an empty stage retirement");
        };
        assert!(matches!(forget.operation, Some(Operation::ForgetEmptyStage(_))));
        assert!(NativeObjectRequest::from_payload(&prost::Message::encode_to_vec(forget)).is_err());
        let (outcome, _) =
            native_object_commands::prepare(&service, &groups, forget, 8192, 3000).unwrap();
        crate::placement_outcome::PlacementOutcome::from_payload(&outcome.to_payload().unwrap())
            .unwrap()
            .apply(&mut service)
            .unwrap();
        assert_eq!(service.native_objects.retired_stage_count(), 0);
        assert!(all_commands(&service, 3000).is_empty());
        assert_eq!(all_commands(&service, 4999).len(), 1);
    }

    #[test]
    fn allocated_stage_retirement_requires_storage_confirmation() {
        use crate::native_object_outcome::NativeObjectChange;
        use super::super::{native_object_commands, MetaRequest};

        let mut service = crate::native_object_outcome_tests::service();
        for (operation, now) in crate::native_object_outcome_tests::commands().into_iter().take(2) {
            NativeObjectChange::decide(&service, operation, now)
                .unwrap()
                .apply(&mut service)
                .unwrap();
        }
        let groups = Default::default();
        let selected = all_commands(&service, 10_000);
        let [MetaRequest::NativeObject(expire)] = selected.as_slice() else {
            panic!("expected an expired stage");
        };
        native_object_commands::prepare(&service, &groups, expire, 8192, 10_000)
            .unwrap().0.apply(&mut service).unwrap();
        assert_eq!(service.native_objects.retired_stage_count(), 1);
        assert!(all_commands(&service, 10_000).is_empty());
        let forget = NativeObjectRequest::mutation(
            Operation::ForgetEmptyStage(NativeEmptyStageRetirement {
                stage_id: 2,
                expected_retirement: service.placement_commit_index,
            }),
            0,
        );
        assert!(native_object_commands::prepare(&service, &groups, &forget, 8192, 10_000).is_err());
        assert_eq!(service.native_objects.retired_stage_count(), 1);
    }
}
