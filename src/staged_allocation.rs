// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Durable ownership of fresh page namespaces before object publication.
use crate::{
    object_manifest::{ManifestOutcome, ObjectPageAllocation},
    ObjectError,
};
use prost::Message;

pub(crate) const MAX_STAGED_ALLOCATIONS: usize = 128;
pub(crate) const POSITION_CONSUMED: &str = "prepared allocation position is consumed or retired";

/// Admission of this attempt does not establish the result of an earlier attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StagedAllocationFailure {
    PositionConsumed,
    NotAdmitted(ObjectError),
    Unconfirmed(ObjectError),
}
impl StagedAllocationFailure {
    pub fn into_error(self) -> ObjectError {
        match self {
            Self::PositionConsumed => ObjectError::PreconditionFailed(POSITION_CONSUMED.into()),
            Self::NotAdmitted(error) | Self::Unconfirmed(error) => error,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct StagedAllocation {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(uint64, tag = "2")]
    pub allocation_id: u64,
    #[prost(uint32, tag = "3")]
    pub page_count: u32,
    #[prost(string, tag = "4")]
    pub bucket: String,
    #[prost(string, tag = "5")]
    pub key: String,
    /// Zero means the object must be absent, including absence of a tombstone.
    #[prost(uint64, tag = "6")]
    pub expected_generation: u64,
    #[prost(bool, tag = "7")]
    pub append: bool,
    /// Absolute metadata-server deadline; zero is the permanent version-1 mode.
    #[prost(uint64, tag = "8")]
    pub expires_at_ms: u64,
    /// Version 3 binds one prepared request to this metadata position.
    #[prost(bytes = "vec", tag = "9")]
    pub request_nonce: Vec<u8>,
    #[prost(uint64, tag = "10")]
    pub request_ttl_ms: u64,
}

impl StagedAllocation {
    pub fn allocation(&self) -> Result<ObjectPageAllocation, ObjectError> {
        self.validate()?;
        Ok(ObjectPageAllocation {
            format_version: 1,
            allocation_id: self.allocation_id,
            page_count: self.page_count,
        })
    }
    pub fn validate(&self) -> Result<(), ObjectError> {
        crate::validate_bucket(&self.bucket)?;
        crate::validate_key(&self.key)?;
        let valid_mode = match self.version {
            1 => self.expires_at_ms == 0 && self.request_nonce.is_empty() && self.request_ttl_ms == 0,
            2 => self.expires_at_ms != 0 && self.request_nonce.is_empty() && self.request_ttl_ms == 0,
            3 => self.request_nonce.len() == 32 && self.request_nonce.iter().any(|byte| *byte != 0)
                && ((self.request_ttl_ms == 0 && self.expires_at_ms == 0)
                    || ((1_000..=3_600_000).contains(&self.request_ttl_ms) && self.expires_at_ms != 0)),
            _ => false,
        };
        if !valid_mode
            || self.allocation_id == 0
            || !(1..=4096).contains(&self.page_count)
            || (self.append && self.expected_generation == 0)
        {
            return Err(invalid("invalid staged allocation"));
        }
        Ok(())
    }
    pub(crate) fn renews(&self, before: &Self) -> bool {
        matches!(self.version, 2 | 3) && self.version == before.version && before.expires_at_ms != 0
            && self.expires_at_ms > before.expires_at_ms
            && self.allocation_id == before.allocation_id && self.page_count == before.page_count
            && self.bucket == before.bucket && self.key == before.key
            && self.expected_generation == before.expected_generation && self.append == before.append
            && self.request_nonce == before.request_nonce && self.request_ttl_ms == before.request_ttl_ms
    }
    pub(crate) fn check_publication(&self, outcome: &ManifestOutcome) -> Result<(), ObjectError> {
        self.validate()?;
        outcome.validate()?;
        self.check_publication_with(outcome)
    }
    /// `check_publication` for a compact append: `after` is the stored manifest `before` plus
    /// the new extents, which must be the pages this allocation owns.
    pub(crate) fn check_append_publication(
        &self,
        before: &crate::extent_list::StoredManifest,
        after: &crate::extent_list::StoredManifest,
    ) -> Result<(), ObjectError> {
        self.validate()?;
        if !self.append
            || after.deleted
            || after.format_version != 2
            || after.bucket != self.bucket
            || after.key != self.key
            || before.generation != self.expected_generation
        {
            return Err(invalid("publication differs from staged target"));
        }
        if before.deleted || before.format_version != 2 || after.extents.len() < before.extents.len() {
            return Err(invalid("staged append does not retain prior extents"));
        }
        let allocation = self.allocation()?;
        let prefix = before.extents.len();
        if after.extents.len() - prefix > self.page_count as usize {
            return Err(invalid("staged publication exceeds allocation"));
        }
        for (index, extent) in after.extents.iter_from(prefix).enumerate() {
            let page = allocation.page(index as u32)?;
            if extent.volume_id != page.chunk_id.volume_id()
                || extent.chunk_id != page.chunk_id.id()
                || extent.page_index != page.page_index
                || extent.page_offset != 0
                || extent.write_sequence != 1
            {
                return Err(invalid("staged publication uses an unowned page"));
            }
        }
        Ok(())
    }
    fn check_publication_with(&self, outcome: &ManifestOutcome) -> Result<(), ObjectError> {
        self.validate()?;
        let after = outcome.after.as_ref().unwrap();
        if after.deleted
            || after.format_version != 2
            || after.bucket != self.bucket
            || after.key != self.key
            || outcome
                .before
                .as_ref()
                .map_or(0, |before| before.generation)
                != self.expected_generation
        {
            return Err(invalid("publication differs from staged target"));
        }
        let prefix = if self.append {
            let before = outcome
                .before
                .as_ref()
                .ok_or_else(|| invalid("staged append lacks prior manifest"))?;
            if before.deleted
                || before.format_version != 2
                || after.extents.get(..before.extents.len()) != Some(before.extents.as_slice())
            {
                return Err(invalid("staged append does not retain prior extents"));
            }
            before.extents.len()
        } else {
            0
        };
        let allocation = self.allocation()?;
        let fresh = &after.extents[prefix..];
        if fresh.len() > self.page_count as usize {
            return Err(invalid("staged publication exceeds allocation"));
        }
        for (index, extent) in fresh.iter().enumerate() {
            let page = allocation.page(index as u32)?;
            if extent.volume_id != page.chunk_id.volume_id()
                || extent.chunk_id != page.chunk_id.id()
                || extent.page_index != page.page_index
                || extent.page_offset != 0
                || extent.write_sequence != 1
            {
                return Err(invalid("staged publication uses an unowned page"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct StagedAllocationChange {
    #[prost(message, optional, tag = "1")]
    pub before: Option<StagedAllocation>,
    #[prost(message, optional, tag = "2")]
    pub after: Option<StagedAllocation>,
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct PublicationFenceChange {
    #[prost(uint64, tag = "1")]
    pub before: u64,
    #[prost(uint64, tag = "2")]
    pub after: u64,
}
pub(crate) fn invalid(message: &str) -> ObjectError {
    ObjectError::Corruption(message.into())
}

