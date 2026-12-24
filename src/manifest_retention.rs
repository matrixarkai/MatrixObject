// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Explicit durable retention of an immutable manifest generation.
use crate::{object_manifest::ObjectManifest, ObjectError};
use prost::Message;

pub(crate) const MAX_RETAINED_MANIFESTS: usize = 128;

#[derive(Clone, PartialEq, Eq, Message)]
pub struct RetainedManifest {
    #[prost(uint64, tag = "1")]
    pub retention_id: u64,
    #[prost(message, optional, tag = "2")]
    pub manifest: Option<ObjectManifest>,
    /// Zero retains permanently; nonzero is a metadata-server lease deadline.
    #[prost(uint64, tag = "3")]
    pub expires_at_ms: u64,
}

impl RetainedManifest {
    pub fn validate(&self) -> Result<(), ObjectError> {
        let manifest = self
            .manifest
            .as_ref()
            .ok_or_else(|| invalid("retained manifest missing"))?;
        manifest.validate()?;
        if self.retention_id == 0 || manifest.deleted {
            return Err(invalid("invalid retained manifest identity or tombstone"));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct ManifestRetentionChange {
    #[prost(message, optional, tag = "1")]
    pub before: Option<RetainedManifest>,
    #[prost(message, optional, tag = "2")]
    pub after: Option<RetainedManifest>,
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct RetentionDeadlineChange {
    #[prost(uint64, tag = "1")]
    pub retention_id: u64,
    #[prost(uint64, tag = "2")]
    pub before: u64,
    #[prost(uint64, tag = "3")]
    pub after: u64,
}
impl RetentionDeadlineChange {
    pub(crate) fn validate(&self) -> Result<(), ObjectError> {
        if self.retention_id == 0 || self.before == 0 || self.after <= self.before {
            return Err(invalid("invalid read session deadline change"));
        }
        Ok(())
    }
}

pub(crate) fn invalid(message: &str) -> ObjectError {
    ObjectError::Corruption(message.into())
}

