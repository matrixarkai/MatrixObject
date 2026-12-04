// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Opt-in admission for native publication work, keyed by authenticated tenant.
use crate::ObjectError;
use std::collections::HashMap;
use std::io::{self, Read};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const MAX_CONFIG_BYTES: u64 = 64 * 1024;

/// Node-local limit on outstanding native publication requests for each tenant.
///
/// The configuration maps verified leaf certificate fingerprints to tenant names.
/// Multiple fingerprints can share one tenant, including during credential rotation.
#[derive(Clone, Debug)]
pub struct NativeTenantAdmission {
    tenants: Arc<HashMap<[u8; 32], Arc<Tenant>>>,
    limit: NonZeroUsize,
    stage_limit: Option<u32>,
}

#[derive(Debug)]
struct Tenant {
    id: [u8; 32],
    outstanding: AtomicUsize,
}

impl NativeTenantAdmission {
    /// Load a file with one hexadecimal SHA-256 fingerprint and tenant name per line.
    pub fn from_file(path: &Path, limit: NonZeroUsize) -> io::Result<Self> {
        let mut text = String::new();
        std::fs::File::open(path)?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_string(&mut text)?;
        if text.len() as u64 > MAX_CONFIG_BYTES {
            return Err(invalid("native tenant configuration exceeds 64 KiB"));
        }
        Self::parse(&text, limit)
    }

    /// Also limit each tenant's durable live and retired native stages.
    pub fn with_stage_limit(mut self, limit: NonZeroUsize) -> io::Result<Self> {
        if limit.get() >= crate::native_object_state::MAX_NATIVE_STAGES {
            return Err(invalid("tenant stage limit must leave room in the global stage table"));
        }
        self.stage_limit = Some(limit.get() as u32);
        Ok(self)
    }

    pub(super) fn parse(text: &str, limit: NonZeroUsize) -> io::Result<Self> {
        let mut names = HashMap::new();
        let mut tenants = HashMap::new();
        for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
            let mut fields = line.split_ascii_whitespace();
            let fingerprint = fields.next().ok_or_else(|| invalid("missing tenant fingerprint"))?;
            let name = fields.next().ok_or_else(|| invalid("missing tenant name"))?;
            if fields.next().is_some() || fingerprint.len() != 64 || !fingerprint.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(invalid("expected a SHA-256 fingerprint and a tenant name"));
            }
            let mut digest = [0; 32];
            for (index, byte) in digest.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&fingerprint[index * 2..index * 2 + 2], 16)
                    .map_err(|_| invalid("invalid native tenant fingerprint"))?;
            }
            let used = names.entry(name).or_insert_with(|| Arc::new(Tenant {
                id: crate::chunk_integrity::sha256(name.as_bytes()),
                outstanding: AtomicUsize::new(0),
            }));
            if tenants.insert(digest, Arc::clone(used)).is_some() {
                return Err(invalid("repeated native tenant fingerprint"));
            }
        }
        if tenants.is_empty() {
            return Err(invalid("native tenant configuration is empty"));
        }
        Ok(Self { tenants: Arc::new(tenants), limit, stage_limit: None })
    }

    pub(super) fn reserve(&self, fingerprint: Option<[u8; 32]>) -> Result<Permit, ObjectError> {
        let used = fingerprint
            .and_then(|peer| self.tenants.get(&peer))
            .ok_or_else(|| refused("native publication requires a configured tenant"))?;
        let mut current = used.outstanding.load(Ordering::Relaxed);
        while current < self.limit.get() {
            match used.outstanding.compare_exchange_weak(current, current + 1, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return Ok(Permit { tenant: Arc::clone(used), stage_limit: self.stage_limit }),
                Err(updated) => current = updated,
            }
        }
        Err(refused("native tenant publication limit reached"))
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn refused(message: &str) -> ObjectError {
    ObjectError::PreconditionFailed(message.into())
}

/// Dropped only once the admitted request leaves execution or the consensus worker.
pub(super) struct Permit {
    tenant: Arc<Tenant>,
    stage_limit: Option<u32>,
}

impl Permit {
    pub(super) fn stage_quota(&self) -> Option<crate::native_object_outcome::NativeStageQuota> {
        self.stage_limit.map(|max_stages| crate::native_object_outcome::NativeStageQuota {
            tenant_id: self.tenant.id.to_vec(),
            max_stages,
        })
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.tenant.outstanding.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotated_credentials_share_a_limit_and_other_tenants_can_enter() {
        let configuration = format!("{} first\n{} first\n{} second\n", "01".repeat(32), "02".repeat(32), "03".repeat(32));
        let admission = NativeTenantAdmission::parse(&configuration, NonZeroUsize::new(1).unwrap()).unwrap();
        let first = admission.reserve(Some([1; 32])).unwrap();
        assert!(admission.reserve(Some([2; 32])).is_err());
        let second = admission.reserve(Some([3; 32])).unwrap();
        assert!(admission.reserve(Some([3; 32])).is_err());
        assert!(admission.reserve(Some([4; 32])).is_err());
        assert!(admission.reserve(None).is_err());
        drop(first);
        assert!(admission.reserve(Some([2; 32])).is_ok());
        drop(second);
    }

    #[test]
    fn a_fingerprint_cannot_map_to_two_tenants() {
        let configuration = format!("{0} first\n{0} second\n", "01".repeat(32));
        assert!(NativeTenantAdmission::parse(&configuration, NonZeroUsize::new(1).unwrap()).is_err());
    }
}
