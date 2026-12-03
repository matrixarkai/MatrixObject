// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Stable native object identities and version-fenced public names.
use crate::{ObjectError, ObjectId};
use imbl::OrdMap;
use prost::Message;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct NativeObjectNames {
    anchors: OrdMap<u64, ObjectId>,
    anchor_names: OrdMap<ObjectId, u64>,
    names: OrdMap<ObjectId, NameBinding>,
    name_counts: OrdMap<u64, usize>,
    encoded_bound: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct NameBinding {
    pub object_identity: u64,
    pub position: u64,
}

#[derive(Clone, PartialEq, Eq, Message)]
pub(crate) struct NativeNamesImage {
    #[prost(message, repeated, tag = "1")]
    anchors: Vec<NameRecord>,
    #[prost(message, repeated, tag = "2")]
    names: Vec<NameRecord>,
}

#[derive(Clone, PartialEq, Eq, Message)]
struct NameRecord {
    #[prost(string, tag = "1")]
    bucket: String,
    #[prost(string, tag = "2")]
    key: String,
    #[prost(uint64, tag = "3")]
    object_identity: u64,
    #[prost(uint64, tag = "4")]
    position: u64,
}

fn refused(s: &str) -> ObjectError {
    ObjectError::PreconditionFailed(s.into())
}

fn validate_name(id: &ObjectId) -> Result<(), ObjectError> {
    crate::validate_bucket(&id.bucket)?;
    crate::validate_key(&id.key)
}

fn record_bound(id: &ObjectId) -> usize {
    id.bucket.len() + id.key.len() + 64
}

impl NativeObjectNames {
    pub(crate) fn encoded_bound(&self) -> usize {
        self.encoded_bound
    }

    pub(crate) fn anchors(&self) -> impl Iterator<Item = &ObjectId> {
        self.name_counts.keys().filter_map(|identity| self.anchors.get(identity))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.anchors.is_empty()
    }

    pub(crate) fn resolve(&self, name: &ObjectId) -> Option<(NameBinding, &ObjectId)> {
        let binding = *self.names.get(name)?;
        self.anchors.get(&binding.object_identity).map(|anchor| (binding, anchor))
    }

    /// An unlinked original name still reserves the catalog key for existing aliases.
    pub(crate) fn reserves(&self, name: &ObjectId) -> bool {
        self.anchor_names.contains_key(name)
    }

    pub(crate) fn is_retired_anchor(&self, name: &ObjectId) -> bool {
        self.anchor_names.get(name)
            .is_some_and(|identity| !self.name_counts.contains_key(identity))
    }

    /// Drop the canonical key reservation after no pinned generation can refer to it.
    pub(crate) fn forget_retired_anchor(&mut self, name: &ObjectId) -> usize {
        let Some(&identity) = self.anchor_names.get(name) else { return 0 };
        if self.name_counts.contains_key(&identity) {
            return 0;
        }
        self.anchor_names.remove(name);
        self.anchors.remove(&identity);
        let removed = record_bound(name);
        self.encoded_bound -= removed;
        removed
    }

    pub(crate) fn register(
        &mut self,
        anchor: ObjectId,
        position: u64,
    ) -> Result<NameBinding, ObjectError> {
        validate_name(&anchor)?;
        if position == 0 || self.anchors.contains_key(&position)
            || self.reserves(&anchor) || self.names.contains_key(&anchor)
        {
            return Err(refused("native object identity or name already belongs to a record"));
        }
        let binding = NameBinding { object_identity: position, position };
        self.encoded_bound += 2 * record_bound(&anchor);
        self.anchors.insert(position, anchor.clone());
        self.anchor_names.insert(anchor.clone(), position);
        self.names.insert(anchor, binding);
        self.name_counts.insert(position, 1);
        Ok(binding)
    }

    pub(crate) fn link(
        &mut self,
        source: &ObjectId,
        expected: NameBinding,
        name: ObjectId,
        position: u64,
    ) -> Result<NameBinding, ObjectError> {
        validate_name(&name)?;
        let (current, anchor) = self.resolve(source)
            .ok_or_else(|| refused("native source name is missing"))?;
        if current != expected || position <= current.position
            || name.bucket != anchor.bucket || self.reserves(&name) || self.names.contains_key(&name)
        {
            return Err(refused("native source changed or destination name is unavailable"));
        }
        let binding = NameBinding { object_identity: current.object_identity, position };
        self.encoded_bound += record_bound(&name);
        self.names.insert(name, binding);
        let count = self.name_counts.get_mut(&binding.object_identity)
            .expect("resolved source must have a public name");
        *count += 1;
        Ok(binding)
    }

    pub(crate) fn unlink(
        &mut self,
        name: &ObjectId,
        expected: NameBinding,
    ) -> Result<bool, ObjectError> {
        if self.names.get(name) != Some(&expected) {
            return Err(refused("native name binding changed"));
        }
        self.encoded_bound -= record_bound(name);
        self.names.remove(name);
        let count = self.name_counts.get_mut(&expected.object_identity)
            .expect("linked object must have a public name");
        *count -= 1;
        let final_name = *count == 0;
        if final_name {
            self.name_counts.remove(&expected.object_identity);
        }
        Ok(final_name)
    }

    pub(crate) fn image(&self) -> NativeNamesImage {
        let record = |id: &ObjectId, object_identity, position| NameRecord {
            bucket: id.bucket.to_string(),
            key: id.key.to_string(),
            object_identity,
            position,
        };
        NativeNamesImage {
            anchors: self.anchors.iter().map(|(&position, id)| record(id, position, position)).collect(),
            names: self.names.iter().map(|(id, binding)| {
                record(id, binding.object_identity, binding.position)
            }).collect(),
        }
    }

    pub(crate) fn restore(image: NativeNamesImage, last_position: u64) -> Result<Self, ObjectError> {
        let invalid = || ObjectError::Corruption("invalid native object names image".into());
        let mut table = Self::default();
        let mut previous = 0;
        for record in image.anchors {
            let id = ObjectId::new(record.bucket, record.key);
            validate_name(&id)?;
            if record.object_identity != record.position || record.position <= previous
                || record.position > last_position || table.reserves(&id)
            {
                return Err(invalid());
            }
            previous = record.position;
            table.encoded_bound += record_bound(&id);
            table.anchor_names.insert(id.clone(), record.position);
            table.anchors.insert(record.position, id);
        }
        let mut previous = None;
        let mut positions = imbl::OrdSet::new();
        for record in image.names {
            let id = ObjectId::new(record.bucket, record.key);
            validate_name(&id)?;
            let anchor = table.anchors.get(&record.object_identity).ok_or_else(invalid)?;
            if previous.as_ref().is_some_and(|previous| previous >= &id)
                || id.bucket != anchor.bucket || record.position < record.object_identity
                || record.position > last_position || positions.contains(&record.position)
                || (record.position == record.object_identity) != (id == *anchor)
                || (id != *anchor && table.reserves(&id))
            {
                return Err(invalid());
            }
            previous = Some(id.clone());
            positions.insert(record.position);
            table.encoded_bound += record_bound(&id);
            table.names.insert(id, NameBinding {
                object_identity: record.object_identity, position: record.position,
            });
            *table.name_counts.entry(record.object_identity).or_insert(0) += 1;
        }
        Ok(table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_names_do_not_rebind_and_recover_through_unlink() {
        let original = ObjectId::new("bucket", "original");
        let alternate = ObjectId::new("bucket", "alternate");
        let mut names = NativeObjectNames::default();
        assert!(names.is_empty());
        let first = names.register(original.clone(), 10).unwrap();
        let alias = names.link(&original, first, alternate.clone(), 11).unwrap();
        assert!(names.link(&original, first, alternate.clone(), 12).is_err());
        assert!(names.link(&original, first, ObjectId::new("other-bucket", "alias"), 12).is_err());
        assert!(!names.unlink(&alternate, alias).unwrap());
        let next = names.link(&original, first, alternate.clone(), 13).unwrap();
        assert!(names.unlink(&alternate, alias).is_err());
        assert!(!names.unlink(&original, first).unwrap());
        assert!(names.resolve(&original).is_none());
        assert!(names.reserves(&original));
        assert_eq!(names.resolve(&alternate), Some((next, &original)));

        let encoded = names.image().encode_to_vec();
        let image = NativeNamesImage::decode(encoded.as_slice()).unwrap();
        let mut reopened = NativeObjectNames::restore(image, 14).unwrap();
        assert_eq!(reopened, names);
        assert_eq!(reopened.image().encode_to_vec(), encoded);
        assert!(reopened.unlink(&alternate, next).unwrap());
        assert!(reopened.resolve(&alternate).is_none());
        assert!(reopened.reserves(&original));
    }
}
