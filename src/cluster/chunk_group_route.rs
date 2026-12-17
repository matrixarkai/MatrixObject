// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Quorum-confirmed inventory and committed membership for chunk client routing.
use super::{ChunkGroupCatalog, ChunkGroupConfig, ChunkMembershipFence};
use crate::ObjectError;
use prost::Message;
use std::collections::BTreeSet;

const MAX_ROUTE_LEN: usize = 65536;

fn invalid(message: &str) -> ObjectError {
    ObjectError::Corruption(message.into())
}

fn matches_route_payload(message: &impl Message, bytes: &[u8]) -> bool {
    const INLINE_ROUTE_BYTES: usize = 1024;
    if bytes.len() > INLINE_ROUTE_BYTES {
        return message.encode_to_vec() == bytes;
    }
    let mut storage = [0; INLINE_ROUTE_BYTES];
    let encoded = &mut storage[..bytes.len()];
    let mut output = &mut encoded[..];
    message.encode(&mut output).is_ok() && output.is_empty() && encoded == bytes
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct ChunkGroupRoute {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(message, optional, tag = "2")]
    pub group: Option<ChunkGroupConfig>,
    /// Empty only for fixed membership; dynamic membership requires a retained fence.
    #[prost(bytes = "vec", tag = "3")]
    pub fence: Vec<u8>,
}
impl ChunkGroupRoute {
    pub fn membership_fence(&self) -> Result<Option<ChunkMembershipFence>, ObjectError> {
        if self.version != 1 || self.encoded_len() > MAX_ROUTE_LEN {
            return Err(invalid("invalid chunk route bounds"));
        }
        let group = self
            .group
            .as_ref()
            .ok_or_else(|| invalid("chunk route inventory missing"))?;
        if group.identity.as_ref().is_some_and(|identity| identity.is_standalone_star()) {
            group.validate_star_inventory()?;
        } else if group.clone().normalized_inventory()? != *group {
            return Err(invalid("noncanonical chunk route inventory"));
        }
        let identity = group.identity.as_ref().unwrap();
        match identity.version {
            1 | 3 if self.fence.is_empty() => Ok(None),
            2 if !self.fence.is_empty() => {
                ChunkMembershipFence::from_bytes(&self.fence, identity).map(Some)
            }
            _ => Err(invalid("chunk route membership does not match inventory")),
        }
    }
    /// API sockets and node IDs for current voters; joint membership includes both sets.
    pub fn active_members(&self) -> Result<Vec<(String, u64)>, ObjectError> {
        let fence = self.membership_fence()?;
        let group = self.group.as_ref().unwrap();
        let identity = group.identity.as_ref().unwrap();
        let ids: BTreeSet<u64> = match fence {
            Some(fence) => fence
                .voters()
                .iter()
                .chain(fence.outgoing_voters())
                .copied()
                .collect(),
            None => identity.voters.iter().copied().collect(),
        };
        if ids.is_empty() || ids.len() > 14 {
            return Err(invalid("chunk route voter count exceeds bound"));
        }
        ids.into_iter()
            .map(|id| {
                let index = identity
                    .voters
                    .binary_search(&id)
                    .map_err(|_| invalid("chunk route voter outside inventory"))?;
                Ok((group.api_endpoints[index].clone(), id))
            })
            .collect()
    }
    /// Fixed standalone star sockets and their durable write threshold.
    pub fn standalone_star_route(
        &self,
    ) -> Result<Option<(Vec<String>, usize)>, ObjectError> {
        let members = self.active_members()?;
        let identity = self.group.as_ref().unwrap().identity.as_ref().unwrap();
        if !identity.is_standalone_star() {
            return Ok(None);
        }
        let quorum = members.len();
        Ok(Some((
            members.into_iter().map(|(endpoint, _)| endpoint).collect(),
            quorum,
        )))
    }
    pub(super) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > 65536 {
            return Err(invalid("chunk route exceeds size bound"));
        }
        let route = Self::decode(bytes).map_err(|_| invalid("invalid chunk route protobuf"))?;
        route.membership_fence()?;
        if !matches_route_payload(&route, bytes) {
            return Err(invalid("noncanonical chunk route protobuf"));
        }
        Ok(route)
    }
}
impl ChunkGroupCatalog {
    pub(super) fn routing_view(&self, placement_id: &str) -> Result<ChunkGroupRoute, ObjectError> {
        let group = self
            .get(placement_id)
            .cloned()
            .ok_or_else(|| ObjectError::NotFound("chunk group missing".into()))?;
        if group.identity.as_ref().is_some_and(|identity| identity.is_standalone_star()) {
            // Catalog construction validates Star inventory and rejects retained
            // membership state for it. Only the route envelope bound remains.
            let route = ChunkGroupRoute {
                version: 1,
                group: Some(group),
                fence: Vec::new(),
            };
            if route.encoded_len() > MAX_ROUTE_LEN {
                return Err(invalid("invalid chunk route bounds"));
            }
            return Ok(route);
        }
        let fence = self
            .membership_health(placement_id)?
            .map(|health| health.fence().to_bytes())
            .unwrap_or_default();
        let route = ChunkGroupRoute {
            version: 1,
            group: Some(group),
            fence,
        };
        route.membership_fence()?;
        Ok(route)
    }
}
#[derive(Clone, PartialEq, Message)]
pub(super) struct RouteRead {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub placement_id: String,
}
/// A bounded set of route reads served after one metadata read barrier.
#[derive(Clone, PartialEq, Message)]
pub(super) struct RouteReads {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, repeated, tag = "2")]
    pub placement_ids: Vec<String>,
}

/// Resume strictly after one group ID, with a bounded page of route records.
#[derive(Clone, PartialEq, Message)]
pub(super) struct RoutePageRead {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub after: String,
    #[prost(uint32, tag = "3")]
    pub limit: u32,
}
impl RoutePageRead {
    pub(super) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > 256 {
            return Err(invalid("route listing request exceeds bound"));
        }
        let request = Self::decode(bytes)
            .map_err(|_| invalid("invalid route listing request protobuf"))?;
        if request.version != 1
            || !(1..=32).contains(&request.limit)
            || request.after.len() > 128
            || !request.after.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            || !matches_route_payload(&request, bytes)
        {
            return Err(invalid("invalid route listing request"));
        }
        Ok(request)
    }
}

#[derive(Clone, Eq, PartialEq, Message)]
pub struct RoutePage {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(message, repeated, tag = "2")]
    pub routes: Vec<ChunkGroupRoute>,
    #[prost(bool, tag = "3")]
    pub has_more: bool,
}
impl RoutePage {
    pub(super) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > 32 * 65536 + 64 {
            return Err(invalid("route listing reply exceeds bound"));
        }
        let page = Self::decode(bytes)
            .map_err(|_| invalid("invalid route listing reply protobuf"))?;
        let names: Vec<_> = page.routes.iter()
            .map(|route| route.group.as_ref().map(|group| group.placement_id.as_str()))
            .collect();
        if page.version != 1
            || page.routes.len() > 32
            || (page.has_more && page.routes.is_empty())
            || page.routes.iter().any(|route| route.membership_fence().is_err())
            || names.iter().any(Option::is_none)
            || names.windows(2).any(|pair| pair[0] >= pair[1])
            || !matches_route_payload(&page, bytes)
        {
            return Err(invalid("invalid route listing reply"));
        }
        Ok(page)
    }
}
impl RouteReads {
    pub(super) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        Self::from_payload_with_max(bytes, 4)
    }

    pub(super) fn from_wide_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        Self::from_payload_with_max(bytes, 32)
    }

    fn from_payload_with_max(bytes: &[u8], max_routes: usize) -> Result<Self, ObjectError> {
        let max_payload_bytes = if max_routes <= 4 { 1024 } else { 8192 };
        if bytes.len() > max_payload_bytes {
            return Err(invalid("chunk route batch request exceeds bound"));
        }
        let request = Self::decode(bytes)
            .map_err(|_| invalid("invalid chunk route batch request protobuf"))?;
        if request.version != 1
            || !(2..=max_routes).contains(&request.placement_ids.len())
            || request.placement_ids.iter().any(|id| {
                id.is_empty()
                    || id.len() > 128
                    || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            })
            || request.placement_ids.iter().collect::<BTreeSet<_>>().len()
                != request.placement_ids.len()
            || !matches_route_payload(&request, bytes)
        {
            return Err(invalid("invalid chunk route batch request"));
        }
        Ok(request)
    }
}

#[derive(Clone, Eq, PartialEq, Message)]
pub struct RouteBatch {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(message, repeated, tag = "2")]
    pub routes: Vec<ChunkGroupRoute>,
}
impl RouteBatch {
    pub(super) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        Self::from_payload_with_max(bytes, 4)
    }

    pub(super) fn from_wide_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        Self::from_payload_with_max(bytes, 32)
    }

    fn from_payload_with_max(bytes: &[u8], max_routes: usize) -> Result<Self, ObjectError> {
        if bytes.len() > max_routes * 65536 + 64 {
            return Err(invalid("chunk route batch reply exceeds bound"));
        }
        let batch = Self::decode(bytes)
            .map_err(|_| invalid("invalid chunk route batch reply protobuf"))?;
        if batch.version != 1
            || !(2..=max_routes).contains(&batch.routes.len())
            || batch.routes.iter().any(|route| route.membership_fence().is_err())
            || batch.routes.iter().filter_map(|route| route.group.as_ref())
                .map(|group| &group.placement_id).collect::<BTreeSet<_>>().len()
                != batch.routes.len()
            || !matches_route_payload(&batch, bytes)
        {
            return Err(invalid("invalid chunk route batch reply"));
        }
        Ok(batch)
    }
}
impl RouteRead {
    pub(super) const MAX_PLACEMENT_ID_BYTES: usize = 128;

    pub(super) fn from_payload(bytes: &[u8]) -> Result<Self, ObjectError> {
        if bytes.len() > 256 {
            return Err(invalid("chunk route request exceeds bound"));
        }
        let request =
            Self::decode(bytes).map_err(|_| invalid("invalid chunk route request protobuf"))?;
        if request.version != 1
            || request.placement_id.is_empty()
            || request.placement_id.len() > Self::MAX_PLACEMENT_ID_BYTES
            || !request
                .placement_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            || !matches_route_payload(&request, bytes)
        {
            return Err(invalid("invalid chunk route request"));
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{ChunkGroupIdentity, MembershipStatus};
    fn route() -> ChunkGroupRoute {
        let identity = ChunkGroupIdentity {
            version: 2,
            group_id: 42,
            node_id: 1,
            capacity_bytes: 4096,
            max_pages: 16,
            voters: (1..=64).collect(),
            peer_endpoints: (1..=64)
                .map(|i| format!("127.0.0.1:{}", 18000 + i))
                .collect(),
            bootstrap_id: 91,
            bootstrap_voters: vec![1, 2, 3],
        };
        let status = MembershipStatus {
            version: 1,
            node_id: 1,
            term: 2,
            applied_index: 20,
            voters: (8..=14).collect(),
            outgoing_voters: (1..=7).collect(),
            learners: vec![15],
        };
        let fence = ChunkMembershipFence::from_status(&identity, &status)
            .unwrap()
            .to_bytes();
        ChunkGroupRoute {
            version: 1,
            fence,
            group: Some(ChunkGroupConfig {
                placement_id: "group-a".into(),
                failure_domain: "zone-a".into(),
                identity: Some(identity),
                api_endpoints: (1..=64)
                    .map(|i| format!("127.0.0.1:{}", 19000 + i))
                    .collect(),
                member_ids: (1..=64).map(|i| format!("member-{i}")).collect(),
            }),
        }
    }

    #[test]
    fn route_pages_bound_cursors_counts_and_order() {
        let request = RoutePageRead { version: 1, after: "group-a".into(), limit: 2 };
        assert_eq!(RoutePageRead::from_payload(&request.encode_to_vec()).unwrap(), request);
        for invalid_request in [
            RoutePageRead { limit: 0, ..request.clone() },
            RoutePageRead { limit: 33, ..request.clone() },
            RoutePageRead { after: "bad/name".into(), ..request.clone() },
        ] {
            assert!(RoutePageRead::from_payload(&invalid_request.encode_to_vec()).is_err());
        }
        let mut second = route();
        second.group.as_mut().unwrap().placement_id = "group-b".into();
        let page = RoutePage { version: 1, routes: vec![route(), second], has_more: false };
        assert_eq!(RoutePage::from_payload(&page.encode_to_vec()).unwrap(), page);
        let mut reversed = page.clone();
        reversed.routes.reverse();
        assert!(RoutePage::from_payload(&reversed.encode_to_vec()).is_err());
        let empty_more = RoutePage { version: 1, routes: Vec::new(), has_more: true };
        assert!(RoutePage::from_payload(&empty_more.encode_to_vec()).is_err());
    }

    fn star_route() -> ChunkGroupRoute {
        let mut route = route();
        let group = route.group.as_mut().unwrap();
        let identity = group.identity.as_mut().unwrap();
        identity.version = 3;
        identity.voters = vec![1, 2, 3];
        identity.peer_endpoints.clear();
        identity.bootstrap_id = 0;
        identity.bootstrap_voters.clear();
        group.api_endpoints.truncate(3);
        group.member_ids.truncate(3);
        route.fence.clear();
        route
    }

    #[test]
    fn standalone_star_route_requires_all_fixed_members() {
        let route = star_route();
        let group = route.group.as_ref().unwrap();
        let endpoints = group.api_endpoints.clone();
        let catalog = ChunkGroupCatalog::new(vec![group.clone()]).unwrap();
        assert_eq!(catalog.routing_view(&group.placement_id).unwrap(), route);
        assert_eq!(
            route.standalone_star_route().unwrap(),
            Some((endpoints, 3))
        );
        assert_eq!(
            ChunkGroupRoute::from_payload(&route.encode_to_vec()).unwrap(),
            route
        );
    }

    #[test]
    fn borrowed_star_validation_preserves_catalog_rejections() {
        let route = star_route();
        let cases: [fn(&mut ChunkGroupConfig); 9] = [
            |group| group.failure_domain.clear(),
            |group| group.api_endpoints.pop().map(drop).unwrap(),
            |group| group.member_ids[1] = group.member_ids[0].clone(),
            |group| group.member_ids[0] = group.placement_id.clone(),
            |group| group.api_endpoints[1] = group.api_endpoints[0].clone(),
            |group| group.api_endpoints[0] = "[::ffff:127.0.0.1]:9000".into(),
            |group| group.api_endpoints[0] = "[2001:0db8::1]:9000".into(),
            |group| group.api_endpoints[0] = "0.0.0.0:9000".into(),
            |group| group.identity.as_mut().unwrap().node_id = 2,
        ];
        for modify in cases {
            let mut malformed = route.clone();
            let group = malformed.group.as_mut().unwrap();
            modify(group);
            assert!(!group.clone().normalized_inventory().is_ok_and(|normalized| normalized == *group));
            assert!(ChunkGroupRoute::from_payload(&malformed.encode_to_vec()).is_err());
        }
        let mut ipv6 = route;
        ipv6.group.as_mut().unwrap().api_endpoints[0] = "[2001:db8::1]:9000".into();
        assert!(ChunkGroupRoute::from_payload(&ipv6.encode_to_vec()).is_ok());
    }

    #[cfg(all(target_os = "linux", feature = "metadata-consensus"))]
    #[test]
    #[ignore = "allocation benchmark for standalone Star inventory validation"]
    fn measure_star_inventory_validation_allocations() {
        use crate::cluster::meta_server::native_object_path_tests::allocation_measurement;
        const ITERATIONS: u64 = 128;
        let route = star_route();
        let group = route.group.as_ref().unwrap();
        allocation_measurement::start();
        for _ in 0..ITERATIONS {
            let group = std::hint::black_box(group);
            assert_eq!(group.clone().normalized_inventory().unwrap(), *group);
        }
        let (before_calls, before_bytes) = allocation_measurement::finish();
        allocation_measurement::start();
        for _ in 0..ITERATIONS {
            std::hint::black_box(group).validate_star_inventory().unwrap();
        }
        let (after_calls, after_bytes) = allocation_measurement::finish();
        eprintln!("STAR_VALIDATION_ALLOCATIONS before_calls={} before_bytes={} after_calls={} after_bytes={}",
            before_calls / ITERATIONS, before_bytes / ITERATIONS,
            after_calls / ITERATIONS, after_bytes / ITERATIONS);
    }
    #[test]
    fn routes_only_joint_voters_from_large_inventory() {
        let route = route();
        assert_eq!(
            route.active_members().unwrap(),
            (1..=14)
                .map(|id| (format!("127.0.0.1:{}", 19000 + id), id))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            ChunkGroupRoute::from_payload(&route.encode_to_vec()).unwrap(),
            route
        );
        let group = route.group.as_ref().unwrap();
        let status = MembershipStatus {
            version: 1,
            node_id: 8,
            term: 3,
            applied_index: 30,
            voters: vec![8, 9, 10],
            outgoing_voters: vec![],
            learners: vec![15],
        };
        let mut next = route.clone();
        next.fence = ChunkMembershipFence::from_status(group.identity.as_ref().unwrap(), &status)
            .unwrap()
            .to_bytes();
        assert_eq!(
            next.active_members()
                .unwrap()
                .iter()
                .map(|(_, id)| *id)
                .collect::<Vec<_>>(),
            vec![8, 9, 10]
        );
    }
    #[test]
    fn route_rejects_missing_conflicting_and_noncanonical_membership() {
        let route = route();
        for field in 0..6 {
            let mut bad = route.clone();
            match field {
                0 => bad.fence.clear(),
                1 => bad.group = None,
                2 => bad.version = 2,
                3 => {
                    bad.group
                        .as_mut()
                        .unwrap()
                        .identity
                        .as_mut()
                        .unwrap()
                        .bootstrap_id += 1
                }
                4 => {
                    bad.group
                        .as_mut()
                        .unwrap()
                        .identity
                        .as_mut()
                        .unwrap()
                        .group_id += 1
                }
                _ => bad
                    .group
                    .as_mut()
                    .unwrap()
                    .api_endpoints
                    .pop()
                    .map(|_| ())
                    .unwrap(),
            }
            assert!(ChunkGroupRoute::from_payload(&bad.encode_to_vec()).is_err());
        }
        let mut bytes = route.encode_to_vec();
        bytes.extend([0x78, 1]);
        assert!(ChunkGroupRoute::from_payload(&bytes).is_err());
        assert!(ChunkGroupRoute::from_payload(&vec![0; 65537]).is_err());
    }
    #[test]
    fn route_requests_are_bounded_and_canonical() {
        let request = RouteRead {
            version: 1,
            placement_id: "group-a".into(),
        };
        let bytes = request.encode_to_vec();
        assert_eq!(RouteRead::from_payload(&bytes).unwrap(), request);
        for id in [String::new(), "a".repeat(129), "group/a".into()] {
            assert!(RouteRead::from_payload(
                &RouteRead {
                    version: 1,
                    placement_id: id
                }
                .encode_to_vec()
            )
            .is_err());
        }
        let mut bytes = bytes;
        bytes.extend([0x78, 1]);
        assert!(RouteRead::from_payload(&bytes).is_err());
        assert!(RouteRead::from_payload(&vec![0; 257]).is_err());
    }

    #[test]
    fn route_batches_require_distinct_bounded_names_and_valid_routes() {
        let request = RouteReads {
            version: 1,
            placement_ids: vec!["group-a".into(), "group-b".into()],
        };
        assert_eq!(RouteReads::from_payload(&request.encode_to_vec()).unwrap(), request);
        let mut bad = request.clone();
        bad.placement_ids[1] = bad.placement_ids[0].clone();
        assert!(RouteReads::from_payload(&bad.encode_to_vec()).is_err());
        bad.placement_ids = vec!["group/a".into(), "group-b".into()];
        assert!(RouteReads::from_payload(&bad.encode_to_vec()).is_err());
        bad.placement_ids = (0..5).map(|i| format!("group-{i}")).collect();
        assert!(RouteReads::from_payload(&bad.encode_to_vec()).is_err());
        assert_eq!(
            RouteReads::from_wide_payload(&bad.encode_to_vec()).unwrap(),
            bad
        );
        let wide_request = RouteReads {
            version: 1,
            placement_ids: (0..32).map(|i| format!("group-{i}")).collect(),
        };
        assert_eq!(
            RouteReads::from_wide_payload(&wide_request.encode_to_vec()).unwrap(),
            wide_request
        );
        let too_wide = RouteReads {
            version: 1,
            placement_ids: (0..33).map(|i| format!("group-{i}")).collect(),
        };
        assert!(RouteReads::from_wide_payload(&too_wide.encode_to_vec()).is_err());

        let first = route();
        let mut second = first.clone();
        second.group.as_mut().unwrap().placement_id = "group-b".into();
        let batch = RouteBatch { version: 1, routes: vec![first.clone(), second] };
        assert_eq!(RouteBatch::from_payload(&batch.encode_to_vec()).unwrap(), batch);
        let wide_batch = RouteBatch {
            version: 1,
            routes: (0..32)
                .map(|i| {
                    let mut value = route();
                    value.group.as_mut().unwrap().placement_id = format!("group-{i}");
                    value
                })
                .collect(),
        };
        assert!(RouteBatch::from_payload(&wide_batch.encode_to_vec()).is_err());
        assert_eq!(
            RouteBatch::from_wide_payload(&wide_batch.encode_to_vec()).unwrap(),
            wide_batch
        );
        let duplicate = RouteBatch { version: 1, routes: vec![first.clone(), first] };
        assert!(RouteBatch::from_payload(&duplicate.encode_to_vec()).is_err());
        let mut truncated = batch.encode_to_vec();
        truncated.pop();
        assert!(RouteBatch::from_payload(&truncated).is_err());
    }
}
