// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Erasure-coded pages across Star members, encoded and decoded by the client.
//!
//! A [`StripedReplicaSet`] talks to the chunk servers of one Star directly. Instead of copying a
//! page to every member it cuts the page into fixed units and gives each member a DIFFERENT
//! unit of every stripe group, plus one XOR redundancy unit per group. The layout arithmetic and
//! the single-unit rebuild are [`EcStripeLayout`] and [`reconstruct_stripe_unit`]; this module is
//! the part that moves the units over sockets. See `docs/erasure-coded-stripes.md`.
//!
//! # Addressing
//!
//! Every member holds exactly one unit of each group, so member `r` stores group `g`'s unit at its
//! own page offset `g * (unit_bytes + 8)`: a member's page is dense, one slot per group, with no
//! holes. A slot is an 8-byte little-endian version and then the unit, written in one member call.
//! Which unit that is rotates with the group ([`EcStripeLayout::replica_for`]).
//!
//! # What the caller owns
//!
//! The members do not know a page is striped, and a short unit is indistinguishable from a lost
//! one, so the CALLER supplies the page's logical length on every call, from the object manifest
//! that owns it. A member that returns fewer bytes than the length implies is treated as having
//! lost that unit and the unit is rebuilt from the other members.
//!
//! # What is and is not guaranteed
//!
//! - A write needs EVERY member. A write acknowledged by fewer would spend the one loss the layout
//!   tolerates, so it is refused up front and nothing is sent.
//! - A read survives one member being down, unreachable, restarted empty or returning short data.
//!   Two lost units in one group are an error, never invented bytes.
//! - Within one group, data units are written before the redundancy unit, and every unit carries
//!   the version of the write that stored it. A writer that dies in between leaves some units of
//!   a group at the new version and some at the old one. A read never combines units of two
//!   versions: it rebuilds from the units that share a version when enough of them do (two of
//!   three), and otherwise refuses with an error rather than invent bytes. A repeat of the
//!   interrupted write is idempotent and brings the group to one version again. A corrupt byte on
//!   a member that still answers is NOT detected here; the object's own digest catches it.
//!   A read of data units that agree never reads redundancy, so a stale redundancy unit is only
//!   noticed by a read that needs it.
//! - Pages only grow: `write` accepts an offset up to the current length, never past it.
use super::client::{RemoteReplicaClient, ReplicaClientOptions};
use crate::{reconstruct_stripe_unit, EcStripeLayout, ObjectError, PageId};

/// The largest stripe unit. A member call carries at least one whole slot of it.
const MAX_UNIT_BYTES: usize = 512 * 1024;
/// Bytes of the version header in front of every unit a member stores.
const VERSION_BYTES: usize = 8;
/// Bytes of one member write or read. Well under the frame limit, so a long page is a few calls,
/// and room for one whole slot (a version header and the largest unit).
const MEMBER_IO_BYTES: usize = MAX_UNIT_BYTES + 8 * 1024;
/// Groups decoded at a time while repairing, bounding the memory a repair holds.
const REPAIR_GROUPS_PER_BATCH: u64 = 256;

struct Member {
    endpoint: String,
    client: Option<RemoteReplicaClient>,
}

/// What a repair did to the member it rebuilt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StripedRepairReport {
    /// Bytes written to the repaired member.
    pub bytes_written: u64,
    /// Units rebuilt from the other members (the rest were redundancy recomputed from data).
    pub units_reconstructed: u64,
}

/// The client for erasure-coded pages over the members of one Star.
pub struct StripedReplicaSet {
    layout: EcStripeLayout,
    members: Vec<Member>,
    options: ReplicaClientOptions,
    reconstructed_units: u64,
    last_version: u64,
}

/// One decoded group: the real bytes of each data unit and the version the group was written at.
struct DecodedGroup {
    units: Vec<Vec<u8>>,
    version: u64,
}

/// A slot read off a member: the version header split from the unit bytes.
fn split_slot(slot: &[u8]) -> (u64, Vec<u8>) {
    let mut version = [0u8; VERSION_BYTES];
    version.copy_from_slice(&slot[..VERSION_BYTES]);
    (u64::from_le_bytes(version), slot[VERSION_BYTES..].to_vec())
}

/// The redundancy unit of one group: XOR of its data units, as long as the first of them, because
/// every later unit is no longer and the bytes past a short unit are zero.
fn redundancy_unit(units: &[Vec<u8>]) -> Vec<u8> {
    let mut redundancy = units[0].clone();
    for unit in &units[1..] {
        for (at, byte) in unit.iter().enumerate() {
            redundancy[at] ^= byte;
        }
    }
    redundancy
}

enum Role {
    Data(usize),
    Redundancy,
}

impl StripedReplicaSet {
    /// Connect to `endpoints`, one per member, in Star order.
    ///
    /// A member that cannot be reached is not an error here: the set is usable for degraded reads
    /// and for repairing that member once it is back. One unit of XOR redundancy is the only
    /// supported shape, so `redundancy_units` other than one is refused rather than approximated.
    pub fn connect(
        endpoints: &[String],
        redundancy_units: usize,
        unit_bytes: usize,
        options: &ReplicaClientOptions,
    ) -> Result<Self, ObjectError> {
        if redundancy_units != 1 {
            return Err(ObjectError::InvalidArgument(
                "XOR redundancy recovers exactly one lost unit per group, so exactly one redundancy unit is supported".into(),
            ));
        }
        if unit_bytes > MAX_UNIT_BYTES {
            return Err(ObjectError::InvalidArgument(format!(
                "a stripe unit is at most {MAX_UNIT_BYTES} bytes"
            )));
        }
        let layout = EcStripeLayout::for_replicas(endpoints.len(), redundancy_units, unit_bytes)?;
        let distinct: std::collections::BTreeSet<_> = endpoints.iter().collect();
        if distinct.len() != endpoints.len() {
            return Err(ObjectError::InvalidArgument(
                "each member of a striped set must be a distinct endpoint".into(),
            ));
        }
        let mut set = Self {
            layout,
            members: endpoints
                .iter()
                .map(|endpoint| Member { endpoint: endpoint.clone(), client: None })
                .collect(),
            options: options.clone(),
            reconstructed_units: 0,
            last_version: 0,
        };
        for index in 0..set.members.len() {
            let _ = set.client(index);
        }
        Ok(set)
    }

    /// The layout in force.
    pub fn layout(&self) -> EcStripeLayout {
        self.layout
    }

    /// Units rebuilt from the other members since this set was created, by reads, writes and
    /// repairs. Zero means no read or write ever needed redundancy.
    pub fn reconstructed_units(&self) -> u64 {
        self.reconstructed_units
    }

    /// Which members answer a ping right now, in Star order. Reconnects members that were down.
    pub fn members_up(&mut self) -> Vec<bool> {
        (0..self.members.len())
            .map(|index| {
                let answered = self.client(index).is_some_and(|client| client.ping().is_ok());
                if !answered {
                    // A connection that cannot answer is dropped so the next call reconnects.
                    self.members[index].client = None;
                    return self.client(index).is_some_and(|client| client.ping().is_ok());
                }
                true
            })
            .collect()
    }

    fn client(&mut self, index: usize) -> Option<&mut RemoteReplicaClient> {
        let member = &mut self.members[index];
        if member.client.is_none() {
            member.client = RemoteReplicaClient::connect(&member.endpoint, &self.options).ok();
        }
        member.client.as_mut()
    }

    fn role(&self, member: usize, group: u64) -> Role {
        let n = self.layout.group_units();
        let unit = (member + n - (group % n as u64) as usize) % n;
        if unit < self.layout.data_units {
            Role::Data(unit)
        } else {
            Role::Redundancy
        }
    }

    /// Real bytes of data unit `unit` of `group` in a page `logical_len` long.
    fn data_unit_len(&self, group: u64, unit: usize, logical_len: u64) -> usize {
        let unit_bytes = self.layout.unit_bytes as u64;
        let start = (group * self.layout.data_units as u64 + unit as u64) * unit_bytes;
        logical_len.saturating_sub(start).min(unit_bytes) as usize
    }

    /// Bytes member `member` holds for `group`: its data unit, or the redundancy unit, which is as
    /// long as the group's first data unit because the rest of it is zero.
    fn member_unit_len(&self, member: usize, group: u64, logical_len: u64) -> usize {
        match self.role(member, group) {
            Role::Data(unit) => self.data_unit_len(group, unit, logical_len),
            Role::Redundancy => self.data_unit_len(group, 0, logical_len),
        }
    }

    fn groups_of(&self, logical_len: u64) -> u64 {
        logical_len.div_ceil(self.layout.group_data_bytes() as u64)
    }

    /// Bytes member `member` stores for `group`: a version header, then its unit. A unit with no
    /// bytes in this page has no slot at all.
    fn slot_len(&self, member: usize, group: u64, logical_len: u64) -> usize {
        match self.member_unit_len(member, group, logical_len) {
            0 => 0,
            len => VERSION_BYTES + len,
        }
    }

    /// Where `group`'s slot starts on a member. Every group before the last is full, so this does
    /// not depend on the page's length.
    fn slot_start(&self, group: u64) -> u64 {
        group * (self.layout.unit_bytes + VERSION_BYTES) as u64
    }

    /// The slot `member` holds for `group`, split into version and unit bytes, out of a buffer
    /// fetched for groups starting at `first`. `None` if the member supplied nothing.
    fn slot_of(
        &self,
        buffers: &[Option<Vec<u8>>],
        first: u64,
        member: usize,
        group: u64,
        logical_len: u64,
    ) -> Option<(u64, Vec<u8>)> {
        let buffer = buffers[member].as_ref()?;
        let before: usize = (first..group).map(|g| self.slot_len(member, g, logical_len)).sum();
        let len = self.slot_len(member, group, logical_len);
        Some(split_slot(&buffer[before..before + len]))
    }

    /// The slots of `member`'s page for groups `first..=last`, or `None` if the member cannot
    /// supply every one of them: down, unreachable, never had the page, or short.
    fn fetch(
        &mut self,
        member: usize,
        page: &PageId,
        first: u64,
        last: u64,
        logical_len: u64,
    ) -> Option<Vec<u8>> {
        let want: usize = (first..=last).map(|g| self.slot_len(member, g, logical_len)).sum();
        if want == 0 {
            return Some(Vec::new());
        }
        let start = self.slot_start(first);
        let mut out = Vec::with_capacity(want);
        while out.len() < want {
            let take = (want - out.len()).min(MEMBER_IO_BYTES);
            let client = self.client(member)?;
            match client.read_chunk(page, start + out.len() as u64, take as u64) {
                Ok(read) if read.data.len() == take => out.extend_from_slice(&read.data),
                Ok(_) | Err(ObjectError::NotFound(_)) => return None,
                Err(_) => {
                    self.members[member].client = None;
                    return None;
                }
            }
        }
        Some(out)
    }

    /// Decode the data units of groups `first..=last`. `exclude` is treated as lost whether or
    /// not it answers, which is how a repair rebuilds from everyone else.
    ///
    /// Every unit carries the version of the write that stored it. A group whose units disagree
    /// was left half written by a writer that died: the units that agree with at least as many
    /// others as a rebuild needs are the group's state, and a unit at another version is treated
    /// as lost and rebuilt from them. When no version has enough units to rebuild from, the group
    /// is refused, never decoded from units of two different writes.
    fn decode_groups(
        &mut self,
        page: &PageId,
        first: u64,
        last: u64,
        logical_len: u64,
        exclude: Option<usize>,
    ) -> Result<Vec<DecodedGroup>, ObjectError> {
        let n = self.members.len();
        let k = self.layout.data_units;
        let unit_bytes = self.layout.unit_bytes;
        // A member that holds no data unit with bytes in the span has nothing a plain read needs.
        let holds_data = |set: &Self, member: usize| {
            (first..=last).any(|g| matches!(set.role(member, g), Role::Data(_)) && set.member_unit_len(member, g, logical_len) > 0)
        };
        let mut buffers: Vec<Option<Vec<u8>>> = vec![None; n];
        let mut fetched = vec![false; n];
        for member in 0..n {
            if Some(member) == exclude || !holds_data(self, member) {
                continue;
            }
            fetched[member] = true;
            buffers[member] = self.fetch(member, page, first, last, logical_len);
        }
        let any_lost = (first..=last).any(|g| {
            (0..n).any(|m| {
                matches!(self.role(m, g), Role::Data(_))
                    && self.member_unit_len(m, g, logical_len) > 0
                    && (Some(m) == exclude || (fetched[m] && buffers[m].is_none()))
            })
        });
        // Data units written by different writes cannot be returned together: the redundancy
        // unit says which of them is the group's state.
        let torn = (first..=last).any(|g| {
            let mut versions = (0..n)
                .filter(|m| matches!(self.role(*m, g), Role::Data(_)) && self.slot_len(*m, g, logical_len) > 0)
                .filter_map(|m| self.slot_of(&buffers, first, m, g, logical_len).map(|slot| slot.0));
            versions.next().is_some_and(|head| versions.any(|version| version != head))
        });
        if any_lost || torn {
            for member in 0..n {
                if !fetched[member] && Some(member) != exclude {
                    fetched[member] = true;
                    buffers[member] = self.fetch(member, page, first, last, logical_len);
                }
            }
        }
        let mut groups = Vec::with_capacity((last - first + 1) as usize);
        for group in first..=last {
            let mut data: Vec<Option<(u64, Vec<u8>)>> = vec![None; k];
            let mut empty = vec![false; k];
            let mut redundancy: Option<(u64, Vec<u8>)> = None;
            // Units with no bytes carry no version and agree with any version.
            let mut wild = 0usize;
            for member in 0..n {
                let len = self.member_unit_len(member, group, logical_len);
                let slot = if len == 0 { None } else { self.slot_of(&buffers, first, member, group, logical_len) };
                match self.role(member, group) {
                    Role::Data(unit) if len == 0 => {
                        empty[unit] = true;
                        wild += 1;
                    }
                    Role::Data(unit) => data[unit] = slot,
                    Role::Redundancy if len == 0 => wild += 1,
                    Role::Redundancy => redundancy = slot,
                }
            }
            let unavailable = (0..k).filter(|unit| data[*unit].is_none() && !empty[*unit]).count();
            let versions: Vec<u64> = data.iter().flatten().map(|slot| slot.0).collect();
            let agree = versions.windows(2).all(|pair| pair[0] == pair[1]);
            let lost_message = || {
                ObjectError::Corruption(format!(
                    "group {group} of a striped page has lost more than one unit; one unit of redundancy recovers one"
                ))
            };
            let version = if unavailable == 0 && agree {
                versions.first().copied().unwrap_or(0)
            } else {
                let mut candidates = versions.clone();
                candidates.extend(redundancy.iter().map(|slot| slot.0));
                candidates.sort_unstable();
                candidates.dedup();
                let supported: Vec<u64> = candidates
                    .into_iter()
                    .filter(|version| {
                        let held = data.iter().flatten().filter(|slot| slot.0 == *version).count()
                            + redundancy.iter().filter(|slot| slot.0 == *version).count();
                        held + wild >= k
                    })
                    .collect();
                match supported.as_slice() {
                    [version] => *version,
                    _ if unavailable >= 2 || (unavailable >= 1 && redundancy.is_none()) => return Err(lost_message()),
                    _ => {
                        return Err(ObjectError::Corruption(format!(
                            "group {group} of a striped page was left half written: its units are at different versions and no version has enough units to rebuild from"
                        )))
                    }
                }
            };
            let mut units: Vec<Option<Vec<u8>>> = (0..k)
                .map(|unit| {
                    if empty[unit] {
                        return Some(Vec::new());
                    }
                    match data[unit].take() {
                        Some((held, bytes)) if held == version => Some(bytes),
                        _ => None,
                    }
                })
                .collect();
            let redundancy = redundancy.and_then(|(held, mut bytes)| {
                (held == version).then(|| {
                    bytes.resize(unit_bytes, 0);
                    bytes
                })
            });
            let missing: Vec<usize> = (0..k).filter(|unit| units[*unit].is_none()).collect();
            match (missing.len(), redundancy.as_ref()) {
                (0, _) => {}
                (1, Some(redundancy)) => {
                    let offered: Vec<Option<&[u8]>> = units.iter().map(|unit| unit.as_deref()).collect();
                    let mut rebuilt = reconstruct_stripe_unit(&self.layout, &offered, redundancy)?;
                    rebuilt.truncate(self.data_unit_len(group, missing[0], logical_len));
                    units[missing[0]] = Some(rebuilt);
                    self.reconstructed_units += 1;
                }
                _ => return Err(lost_message()),
            }
            groups.push(DecodedGroup { units: units.into_iter().map(Option::unwrap_or_default).collect(), version });
        }
        Ok(groups)
    }

    /// A version no earlier write of this page has carried: later than `seen`, later than any this
    /// set handed out, and later than the clock, so writers that never met still differ.
    fn next_version(&mut self, seen: u64) -> u64 {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos() as u64);
        let version = now.max(seen.saturating_add(1)).max(self.last_version.saturating_add(1));
        self.last_version = version;
        version
    }

    /// Read `length` bytes at `offset` of a page that is `logical_len` bytes long.
    ///
    /// Reads from the data units and touches redundancy only when a unit is lost, in which case
    /// the lost unit is rebuilt and [`Self::reconstructed_units`] counts it.
    pub fn read(
        &mut self,
        page: &PageId,
        offset: u64,
        length: u64,
        logical_len: u64,
    ) -> Result<Vec<u8>, ObjectError> {
        let end = offset
            .checked_add(length)
            .filter(|end| *end <= logical_len)
            .ok_or_else(|| ObjectError::InvalidArgument("a striped read reaches past the page".into()))?;
        if length == 0 {
            return Ok(Vec::new());
        }
        let group_bytes = self.layout.group_data_bytes() as u64;
        let (first, last) = (offset / group_bytes, (end - 1) / group_bytes);
        let groups = self.decode_groups(page, first, last, logical_len, None)?;
        let mut out = Vec::with_capacity(length as usize);
        for (index, decoded) in groups.iter().enumerate() {
            let base = (first + index as u64) * group_bytes;
            let joined: Vec<u8> = decoded.units.concat();
            let from = offset.saturating_sub(base) as usize;
            let to = (end - base).min(joined.len() as u64) as usize;
            out.extend_from_slice(&joined[from..to]);
        }
        Ok(out)
    }

    /// Write `data` at `offset` of a page that is `old_len` bytes long; returns the new length.
    ///
    /// `offset` may be anywhere up to `old_len`: a write overwrites or appends, never leaves a
    /// hole. Every member must be reachable, and none is written to otherwise.
    pub fn write(
        &mut self,
        page: &PageId,
        offset: u64,
        data: &[u8],
        old_len: u64,
    ) -> Result<u64, ObjectError> {
        if offset > old_len {
            return Err(ObjectError::InvalidArgument(
                "a striped write may not leave a hole past the end of the page".into(),
            ));
        }
        if data.is_empty() {
            return Ok(old_len);
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| ObjectError::InvalidArgument("striped write offset overflows".into()))?;
        let new_len = old_len.max(end);
        for member in 0..self.members.len() {
            if self.client(member).is_none() {
                return Err(ObjectError::PreconditionFailed(format!(
                    "a striped write needs every member and {} is not reachable",
                    self.members[member].endpoint
                )));
            }
        }
        let group_bytes = self.layout.group_data_bytes() as u64;
        let unit_bytes = self.layout.unit_bytes as u64;
        let (first, last) = (offset / group_bytes, (end - 1) / group_bytes);
        let k = self.layout.data_units;
        // Only a group the write does not cover entirely has old bytes worth keeping.
        let needs_old = |group: u64| {
            let (start, stop) = (group * group_bytes, ((group + 1) * group_bytes).min(old_len));
            stop > start && !(offset <= start && end >= stop)
        };
        let mut new_groups: Vec<Vec<Vec<u8>>> = Vec::with_capacity((last - first + 1) as usize);
        let mut seen_version = 0u64;
        for group in first..=last {
            let mut units: Vec<Vec<u8>> = if needs_old(group) {
                let decoded = self.decode_groups(page, group, group, old_len, None)?.remove(0);
                seen_version = seen_version.max(decoded.version);
                decoded.units
            } else {
                vec![Vec::new(); k]
            };
            for (unit, bytes) in units.iter_mut().enumerate() {
                let start = (group * k as u64 + unit as u64) * unit_bytes;
                let stop = (start + unit_bytes).min(new_len);
                if stop <= start {
                    continue;
                }
                bytes.resize((stop - start) as usize, 0);
                let (from, to) = (offset.max(start), end.min(stop));
                if from < to {
                    bytes[(from - start) as usize..(to - start) as usize]
                        .copy_from_slice(&data[(from - offset) as usize..(to - offset) as usize]);
                }
            }
            new_groups.push(units);
        }
        // One contiguous write per member covers every group of the span: each member holds
        // exactly one unit per group, so its units are adjacent in its own page.
        // Every unit this write stores carries its version, in the same member write as the unit.
        let version = self.next_version(seen_version).to_le_bytes();
        let n = self.members.len();
        let mut per_member: Vec<Vec<u8>> = vec![Vec::new(); n];
        for (index, units) in new_groups.iter().enumerate() {
            let group = first + index as u64;
            let redundancy = redundancy_unit(units);
            for (member, buffer) in per_member.iter_mut().enumerate() {
                match self.role(member, group) {
                    Role::Data(unit) if units[unit].is_empty() => {}
                    Role::Data(unit) => {
                        buffer.extend_from_slice(&version);
                        buffer.extend_from_slice(&units[unit]);
                    }
                    Role::Redundancy => {
                        buffer.extend_from_slice(&version);
                        buffer.extend_from_slice(&redundancy);
                    }
                }
            }
        }
        let start = self.slot_start(first);
        // Members that hold data in the span first, a redundancy-only member last.
        let (mut order, redundancy_only): (Vec<usize>, Vec<usize>) = (0..n)
            .partition(|member| (first..=last).any(|g| matches!(self.role(*member, g), Role::Data(_))));
        order.extend(redundancy_only);
        for member in order {
            self.write_member(member, page, start, &per_member[member])?;
        }
        Ok(new_len)
    }

    fn write_member(&mut self, member: usize, page: &PageId, start: u64, bytes: &[u8]) -> Result<(), ObjectError> {
        // A call ends on a slot boundary, so a unit never reaches a member without its version.
        let slot = self.layout.unit_bytes + VERSION_BYTES;
        let call_bytes = MEMBER_IO_BYTES / slot * slot;
        let mut done = 0usize;
        while done < bytes.len() {
            let take = (bytes.len() - done).min(call_bytes);
            let endpoint = self.members[member].endpoint.clone();
            let client = self.client(member).ok_or_else(|| {
                ObjectError::PreconditionFailed(format!("striped member {endpoint} is not reachable"))
            })?;
            if let Err(error) = client.write_chunk(page.clone(), start + done as u64, &bytes[done..done + take]) {
                self.members[member].client = None;
                return Err(error);
            }
            done += take;
        }
        Ok(())
    }

    /// The members whose copy of a page `logical_len` long is not the length it must be: missing,
    /// short (a member that restarted empty or missed the page), or longer than any unit it holds.
    ///
    /// A published striped page is written whole and never changed, so its length on a member says
    /// whether the member has it. Every member must answer: a member that cannot be reached is an
    /// error, because nothing can be said about its page.
    pub fn check(&mut self, page: &PageId, logical_len: u64) -> Result<Vec<usize>, ObjectError> {
        let groups = self.groups_of(logical_len);
        let mut behind = Vec::new();
        for member in 0..self.members.len() {
            let expected: u64 = (0..groups).map(|group| self.slot_len(member, group, logical_len) as u64).sum();
            let endpoint = self.members[member].endpoint.clone();
            let client = self.client(member).ok_or_else(|| {
                ObjectError::PreconditionFailed(format!(
                    "striped member {endpoint} is not reachable, so its page cannot be checked"
                ))
            })?;
            let held = match client.head_chunk(page) {
                Ok(head) => head.logical_length,
                Err(ObjectError::NotFound(_)) => 0,
                Err(error) => {
                    self.members[member].client = None;
                    return Err(error);
                }
            };
            if held != expected {
                behind.push(member);
            }
        }
        Ok(behind)
    }

    /// Rebuild every unit member `member` should hold for a page `logical_len` long, from the
    /// other members, and write them to it.
    ///
    /// The member may be fresh, restarted empty or hold stale units: its page is overwritten, and
    /// its old content is never consulted. Fails if another member is also lost, since a second
    /// loss in any group leaves nothing to rebuild from.
    pub fn repair(
        &mut self,
        page: &PageId,
        member: usize,
        logical_len: u64,
    ) -> Result<StripedRepairReport, ObjectError> {
        if member >= self.members.len() {
            return Err(ObjectError::InvalidArgument("no such striped member".into()));
        }
        if self.client(member).is_none() {
            return Err(ObjectError::PreconditionFailed(format!(
                "striped member {} is not reachable, so it cannot be repaired",
                self.members[member].endpoint
            )));
        }
        let before = self.reconstructed_units;
        let total = self.groups_of(logical_len);
        let mut bytes_written = 0u64;
        let mut group = 0u64;
        while group < total {
            let last = (group + REPAIR_GROUPS_PER_BATCH - 1).min(total - 1);
            // The repaired member is excluded from the decode, so every data unit it holds is
            // rebuilt from the others, and `reconstructed_units` is the repair's cost.
            let decoded = self.decode_groups(page, group, last, logical_len, Some(member))?;
            let mut buffer = Vec::new();
            for (index, decoded) in decoded.iter().enumerate() {
                // The repaired member rejoins at the version the others agree on.
                let version = decoded.version.to_le_bytes();
                match self.role(member, group + index as u64) {
                    Role::Data(unit) if decoded.units[unit].is_empty() => {}
                    Role::Data(unit) => {
                        buffer.extend_from_slice(&version);
                        buffer.extend_from_slice(&decoded.units[unit]);
                    }
                    Role::Redundancy => {
                        buffer.extend_from_slice(&version);
                        buffer.extend_from_slice(&redundancy_unit(&decoded.units));
                    }
                }
            }
            self.write_member(member, page, self.slot_start(group), &buffer)?;
            bytes_written += buffer.len() as u64;
            group = last + 1;
        }
        Ok(StripedRepairReport { bytes_written, units_reconstructed: self.reconstructed_units - before })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(unit_bytes: usize) -> StripedReplicaSet {
        // Nothing listens on these ports: every member is down, which is enough for the arithmetic.
        let endpoints: Vec<String> = (1..=3).map(|port| format!("127.0.0.1:{port}")).collect();
        let options = ReplicaClientOptions {
            connect_timeout: std::time::Duration::from_millis(50),
            ..Default::default()
        };
        StripedReplicaSet::connect(&endpoints, 1, unit_bytes, &options).unwrap()
    }

    fn page() -> PageId {
        PageId { chunk_id: crate::ChunkId::new(1, 1).unwrap(), page_index: 0 }
    }

    #[test]
    fn every_member_holds_one_unit_of_every_group_and_redundancy_rotates() {
        let set = set(8);
        for group in 0..6u64 {
            let mut data = [false; 2];
            let mut redundancy = 0;
            for member in 0..3 {
                match set.role(member, group) {
                    Role::Data(unit) => data[unit] = true,
                    Role::Redundancy => redundancy += 1,
                }
            }
            assert_eq!(data, [true, true], "group {group}");
            assert_eq!(redundancy, 1, "group {group}");
        }
        let holders: std::collections::BTreeSet<_> = (0..3u64)
            .map(|g| (0..3).find(|m| matches!(set.role(*m, g), Role::Redundancy)).unwrap())
            .collect();
        assert_eq!(holders.len(), 3, "redundancy must not sit on one member");
    }

    #[test]
    fn a_partial_last_group_holds_exactly_the_bytes_written_and_no_padding() {
        let set = set(8);
        // 21 bytes: group 0 is two full units, group 1 has 5 bytes in unit 0 and none in unit 1.
        let stored: usize = (0..3)
            .flat_map(|m| (0..2u64).map(move |g| (m, g)))
            .map(|(m, g)| set.member_unit_len(m, g, 21))
            .sum();
        // 21 bytes of data, plus redundancy of 8 bytes for group 0 and 5 bytes for group 1.
        assert_eq!(stored, 21 + 8 + 5);
    }

    #[test]
    fn a_hole_and_a_second_redundancy_unit_are_refused_before_any_io() {
        let mut set = set(8);
        assert!(matches!(set.write(&page(), 5, b"x", 0), Err(ObjectError::InvalidArgument(_))));
        let endpoints: Vec<String> = (1..=4).map(|port| format!("127.0.0.1:{port}")).collect();
        assert!(StripedReplicaSet::connect(&endpoints, 2, 8, &ReplicaClientOptions::default()).is_err());
    }

    #[test]
    fn a_write_with_a_member_down_is_refused_and_sends_nothing() {
        let mut set = set(8);
        assert!(matches!(set.write(&page(), 0, b"abcdefgh", 0), Err(ObjectError::PreconditionFailed(_))));
    }
}
