// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The cluster feature set: which optional wire and durable shapes the whole metadata group may
//! emit.
//!
//! A shape that an older node cannot read (a new outcome version, a new manifest format) must
//! not be written until every node that has to read it can. Nothing in the cluster told a
//! gateway or a leader whether that was so; upgrading voters before gateways was a rule in a
//! document. This is the one place that records it, as replicated metadata state:
//!
//! * `declared`: each metadata voter's supported feature bits, written by the voter itself
//!   through the log (so a late joiner and a replay see the same evidence as everyone else);
//! * `raised`: the bits the group has agreed to emit, changed only by a committed command that
//!   the leader accepts only when every declared voter supports them.
//!
//! An entry already committed is always applied: the check is made before a bit is raised, never
//! when an entry is applied, and a node that cannot read what was committed fails loudly rather
//! than skipping it.
use std::collections::BTreeMap;

use crate::ObjectError;

/// Compact append (outcome version 11).
pub const FEATURE_COMPACT_APPEND: u64 = 1 << 0;
/// Compact append that reserves the next allocation (outcome version 13).
pub const FEATURE_RESERVE_NEXT: u64 = 1 << 1;
/// Manifests whose extents name log chunks (manifest format 3).
pub const FEATURE_CHUNK_MANIFEST: u64 = 1 << 2;
/// A fenced read that finishes within half the reclaim grace window needs no read lease: whatever
/// reclaims pages frees a superseded generation only a grace window after it was superseded (see
/// docs/read-session-leases.md). Declared by a voter whose reclamation, if any, keeps that rule.
pub const FEATURE_READ_GRACE: u64 = 1 << 3;
/// The metadata plane reads and applies the log chunk outcomes (versions 15 and 16: the writer
/// lease grant, the chunk switch, the batched renewal and drop). Declared only by a build that
/// reads all of them; the log chunk commands need this bit AND `FEATURE_CHUNK_MANIFEST`. Bit 3 is
/// taken by the gateway side, and bits 8 through 15 are held for it.
pub const FEATURE_LOG_CHUNK_LEASES: u64 = 1 << 4;
/// A delete under a configured never-reused prefix may drop its tombstone: the leader's decision rides in
/// the placement outcome (`forget`). NEVER RAISED BY DEFAULT or by bringup; see `placement_outcome`.
pub const FEATURE_FORGET_PREFIX: u64 = 1 << 5;
/// Readers support atomic unified LOG catalog and writer-lease outcomes.
/// Activation is explicit and advances the metadata snapshot reader floor.
pub const FEATURE_UNIFIED_LOG_WRITERS: u64 = 1 << 6;
/// Reader support for initialized native manifests, staged ownership and read pins.
/// Not advertised in SUPPORTED_FEATURES until native committed outcomes are wired.
pub const FEATURE_NATIVE_OBJECT_STATE: u64 = 1 << 7;
/// Bits 8 through 15 are held for the gateway recovery records.
pub const FEATURE_GATEWAY_RESERVED_MASK: u64 = 0xff << 8;
/// Native public names that resolve to a shared stable object identity.
pub const FEATURE_NATIVE_OBJECT_NAMES: u64 = 1 << 17;
