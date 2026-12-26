// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! The erasure-coded repair round, run on a timer by a door.
//!
//! An erasure-coded page keeps a different unit on each of three members. A member that restarted
//! empty, or missed the page, is rebuilt from the other two. [`RemoteMetaClient::erasure_repair_round`]
//! does that for the next few pages; this module is what calls it, and the settings that say how
//! often and how many pages.
//!
//! # WHAT MAKES RUNNING IT SAFE
//!
//! * **Several doors may repair at once.** A repair rewrites a member's page from the other two
//!   members, so two doors that rebuild the same member write the same bytes.
//! * **Only pages the catalog names are touched**, and the object's manifest is read again just
//!   before a rebuild, so a page being reclaimed is not written to.
//! * **A restart is safe.** The cursor is in memory only; a restart begins at the first page.
//! * **A failure ends the round, not the loop.** The connection is dropped and the next round
//!   opens a new one.
//! * **A round reads a bounded number of manifests**, whatever the size of the catalog: at most
//!   `objects_per_round`, from where the last round stopped. A larger catalog takes more rounds to
//!   cover, so the time to visit every object is `objects / objects_per_round` intervals.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::cluster::{ErasureRepairCursor, ErasureRepairReport, ObjectWriteOptions, RemoteMetaClient};
use crate::ObjectError;

/// The default time between two rounds.
pub const DEFAULT_INTERVAL_MS: u64 = 300_000;
/// The least interval accepted.
pub const MIN_INTERVAL_MS: u64 = 1_000;
/// The most interval accepted (one day).
pub const MAX_INTERVAL_MS: u64 = 86_400_000;
/// The default number of objects whose manifests a round reads.
pub const DEFAULT_OBJECTS_PER_ROUND: usize = 512;
/// The most objects accepted per round.
pub const MAX_OBJECTS_PER_ROUND: usize = 65_536;
/// The default number of erasure-coded pages a round stops reading objects at.
pub const DEFAULT_PAGES_PER_ROUND: usize = 256;
/// The most pages accepted per round.
pub const MAX_PAGES_PER_ROUND: usize = 65_536;

/// When and how a door repairs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErasureRepairSettings {
    /// Time between two rounds.
    pub interval_ms: u64,
    /// Objects whose manifests a round reads at most.
    pub objects_per_round: usize,
    /// Pages after which a round stops reading further objects.
    pub pages_per_round: usize,
}

fn present(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn number(name: &str, value: &str, low: u64, high: u64) -> Result<u64, String> {
    match value.parse::<u64>() {
        Ok(parsed) if (low..=high).contains(&parsed) => Ok(parsed),
        _ => Err(format!("{name}={value:?} must be a number from {low} to {high}")),
    }
}

/// The settings a door repairs with, from its environment. The repair always runs.
///
/// A value that does not parse or is out of range is REFUSED, never replaced by the default.
///
/// * `interval`: `MATRIXOBJECT_EC_REPAIR_INTERVAL_MS`, [`MIN_INTERVAL_MS`] to [`MAX_INTERVAL_MS`],
///   default [`DEFAULT_INTERVAL_MS`].
/// * `objects`: `MATRIXOBJECT_EC_REPAIR_OBJECTS_PER_ROUND`, 1 to [`MAX_OBJECTS_PER_ROUND`], default
///   [`DEFAULT_OBJECTS_PER_ROUND`].
/// * `pages`: `MATRIXOBJECT_EC_REPAIR_PAGES_PER_ROUND`, 1 to [`MAX_PAGES_PER_ROUND`], default
///   [`DEFAULT_PAGES_PER_ROUND`].
pub fn resolve_erasure_repair(
    interval: Option<&str>,
    objects: Option<&str>,
    pages: Option<&str>,
) -> Result<ErasureRepairSettings, String> {
    let interval_ms = match present(interval) {
        None => DEFAULT_INTERVAL_MS,
        Some(value) => number("MATRIXOBJECT_EC_REPAIR_INTERVAL_MS", value, MIN_INTERVAL_MS, MAX_INTERVAL_MS)?,
    };
    let objects_per_round = match present(objects) {
        None => DEFAULT_OBJECTS_PER_ROUND,
        Some(value) => {
            number("MATRIXOBJECT_EC_REPAIR_OBJECTS_PER_ROUND", value, 1, MAX_OBJECTS_PER_ROUND as u64)? as usize
        }
    };
    let pages_per_round = match present(pages) {
        None => DEFAULT_PAGES_PER_ROUND,
        Some(value) => number("MATRIXOBJECT_EC_REPAIR_PAGES_PER_ROUND", value, 1, MAX_PAGES_PER_ROUND as u64)? as usize,
    };
    Ok(ErasureRepairSettings { interval_ms, objects_per_round, pages_per_round })
}

/// What a repairer has done, readable from any thread, so "the repair never runs" is visible.
#[derive(Debug, Default)]
pub struct ErasureRepairStatus {
    rounds: AtomicU64,
    repaired: AtomicU64,
}

impl ErasureRepairStatus {
    /// Rounds attempted, whatever their outcome.
    pub fn rounds(&self) -> u64 {
        self.rounds.load(Ordering::SeqCst)
    }

    /// Member copies rebuilt since this door started.
    pub fn repaired_members(&self) -> u64 {
        self.repaired.load(Ordering::SeqCst)
    }

    /// One line an operator or a probe can read.
    pub fn line(&self) -> String {
        format!("erasure repair rounds={} repaired_members={}", self.rounds(), self.repaired_members())
    }
}

/// One door's repairer: the connection it reuses and where its next round starts.
pub struct ErasureRepairLoop<F> {
    open: F,
    options: ObjectWriteOptions,
    settings: ErasureRepairSettings,
    client: Option<RemoteMetaClient>,
    cursor: ErasureRepairCursor,
    status: Arc<ErasureRepairStatus>,
}

impl<F> ErasureRepairLoop<F>
where
    F: FnMut() -> Result<RemoteMetaClient, ObjectError>,
{
    pub fn new(open: F, options: ObjectWriteOptions, settings: ErasureRepairSettings) -> Self {
        Self {
            open,
            options,
            settings,
            client: None,
            cursor: ErasureRepairCursor::default(),
            status: Arc::new(ErasureRepairStatus::default()),
        }
    }

    /// The counters of this repairer, shared with whoever reports them.
    pub fn status(&self) -> Arc<ErasureRepairStatus> {
        Arc::clone(&self.status)
    }

    /// One round. Any failure drops the connection so the next round opens a new one.
    pub fn round(&mut self) -> Result<ErasureRepairReport, ObjectError> {
        if self.client.is_none() {
            self.client = Some((self.open)()?);
        }
        self.status.rounds.fetch_add(1, Ordering::SeqCst);
        let result = self.client.as_mut().expect("the connection was opened above").erasure_repair_round(
            &mut self.cursor,
            self.settings.objects_per_round,
            self.settings.pages_per_round,
            &self.options,
        );
        match &result {
            Ok(report) => {
                self.status.repaired.fetch_add(report.repaired.len() as u64, Ordering::SeqCst);
            }
            Err(_) => self.client = None,
        }
        result
    }

    /// Repair until `stop` is set, one round per interval. A failed round is reported and the loop
    /// goes on.
    pub fn run(mut self, stop: Arc<AtomicBool>) {
        while !stop.load(Ordering::SeqCst) {
            match self.round() {
                Ok(report) if !report.repaired.is_empty() || !report.skipped.is_empty() => eprintln!(
                    "erasure repair: rebuilt {} member copies, skipped {} of {} pages checked ({} manifests read) {}",
                    report.repaired.len(),
                    report.skipped.len(),
                    report.pages_checked,
                    report.manifests_read,
                    self.status.line()
                ),
                Ok(_) => {}
                Err(error) => eprintln!("erasure repair round failed: {error}"),
            }
            let mut waited = 0;
            while waited < self.settings.interval_ms && !stop.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(100));
                waited += 100;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_erasure_repair_runs_by_default_every_five_minutes_over_512_objects() {
        assert_eq!(
            resolve_erasure_repair(None, None, None),
            Ok(ErasureRepairSettings { interval_ms: 300_000, objects_per_round: 512, pages_per_round: 256 })
        );
        assert_eq!(
            resolve_erasure_repair(Some(" 1000 "), Some("1"), Some("7")),
            Ok(ErasureRepairSettings { interval_ms: 1_000, objects_per_round: 1, pages_per_round: 7 })
        );
        assert_eq!(resolve_erasure_repair(Some(""), Some(" "), Some("")), resolve_erasure_repair(None, None, None));
    }

    #[test]
    fn an_erasure_repair_setting_out_of_range_or_not_a_number_is_refused_not_defaulted() {
        for interval in ["999", "86400001", "0", "x", "-1"] {
            assert!(resolve_erasure_repair(Some(interval), None, None).is_err(), "interval {interval}");
        }
        for objects in ["0", "65537", "x"] {
            assert!(resolve_erasure_repair(None, Some(objects), None).is_err(), "objects {objects}");
        }
        for pages in ["0", "65537", "x", "1.5"] {
            assert!(resolve_erasure_repair(None, None, Some(pages)).is_err(), "pages {pages}");
        }
    }
}
