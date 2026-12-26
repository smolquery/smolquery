//! Series id to the latest `until` for which this node knows a durable label
//! row, shared by every process of the node.
//!
//! This is a claim about a table, which a dropped table or a lost disk makes
//! false. So it can be emptied (`forget`), and what a body adds counts only
//! when nothing was emptied since that body was decoded (`Described::epoch`):
//! its label rows may have gone to the table that is no longer there.
//!
//! A full set takes no more series. Each body then lists the label rows of the
//! ones it has no room for again, which costs time and loses nothing.

use foldhash::fast::RandomState;
use std::collections::HashMap;
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

/// The last millisecond of year 9999, which is the last a query asks for.
const LAST_MS: i64 = 253_402_300_799_999;

/// `SmolqueryVictoriaMetrics.SeriesId.until/2`.
pub fn until_ms(series: i64, sample_ms: i64) -> i64 {
    let hour_ms = series.rem_euclid(24) * HOUR_MS;
    let until_ms = sample_ms + DAY_MS - (sample_ms - hour_ms).rem_euclid(DAY_MS);
    until_ms.min(LAST_MS)
}

/// Whether the label row of `until_ms` describes a sample at `sample_ms`. A row
/// speaks for the 48 hours before its `until`.
pub fn speaks_for(until_ms: i64, sample_ms: i64) -> bool {
    until_ms - 2 * DAY_MS <= sample_ms && sample_ms < until_ms
}

#[derive(Default)]
pub struct Described {
    epoch: u64,
    until_ms: HashMap<i64, i64, RandomState>,
}

impl Described {
    /// Counts how often the set was emptied.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn until_ms(&self, series: i64) -> Option<i64> {
        self.until_ms.get(&series).copied()
    }

    /// Whether the label row known for `series` describes a sample at each of
    /// `times_ms`.
    #[inline]
    pub fn speaks_for_all(&self, series: i64, mut times_ms: impl Iterator<Item = i64>) -> bool {
        match self.until_ms(series) {
            Some(until_ms) => times_ms.all(|time_ms| speaks_for(until_ms, time_ms)),
            None => times_ms.next().is_none(),
        }
    }
}

pub struct DescribedSeries {
    described: RwLock<Described>,
    max_entries: usize,
}

impl DescribedSeries {
    pub fn new(max_entries: usize) -> Self {
        DescribedSeries {
            described: RwLock::default(),
            max_entries,
        }
    }

    /// A panic while the lock was held for writing leaves the set in doubt, so
    /// it is emptied.
    fn recover(&self) {
        if self.described.is_poisoned() {
            let mut described = self
                .described
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            described.epoch += 1;
            described.until_ms = HashMap::default();
            self.described.clear_poison();
        }
    }

    pub fn read(&self) -> RwLockReadGuard<'_, Described> {
        self.recover();
        self.described
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Described> {
        self.recover();
        self.described
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds label rows, each a series and its `until`, that a body decoded in
    /// `epoch` has made durable.
    pub fn add(&self, epoch: u64, rows: impl Iterator<Item = (i64, i64)>) {
        let mut described = self.write();
        if described.epoch != epoch {
            return;
        }
        for (series, until_ms) in rows {
            let has_room = described.until_ms.len() < self.max_entries;
            match described.until_ms.get_mut(&series) {
                Some(known_ms) => *known_ms = until_ms.max(*known_ms),
                None if has_room => {
                    described.until_ms.insert(series, until_ms);
                }
                None => {}
            }
        }
    }

    pub fn forget(&self) {
        let mut described = self.write();
        described.epoch += 1;
        let forgotten = std::mem::take(&mut described.until_ms);
        drop(described);
        drop(forgotten);
    }

    pub fn len(&self) -> usize {
        self.read().until_ms.len()
    }
}
