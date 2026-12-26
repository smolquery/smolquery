//! Series id to the latest `until` for which this node knows a durable label
//! row, shared by every process of the node.
//!
//! This is a claim about a table, which a dropped table or a lost disk makes
//! false. So it can be emptied (`forget`), and it is compared with the table
//! from time to time (`begin_check`, `finish_check`).
//!
//! Both start a new epoch, and what a body adds counts only in the epoch it was
//! decoded in. A body decoded before a check began may have written its label
//! rows before the read, to a table or a segment that is gone. When the rows are
//! there, the read finds them. When it does not, the next body writes them
//! again. A body decoded after the check began wrote its rows after that, so the
//! read may have missed them. Those are kept in `added` and join what the table
//! said.
//!
//! A full set takes no more series. Each body then lists the label rows of the
//! ones it has no room for again, which costs time and loses nothing.

use foldhash::fast::RandomState;
use std::collections::HashMap;
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

/// The most rows added during a check that are merged while writers wait.
const FEW_ROWS: usize = 1_024;

/// Rows of the table whose series are looked up under one read lock.
const ROWS_A_LOCK: usize = 4_096;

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

/// A label row: a series and its `until`.
type Row = (i64, i64);

/// The latest `until` of each series.
type Untils = HashMap<i64, i64, RandomState>;

/// Takes a row unless the series is new and `untils` is full.
fn insert_latest(untils: &mut Untils, max_entries: usize, (series, until_ms): Row) {
    let has_room = untils.len() < max_entries;
    match untils.get_mut(&series) {
        Some(known_ms) => *known_ms = until_ms.max(*known_ms),
        None if has_room => {
            untils.insert(series, until_ms);
        }
        None => {}
    }
}

#[derive(Default)]
pub struct Described {
    epoch: u64,
    until_ms: Untils,
    /// The rows added since the check that runs began. `None` when none runs.
    added: Option<Vec<Row>>,
}

impl Described {
    /// Counts how often the set was emptied or a check of it began.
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
            *described = Described {
                epoch: described.epoch + 1,
                ..Described::default()
            };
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

    /// Adds label rows that a body decoded in `epoch` has made durable.
    pub fn add(&self, epoch: u64, rows: &[Row]) {
        let mut described = self.write();
        if described.epoch != epoch {
            return;
        }
        for row in rows {
            insert_latest(&mut described.until_ms, self.max_entries, *row);
        }
        if let Some(added) = &mut described.added {
            added.extend_from_slice(rows);
        }
    }

    pub fn forget(&self) {
        let mut described = self.write();
        described.epoch += 1;
        described.added = None;
        let forgotten = std::mem::take(&mut described.until_ms);
        drop(described);
        drop(forgotten);
    }

    /// Begins a check, before the table is read. Gives its epoch.
    pub fn begin_check(&self) -> u64 {
        let mut described = self.write();
        described.epoch += 1;
        described.added = Some(Vec::new());
        described.epoch
    }

    /// Ends the check of `epoch` without an answer of the table. The set stays.
    pub fn abandon_check(&self, epoch: u64) {
        let mut described = self.write();
        if described.epoch == epoch {
            described.added = None;
        }
    }

    /// Ends the check of `epoch`: the set becomes `rows`, which the table held,
    /// and what was added meanwhile. False when the set was emptied since, or
    /// another check began. It then stays as it is.
    ///
    /// The new set is built beside the old one, and so are the rows that were
    /// added while it was built. Writers wait for the last few of them only.
    pub fn finish_check(&self, epoch: u64, rows: &[Row]) -> bool {
        let mut untils = self.untils_of(rows);
        loop {
            let mut described = self.write();
            if described.epoch != epoch {
                return false;
            }
            let Some(added) = described.added.take() else {
                return false;
            };
            if added.len() <= FEW_ROWS {
                for row in added {
                    insert_latest(&mut untils, self.max_entries, row);
                }
                let replaced = std::mem::replace(&mut described.until_ms, untils);
                drop(described);
                drop(replaced);
                return true;
            }

            described.added = Some(Vec::new());
            drop(described);
            for row in added {
                insert_latest(&mut untils, self.max_entries, row);
            }
        }
    }

    /// `rows` as a set. When there are more than it holds, those of the series
    /// it holds now come first: they are the ones this node writes.
    ///
    /// It has room for a quarter more, because it grows while writers wait.
    fn untils_of(&self, rows: &[Row]) -> Untils {
        let room = (rows.len() + rows.len() / 4).min(self.max_entries);
        let mut untils = HashMap::with_capacity_and_hasher(room, RandomState::default());
        if rows.len() > self.max_entries {
            for some in rows.chunks(ROWS_A_LOCK) {
                let described = self.read();
                for row in some {
                    if described.until_ms.contains_key(&row.0) {
                        insert_latest(&mut untils, self.max_entries, *row);
                    }
                }
            }
        }
        for row in rows {
            insert_latest(&mut untils, self.max_entries, *row);
        }
        untils
    }

    pub fn len(&self) -> usize {
        self.read().until_ms.len()
    }
}
