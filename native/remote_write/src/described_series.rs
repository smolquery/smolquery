//! The label rows that this node knows to be durable, shared by every process of
//! the node: for each series the latest `until`, and beside it a bounded set of
//! rows with another `until`.
//!
//! The latest one describes every sample of a sender that sends the present. The
//! *past* rows are for one that sends history, or whose clock ran ahead once. The
//! `until` of a sample follows from its series and its time, and a row speaks for
//! 48 hours, so only the row of that `until` and the one a day later can describe
//! it. Two lookups tell, and only a sample that the latest `until` does not
//! describe pays for them.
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
//! A check takes over the rows of the series that the set holds already. The
//! table has those of the other nodes too, and they are none of this node's
//! business until it writes them itself.
//!
//! A check reads the rows that describe the present, so it cannot say anything
//! about a past row. Its end empties that set, and a past row that was lost is
//! written again by the next body that needs it. The price is one repeated row
//! for each past row in use, once a check. When the set is full it is emptied
//! too, which also only repeats rows.
//!
//! A full set takes no more series. Each body then lists the label rows of the
//! ones it has no room for again, which costs time and loses nothing.

use foldhash::fast::RandomState;
use std::collections::{HashMap, HashSet};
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

/// Label rows that are durable. `past` holds rows of series in `latest_ms` only.
#[derive(Default)]
struct Rows {
    latest_ms: HashMap<i64, i64, RandomState>,
    past: HashSet<Row, RandomState>,
}

impl Rows {
    fn with_capacity(series: usize) -> Self {
        Rows {
            latest_ms: HashMap::with_capacity_and_hasher(series, RandomState::default()),
            past: HashSet::default(),
        }
    }

    /// Takes a row unless its series is new and there are `max_entries` of them.
    fn insert(&mut self, max_entries: usize, (series, until_ms): Row) {
        let has_room = self.latest_ms.len() < max_entries;
        match self.latest_ms.get_mut(&series) {
            Some(latest_ms) if until_ms == *latest_ms => {}
            Some(latest_ms) => {
                let past_ms = until_ms.min(*latest_ms);
                *latest_ms = until_ms.max(*latest_ms);
                self.insert_past(max_entries, (series, past_ms));
            }
            None if has_room => {
                self.latest_ms.insert(series, until_ms);
            }
            None => {}
        }
    }

    fn insert_past(&mut self, max_entries: usize, row: Row) {
        if self.past.len() >= max_entries && !self.past.contains(&row) {
            self.past.clear();
        }
        self.past.insert(row);
    }
}

#[derive(Default)]
pub struct Described {
    epoch: u64,
    rows: Rows,
    /// The rows added since the check that runs began. `None` when none runs.
    added: Option<Vec<Row>>,
}

impl Described {
    /// Counts how often the set was emptied or a check of it began.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn latest_ms(&self, series: i64) -> Option<i64> {
        self.rows.latest_ms.get(&series).copied()
    }

    /// Whether the label rows known for `series` describe a sample at each of
    /// `times_ms`.
    #[inline]
    pub fn speaks_for_all(&self, series: i64, mut times_ms: impl Iterator<Item = i64>) -> bool {
        match self.latest_ms(series) {
            Some(latest_ms) => times_ms.all(|time_ms| {
                speaks_for(latest_ms, time_ms) || self.past_speaks_for(series, time_ms)
            }),
            None => times_ms.next().is_none(),
        }
    }

    /// Whether a past row of `series` describes a sample at `time_ms`.
    #[cold]
    pub fn past_speaks_for(&self, series: i64, time_ms: i64) -> bool {
        let first_ms = until_ms(series, time_ms);
        [first_ms, first_ms + DAY_MS]
            .into_iter()
            .any(|until_ms| self.rows.past.contains(&(series, until_ms)))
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
            described.rows.insert(self.max_entries, *row);
        }
        if let Some(added) = &mut described.added {
            added.extend_from_slice(rows);
        }
    }

    pub fn forget(&self) {
        let mut described = self.write();
        described.epoch += 1;
        described.added = None;
        let forgotten = std::mem::take(&mut described.rows);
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
    /// of the series it knew, and what was added meanwhile. The past rows from
    /// before are gone. False when the set was emptied since, or another check
    /// began. It then stays as it is.
    ///
    /// The new set is built beside the old one, and so are the rows that were
    /// added while it was built. Writers wait for the last few of them only.
    pub fn finish_check(&self, epoch: u64, rows: &[Row]) -> bool {
        let mut checked = self.rows_of(rows);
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
                    checked.insert(self.max_entries, row);
                }
                let replaced = std::mem::replace(&mut described.rows, checked);
                drop(described);
                drop(replaced);
                return true;
            }

            described.added = Some(Vec::new());
            drop(described);
            for row in added {
                checked.insert(self.max_entries, row);
            }
        }
    }

    /// The `rows` of the series that the set holds now, as a set. The table has
    /// the series of every node. Taken in, those of the others would fill the set
    /// and leave no room for a new series of this one.
    ///
    /// It has room for a quarter more, because it grows while writers wait.
    fn rows_of(&self, rows: &[Row]) -> Rows {
        let kept = self.len().0.min(rows.len());
        let mut checked = Rows::with_capacity((kept + kept / 4).min(self.max_entries));
        for some in rows.chunks(ROWS_A_LOCK) {
            let described = self.read();
            for row in some {
                if described.latest_ms(row.0).is_some() {
                    checked.insert(self.max_entries, *row);
                }
            }
        }
        checked
    }

    /// The series with a known label row, and the past rows.
    pub fn len(&self) -> (usize, usize) {
        let described = self.read();
        (described.rows.latest_ms.len(), described.rows.past.len())
    }
}
