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
//! A check reads the rows that describe the present, and of the others those that
//! a sample needed since the last check: the *rows in use*. `spans_in_use` says
//! where in the table they are. A row that is neither leaves the set, and so does
//! one that the table no longer has. The next body that needs it writes it again.
//! When the set of past rows is full it is emptied, which only repeats rows.
//!
//! A full set takes no more series. Each body then lists the label rows of the
//! ones it has no room for again, which costs time and loses nothing.

use foldhash::fast::RandomState;
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

/// The most rows added during a check that are merged while writers wait.
const FEW_ROWS: usize = 1_024;

/// Rows of the table whose series are looked up under one read lock.
const ROWS_A_LOCK: usize = 4_096;

/// The most spans of rows in use that a check reads. A sender of history has one.
/// Each clock that is wrong by another number of days adds one.
const MOST_SPANS: usize = 100;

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

/// Whether a sample needed a row since the set was last checked. The end of a
/// check builds a new set, in which no row is in use yet.
#[derive(Default)]
struct InUse(AtomicBool);

impl InUse {
    fn new(in_use: bool) -> Self {
        InUse(AtomicBool::new(in_use))
    }

    /// Every sample comes here, and only the first one writes.
    #[inline]
    fn mark(&self) {
        if !self.is_marked() {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[inline]
    fn is_marked(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// The latest label row of a series.
pub struct Latest {
    until_ms: i64,
    in_use: InUse,
}

impl Latest {
    /// Whether it describes a sample at `sample_ms`, which puts it in use.
    #[inline]
    pub fn speaks_for(&self, sample_ms: i64) -> bool {
        let speaks = speaks_for(self.until_ms, sample_ms);
        if speaks {
            self.in_use.mark();
        }
        speaks
    }
}

/// Label rows that are durable. `past` holds rows of series in `latest` only.
#[derive(Default)]
struct Rows {
    latest: HashMap<i64, Latest, RandomState>,
    past: HashMap<Row, InUse, RandomState>,
}

impl Rows {
    fn with_capacity(series: usize) -> Self {
        Rows {
            latest: HashMap::with_capacity_and_hasher(series, RandomState::default()),
            past: HashMap::default(),
        }
    }

    /// Takes a row unless its series is new and there are `max_entries` of them.
    fn insert(&mut self, max_entries: usize, (series, until_ms): Row, in_use: bool) {
        let has_room = self.latest.len() < max_entries;
        let row = Latest {
            until_ms,
            in_use: InUse::new(in_use),
        };
        match self.latest.get_mut(&series) {
            Some(latest) if until_ms == latest.until_ms => {
                if in_use {
                    latest.in_use.mark();
                }
            }
            Some(latest) => {
                let past = if until_ms > latest.until_ms {
                    std::mem::replace(latest, row)
                } else {
                    row
                };
                self.insert_past(max_entries, (series, past.until_ms), past.in_use);
            }
            None if has_room => {
                self.latest.insert(series, row);
            }
            None => {}
        }
    }

    fn insert_past(&mut self, max_entries: usize, row: Row, in_use: InUse) {
        if let Some(known) = self.past.get(&row) {
            if in_use.is_marked() {
                known.mark();
            }
            return;
        }
        if self.past.len() >= max_entries {
            self.past.clear();
        }
        self.past.insert(row, in_use);
    }

    fn is_in_use(&self, row: &Row) -> bool {
        let (series, until_ms) = row;
        match self.latest.get(series) {
            Some(latest) if latest.until_ms == *until_ms => latest.in_use.is_marked(),
            Some(_) => self.past.get(row).is_some_and(InUse::is_marked),
            None => false,
        }
    }

    /// The `until` of every row in use.
    fn untils_in_use(&self) -> impl Iterator<Item = i64> {
        let latest = self
            .latest
            .values()
            .filter(|latest| latest.in_use.is_marked())
            .map(|latest| latest.until_ms);
        let past = self
            .past
            .iter()
            .filter(|(_, in_use)| in_use.is_marked())
            .map(|((_, until_ms), _)| *until_ms);
        latest.chain(past)
    }
}

/// `untils_ms` as spans, the first and the last `until` of each. A gap of two days
/// does not end a span: a row speaks for 48 hours, so a series can need one every
/// other day.
fn spans(untils_ms: BTreeSet<i64>) -> Vec<(i64, i64)> {
    let mut spans: Vec<(i64, i64)> = Vec::new();
    for until_ms in untils_ms {
        match spans.last_mut() {
            Some((_, last_ms)) if until_ms - *last_ms <= 2 * DAY_MS => *last_ms = until_ms,
            _ => spans.push((until_ms, until_ms)),
        }
    }
    spans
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

    pub fn latest(&self, series: i64) -> Option<&Latest> {
        self.rows.latest.get(&series)
    }

    /// Whether the label rows known for `series` describe a sample at each of
    /// `times_ms`.
    #[inline]
    pub fn speaks_for_all(&self, series: i64, mut times_ms: impl Iterator<Item = i64>) -> bool {
        match self.latest(series) {
            Some(latest) => times_ms
                .all(|time_ms| latest.speaks_for(time_ms) || self.past_speaks_for(series, time_ms)),
            None => times_ms.next().is_none(),
        }
    }

    /// Whether a past row of `series` describes a sample at `time_ms`, which puts
    /// it in use.
    #[cold]
    pub fn past_speaks_for(&self, series: i64, time_ms: i64) -> bool {
        let first_ms = until_ms(series, time_ms);
        [first_ms, first_ms + DAY_MS]
            .into_iter()
            .filter_map(|until_ms| self.rows.past.get(&(series, until_ms)))
            .inspect(|in_use| in_use.mark())
            .next()
            .is_some()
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
            described.rows.insert(self.max_entries, *row, true);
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

    /// Where the rows in use are that do not describe the present, whose `until`
    /// is in `present_ms`: the first and the last `until` of each span, in order.
    pub fn spans_in_use(&self, present_ms: Range<i64>) -> Vec<(i64, i64)> {
        let described = self.read();
        let untils_ms = described
            .rows
            .untils_in_use()
            .filter(|until_ms| !present_ms.contains(until_ms))
            .collect();
        drop(described);
        let mut spans = spans(untils_ms);
        spans.truncate(MOST_SPANS);
        spans
    }

    /// Ends the check of `epoch` without an answer of the table. The set stays.
    pub fn abandon_check(&self, epoch: u64) {
        let mut described = self.write();
        if described.epoch == epoch {
            described.added = None;
        }
    }

    /// Ends the check of `epoch`: the set becomes the rows that the table held and
    /// what was added meanwhile. Of `present`, the rows that describe the present,
    /// it takes those of the series it knew. Of `others` it takes the rows in use.
    /// False when the set was emptied since, or another check began. It then stays
    /// as it is.
    ///
    /// The new set is built beside the old one, and so are the rows that were
    /// added while it was built. Writers wait for the last few of them only.
    pub fn finish_check(&self, epoch: u64, present: &[Row], others: &[Row]) -> bool {
        let mut checked = self.known_of(present);
        self.keep_in_use(others, &mut checked);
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
                    checked.insert(self.max_entries, row, true);
                }
                let replaced = std::mem::replace(&mut described.rows, checked);
                drop(described);
                drop(replaced);
                return true;
            }

            described.added = Some(Vec::new());
            drop(described);
            for row in added {
                checked.insert(self.max_entries, row, true);
            }
        }
    }

    /// The `rows` of the series that the set holds now, as a set. The table has
    /// the series of every node. Taken in, those of the others would fill the set
    /// and leave no room for a new series of this one.
    ///
    /// It has room for a quarter more, because it grows while writers wait.
    fn known_of(&self, rows: &[Row]) -> Rows {
        let kept = self.len().0.min(rows.len());
        let mut checked = Rows::with_capacity((kept + kept / 4).min(self.max_entries));
        for some in rows.chunks(ROWS_A_LOCK) {
            let described = self.read();
            for row in some {
                if described.latest(row.0).is_some() {
                    checked.insert(self.max_entries, *row, false);
                }
            }
        }
        checked
    }

    /// Adds the `rows` that are in use to `checked`.
    fn keep_in_use(&self, rows: &[Row], checked: &mut Rows) {
        for some in rows.chunks(ROWS_A_LOCK) {
            let described = self.read();
            for row in some {
                if described.rows.is_in_use(row) {
                    checked.insert(self.max_entries, *row, false);
                }
            }
        }
    }

    /// The series with a known label row, and the past rows.
    pub fn len(&self) -> (usize, usize) {
        let described = self.read();
        (described.rows.latest.len(), described.rows.past.len())
    }
}
