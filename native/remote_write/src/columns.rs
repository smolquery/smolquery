//! One walk over a `WriteRequest`, from protobuf bytes to packed columns.

use crate::described_series::{self, Described, DescribedSeries};
use crate::labels::{self, LABEL_KEY, Series};
use crate::protobuf::{Fault, Reader, Value};
use crate::refusal::Refused;
use crate::series_cache::{Found, Generations, Position, SeriesCache};
use hashbrown::HashTable;
use std::borrow::Cow;
use std::collections::HashSet;
use std::ops::Range;

const EXPONENT_MASK: u64 = 0x7FF0_0000_0000_0000;
const MANTISSA_MASK: u64 = 0x000F_FFFF_FFFF_FFFF;

/// The milliseconds `DateTime.from_unix/2` takes, years -9999 to 9999.
pub const TIMESTAMP_MS: std::ops::RangeInclusive<i64> = -377_705_116_800_000..=253_402_300_799_999;

/// The time in milliseconds and the bits of the value of a sample.
#[inline(always)]
pub fn sample(message: &[u8]) -> Result<(i64, u64), Fault> {
    let (mut timestamp_ms, mut bits) = (0i64, 0u64);
    let mut reader = Reader::new(message);
    while let Some(field) = reader.field()? {
        match (field.number, field.value) {
            (1, Value::Fixed64(bytes)) => bits = u64::from_le_bytes(bytes),
            (2, Value::Varint(value)) => timestamp_ms = value as i64,
            _ => {}
        }
    }
    Ok((timestamp_ms, bits))
}

#[inline(always)]
pub fn is_nan(bits: u64) -> bool {
    bits & EXPONENT_MASK == EXPONENT_MASK && bits & MANTISSA_MASK != 0
}

#[derive(Default, Clone, Copy)]
pub struct Dropped {
    pub nan: u64,
    pub histograms: u64,
    pub exemplars: u64,
    pub metadata: u64,
}

pub struct Columns {
    pub series: Vec<[u8; 8]>,
    pub ts_us: Vec<[u8; 8]>,
    pub value: Vec<[u8; 8]>,
    pub dropped: Dropped,
    max_samples: usize,
}

impl Columns {
    fn new(max_samples: usize) -> Self {
        Columns {
            series: Vec::new(),
            ts_us: Vec::new(),
            value: Vec::new(),
            dropped: Dropped::default(),
            max_samples,
        }
    }

    fn count(&self) -> usize {
        self.ts_us.len()
    }

    fn times_ms(&self, samples: Range<usize>) -> impl Iterator<Item = i64> {
        self.ts_us[samples]
            .iter()
            .map(|ts_us| i64::from_le_bytes(*ts_us) / 1_000)
    }

    fn truncate(&mut self, count: usize) {
        self.ts_us.truncate(count);
        self.value.truncate(count);
    }

    #[inline(always)]
    fn sample(&mut self, message: &[u8]) -> Result<(), Refused> {
        let (timestamp_ms, mut bits) = sample(message)?;
        if is_nan(bits) {
            self.dropped.nan += 1;
            return Ok(());
        }
        if bits & EXPONENT_MASK == EXPONENT_MASK {
            bits -= 1;
        }

        if self.count() == self.max_samples || !TIMESTAMP_MS.contains(&timestamp_ms) {
            return Err(Refused);
        }
        self.ts_us.push((timestamp_ms * 1_000).to_le_bytes());
        self.value.push(bits.to_le_bytes());
        Ok(())
    }

    /// Reads what follows a label run. False when it holds another label.
    #[inline(always)]
    fn samples(&mut self, rest: &[u8]) -> Result<bool, Refused> {
        let mut reader = Reader::new(rest);
        while let Some(field) = reader.field()? {
            match (field.number, field.value) {
                (1, Value::Bytes(_)) => return Ok(false),
                (2, Value::Bytes(message)) => self.sample(message)?,
                (3, Value::Bytes(_)) => self.dropped.exemplars += 1,
                (4, Value::Bytes(_)) => self.dropped.histograms += 1,
                _ => {}
            }
        }
        Ok(true)
    }
}

/// A run whose labels have to be decoded, once a body however often it repeats.
pub struct UndecodedRun<'a> {
    pub hash: u64,
    pub run: Cow<'a, [u8]>,
}

struct UndecodedSamples {
    samples: Range<usize>,
    run: usize,
}

/// The runs a body brought whose labels have to be decoded, and where their
/// samples are: runs the cache does not hold, and runs of series that no known
/// label row describes at the time of a sample.
#[derive(Default)]
pub struct Undecoded<'a> {
    pub runs: Vec<UndecodedRun<'a>>,
    slots: HashTable<u32>,
    samples: Vec<UndecodedSamples>,
}

/// A row of the label table that a body needs: the series and the `until`.
pub struct LabelRow<'a> {
    pub until_ms: i64,
    pub series: &'a Series<'a>,
}

impl<'a> Undecoded<'a> {
    fn add(&mut self, hash: u64, run: Cow<'a, [u8]>, samples: Range<usize>) {
        let run = self.slot(hash, run);
        if !samples.is_empty() {
            self.samples.push(UndecodedSamples { samples, run });
        }
    }

    fn slot(&mut self, hash: u64, run: Cow<'a, [u8]>) -> usize {
        let runs = &self.runs;
        let found = self.slots.find(hash, |slot| {
            let other = &runs[*slot as usize];
            other.hash == hash && other.run == run
        });
        if let Some(slot) = found {
            return *slot as usize;
        }

        let slot = self.runs.len();
        self.runs.push(UndecodedRun { hash, run });
        let runs = &self.runs;
        self.slots
            .insert_unique(hash, slot as u32, |slot| runs[*slot as usize].hash);
        slot
    }

    /// Decodes the labels of every run, in the order of `runs`, and writes each
    /// id to its samples.
    pub fn resolve(&self, mut columns: Columns) -> Result<(Columns, Vec<Series<'_>>), Refused> {
        let mut frames = Vec::with_capacity(512);
        let resolved = self
            .runs
            .iter()
            .map(|undecoded| labels::decode(&undecoded.run, &mut frames))
            .collect::<Result<Vec<_>, _>>()?;

        for undecoded in &self.samples {
            let id = resolved[undecoded.run].id.to_le_bytes();
            columns.series[undecoded.samples.clone()].fill(id);
        }
        Ok((columns, resolved))
    }

    /// The label rows without which a sample of the body would have none that
    /// describes it, each once. Most series need one at most. A series whose
    /// samples lie on both sides of its `until`, or days apart, needs more.
    pub fn label_rows<'s>(
        &self,
        columns: &Columns,
        resolved: &'s [Series<'s>],
        described: &Described,
    ) -> Vec<LabelRow<'s>> {
        let mut rows = Vec::new();
        let mut listed = HashSet::new();
        for undecoded in &self.samples {
            let series = &resolved[undecoded.run];
            let latest_ms = described.latest_ms(series.id);
            let mut last_ms = None;
            for time_ms in columns.times_ms(undecoded.samples.clone()) {
                let is_described = [latest_ms, last_ms]
                    .into_iter()
                    .flatten()
                    .any(|until_ms| described_series::speaks_for(until_ms, time_ms));
                if is_described || described.past_speaks_for(series.id, time_ms) {
                    continue;
                }

                let until_ms = described_series::until_ms(series.id, time_ms);
                last_ms = Some(until_ms);
                if listed.insert((series.id, until_ms)) {
                    rows.push(LabelRow { until_ms, series });
                }
            }
        }
        rows
    }
}

pub struct Walked<'a> {
    pub columns: Columns,
    pub undecoded: Undecoded<'a>,
    pub epoch: u64,
}

struct Walk<'a> {
    columns: Columns,
    position: Position,
    undecoded: Undecoded<'a>,
    aging: Vec<(u64, Cow<'a, [u8]>, i64)>,
}

/// What the node knew when the walk began.
struct Known<'k> {
    cache: &'k SeriesCache,
    runs: &'k Generations,
    described: &'k Described,
}

/// Walks `body` with the cache and the set held for reading. Nothing slow
/// happens under the locks: a run whose labels are needed is only noted, for
/// `Undecoded::resolve` to decode.
///
/// A body with more than `max_samples` is refused at the first one too many. A
/// sample can be two bytes and always becomes three columns of eight.
pub fn walk<'a>(
    body: &'a [u8],
    max_samples: usize,
    cache: &SeriesCache,
    described: &DescribedSeries,
) -> Result<Walked<'a>, Refused> {
    let mut walk = Walk {
        columns: Columns::new(max_samples),
        position: Position::default(),
        undecoded: Undecoded::default(),
        aging: Vec::new(),
    };
    let runs = cache.read();
    let described = described.read();
    let known = Known {
        cache,
        runs: &runs,
        described: &described,
    };
    walk.request(body, &known)?;
    let epoch = described.epoch();
    drop(described);
    drop(runs);

    if !walk.aging.is_empty() {
        cache.insert(
            walk.aging
                .iter()
                .map(|(hash, run, series)| (*hash, run.as_ref(), *series)),
        );
    }

    Ok(Walked {
        columns: walk.columns,
        undecoded: walk.undecoded,
        epoch,
    })
}

impl<'a> Walk<'a> {
    fn request(&mut self, body: &'a [u8], known: &Known) -> Result<(), Refused> {
        let mut reader = Reader::new(body);
        while let Some(field) = reader.field()? {
            match (field.number, field.value) {
                (1, Value::Bytes(message)) => self.time_series(message, known)?,
                (3, Value::Bytes(_)) => self.columns.dropped.metadata += 1,
                _ => {}
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn time_series(&mut self, message: &'a [u8], known: &Known) -> Result<(), Refused> {
        let first = self.columns.count();
        let dropped = self.columns.dropped;

        let expected = known
            .runs
            .expected(&mut self.position, message)
            .filter(|(_, length)| message.get(*length) != Some(&LABEL_KEY));
        let length = match expected {
            Some((_, length)) => length,
            None => labels::run_length(message),
        };

        if !self.columns.samples(&message[length..])? {
            self.columns.truncate(first);
            self.columns.dropped = dropped;
            return self.scattered(message, first, known);
        }

        let run = &message[..length];
        match expected {
            Some((series, _)) if self.is_described(series, first, known) => {}
            Some(_) => self.leave_undecoded(known.cache.hash(run), Cow::Borrowed(run), first),
            None => self.lookup(Cow::Borrowed(run), first, known),
        }
        Ok(())
    }

    /// A message with a label after something else. Its samples are read again
    /// from the start, past the labels.
    #[cold]
    fn scattered(&mut self, message: &'a [u8], first: usize, known: &Known) -> Result<(), Refused> {
        let run = labels::joined_run(message)?;
        let mut reader = Reader::new(message);
        while let Some(field) = reader.field()? {
            match (field.number, field.value) {
                (2, Value::Bytes(sample)) => self.columns.sample(sample)?,
                (3, Value::Bytes(_)) => self.columns.dropped.exemplars += 1,
                (4, Value::Bytes(_)) => self.columns.dropped.histograms += 1,
                _ => {}
            }
        }
        self.lookup(Cow::Owned(run), first, known);
        Ok(())
    }

    /// Writes the id of a run the cache holds to its samples, from `first` on.
    /// False when one of them has no known label row that describes it.
    #[inline(always)]
    fn is_described(&mut self, series: i64, first: usize, known: &Known) -> bool {
        let end = self.columns.count();
        self.columns.series.resize(end, series.to_le_bytes());
        known
            .described
            .speaks_for_all(series, self.columns.times_ms(first..end))
    }

    fn leave_undecoded(&mut self, hash: u64, run: Cow<'a, [u8]>, first: usize) {
        let end = self.columns.count();
        self.columns.series.resize(end, [0; 8]);
        self.undecoded.add(hash, run, first..end);
    }

    #[inline]
    fn lookup(&mut self, run: Cow<'a, [u8]>, first: usize, known: &Known) {
        let hash = known.cache.hash(&run);
        match known.runs.find(&mut self.position, hash, &run) {
            Found::Current(series) if self.is_described(series, first, known) => {}
            Found::Previous(series) if self.is_described(series, first, known) => {
                self.aging.push((hash, run, series));
            }
            _ => self.leave_undecoded(hash, run, first),
        }
    }
}
