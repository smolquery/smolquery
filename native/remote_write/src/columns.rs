//! One walk over a `WriteRequest`, from protobuf bytes to packed columns.

use crate::labels::{self, LABEL_KEY, Series};
use crate::protobuf::{Reader, Refused, Value};
use crate::series_cache::{Found, Generations, Position, SeriesCache};
use hashbrown::HashTable;
use std::borrow::Cow;

const EXPONENT_MASK: u64 = 0x7FF0_0000_0000_0000;
const MANTISSA_MASK: u64 = 0x000F_FFFF_FFFF_FFFF;

/// The milliseconds `DateTime.from_unix/2` takes, years -9999 to 9999.
const TIMESTAMP_MS: std::ops::RangeInclusive<i64> = -377_705_116_800_000..=253_402_300_799_999;

#[derive(Default, Clone, Copy)]
pub struct Dropped {
    pub nan: u64,
    pub histograms: u64,
    pub exemplars: u64,
    pub metadata: u64,
}

#[derive(Default)]
pub struct Columns {
    pub series: Vec<[u8; 8]>,
    pub ts_us: Vec<[u8; 8]>,
    pub value: Vec<[u8; 8]>,
    pub dropped: Dropped,
}

impl Columns {
    fn count(&self) -> usize {
        self.ts_us.len()
    }

    fn truncate(&mut self, count: usize) {
        self.ts_us.truncate(count);
        self.value.truncate(count);
    }

    #[inline(always)]
    fn sample(&mut self, message: &[u8]) -> Result<(), Refused> {
        let (mut timestamp_ms, mut bits) = (0i64, 0u64);
        let mut reader = Reader::new(message);
        while let Some(field) = reader.field()? {
            match (field.number, field.value) {
                (1, Value::Fixed64(bytes)) => bits = u64::from_le_bytes(bytes),
                (2, Value::Varint(value)) => timestamp_ms = value as i64,
                _ => {}
            }
        }

        if bits & EXPONENT_MASK == EXPONENT_MASK {
            if bits & MANTISSA_MASK != 0 {
                self.dropped.nan += 1;
                return Ok(());
            }
            bits -= 1;
        }

        if !TIMESTAMP_MS.contains(&timestamp_ms) {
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

/// A run the cache does not hold, once a body however often it repeats.
pub struct UnknownRun<'a> {
    pub hash: u64,
    pub run: Cow<'a, [u8]>,
}

struct UnknownSamples {
    first: usize,
    end: usize,
    run: usize,
}

/// The runs a body brought that the cache does not hold, and where their
/// samples are.
#[derive(Default)]
pub struct Unknown<'a> {
    pub runs: Vec<UnknownRun<'a>>,
    slots: HashTable<u32>,
    samples: Vec<UnknownSamples>,
}

impl<'a> Unknown<'a> {
    fn add(&mut self, hash: u64, run: Cow<'a, [u8]>, first: usize, end: usize) {
        let run = self.slot(hash, run);
        self.samples.push(UnknownSamples { first, end, run });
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
        self.runs.push(UnknownRun { hash, run });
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
            .map(|unknown| labels::decode(&unknown.run, &mut frames))
            .collect::<Result<Vec<_>, _>>()?;

        for samples in &self.samples {
            let id = resolved[samples.run].id.to_le_bytes();
            columns.series[samples.first..samples.end].fill(id);
        }
        Ok((columns, resolved))
    }
}

pub struct Walked<'a> {
    pub columns: Columns,
    pub unknown: Unknown<'a>,
}

#[derive(Default)]
struct Walk<'a> {
    columns: Columns,
    position: Position,
    unknown: Unknown<'a>,
    aging: Vec<(u64, Cow<'a, [u8]>, i64)>,
}

/// Walks `body` with the cache held for reading. Nothing slow happens under the
/// lock: a run it does not hold is only noted, for `Unknown::resolve` to decode.
pub fn walk<'a>(body: &'a [u8], cache: &SeriesCache) -> Result<Walked<'a>, Refused> {
    let mut walk = Walk::default();
    walk.request(body, &cache.read())?;

    if !walk.aging.is_empty() {
        cache.insert(
            walk.aging
                .iter()
                .map(|(hash, run, series)| (*hash, run.as_ref(), *series)),
        );
    }

    Ok(Walked {
        columns: walk.columns,
        unknown: walk.unknown,
    })
}

impl<'a> Walk<'a> {
    fn request(&mut self, body: &'a [u8], known: &Generations) -> Result<(), Refused> {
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
    fn time_series(&mut self, message: &'a [u8], known: &Generations) -> Result<(), Refused> {
        let first = self.columns.count();
        let dropped = self.columns.dropped;

        let expected = known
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

        match expected {
            Some((series, _)) => self.known(series),
            None => self.lookup(Cow::Borrowed(&message[..length]), first, known),
        }
        Ok(())
    }

    /// A message with a label after something else. Its samples are read again
    /// from the start, past the labels.
    #[cold]
    fn scattered(
        &mut self,
        message: &'a [u8],
        first: usize,
        known: &Generations,
    ) -> Result<(), Refused> {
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

    #[inline(always)]
    fn known(&mut self, series: i64) {
        self.columns
            .series
            .resize(self.columns.ts_us.len(), series.to_le_bytes());
    }

    #[inline]
    fn lookup(&mut self, run: Cow<'a, [u8]>, first: usize, known: &Generations) {
        let hash = SeriesCache::hash(&run);
        match known.find(&mut self.position, hash, &run) {
            Found::Current(series) => self.known(series),
            Found::Previous(series) => {
                self.known(series);
                self.aging.push((hash, run, series));
            }
            Found::Missing => {
                self.known(0);
                let end = self.columns.count();
                self.unknown.add(hash, run, first, end);
            }
        }
    }
}
