//! Prometheus remote write bodies to packed columns, for
//! `SmolqueryVictoriaMetrics.RemoteWriteColumns`.

mod columns;
mod described_series;
mod label_rows;
mod labels;
mod protobuf;
mod refusal;
mod series_cache;
mod snappy;

use columns::{Dropped, Walked};
use described_series::DescribedSeries;
use label_rows::LabelRow;
use refusal::{Refusal, Refused};
use rustler::{
    Atom, Binary, Encoder, Env, Error, NewBinary, NifMap, NifResult, NifUnitEnum, ResourceArc, Term,
};
use series_cache::SeriesCache;

mod atoms {
    rustler::atoms! { ok }
}

/// What a node remembers of the series it writes: which id a run has, and
/// which series have a durable label row.
struct SeriesMemory {
    cache: SeriesCache,
    described: DescribedSeries,
}

#[rustler::resource_impl]
impl rustler::Resource for SeriesMemory {}

#[derive(NifUnitEnum)]
enum Encoding {
    Snappy,
    Identity,
}

#[derive(NifMap)]
struct DroppedCounts {
    nan: u64,
    histograms: u64,
    exemplars: u64,
    metadata: u64,
}

impl From<Dropped> for DroppedCounts {
    fn from(dropped: Dropped) -> Self {
        DroppedCounts {
            nan: dropped.nan,
            histograms: dropped.histograms,
            exemplars: dropped.exemplars,
            metadata: dropped.metadata,
        }
    }
}

#[derive(NifMap)]
struct DecodedColumns<'a> {
    count: usize,
    series: Binary<'a>,
    ts_us: Binary<'a>,
    value: Binary<'a>,
    dropped: DroppedCounts,
    label_rows: LabelRows<'a>,
    epoch: u64,
}

/// The rows of the label table that a body needs: as NDJSON to insert, the first
/// one as a term, and the series and the `until` of each as columns for `describe`.
#[derive(NifMap)]
struct LabelRows<'a> {
    count: usize,
    ndjson: Binary<'a>,
    first: Option<Term<'a>>,
    series: Binary<'a>,
    until_ms: Binary<'a>,
}

/// What a body may be at most. A body of `max_bytes` can need far more bytes of
/// label rows, and can hold more samples than one insert may.
#[derive(NifMap)]
struct Limits {
    max_bytes: usize,
    max_samples: usize,
    max_label_bytes: usize,
}

#[derive(NifMap)]
struct MemoryStats {
    runs: usize,
    run_bytes: usize,
    described: usize,
    described_past: usize,
}

#[rustler::nif]
fn new_memory(max_run_bytes: usize, max_described: usize) -> ResourceArc<SeriesMemory> {
    ResourceArc::new(SeriesMemory {
        cache: SeriesCache::new(max_run_bytes),
        described: DescribedSeries::new(max_described),
    })
}

/// It can wait for a lock while a set of many series is replaced.
#[rustler::nif(schedule = "DirtyCpu")]
fn memory_stats(memory: ResourceArc<SeriesMemory>) -> MemoryStats {
    let cached = memory.cache.stats();
    let (described, described_past) = memory.described.len();
    MemoryStats {
        runs: cached.entries,
        run_bytes: cached.bytes,
        described,
        described_past,
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn decode<'a>(
    env: Env<'a>,
    memory: ResourceArc<SeriesMemory>,
    body: Binary<'a>,
    encoding: Encoding,
    limits: Limits,
) -> Term<'a> {
    let max_bytes = limits.max_bytes;
    let answer = |body: &[u8]| answer(env, &memory, body, &limits);
    let answered = match encoding {
        Encoding::Identity if body.len() > max_bytes => Err(Refusal::TooLarge {
            bytes: body.len(),
            max_bytes,
        }),
        Encoding::Identity => Ok(answer(&body)),
        Encoding::Snappy => snappy::with_inflated(&body, max_bytes, answer),
    };
    answered.unwrap_or_else(|refusal| refusal.encode(env))
}

/// `{:ok, columns}`, or `{:error, reason}` as `refusal` finds it.
fn answer<'a>(env: Env<'a>, memory: &SeriesMemory, body: &[u8], limits: &Limits) -> Term<'a> {
    match columns_term(env, memory, body, limits) {
        Ok(columns) => (atoms::ok(), columns).encode(env),
        Err(refusal) => refusal.encode(env),
    }
}

/// `series` and `until_ms` are columns of native 64-bit integers, one of each a
/// row.
#[rustler::nif(schedule = "DirtyCpu")]
fn describe(
    memory: ResourceArc<SeriesMemory>,
    epoch: u64,
    series: Binary,
    until_ms: Binary,
) -> NifResult<Atom> {
    memory.described.add(epoch, &rows(&series, &until_ms)?);
    Ok(atoms::ok())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn begin_check(memory: ResourceArc<SeriesMemory>) -> u64 {
    memory.described.begin_check()
}

#[rustler::nif(schedule = "DirtyCpu")]
fn abandon_check(memory: ResourceArc<SeriesMemory>, epoch: u64) -> Atom {
    memory.described.abandon_check(epoch);
    atoms::ok()
}

/// `series` and `until_ms` as `describe` takes them. The rows of the present have
/// an `until` after `after_ms`, up to `up_to_ms`.
#[rustler::nif(schedule = "DirtyCpu")]
fn rows_in_use<'a>(
    env: Env<'a>,
    memory: ResourceArc<SeriesMemory>,
    after_ms: i64,
    up_to_ms: i64,
) -> (Binary<'a>, Binary<'a>) {
    let rows = memory.described.rows_in_use(after_ms + 1..up_to_ms + 1);
    (
        integers(env, &rows, |(series, _)| *series),
        integers(env, &rows, |(_, until_ms)| *until_ms),
    )
}

/// Each of `present` and `others` is `series` and `until_ms` as `describe` takes
/// them.
#[rustler::nif(schedule = "DirtyCpu")]
fn finish_check(
    memory: ResourceArc<SeriesMemory>,
    epoch: u64,
    present: (Binary, Binary),
    others: (Binary, Binary),
) -> NifResult<bool> {
    let present = rows(&present.0, &present.1)?;
    let others = rows(&others.0, &others.1)?;
    Ok(memory.described.finish_check(epoch, &present, &others))
}

fn rows(series: &[u8], until_ms: &[u8]) -> NifResult<Vec<(i64, i64)>> {
    let (series, []) = series.as_chunks::<8>() else {
        return Err(Error::BadArg);
    };
    let (until_ms, []) = until_ms.as_chunks::<8>() else {
        return Err(Error::BadArg);
    };
    if series.len() != until_ms.len() {
        return Err(Error::BadArg);
    }
    let rows = series.iter().zip(until_ms);
    Ok(rows
        .map(|(series, until_ms)| (i64::from_ne_bytes(*series), i64::from_ne_bytes(*until_ms)))
        .collect())
}

#[rustler::nif(schedule = "DirtyCpu")]
fn forget_described(memory: ResourceArc<SeriesMemory>) -> Atom {
    memory.described.forget();
    atoms::ok()
}

fn columns_term<'a, 'b>(
    env: Env<'a>,
    memory: &SeriesMemory,
    body: &'b [u8],
    limits: &Limits,
) -> Result<Term<'a>, Refusal<'b>> {
    let because = |Refused| refusal::of_request(body, limits.max_samples);
    let Walked {
        columns,
        undecoded,
        epoch,
    } = columns::walk(body, limits.max_samples, &memory.cache, &memory.described)
        .map_err(because)?;
    let (columns, resolved) = undecoded.resolve(columns).map_err(because)?;
    if !resolved.is_empty() {
        let runs = undecoded.runs.iter().zip(&resolved);
        memory
            .cache
            .insert(runs.map(|(undecoded, series)| (undecoded.hash, &*undecoded.run, series.id)));
    }
    let label_rows = undecoded.label_rows(&columns, &resolved, &memory.described.read());
    let label_rows = label_rows_term(env, &label_rows, limits.max_label_bytes)?;

    Ok(DecodedColumns {
        count: columns.ts_us.len(),
        series: binary(env, columns.series.as_flattened()),
        ts_us: binary(env, columns.ts_us.as_flattened()),
        value: binary(env, columns.value.as_flattened()),
        dropped: columns.dropped.into(),
        label_rows,
        epoch,
    }
    .encode(env))
}

fn label_rows_term<'a>(
    env: Env<'a>,
    rows: &[LabelRow],
    max_bytes: usize,
) -> Result<LabelRows<'a>, Refusal<'static>> {
    let Some(length) = label_rows::length(rows, max_bytes) else {
        return Err(Refusal::TooManyLabelBytes { max_bytes });
    };
    let mut ndjson = NewBinary::new(env, length);
    label_rows::write(rows, ndjson.as_mut_slice());
    Ok(LabelRows {
        count: rows.len(),
        ndjson: ndjson.into(),
        first: rows.first().map(|row| row_term(env, row)),
        series: integers(env, rows, |row| row.series.id),
        until_ms: integers(env, rows, |row| row.until_ms),
    })
}

/// A column of native 64-bit integers, one for each row.
fn integers<'a, T>(env: Env<'a>, rows: &[T], of: impl Fn(&T) -> i64) -> Binary<'a> {
    let mut column = NewBinary::new(env, 8 * rows.len());
    let (numbers, _) = column.as_mut_slice().as_chunks_mut::<8>();
    for (number, row) in numbers.iter_mut().zip(rows) {
        *number = of(row).to_ne_bytes();
    }
    column.into()
}

fn row_term<'a>(env: Env<'a>, row: &LabelRow) -> Term<'a> {
    let labels = row
        .series
        .labels
        .iter()
        .map(|(name, value)| (text(env, name), text(env, value)).encode(env))
        .collect::<Vec<_>>();
    (
        row.until_ms,
        row.series.id,
        text(env, row.series.name),
        labels,
    )
        .encode(env)
}

fn text<'a>(env: Env<'a>, text: &str) -> Binary<'a> {
    binary(env, text.as_bytes())
}

fn binary<'a>(env: Env<'a>, bytes: &[u8]) -> Binary<'a> {
    let mut binary = NewBinary::new(env, bytes.len());
    binary.as_mut_slice().copy_from_slice(bytes);
    binary.into()
}

rustler::init!("Elixir.SmolqueryVictoriaMetrics.RemoteWriteColumns.Native");
