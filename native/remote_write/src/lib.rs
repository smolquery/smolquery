//! Prometheus remote write bodies to packed columns, for
//! `SmolqueryVictoriaMetrics.RemoteWriteColumns`.

mod columns;
mod described_series;
mod labels;
mod protobuf;
mod series_cache;

use columns::{Dropped, LabelRow, Walked};
use described_series::DescribedSeries;
use protobuf::Refused;
use rustler::{
    Atom, Binary, Encoder, Env, Error, NewBinary, NifMap, NifResult, NifUnitEnum, ResourceArc, Term,
};
use series_cache::SeriesCache;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};

mod atoms {
    rustler::atoms! { ok, refused }
}

/// The most inflated bytes a scheduler thread keeps for the next body.
const KEPT_BYTES: usize = 8 << 20;

thread_local! {
    static INFLATED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// What a node remembers of the series it writes: which id a run has, and
/// which series have a durable label row.
struct SeriesMemory {
    cache: SeriesCache,
    described: DescribedSeries,
    bodies: AtomicU64,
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
    label_rows: Vec<Term<'a>>,
    epoch: u64,
}

#[derive(NifMap)]
struct MemoryStats {
    runs: usize,
    run_bytes: usize,
    described: usize,
    bodies: u64,
}

#[rustler::nif]
fn new_memory(
    max_runs: usize,
    max_run_bytes: usize,
    max_described: usize,
) -> ResourceArc<SeriesMemory> {
    ResourceArc::new(SeriesMemory {
        cache: SeriesCache::new(max_runs, max_run_bytes),
        described: DescribedSeries::new(max_described),
        bodies: AtomicU64::new(0),
    })
}

#[rustler::nif]
fn memory_stats(memory: ResourceArc<SeriesMemory>) -> MemoryStats {
    let cached = memory.cache.stats();
    MemoryStats {
        runs: cached.entries,
        run_bytes: cached.bytes,
        described: memory.described.len(),
        bodies: memory.bodies.load(Ordering::Relaxed),
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn decode<'a>(
    env: Env<'a>,
    memory: ResourceArc<SeriesMemory>,
    body: Binary<'a>,
    encoding: Encoding,
    max_bytes: usize,
) -> Term<'a> {
    let decoded = match encoding {
        Encoding::Identity if body.len() <= max_bytes => columns_term(env, &memory, &body),
        Encoding::Identity => Err(Refused),
        Encoding::Snappy => INFLATED.with_borrow_mut(|inflated| {
            let decoded = inflate(&body, max_bytes, inflated)
                .and_then(|body| columns_term(env, &memory, body));
            if inflated.capacity() > KEPT_BYTES {
                *inflated = Vec::new();
            }
            decoded
        }),
    };

    match decoded {
        Ok(columns) => {
            memory.bodies.fetch_add(1, Ordering::Relaxed);
            (atoms::ok(), columns).encode(env)
        }
        Err(Refused) => atoms::refused().encode(env),
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn describe(memory: ResourceArc<SeriesMemory>, epoch: u64, rows: Vec<(i64, i64)>) -> Atom {
    memory.described.add(epoch, &rows);
    atoms::ok()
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

/// `series` and `until_ms` are columns of native 64-bit integers, one of each a
/// row.
#[rustler::nif(schedule = "DirtyCpu")]
fn finish_check(
    memory: ResourceArc<SeriesMemory>,
    epoch: u64,
    series: Binary,
    until_ms: Binary,
) -> NifResult<bool> {
    let (series, []) = series.as_chunks::<8>() else {
        return Err(Error::BadArg);
    };
    let (until_ms, []) = until_ms.as_chunks::<8>() else {
        return Err(Error::BadArg);
    };
    if series.len() != until_ms.len() {
        return Err(Error::BadArg);
    }
    let rows = series
        .iter()
        .zip(until_ms)
        .map(|(series, until_ms)| (i64::from_ne_bytes(*series), i64::from_ne_bytes(*until_ms)))
        .collect::<Vec<_>>();
    Ok(memory.described.finish_check(epoch, &rows))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn forget_described(memory: ResourceArc<SeriesMemory>) -> Atom {
    memory.described.forget();
    atoms::ok()
}

/// Inflates a snappy block. What it declares is checked before the buffer is
/// grown, so a hostile length cannot make this allocate past `max_bytes`.
fn inflate<'a>(
    body: &[u8],
    max_bytes: usize,
    inflated: &'a mut Vec<u8>,
) -> Result<&'a [u8], Refused> {
    let declared = snap::raw::decompress_len(body).map_err(|_| Refused)?;
    if declared > max_bytes {
        return Err(Refused);
    }
    if inflated.len() < declared {
        inflated.resize(declared, 0);
    }
    let written = snap::raw::Decoder::new()
        .decompress(body, &mut inflated[..declared])
        .map_err(|_| Refused)?;
    Ok(&inflated[..written])
}

fn columns_term<'a>(env: Env<'a>, memory: &SeriesMemory, body: &[u8]) -> Result<Term<'a>, Refused> {
    let Walked {
        columns,
        undecoded,
        epoch,
    } = columns::walk(body, &memory.cache, &memory.described)?;
    let (columns, resolved) = undecoded.resolve(columns)?;
    if !resolved.is_empty() {
        let runs = undecoded.runs.iter().zip(&resolved);
        memory
            .cache
            .insert(runs.map(|(undecoded, series)| (undecoded.hash, &*undecoded.run, series.id)));
    }
    let label_rows = undecoded.label_rows(&columns, &resolved, &memory.described.read());

    Ok(DecodedColumns {
        count: columns.ts_us.len(),
        series: binary(env, columns.series.as_flattened()),
        ts_us: binary(env, columns.ts_us.as_flattened()),
        value: binary(env, columns.value.as_flattened()),
        dropped: columns.dropped.into(),
        label_rows: label_rows.iter().map(|row| row_term(env, row)).collect(),
        epoch,
    }
    .encode(env))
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
