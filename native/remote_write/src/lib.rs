//! Prometheus remote write bodies to packed columns, for
//! `SmolqueryVictoriaMetrics.RemoteWriteColumns`.

mod columns;
mod labels;
mod protobuf;
mod series_cache;

use columns::{Dropped, UnknownRun, Walked};
use labels::Series;
use protobuf::Refused;
use rustler::{Atom, Binary, Encoder, Env, NewBinary, NifMap, NifUnitEnum, ResourceArc, Term};
use series_cache::SeriesCache;
use std::cell::RefCell;
use std::collections::HashSet;

mod atoms {
    rustler::atoms! { ok, refused }
}

/// The most inflated bytes a scheduler thread keeps for the next body.
const KEPT_BYTES: usize = 8 << 20;

thread_local! {
    static INFLATED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

#[rustler::resource_impl]
impl rustler::Resource for SeriesCache {}

/// Runs a body brought that the cache does not hold yet. They go in when the
/// caller says their series are written, not before: a body whose write failed
/// must bring its series again.
struct UnsavedRuns {
    bytes: Vec<u8>,
    runs: Vec<UnsavedRun>,
}

struct UnsavedRun {
    hash: u64,
    length: usize,
    series: i64,
}

#[rustler::resource_impl]
impl rustler::Resource for UnsavedRuns {}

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
    new_series: Vec<Term<'a>>,
    unsaved: Option<ResourceArc<UnsavedRuns>>,
}

#[derive(NifMap)]
struct CacheStats {
    entries: usize,
    bytes: usize,
}

#[rustler::nif]
fn new_cache(max_entries: usize, max_bytes: usize) -> ResourceArc<SeriesCache> {
    ResourceArc::new(SeriesCache::new(max_entries, max_bytes))
}

#[rustler::nif]
fn cache_stats(cache: ResourceArc<SeriesCache>) -> CacheStats {
    let stats = cache.stats();
    CacheStats {
        entries: stats.entries,
        bytes: stats.bytes,
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn decode<'a>(
    env: Env<'a>,
    cache: ResourceArc<SeriesCache>,
    body: Binary<'a>,
    encoding: Encoding,
    max_bytes: usize,
) -> Term<'a> {
    let decoded = match encoding {
        Encoding::Identity if body.len() <= max_bytes => columns_term(env, &cache, &body),
        Encoding::Identity => Err(Refused),
        Encoding::Snappy => INFLATED.with_borrow_mut(|inflated| {
            let decoded = inflate(&body, max_bytes, inflated)
                .and_then(|body| columns_term(env, &cache, body));
            if inflated.capacity() > KEPT_BYTES {
                *inflated = Vec::new();
            }
            decoded
        }),
    };

    match decoded {
        Ok(columns) => (atoms::ok(), columns).encode(env),
        Err(Refused) => atoms::refused().encode(env),
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn remember(cache: ResourceArc<SeriesCache>, unsaved: ResourceArc<UnsavedRuns>) -> Atom {
    let mut rest = &unsaved.bytes[..];
    cache.insert(unsaved.runs.iter().map(|unsaved| {
        let (run, after) = rest.split_at(unsaved.length);
        rest = after;
        (unsaved.hash, run, unsaved.series)
    }));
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

fn columns_term<'a>(env: Env<'a>, cache: &SeriesCache, body: &[u8]) -> Result<Term<'a>, Refused> {
    let Walked { columns, unknown } = columns::walk(body, cache)?;
    let (columns, resolved) = unknown.resolve(columns)?;
    let new_series = new_series(env, &resolved);
    let unsaved = unsaved_runs(&unknown.runs, &resolved);

    Ok(DecodedColumns {
        count: columns.ts_us.len(),
        series: binary(env, columns.series.as_flattened()),
        ts_us: binary(env, columns.ts_us.as_flattened()),
        value: binary(env, columns.value.as_flattened()),
        dropped: columns.dropped.into(),
        new_series,
        unsaved,
    }
    .encode(env))
}

/// Every series once, though two runs may name the same one with its labels in
/// another order.
fn new_series<'a>(env: Env<'a>, resolved: &[Series]) -> Vec<Term<'a>> {
    let mut seen = HashSet::with_capacity(resolved.len());
    resolved
        .iter()
        .filter(|series| seen.insert(series.id))
        .map(|series| series_term(env, series))
        .collect()
}

fn unsaved_runs(unknown: &[UnknownRun], resolved: &[Series]) -> Option<ResourceArc<UnsavedRuns>> {
    if unknown.is_empty() {
        return None;
    }

    let mut bytes = Vec::with_capacity(unknown.iter().map(|unknown| unknown.run.len()).sum());
    let runs = unknown
        .iter()
        .zip(resolved)
        .map(|(unknown, series)| {
            bytes.extend_from_slice(&unknown.run);
            UnsavedRun {
                hash: unknown.hash,
                length: unknown.run.len(),
                series: series.id,
            }
        })
        .collect();
    Some(ResourceArc::new(UnsavedRuns { bytes, runs }))
}

fn series_term<'a>(env: Env<'a>, series: &Series) -> Term<'a> {
    let labels = series
        .labels
        .iter()
        .map(|(name, value)| (text(env, name), text(env, value)).encode(env))
        .collect::<Vec<_>>();
    (series.id, text(env, series.name), labels).encode(env)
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
