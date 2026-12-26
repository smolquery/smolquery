//! Turns many Parquet segments of 64-bit columns into one sorted Parquet file,
//! for `Smolquery.Segments.PackedSeal`.
//!
//! An external sort: the rows of a few segments at a time become a sorted run
//! in a scratch file, then all runs are merged, one row group at a time.

mod column;
mod input;
mod large_buffers;
mod output;
mod runs;

use bytes::Bytes;
use column::{Column, Kind, Rows};
use output::{Options, Output};
use runs::{Merge, Runs};
use rustler::{Binary, NifUnitEnum, NifUntaggedEnum, ResourceArc};
use std::fmt::Display;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

#[global_allocator]
static ALLOCATOR: large_buffers::Allocator = large_buffers::Allocator;

/// The decoded rows that are sorted into one run.
const RUN_BYTES: usize = 16 << 20;

struct Gathering {
    columns: Vec<Column>,
    has_nan: Vec<bool>,
    waiting: Rows,
    run_rows: usize,
    runs: Runs,
    rows: usize,
}

struct Writing {
    merge: Merge,
    group: Rows,
    group_rows: usize,
    output: Output,
}

/// A state that a call takes out and puts back. A call that fails or panics
/// leaves nothing, and its files are closed.
struct Slot<T>(Mutex<Option<T>>);

type Inputs = Slot<Gathering>;
type Sealed = Slot<Writing>;

#[rustler::resource_impl]
impl rustler::Resource for Inputs {}

#[rustler::resource_impl]
impl rustler::Resource for Sealed {}

#[derive(NifUnitEnum)]
enum Progress {
    More,
    Done,
}

#[derive(NifUnitEnum)]
enum Refusal {
    UnsupportedCodec,
}

/// Why a segment was not added.
#[derive(NifUntaggedEnum)]
enum AddError {
    Refused(Refusal),
    Failed(String),
}

impl From<String> for AddError {
    fn from(message: String) -> AddError {
        AddError::Failed(message)
    }
}

impl<T> Slot<T> {
    fn new(state: T) -> ResourceArc<Slot<T>>
    where
        Slot<T>: rustler::Resource,
    {
        ResourceArc::new(Slot(Mutex::new(Some(state))))
    }

    fn take(&self) -> Result<T, String> {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .take()
            .ok_or_else(|| "this seal has ended".to_string())
    }

    fn put_back(&self, state: T) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(state);
    }
}

fn text(error: impl Display) -> String {
    error.to_string()
}

#[rustler::nif(schedule = "DirtyIo")]
fn open(
    columns: Vec<(String, Kind, Option<i32>)>,
    keys: Vec<usize>,
    scratch: String,
) -> Result<ResourceArc<Inputs>, String> {
    if keys.is_empty() || keys.iter().any(|&key| key >= columns.len()) {
        return Err("the keys are not columns of the table".into());
    }
    let runs = Runs::create(Path::new(&scratch), keys).map_err(text)?;
    let columns: Vec<Column> = columns
        .into_iter()
        .map(|(name, kind, field_id)| Column {
            name,
            kind,
            field_id,
        })
        .collect();
    let run_rows = RUN_BYTES / (columns.len() * size_of::<i64>());
    Ok(Slot::new(Gathering {
        has_nan: vec![false; columns.len()],
        waiting: columns
            .iter()
            .map(|_| Vec::with_capacity(run_rows))
            .collect(),
        columns,
        run_rows,
        runs,
        rows: 0,
    }))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn add(inputs: ResourceArc<Inputs>, file: Binary, names: Vec<String>) -> Result<usize, AddError> {
    let mut state = inputs.take()?;
    let before = state.waiting[0].len();
    let file = Bytes::copy_from_slice(&file);
    if !input::is_readable(&file).map_err(text)? {
        return Err(AddError::Refused(Refusal::UnsupportedCodec));
    }
    let added = input::append(file, &state.columns, &names, &mut state.waiting).map_err(text)?;
    state.rows += added;
    state.look_for_nan(before);
    if state.waiting[0].len() >= state.run_rows {
        state.write_run()?;
    }
    inputs.put_back(state);
    Ok(added)
}

impl Gathering {
    fn look_for_nan(&mut self, from: usize) {
        for ((column, has_nan), values) in self
            .columns
            .iter()
            .zip(&mut self.has_nan)
            .zip(&self.waiting)
        {
            *has_nan |= column.kind == Kind::Float64
                && values[from..]
                    .iter()
                    .any(|&bits| f64::from_bits(bits as u64).is_nan());
        }
    }

    fn write_run(&mut self) -> Result<(), String> {
        self.runs.write(&self.waiting).map_err(text)?;
        self.waiting.iter_mut().for_each(Vec::clear);
        Ok(())
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn create(
    inputs: ResourceArc<Inputs>,
    path: String,
    options: Options,
) -> Result<ResourceArc<Sealed>, String> {
    let mut state = inputs.take()?;
    state.write_run()?;
    let Gathering {
        columns,
        has_nan,
        waiting,
        runs,
        rows,
        ..
    } = state;
    drop(waiting);
    let merge = runs.merge(columns.len()).map_err(text)?;
    let group_rows = options.row_group_rows;
    let group = columns
        .iter()
        .map(|_| Vec::with_capacity(rows.min(group_rows)))
        .collect();
    let output = Output::create(&path, columns, &has_nan, &options).map_err(text)?;
    Ok(Slot::new(Writing {
        merge,
        group,
        group_rows,
        output,
    }))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn write_row_group(sealed: ResourceArc<Sealed>) -> Result<Progress, String> {
    let mut state = sealed.take()?;
    state.group.iter_mut().for_each(Vec::clear);
    state
        .merge
        .fill(&mut state.group, state.group_rows)
        .map_err(text)?;
    if !state.group[0].is_empty() {
        state.output.write_group(&state.group).map_err(text)?;
    }
    if state.merge.is_done() {
        state.output.close().map_err(text)?;
        Ok(Progress::Done)
    } else {
        sealed.put_back(state);
        Ok(Progress::More)
    }
}

rustler::init!("Elixir.Smolquery.Segments.PackedSeal");
