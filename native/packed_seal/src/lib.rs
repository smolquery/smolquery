//! Turns many Parquet segments of 64-bit columns into one sorted Parquet file,
//! for `Smolquery.Segments.PackedSeal`.
//!
//! An external sort: 16 MiB of rows at a time become a sorted run in a scratch
//! file, then all runs are merged, one row group at a time.

mod column;
mod input;
mod large_buffers;
mod output;
mod panics;
mod runs;

use bytes::Bytes;
use column::{Column, Kind, Rows};
use input::{ReadError, Segment};
use output::{Options, Output};
use panics::guarded;
use parquet::file::reader::ChunkReader;
use runs::{Merge, Runs};
use rustler::{Atom, Binary, NifUnitEnum, NifUntaggedEnum, ResourceArc};
use std::fmt::Display;
use std::fs::File;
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
    file: Option<Segment<File>>,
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

/// What `open` or `create` answered.
#[derive(NifUntaggedEnum)]
enum Started {
    Inputs(ResourceArc<Inputs>),
    Sealed(ResourceArc<Sealed>),
}

#[derive(PartialEq, NifUnitEnum)]
enum Progress {
    More,
    Done,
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
        file: None,
    }))
}

#[rustler::nif(schedule = "DirtyIo")]
fn add(
    inputs: ResourceArc<Inputs>,
    segment: Binary,
    names: Vec<String>,
) -> Result<usize, ReadError> {
    let mut state = inputs.take()?;
    let segment = Bytes::copy_from_slice(&segment);
    let mut segment = Segment::open(segment, &state.columns, &names)?;
    while state.fill_run(&mut segment)? == Progress::More {}
    inputs.put_back(state);
    segment.row_count()
}

#[rustler::nif(schedule = "DirtyIo")]
fn add_file(
    inputs: ResourceArc<Inputs>,
    path: String,
    names: Vec<String>,
) -> Result<usize, ReadError> {
    let mut state = inputs.take()?;
    state.expect_no_open_file()?;
    let file = File::open(&path).map_err(text)?;
    let segment = Segment::open(file, &state.columns, &names)?;
    let rows = segment.row_count()?;
    state.file = Some(segment);
    inputs.put_back(state);
    Ok(rows)
}

#[rustler::nif(schedule = "DirtyIo")]
fn read_run(inputs: ResourceArc<Inputs>) -> Result<Progress, ReadError> {
    let mut state = inputs.take()?;
    let mut segment = state
        .file
        .take()
        .ok_or_else(|| "no file is open".to_string())?;
    let progress = state.fill_run(&mut segment)?;
    if progress == Progress::More {
        state.file = Some(segment);
    }
    inputs.put_back(state);
    Ok(progress)
}

#[rustler::nif(schedule = "DirtyIo")]
fn close(started: Started) -> Atom {
    match started {
        Started::Inputs(inputs) => drop(inputs.take()),
        Started::Sealed(sealed) => drop(sealed.take()),
    }
    rustler::types::atom::ok()
}

impl Gathering {
    /// Reads `segment` until a run is full, and writes that run, or until the
    /// segment ends. So fewer rows than a run always wait.
    fn fill_run<F: ChunkReader + 'static>(
        &mut self,
        segment: &mut Segment<F>,
    ) -> Result<Progress, ReadError> {
        let before = self.waiting[0].len();
        let room = self.run_rows - before;
        let read = segment.read(&self.columns, &mut self.waiting, room)?;
        self.rows += read;
        self.look_for_nan(before);
        if read < room {
            return Ok(Progress::Done);
        }
        self.write_run()?;
        Ok(Progress::More)
    }

    fn expect_no_open_file(&self) -> Result<(), String> {
        match self.file {
            Some(_) => Err("a file was not read to its end".into()),
            None => Ok(()),
        }
    }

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
        guarded(|| self.runs.write(&self.waiting).map_err(text))?;
        self.waiting.iter_mut().for_each(Vec::clear);
        Ok(())
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn create(
    inputs: ResourceArc<Inputs>,
    path: String,
    options: Options,
) -> Result<ResourceArc<Sealed>, String> {
    inputs.write_to(&path, &options).map(Slot::new)
}

impl Slot<Gathering> {
    /// Ends the inputs. What comes out writes their rows to the file at `path`.
    fn write_to(&self, path: &str, options: &Options) -> Result<Writing, String> {
        guarded(|| {
            let mut state = self.take()?;
            state.expect_no_open_file()?;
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
            let output = Output::create(path, columns, &has_nan, options).map_err(text)?;
            Ok(Writing {
                merge,
                group,
                group_rows,
                output,
            })
        })
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn write_row_group(sealed: ResourceArc<Sealed>) -> Result<Progress, String> {
    sealed.write_next()
}

impl Slot<Writing> {
    /// Writes the next row group, and the footer after the last one.
    fn write_next(&self) -> Result<Progress, String> {
        guarded(|| {
            let mut state = self.take()?;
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
                self.put_back(state);
                Ok(Progress::More)
            }
        })
    }
}

rustler::init!("Elixir.Smolquery.Segments.PackedSeal");

#[cfg(test)]
mod tests {
    use super::*;
    use output::Codec;

    const OPTIONS: Options = Options {
        compression: Codec::Zstd,
        row_group_rows: 2,
        page_bytes: None,
    };

    /// Three rows of one column, and the path of the output.
    fn three_rows(name: &str) -> (Slot<Gathering>, String) {
        let path = std::env::temp_dir().join(format!("packed_{name}_{}", std::process::id()));
        let gathering = Gathering {
            columns: vec![Column {
                name: "id".into(),
                kind: Kind::Int64,
                field_id: Some(1),
            }],
            has_nan: vec![false],
            waiting: vec![vec![3, 1, 2]],
            run_rows: 100,
            runs: Runs::create(&path.with_extension("runs"), vec![0]).unwrap(),
            rows: 3,
            file: None,
        };
        let path = path.to_str().unwrap().to_string();
        (Slot(Mutex::new(Some(gathering))), path)
    }

    fn slot<T>(state: T) -> Slot<T> {
        Slot(Mutex::new(Some(state)))
    }

    fn assert_panicked<T, U>(slot: &Slot<T>, answer: Result<U, String>) {
        let message = answer.err().expect("an error");
        assert!(message.starts_with("the seal panicked: "), "{message}");
        assert_eq!(slot.take().err().unwrap(), "this seal has ended");
    }

    #[test]
    fn the_rows_come_out_a_row_group_at_a_time() {
        let (inputs, path) = three_rows("groups");
        let output = slot(inputs.write_to(&path, &OPTIONS).unwrap());
        assert!(output.write_next() == Ok(Progress::More));
        assert!(output.write_next() == Ok(Progress::Done));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_panic_is_an_error_and_ends_the_seal() {
        let (without_rows, path) = three_rows("panic_run");
        let mut gathering = without_rows.take().unwrap();
        gathering.waiting = Vec::new();
        assert!(gathering.write_run().is_err());
        without_rows.put_back(gathering);
        assert_panicked(&without_rows, without_rows.write_to(&path, &OPTIONS));

        let (inputs, path) = three_rows("panic_output");
        let no_group = Options {
            row_group_rows: 0,
            ..OPTIONS
        };
        assert_panicked(&inputs, inputs.write_to(&path, &no_group));

        let (inputs, path) = three_rows("panic_group");
        let mut writing = inputs.write_to(&path, &OPTIONS).unwrap();
        writing.group = Vec::new();
        let output = slot(writing);
        assert_panicked(&output, output.write_next());
        std::fs::remove_file(path).unwrap();
    }
}
