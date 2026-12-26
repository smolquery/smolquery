//! Reads a segment in pieces, whoever wrote it: packed columns are `REQUIRED`
//! and PLAIN, DuckDB writes `OPTIONAL` columns with dictionaries.

use crate::column::{Column, Rows};
use parquet::basic::Compression;
use parquet::column::reader::ColumnReader;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::reader::{ChunkReader, FileReader, SerializedFileReader};
use rustler::{NifTaggedEnum, NifUntaggedEnum};
use std::any::Any;
use std::error::Error;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};

/// The values of a `FLOAT64` column that are turned into bits at once.
const BATCH: usize = 8192;

/// What is wrong with a segment that cannot be read.
#[derive(Debug, PartialEq, NifTaggedEnum)]
pub enum Unreadable {
    /// This crate lacks the codec of a column.
    UnsupportedCodec,
    /// The bytes are not what a writer of Parquet leaves.
    Damaged(String),
}

/// Why the rows of a segment were not added.
#[derive(Debug, PartialEq, NifUntaggedEnum)]
pub enum ReadError {
    Segment(Unreadable),
    Other(String),
}

pub type Result<T> = std::result::Result<T, ReadError>;

impl From<String> for ReadError {
    fn from(message: String) -> ReadError {
        ReadError::Other(message)
    }
}

/// An error of the system says nothing about the bytes of the segment. The
/// decoders of the codecs make errors of the same type, without a number.
impl From<ParquetError> for ReadError {
    fn from(error: ParquetError) -> ReadError {
        let of_the_system = error
            .source()
            .and_then(|source| source.downcast_ref::<io::Error>())
            .is_some_and(|error| error.raw_os_error().is_some());
        if of_the_system {
            ReadError::Other(error.to_string())
        } else {
            damaged(error.to_string())
        }
    }
}

fn damaged(message: String) -> ReadError {
    ReadError::Segment(Unreadable::Damaged(message))
}

/// The reader of the pages panics on some damaged ones.
fn caught<T>(read: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(read)).unwrap_or_else(|panic| Err(damaged(said(&*panic))))
}

fn said(panic: &(dyn Any + Send)) -> String {
    let text = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied());
    format!(
        "a page that cannot be read: {}",
        text.unwrap_or("no reason")
    )
}

/// A Parquet file and how far it has been read. It holds one page of each
/// column, and never a whole row group.
pub struct Segment<F: ChunkReader> {
    file: SerializedFileReader<F>,
    leaves: Vec<usize>,
    next_group: usize,
    group: Option<Group>,
}

struct Group {
    columns: Vec<ColumnReader>,
    rows: usize,
    read: usize,
}

impl<F: ChunkReader + 'static> Segment<F> {
    /// `names` are the names that `columns` have in this file.
    pub fn open(file: F, columns: &[Column], names: &[String]) -> Result<Segment<F>> {
        caught(|| {
            let file = SerializedFileReader::new(file)?;
            if !is_readable(&file) {
                return Err(ReadError::Segment(Unreadable::UnsupportedCodec));
            }
            let schema = file.metadata().file_metadata().schema_descr();
            let leaves = columns
                .iter()
                .zip(names)
                .map(|(column, name)| {
                    let leaf = (0..schema.num_columns())
                        .find(|&leaf| schema.column(leaf).path().parts() == [name.as_str()])
                        .ok_or_else(|| format!("no column {name} in the segment"))?;
                    if schema.column(leaf).physical_type() == column.kind.physical() {
                        Ok(leaf)
                    } else {
                        Err(format!(
                            "column {} has another type in the segment",
                            column.name
                        ))
                    }
                })
                .collect::<std::result::Result<_, _>>()?;
            let segment = Segment {
                file,
                leaves,
                next_group: 0,
                group: None,
            };
            segment.row_count()?;
            Ok(segment)
        })
    }

    /// The rows that the footer names, for the file and for its row groups.
    pub fn row_count(&self) -> Result<usize> {
        let metadata = self.file.metadata();
        let named = metadata.file_metadata().num_rows();
        let in_groups: i64 = metadata
            .row_groups()
            .iter()
            .fold(0, |sum, group| sum.wrapping_add(group.num_rows()));
        if named == in_groups && named >= 0 {
            Ok(named as usize)
        } else {
            Err(damaged(format!(
                "the footer names {named} rows for the file and {in_groups} for its row groups"
            )))
        }
    }

    /// Appends the next rows to `rows`, `limit` at most, and returns their
    /// number. Fewer than `limit` means that the segment has ended.
    pub fn read(&mut self, columns: &[Column], rows: &mut Rows, limit: usize) -> Result<usize> {
        caught(|| {
            let mut appended = 0;
            while appended < limit {
                let Some(mut group) = self.next_group()? else {
                    break;
                };
                appended += group.read(columns, rows, limit - appended)?;
                if group.read == group.rows {
                    group.expect_end(columns)?;
                } else {
                    self.group = Some(group);
                }
            }
            Ok(appended)
        })
    }

    /// The row group that has rows left, or the next one.
    fn next_group(&mut self) -> Result<Option<Group>> {
        if self.group.is_some() {
            return Ok(self.group.take());
        }
        if self.next_group == self.file.num_row_groups() {
            return Ok(None);
        }
        let group = self.file.get_row_group(self.next_group)?;
        self.next_group += 1;
        Ok(Some(Group {
            rows: group.metadata().num_rows() as usize,
            read: 0,
            columns: self
                .leaves
                .iter()
                .map(|&leaf| group.get_column_reader(leaf))
                .collect::<ParquetResult<_>>()?,
        }))
    }
}

impl Group {
    /// The number of rows comes from the footer, and a damaged one can name any.
    /// So it is compared with what the pages hold, and no memory is taken for it.
    fn read(&mut self, columns: &[Column], rows: &mut Rows, limit: usize) -> Result<usize> {
        let wanted = limit.min(self.rows - self.read);
        for ((column, reader), values) in columns.iter().zip(&mut self.columns).zip(rows) {
            let held = append(reader, wanted, values)?;
            if held != wanted {
                return Err(self.disagrees(column, self.read + held));
            }
        }
        self.read += wanted;
        Ok(wanted)
    }

    fn expect_end(&mut self, columns: &[Column]) -> Result<()> {
        let mut more = Vec::new();
        for (column, reader) in columns.iter().zip(&mut self.columns) {
            if append(reader, 1, &mut more)? > 0 {
                return Err(damaged(format!(
                    "column {} holds more than {} values in {} rows",
                    column.name, self.rows, self.rows
                )));
            }
        }
        Ok(())
    }

    fn disagrees(&self, column: &Column, held: usize) -> ReadError {
        damaged(format!(
            "column {} holds {held} values in {} rows",
            column.name, self.rows
        ))
    }
}

/// Appends up to `count` values and returns their number. A null ends the values
/// before `count`, like the end of the pages.
fn append(reader: &mut ColumnReader, count: usize, values: &mut Vec<i64>) -> ParquetResult<usize> {
    let mut levels = Vec::new();
    match reader {
        ColumnReader::Int64ColumnReader(reader) => Ok(reader
            .read_records(count, Some(&mut levels), None, values)?
            .1),
        ColumnReader::DoubleColumnReader(reader) => {
            let mut floats: Vec<f64> = Vec::with_capacity(count.min(BATCH));
            let mut held = 0;
            loop {
                let wanted = (count - held).min(BATCH);
                floats.clear();
                levels.clear();
                let read = reader
                    .read_records(wanted, Some(&mut levels), None, &mut floats)?
                    .1;
                values.extend(floats.iter().map(|float| float.to_bits() as i64));
                held += read;
                if read < wanted || held == count {
                    return Ok(held);
                }
            }
        }
        _ => Err(ParquetError::General("a column of another type".into())),
    }
}

/// Whether this crate has the codec of every column of `file`.
fn is_readable(file: &impl FileReader) -> bool {
    file.metadata()
        .row_groups()
        .iter()
        .flat_map(|group| group.columns())
        .all(|chunk| {
            matches!(
                chunk.compression(),
                Compression::UNCOMPRESSED
                    | Compression::SNAPPY
                    | Compression::GZIP(_)
                    | Compression::ZSTD(_)
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column::Kind;
    use bytes::Bytes;
    use parquet::data_type::{DoubleType, Int64Type};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use std::fs::File;
    use std::path::PathBuf;
    use std::sync::Arc;

    const GROUPS: [usize; 6] = [5, 0, 1, 20_000, 3, 9_000];

    fn columns() -> Vec<Column> {
        [("value", Kind::Float64), ("id", Kind::Int64)]
            .map(|(name, kind)| Column {
                name: name.into(),
                kind,
                field_id: None,
            })
            .into()
    }

    fn names() -> Vec<String> {
        vec!["value".into(), "id".into()]
    }

    fn row(row: usize) -> (i64, f64) {
        (row as i64 * 7 % 1_000, row as f64 / 3.0)
    }

    /// `id` comes first and `value` can be null, unlike in `columns`.
    fn file(groups: &[usize]) -> Bytes {
        let schema = "message segment { required int64 id; optional double value; }";
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_data_page_row_count_limit(4_096)
            .build();
        let mut writer = SerializedFileWriter::new(
            Vec::new(),
            Arc::new(parse_message_type(schema).unwrap()),
            Arc::new(properties),
        )
        .unwrap();
        let mut first = 0;
        for &rows in groups {
            let (ids, values): (Vec<_>, Vec<_>) = (first..first + rows).map(row).unzip();
            let mut group = writer.next_row_group().unwrap();
            let mut chunk = group.next_column().unwrap().unwrap();
            chunk
                .typed::<Int64Type>()
                .write_batch(&ids, None, None)
                .unwrap();
            chunk.close().unwrap();
            let mut chunk = group.next_column().unwrap().unwrap();
            chunk
                .typed::<DoubleType>()
                .write_batch(&values, Some(&vec![1; rows]), None)
                .unwrap();
            chunk.close().unwrap();
            group.close().unwrap();
            first += rows;
        }
        writer.into_inner().unwrap().into()
    }

    fn on_disk(name: &str, bytes: &[u8]) -> (PathBuf, File) {
        let path = std::env::temp_dir().join(format!("packed_{name}_{}", std::process::id()));
        std::fs::write(&path, bytes).unwrap();
        let file = File::open(&path).unwrap();
        (path, file)
    }

    fn read_all<F: ChunkReader + 'static>(file: F, limit: usize) -> Result<Rows> {
        let columns = columns();
        let mut segment = Segment::open(file, &columns, &names())?;
        let mut rows: Rows = vec![Vec::new(); 2];
        loop {
            let before = rows[0].len();
            let read = segment.read(&columns, &mut rows, limit)?;
            assert_eq!(rows[0].len(), before + read);
            if read < limit {
                return Ok(rows);
            }
        }
    }

    #[test]
    fn a_limit_inside_a_row_group_loses_no_row_and_doubles_none() {
        let count = GROUPS.iter().sum();
        let (path, on_disk) = on_disk("limits", &file(&GROUPS));
        let expected: Rows = vec![
            (0..count).map(|at| row(at).1.to_bits() as i64).collect(),
            (0..count).map(|at| row(at).0).collect(),
        ];
        for limit in [1, 5, 6, 4_096, 8_193, 20_006, count, count + 1] {
            let rows = read_all(on_disk.try_clone().unwrap(), limit).unwrap();
            assert!(rows == expected, "limit {limit}");
        }
        assert!(read_all(file(&GROUPS), 1_000).unwrap() == expected);
        assert_eq!(read_all(file(&[]), 10).unwrap(), vec![vec![]; 2]);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_file_that_was_cut_anywhere_is_damaged() {
        let whole = file(&[40, 2]);
        for length in 0..whole.len() {
            let read = read_all(whole.slice(..length), 7);
            assert!(
                matches!(read, Err(ReadError::Segment(Unreadable::Damaged(_)))),
                "{length} bytes: {read:?}"
            );
        }
    }

    #[test]
    fn a_wrong_byte_gives_rows_or_an_error_of_the_segment() {
        let whole = file(&[40, 2]);
        let mut damaged = 0;
        for at in 0..whole.len() {
            for wrong in [0x00, 0x7f, 0xff] {
                let mut bytes = whole.to_vec();
                bytes[at] = wrong;
                let (path, on_disk) = on_disk("wrong", &bytes);
                match read_all(on_disk, 7) {
                    Ok(_) => {}
                    Err(ReadError::Segment(_)) => damaged += 1,
                    Err(ReadError::Other(message)) => {
                        assert!(message.contains("segment"), "byte {at}: {message}")
                    }
                }
                std::fs::remove_file(path).unwrap();
            }
        }
        assert!(damaged > 100, "{damaged}");
    }
}
