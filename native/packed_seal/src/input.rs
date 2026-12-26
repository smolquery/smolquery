//! Reads a segment, whoever wrote it: packed columns are `REQUIRED` and PLAIN,
//! DuckDB writes `OPTIONAL` columns with dictionaries.

use crate::column::{Column, Kind, Rows};
use bytes::Bytes;
use parquet::basic::Compression;
use parquet::column::reader::ColumnReader;
use parquet::errors::{ParquetError, Result};
use parquet::file::reader::{FileReader, SerializedFileReader};

/// Whether this crate has the codec of every column of the segment `file`.
pub fn is_readable(file: &Bytes) -> Result<bool> {
    let reader = SerializedFileReader::new(file.clone())?;
    let groups = reader.metadata().row_groups();
    Ok(groups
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
        }))
}

/// Appends the rows of the segment `file` to `rows` and returns their number.
/// `names` are the names that `columns` have in this file.
pub fn append(file: Bytes, columns: &[Column], names: &[String], rows: &mut Rows) -> Result<usize> {
    let reader = SerializedFileReader::new(file)?;
    let schema = reader.metadata().file_metadata().schema_descr();
    let leaves = names
        .iter()
        .map(|name| {
            (0..schema.num_columns())
                .find(|&leaf| schema.column(leaf).path().parts() == [name.as_str()])
                .ok_or_else(|| ParquetError::General(format!("no column {name} in the segment")))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut appended = 0;
    for group in 0..reader.num_row_groups() {
        let group = reader.get_row_group(group)?;
        let count = group.metadata().num_rows() as usize;
        for ((column, &leaf), values) in columns.iter().zip(&leaves).zip(rows.iter_mut()) {
            append_chunk(group.get_column_reader(leaf)?, column, count, values)?;
        }
        appended += count;
    }
    Ok(appended)
}

/// `count` comes from the footer, and a damaged one can name any number. So it is
/// compared with what the pages hold, and no memory is taken for it before.
fn append_chunk(
    reader: ColumnReader,
    column: &Column,
    count: usize,
    values: &mut Vec<i64>,
) -> Result<()> {
    let mut levels = Vec::new();
    let held = match (reader, column.kind) {
        (ColumnReader::Int64ColumnReader(mut reader), Kind::Int64 | Kind::Timestamp) => {
            reader
                .read_records(count, Some(&mut levels), None, values)?
                .1
        }
        (ColumnReader::DoubleColumnReader(mut reader), Kind::Float64) => {
            let mut floats: Vec<f64> = Vec::new();
            let read = reader.read_records(count, Some(&mut levels), None, &mut floats)?;
            values.extend(floats.iter().map(|float| float.to_bits() as i64));
            read.1
        }
        _ => {
            return Err(ParquetError::General(format!(
                "column {} has another type in the segment",
                column.name
            )));
        }
    };
    if held == count {
        Ok(())
    } else {
        Err(ParquetError::General(format!(
            "column {} holds {held} values in {count} rows",
            column.name
        )))
    }
}
