//! Writes the sealed file.

use crate::column::{Column, Kind, Rows};
use parquet::basic::{
    Compression, ConvertedType, GzipLevel, LogicalType, Repetition, TimeUnit, ZstdLevel,
};
use parquet::data_type::{DoubleType, Int64Type};
use parquet::errors::Result;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::{SerializedFileWriter, SerializedRowGroupWriter};
use parquet::schema::types::{ColumnPath, Type};
use rustler::{NifMap, NifUnitEnum};
use std::fs::File;
use std::sync::Arc;

/// The level of zstd that DuckDB takes when it is not told one.
const ZSTD_LEVEL: i32 = 3;
/// A column with more distinct values than one in this many rows of a row group
/// goes on without a dictionary. The values of a gauge and the times of many
/// targets are nearly all distinct, and there a dictionary comes on top of them.
/// The limit is low, since what was written until then keeps its dictionary.
const ROWS_FOR_A_DICTIONARY_ENTRY: usize = 100;
const PAGE_BYTES: usize = 4 << 20;
/// The values that are handed to the encoder at once.
const BATCH: usize = 8192;

#[derive(Clone, Copy, NifUnitEnum)]
pub enum Codec {
    Zstd,
    Snappy,
    Gzip,
    Uncompressed,
}

#[derive(NifMap)]
pub struct Options {
    pub compression: Codec,
    pub row_group_rows: usize,
    pub page_bytes: Option<usize>,
}

pub struct Output {
    columns: Vec<Column>,
    writer: SerializedFileWriter<File>,
}

impl Output {
    /// A column with a NaN gets no statistics. A NaN has no place in them, and
    /// bounds of the other values would let a reader skip it.
    pub fn create(
        path: &str,
        columns: Vec<Column>,
        has_nan: &[bool],
        options: &Options,
    ) -> Result<Output> {
        let properties = WriterProperties::builder()
            .set_created_by("smolquery packed seal".into())
            .set_compression(match options.compression {
                Codec::Zstd => Compression::ZSTD(ZstdLevel::try_new(ZSTD_LEVEL)?),
                Codec::Snappy => Compression::SNAPPY,
                Codec::Gzip => Compression::GZIP(GzipLevel::default()),
                Codec::Uncompressed => Compression::UNCOMPRESSED,
            })
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .set_dictionary_page_size_limit(
                options.row_group_rows / ROWS_FOR_A_DICTIONARY_ENTRY * size_of::<i64>(),
            )
            .set_data_page_size_limit(options.page_bytes.unwrap_or(PAGE_BYTES))
            .set_data_page_row_count_limit(options.row_group_rows)
            .set_max_row_group_size(options.row_group_rows);
        let properties = columns
            .iter()
            .zip(has_nan)
            .filter(|&(_, &has_nan)| has_nan)
            .fold(properties, |properties, (column, _)| {
                let path = ColumnPath::new(vec![column.name.clone()]);
                properties.set_column_statistics_enabled(path, EnabledStatistics::None)
            });
        let writer = SerializedFileWriter::new(
            File::create(path)?,
            Arc::new(schema(&columns)?),
            Arc::new(properties.build()),
        )?;
        Ok(Output { columns, writer })
    }

    pub fn write_group(&mut self, rows: &Rows) -> Result<()> {
        let mut group = self.writer.next_row_group()?;
        for (column, values) in self.columns.iter().zip(rows) {
            write_chunk(&mut group, column.kind, values)?;
        }
        group.close()?;
        Ok(())
    }

    pub fn close(self) -> Result<()> {
        self.writer.close().map(|_metadata| ())
    }
}

fn write_chunk(
    group: &mut SerializedRowGroupWriter<File>,
    kind: Kind,
    values: &[i64],
) -> Result<()> {
    let mut chunk = group.next_column()?.expect("a writer for each column");
    if kind == Kind::Float64 {
        let mut floats: Vec<f64> = Vec::with_capacity(BATCH);
        for bits in values.chunks(BATCH) {
            floats.clear();
            floats.extend(bits.iter().map(|&bits| f64::from_bits(bits as u64)));
            chunk
                .typed::<DoubleType>()
                .write_batch(&floats, None, None)?;
        }
    } else {
        chunk.typed::<Int64Type>().write_batch(values, None, None)?;
    }
    chunk.close()
}

fn schema(columns: &[Column]) -> Result<Type> {
    let fields = columns
        .iter()
        .map(|column| field(column).map(Arc::new))
        .collect::<Result<_>>()?;
    Type::group_type_builder("duckdb_schema")
        .with_fields(fields)
        .build()
}

fn field(column: &Column) -> Result<Type> {
    let field = Type::primitive_type_builder(&column.name, column.kind.physical())
        .with_repetition(Repetition::REQUIRED)
        .with_id(column.field_id);
    match column.kind {
        Kind::Int64 => field.with_converted_type(ConvertedType::INT_64),
        Kind::Timestamp => field.with_logical_type(Some(LogicalType::Timestamp {
            is_adjusted_to_u_t_c: false,
            unit: TimeUnit::MICROS,
        })),
        Kind::Float64 => field,
    }
    .build()
}
