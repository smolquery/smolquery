//! The columns of a sealed file.

use parquet::basic::{ConvertedType, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::schema::types::ColumnDescriptor;
use rustler::NifUnitEnum;

/// What a column holds. Every kind is 64 bits wide, and this crate moves the
/// bits and not the number, so a NaN keeps its payload and `-0.0` its sign.
#[derive(Clone, Copy, PartialEq, NifUnitEnum)]
pub enum Kind {
    Int64,
    Timestamp,
    Float64,
}

impl Kind {
    pub fn physical(self) -> PhysicalType {
        match self {
            Kind::Int64 | Kind::Timestamp => PhysicalType::INT64,
            Kind::Float64 => PhysicalType::DOUBLE,
        }
    }

    /// Whether the bits of `column` mean what this kind means. An INT64 can also
    /// be a time in another unit, an unsigned number or a decimal. A column says
    /// it in one of two ways, the older one or the newer one, or in both. A time
    /// is the same number with the flag for UTC and without it.
    pub fn is_that_of(self, column: &ColumnDescriptor) -> bool {
        let annotated = (column.logical_type_ref(), column.converted_type());
        column.physical_type() == self.physical()
            && match self {
                Kind::Int64 => matches!(
                    annotated,
                    (None, ConvertedType::NONE | ConvertedType::INT_64)
                        | (
                            Some(LogicalType::Integer {
                                bit_width: 64,
                                is_signed: true
                            }),
                            _
                        )
                ),
                Kind::Timestamp => matches!(
                    annotated,
                    (None, ConvertedType::TIMESTAMP_MICROS)
                        | (
                            Some(LogicalType::Timestamp {
                                unit: TimeUnit::MICROS,
                                ..
                            }),
                            _
                        )
                ),
                Kind::Float64 => annotated == (None, ConvertedType::NONE),
            }
    }
}

pub struct Column {
    pub name: String,
    pub kind: Kind,
    pub field_id: Option<i32>,
}

/// The rows of several columns, one vector for each column.
pub type Rows = Vec<Vec<i64>>;

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;
    use std::sync::Arc;

    #[test]
    fn a_mark_that_means_something_else_is_not_that_of_a_kind() {
        for (column, fitting) in [
            ("int64 c", Some(Kind::Int64)),
            ("int64 c (INT_64)", Some(Kind::Int64)),
            ("int64 c (INTEGER(64,true))", Some(Kind::Int64)),
            ("int64 c (UINT_64)", None),
            ("int64 c (INTEGER(64,false))", None),
            ("int64 c (DECIMAL(18,2))", None),
            ("int64 c (TIME(MICROS,true))", None),
            ("int64 c (TIMESTAMP_MICROS)", Some(Kind::Timestamp)),
            ("int64 c (TIMESTAMP(MICROS,true))", Some(Kind::Timestamp)),
            ("int64 c (TIMESTAMP(MICROS,false))", Some(Kind::Timestamp)),
            ("int64 c (TIMESTAMP_MILLIS)", None),
            ("int64 c (TIMESTAMP(MILLIS,true))", None),
            ("int64 c (TIMESTAMP(NANOS,false))", None),
            ("double c", Some(Kind::Float64)),
            ("float c", None),
            ("int32 c", None),
            ("int96 c", None),
        ] {
            let message = format!("message m {{ optional {column}; }}");
            let schema = SchemaDescriptor::new(Arc::new(parse_message_type(&message).unwrap()));
            for kind in [Kind::Int64, Kind::Timestamp, Kind::Float64] {
                let fits = kind.is_that_of(&schema.column(0));
                assert_eq!(fits, fitting == Some(kind), "{column}");
            }
        }
    }
}
