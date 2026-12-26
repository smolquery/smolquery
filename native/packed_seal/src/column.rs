//! The columns of a sealed file.

use rustler::NifUnitEnum;

/// What a column holds. Every kind is 64 bits wide, and this crate moves the
/// bits and not the number, so a NaN keeps its payload and `-0.0` its sign.
#[derive(Clone, Copy, PartialEq, NifUnitEnum)]
pub enum Kind {
    Int64,
    Timestamp,
    Float64,
}

pub struct Column {
    pub name: String,
    pub kind: Kind,
    pub field_id: Option<i32>,
}

/// The rows of several columns, one vector for each column.
pub type Rows = Vec<Vec<i64>>;
