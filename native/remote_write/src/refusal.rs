//! Why a body is refused.
//!
//! The walk of `columns` is written for bodies that can be stored. It stops at
//! the first thing it cannot use and does not say what that was, because it
//! looks at labels last and only at those that it does not know. A refused body
//! is walked once more here, in the order of
//! `SmolqueryVictoriaMetrics.RemoteWrite`, so the sender reads the same sentence
//! from both. A malformed message anywhere in the body comes before a series
//! that is well formed and cannot be stored.

use crate::columns::{self, TIMESTAMP_MS};
use crate::labels::{self, Unusable};
use crate::protobuf::{Fault, Reader, Value};
use rustler::{Encoder, Env, Term};

mod atoms {
    rustler::atoms! {
        error, too_large, invalid_snappy, invalid_write_request, too_many_samples,
        too_many_label_bytes, unnamed_series, duplicate_label, invalid_timestamp
    }
}

/// The labels of a series that the sentence about a repeated one names at most.
/// A series can hold millions.
const NAMED_LABELS: usize = 100;

/// The walk or the labels of a body were refused. `of_request` says why.
#[derive(Debug)]
pub struct Refused;

impl From<Fault> for Refused {
    fn from(_: Fault) -> Self {
        Refused
    }
}

impl From<Refusal<'_>> for Refused {
    fn from(_: Refusal) -> Self {
        Refused
    }
}

pub enum Refusal<'a> {
    TooLarge {
        bytes: usize,
        max_bytes: usize,
    },
    InvalidSnappy(String),
    InvalidWriteRequest(String),
    TooManySamples {
        max_samples: usize,
    },
    TooManyLabelBytes {
        max_bytes: usize,
    },
    UnnamedSeries,
    /// The first `__name__` of the series, its other labels in the order sent,
    /// and the label that it repeats.
    DuplicateLabel {
        name: &'a str,
        labels: Vec<(&'a str, &'a str)>,
        repeated: &'a str,
    },
    InvalidTimestamp(i64),
}

impl From<Fault> for Refusal<'_> {
    fn from(fault: Fault) -> Self {
        Refusal::InvalidWriteRequest(fault.to_string())
    }
}

impl From<snap::Error> for Refusal<'_> {
    fn from(error: snap::Error) -> Self {
        Refusal::InvalidSnappy(error.to_string())
    }
}

impl Encoder for Refusal<'_> {
    fn encode<'e>(&self, env: Env<'e>) -> Term<'e> {
        let reason = match self {
            Refusal::TooLarge { bytes, max_bytes } => {
                (atoms::too_large(), bytes, max_bytes).encode(env)
            }
            Refusal::InvalidSnappy(message) => (atoms::invalid_snappy(), message).encode(env),
            Refusal::InvalidWriteRequest(message) => {
                (atoms::invalid_write_request(), message).encode(env)
            }
            Refusal::TooManySamples { max_samples } => {
                (atoms::too_many_samples(), max_samples).encode(env)
            }
            Refusal::TooManyLabelBytes { max_bytes } => {
                (atoms::too_many_label_bytes(), max_bytes).encode(env)
            }
            Refusal::UnnamedSeries => atoms::unnamed_series().encode(env),
            Refusal::DuplicateLabel {
                name,
                labels,
                repeated,
            } => (atoms::duplicate_label(), name, labels, repeated).encode(env),
            Refusal::InvalidTimestamp(time_ms) => (atoms::invalid_timestamp(), time_ms).encode(env),
        };
        (atoms::error(), reason).encode(env)
    }
}

/// Why `columns::walk` or the labels of `body` were refused.
pub fn of_request(body: &[u8], max_samples: usize) -> Refusal<'_> {
    let mut search = Search {
        max_samples,
        samples: 0,
        labels: Vec::new(),
    };
    match search.request(body) {
        Ok(Some(refusal)) | Err(refusal) => refusal,
        Ok(None) => Refusal::InvalidWriteRequest("the body cannot be decoded".into()),
    }
}

struct Search<'a> {
    max_samples: usize,
    samples: usize,
    labels: Vec<(&'a str, &'a str)>,
}

impl<'a> Search<'a> {
    /// What is wrong with the first series that cannot be stored, or as an error
    /// what ends the search: a malformed message or one sample too many.
    fn request(&mut self, body: &'a [u8]) -> Result<Option<Refusal<'a>>, Refusal<'a>> {
        let mut first = None;
        let mut reader = Reader::new(body);
        while let Some(field) = reader.field()? {
            if let (1, Value::Bytes(message)) = (field.number, field.value) {
                let refusal = self.series(message)?;
                first = first.or(refusal);
            }
        }
        Ok(first)
    }

    fn series(&mut self, message: &'a [u8]) -> Result<Option<Refusal<'a>>, Refusal<'a>> {
        self.labels.clear();
        let mut invalid_ms = None;
        let mut reader = Reader::new(message);
        while let Some(field) = reader.field()? {
            match (field.number, field.value) {
                (1, Value::Bytes(label)) => {
                    let (name, value) = labels::label(label)?;
                    if !value.is_empty() {
                        self.labels.push((name, value));
                    }
                }
                (2, Value::Bytes(sample)) => {
                    let (time_ms, bits) = columns::sample(sample)?;
                    if columns::is_nan(bits) {
                        continue;
                    }
                    self.samples += 1;
                    if self.samples > self.max_samples {
                        return Err(Refusal::TooManySamples {
                            max_samples: self.max_samples,
                        });
                    }
                    if !TIMESTAMP_MS.contains(&time_ms) {
                        invalid_ms = invalid_ms.or(Some(time_ms));
                    }
                }
                _ => {}
            }
        }

        Ok(match labels::take_name(&mut self.labels) {
            Err(Unusable::Repeated(repeated)) => Some(duplicate(message, repeated)?),
            Err(Unusable::Unnamed) => Some(Refusal::UnnamedSeries),
            Ok(_) => invalid_ms.map(Refusal::InvalidTimestamp),
        })
    }
}

fn duplicate<'a>(message: &'a [u8], repeated: &'a str) -> Result<Refusal<'a>, Refusal<'a>> {
    let mut series_name = None;
    let mut labels = Vec::new();
    let mut reader = Reader::new(message);
    while let Some(field) = reader.field()? {
        if let (1, Value::Bytes(label)) = (field.number, field.value) {
            let (name, value) = labels::label(label)?;
            if name == labels::NAME_LABEL && series_name.is_none() {
                series_name = Some(value);
            } else if labels.len() < NAMED_LABELS {
                labels.push((name, value));
            }
        }
    }
    Ok(Refusal::DuplicateLabel {
        name: series_name.unwrap_or_default(),
        labels,
        repeated,
    })
}
