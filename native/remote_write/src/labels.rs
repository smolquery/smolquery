//! A series' labels: the raw run of label fields in a `TimeSeries` message,
//! and the name, sorted labels and series id decoded from one.

use crate::protobuf::{Fault, Reader, Value};
use crate::refusal::{Refusal, Refused};
use sha2::{Digest, Sha256};

pub const LABEL_KEY: u8 = 0x0A;
pub const NAME_LABEL: &str = "__name__";

/// The labels are held without spare room, since a body can bring a million series.
pub struct Series<'a> {
    pub id: i64,
    pub name: &'a str,
    pub labels: Box<[(&'a str, &'a str)]>,
}

/// The length of the label fields `message` starts with. A field that runs past
/// the end of the message is not part of the run, so the reader of what follows
/// the run meets it and refuses it.
#[inline]
pub fn run_length(message: &[u8]) -> usize {
    let mut at = 0;
    while message.get(at) == Some(&LABEL_KEY) {
        let mut reader = Reader::new(&message[at + 1..]);
        let Ok(length) = reader.varint() else { break };
        if length > reader.remaining() as u64 {
            break;
        }
        at = message.len() - reader.remaining() + length as usize;
    }
    at
}

/// The label fields of a message whose labels are not all at its start, joined
/// into the run they would have made.
pub fn joined_run(message: &[u8]) -> Result<Vec<u8>, Fault> {
    let mut run = Vec::new();
    let mut reader = Reader::new(message);
    loop {
        let before = reader.remaining();
        let Some(field) = reader.field()? else {
            return Ok(run);
        };
        if let (1, Value::Bytes(_)) = (field.number, field.value) {
            let start = message.len() - before;
            let end = message.len() - reader.remaining();
            run.extend_from_slice(&message[start..end]);
        }
    }
}

/// Decodes runs one after another, in memory it uses again for each.
#[derive(Default)]
pub struct Decoder<'a> {
    labels: Vec<(&'a str, &'a str)>,
    frames: Vec<u8>,
}

impl<'a> Decoder<'a> {
    /// Decodes a run as `SmolqueryVictoriaMetrics.Write` does: labels with an
    /// empty value are dropped, then a repeated name or a missing `__name__` is
    /// refused.
    pub fn decode(&mut self, run: &'a [u8]) -> Result<Series<'a>, Refused> {
        self.labels.clear();
        let mut reader = Reader::new(run);
        while let Some(field) = reader.field()? {
            if let (1, Value::Bytes(message)) = (field.number, field.value) {
                let (name, value) = label(message)?;
                if !value.is_empty() {
                    self.labels.push((name, value));
                }
            }
        }

        let name = take_name(&mut self.labels).map_err(|_| Refused)?;
        Ok(Series {
            id: series_id(name, &self.labels, &mut self.frames),
            name,
            labels: self.labels.as_slice().into(),
        })
    }
}

/// Why the labels of a series cannot be stored.
pub enum Unusable<'a> {
    Repeated(&'a str),
    Unnamed,
}

/// Sorts `labels`, none of which has an empty value, and takes the name of the
/// series out of them.
pub fn take_name<'a>(labels: &mut Vec<(&'a str, &'a str)>) -> Result<&'a str, Unusable<'a>> {
    labels.sort_unstable();
    if let Some(pair) = labels.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        return Err(Unusable::Repeated(pair[0].0));
    }

    let name_at = labels
        .iter()
        .position(|(name, _)| *name == NAME_LABEL)
        .ok_or(Unusable::Unnamed)?;
    Ok(labels.remove(name_at).1)
}

/// The name and the value of a label field.
pub fn label(message: &[u8]) -> Result<(&str, &str), Refusal<'_>> {
    let (mut name, mut value) = (&[][..], &[][..]);
    let mut reader = Reader::new(message);
    while let Some(field) = reader.field()? {
        match (field.number, field.value) {
            (1, Value::Bytes(bytes)) => name = bytes,
            (2, Value::Bytes(bytes)) => value = bytes,
            _ => {}
        }
    }
    let name = std::str::from_utf8(name)
        .map_err(|_| Refusal::InvalidWriteRequest("a label name is not valid UTF-8".into()))?;
    let value = std::str::from_utf8(value).map_err(|_| {
        Refusal::InvalidWriteRequest(format!("the value of label {name} is not valid UTF-8"))
    })?;
    Ok((name, value))
}

/// `SmolqueryVictoriaMetrics.SeriesId.new/2`: the first byte of the hash of the
/// name, over the low 56 bits of the fingerprint of the name and the labels.
fn series_id(name: &str, sorted: &[(&str, &str)], frames: &mut Vec<u8>) -> i64 {
    frames.clear();
    frame(name, frames);
    for (label, value) in sorted {
        frame(label, frames);
        frame(value, frames);
    }
    let digest = Sha256::digest(&frames);
    let mut first = [0; 8];
    first.copy_from_slice(&digest[..8]);
    first[0] = Sha256::digest(name)[0];
    i64::from_be_bytes(first)
}

fn frame(text: &str, frames: &mut Vec<u8>) {
    frames.extend_from_slice(&(text.len() as u32).to_be_bytes());
    frames.extend_from_slice(text.as_bytes());
}
