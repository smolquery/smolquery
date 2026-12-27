//! The part of the protobuf wire format a `WriteRequest` needs.
//!
//! What is a fault here is what `SmolqueryVictoriaMetrics.RemoteWrite` refuses,
//! in the same words: a length or value past the end of its message, a varint
//! longer than ten bytes, a group, field number zero and the undefined wire
//! types.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    CutVarint,
    LongVarint,
    FieldZero,
    CutBytes(u64),
    CutFixed,
    Group,
    WireType(u64),
}

impl fmt::Display for Fault {
    fn fmt(&self, text: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Fault::CutVarint => text.write_str("the body ends inside a varint"),
            Fault::LongVarint => text.write_str("a varint is longer than 10 bytes"),
            Fault::FieldZero => text.write_str("a field has number 0, which protobuf reserves"),
            Fault::CutBytes(length) => write!(
                text,
                "a {length}-byte field runs past the end of its message"
            ),
            Fault::CutFixed => {
                text.write_str("a fixed-width field runs past the end of its message")
            }
            Fault::Group => {
                text.write_str("the body holds a group, which a WriteRequest never does")
            }
            Fault::WireType(wire) => write!(
                text,
                "a field has wire type {wire}, which protobuf does not define"
            ),
        }
    }
}

pub enum Value<'a> {
    Varint(u64),
    Fixed64([u8; 8]),
    Fixed32,
    Bytes(&'a [u8]),
}

pub struct Field<'a> {
    pub number: u64,
    pub value: Value<'a>,
}

pub struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Reader { bytes }
    }

    pub fn remaining(&self) -> usize {
        self.bytes.len()
    }

    #[inline(always)]
    pub fn varint(&mut self) -> Result<u64, Fault> {
        match self.bytes {
            [first, rest @ ..] if *first < 0x80 => {
                self.bytes = rest;
                Ok(u64::from(*first))
            }
            _ => self.long_varint(),
        }
    }

    #[inline]
    fn long_varint(&mut self) -> Result<u64, Fault> {
        let mut value = 0u64;
        for (index, byte) in self.bytes.iter().take(10).enumerate() {
            value |= u64::from(byte & 0x7F) << (7 * index);
            if *byte < 0x80 {
                self.bytes = &self.bytes[index + 1..];
                return Ok(value);
            }
        }
        if self.bytes.len() < 10 {
            Err(Fault::CutVarint)
        } else {
            Err(Fault::LongVarint)
        }
    }

    #[inline(always)]
    fn take(&mut self, length: u64) -> Option<&'a [u8]> {
        let length = usize::try_from(length).ok()?;
        let (taken, rest) = self.bytes.split_at_checked(length)?;
        self.bytes = rest;
        Some(taken)
    }

    #[inline(always)]
    fn fixed<const WIDTH: usize>(&mut self) -> Result<[u8; WIDTH], Fault> {
        let (taken, rest) = self.bytes.split_first_chunk().ok_or(Fault::CutFixed)?;
        self.bytes = rest;
        Ok(*taken)
    }

    #[inline(always)]
    pub fn field(&mut self) -> Result<Option<Field<'a>>, Fault> {
        if self.bytes.is_empty() {
            return Ok(None);
        }

        let key = self.varint()?;
        let number = key >> 3;
        if number == 0 {
            return Err(Fault::FieldZero);
        }

        let value = match key & 7 {
            0 => Value::Varint(self.varint()?),
            1 => Value::Fixed64(self.fixed()?),
            2 => {
                let length = self.varint()?;
                Value::Bytes(self.take(length).ok_or(Fault::CutBytes(length))?)
            }
            5 => {
                self.fixed::<4>()?;
                Value::Fixed32
            }
            3 | 4 => return Err(Fault::Group),
            wire => return Err(Fault::WireType(wire)),
        };

        Ok(Some(Field { number, value }))
    }
}
