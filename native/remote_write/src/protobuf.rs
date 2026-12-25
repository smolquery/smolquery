//! The part of the protobuf wire format a `WriteRequest` needs.
//!
//! What is refused here is what `SmolqueryVictoriaMetrics.RemoteWrite` refuses:
//! a length or value past the end of its message, a varint longer than ten
//! bytes, a group, field number zero and the undefined wire types.

/// The body cannot be decoded here. It carries no reason: the Elixir decoder
/// reads the body again and words the error.
#[derive(Debug, PartialEq, Eq)]
pub struct Refused;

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
    pub fn varint(&mut self) -> Result<u64, Refused> {
        match self.bytes {
            [first, rest @ ..] if *first < 0x80 => {
                self.bytes = rest;
                Ok(u64::from(*first))
            }
            _ => self.long_varint(),
        }
    }

    #[inline]
    fn long_varint(&mut self) -> Result<u64, Refused> {
        let mut value = 0u64;
        for (index, byte) in self.bytes.iter().take(10).enumerate() {
            value |= u64::from(byte & 0x7F) << (7 * index);
            if *byte < 0x80 {
                self.bytes = &self.bytes[index + 1..];
                return Ok(value);
            }
        }
        Err(Refused)
    }

    #[inline(always)]
    fn take(&mut self, length: u64) -> Result<&'a [u8], Refused> {
        let length = usize::try_from(length).map_err(|_| Refused)?;
        let (taken, rest) = self.bytes.split_at_checked(length).ok_or(Refused)?;
        self.bytes = rest;
        Ok(taken)
    }

    #[inline(always)]
    pub fn field(&mut self) -> Result<Option<Field<'a>>, Refused> {
        if self.bytes.is_empty() {
            return Ok(None);
        }

        let key = self.varint()?;
        let number = key >> 3;
        if number == 0 {
            return Err(Refused);
        }

        let value = match key & 7 {
            0 => Value::Varint(self.varint()?),
            1 => Value::Fixed64(self.take(8)?.try_into().map_err(|_| Refused)?),
            2 => {
                let length = self.varint()?;
                Value::Bytes(self.take(length)?)
            }
            5 => {
                self.take(4)?;
                Value::Fixed32
            }
            _ => return Err(Refused),
        };

        Ok(Some(Field { number, value }))
    }
}
