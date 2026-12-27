//! Snappy blocks, inflated by the `snap` crate, which also words what is wrong
//! with a damaged one.

use crate::refusal::Refusal;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The bytes that the node keeps in buffers for the next bodies. Four blocks of
/// 10,000 samples, the most vmagent puts into one, inflate to about 12 MiB.
const KEPT_BYTES: usize = 16 << 20;

/// Buffers of earlier bodies, the last one used on top. New memory costs a page
/// fault for each page of it, so a large body would pay for its buffer every
/// time. They belong to the node and not to a thread: a buffer a thread adds up
/// on a machine with many cores, and these stay below `KEPT_BYTES` on any.
static BUFFERS: Mutex<Buffers> = Mutex::new(Buffers {
    free: Vec::new(),
    bytes: 0,
});

struct Buffers {
    free: Vec<Vec<u8>>,
    bytes: usize,
}

impl Buffers {
    fn lock() -> MutexGuard<'static, Buffers> {
        BUFFERS.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take(&mut self) -> Vec<u8> {
        let buffer = self.free.pop().unwrap_or_default();
        self.bytes -= buffer.capacity();
        buffer
    }

    /// Keeps `buffer`, or gives it back when there is no room for it.
    fn keep(&mut self, buffer: Vec<u8>) -> Option<Vec<u8>> {
        if self.bytes + buffer.capacity() > KEPT_BYTES {
            return Some(buffer);
        }
        self.bytes += buffer.capacity();
        self.free.push(buffer);
        None
    }
}

/// Inflates `block` and gives the bytes to `read`. What it declares is checked
/// before there is a buffer, so a hostile length cannot make this allocate past
/// `max_bytes`.
pub fn with_inflated<R>(
    block: &[u8],
    max_bytes: usize,
    read: impl FnOnce(&[u8]) -> R,
) -> Result<R, Refusal<'static>> {
    let declared = snap::raw::decompress_len(block)?;
    if declared > max_bytes {
        return Err(Refusal::TooLarge {
            bytes: declared,
            max_bytes,
        });
    }

    let mut buffer = Buffers::lock().take();
    if buffer.len() < declared {
        buffer = vec![0; declared];
    }
    let inflated = snap::raw::Decoder::new()
        .decompress(block, &mut buffer[..declared])
        .map(|_| read(&buffer[..declared]));
    let freed_without_the_lock = Buffers::lock().keep(buffer);
    drop(freed_without_the_lock);
    Ok(inflated?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kept_buffers_stay_below_the_limit_and_are_used_again() {
        let mut buffers = Buffers {
            free: Vec::new(),
            bytes: 0,
        };
        let over_a_third = KEPT_BYTES / 3 + 1;
        assert!(buffers.keep(vec![0; over_a_third]).is_none());
        assert!(buffers.keep(vec![0; over_a_third]).is_none());
        assert!(buffers.keep(vec![0; over_a_third]).is_some());

        assert_eq!(buffers.take().len(), over_a_third);
        assert!(buffers.keep(vec![0; over_a_third]).is_none());
        assert!(buffers.keep(vec![0; over_a_third]).is_some());

        buffers.take();
        buffers.take();
        assert!(buffers.take().is_empty());
        assert_eq!(buffers.bytes, 0);
    }
}
