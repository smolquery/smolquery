//! Sorted runs of rows in one scratch file, and the merge of them.

use crate::column::Rows;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fs::{File, remove_file};
use std::io::{ErrorKind, Result, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

/// The bytes of a run that a merge holds decoded, whatever a row weighs. A run
/// is 16 MiB, so the blocks of all runs are about one part in 85 of the rows.
const BLOCK_BYTES: usize = 192 << 10;
const COMPRESSION_LEVEL: i32 = 1;

struct Block {
    offset: u64,
    length: usize,
    rows: usize,
}

pub struct Runs {
    file: File,
    end: u64,
    keys: Arc<[usize]>,
    runs: Vec<Vec<Block>>,
}

impl Runs {
    pub fn create(path: &Path, keys: Vec<usize>) -> Result<Runs> {
        Ok(Runs {
            file: nameless_file(path)?,
            end: 0,
            keys: keys.into(),
            runs: Vec::new(),
        })
    }

    /// Writes `rows` as one more run, sorted by the keys.
    pub fn write(&mut self, rows: &Rows) -> Result<()> {
        let order = sorted_order(rows, &self.keys);
        let block_rows = block_rows(rows.len());
        let mut raw = Vec::with_capacity(BLOCK_BYTES);
        let mut compressor = zstd::bulk::Compressor::new(COMPRESSION_LEVEL)?;
        let mut blocks = Vec::with_capacity(order.len().div_ceil(block_rows));
        for part in order.chunks(block_rows) {
            raw.clear();
            for column in rows {
                for &(_, row) in part {
                    raw.extend_from_slice(&column[row as usize].to_le_bytes());
                }
            }
            let packed = compressor.compress(&raw)?;
            self.file.write_all(&packed)?;
            blocks.push(Block {
                offset: self.end,
                length: packed.len(),
                rows: part.len(),
            });
            self.end += packed.len() as u64;
        }
        self.runs.push(blocks);
        Ok(())
    }

    pub fn merge(self, column_count: usize) -> Result<Merge> {
        let mut merge = Merge {
            file: self.file,
            decompressor: zstd::bulk::Decompressor::new()?,
            packed: Vec::new(),
            raw: Vec::new(),
            cursors: BinaryHeap::with_capacity(self.runs.len()),
        };
        for (run, blocks) in self.runs.into_iter().enumerate() {
            let mut cursor = Cursor {
                run,
                keys: Arc::clone(&self.keys),
                blocks: blocks.into_iter(),
                rows: vec![Vec::new(); column_count],
                at: 0,
            };
            if merge.load_next_block(&mut cursor)? {
                merge.cursors.push(cursor);
            }
        }
        Ok(merge)
    }
}

fn block_rows(column_count: usize) -> usize {
    (BLOCK_BYTES / (column_count * size_of::<i64>())).max(1)
}

/// A new file at `path` that has lost its name already, so the system frees it
/// however the process ends. A kill between the two calls leaves an empty file,
/// which the next call removes.
fn nameless_file(path: &Path) -> Result<File> {
    loop {
        remove_name(path)?;
        let created = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path);
        match created {
            Ok(file) => return remove_name(path).map(|()| file),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
}

fn remove_name(path: &Path) -> Result<()> {
    match remove_file(path) {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Each row's first key and number, in the order of all keys. The standard
/// sort finds the stretches that are in order already, which is what sorted
/// segments one after the other are.
fn sorted_order(rows: &Rows, keys: &[usize]) -> Vec<(i64, u32)> {
    let mut order: Vec<(i64, u32)> = rows[keys[0]].iter().copied().zip(0..).collect();
    order.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then_with(|| compare(rows, left.1 as usize, rows, right.1 as usize, &keys[1..]))
    });
    order
}

fn compare(left: &Rows, left_at: usize, right: &Rows, right_at: usize, keys: &[usize]) -> Ordering {
    keys.iter().fold(Ordering::Equal, |so_far, &key| {
        so_far.then_with(|| left[key][left_at].cmp(&right[key][right_at]))
    })
}

/// A run and one decoded block of it.
struct Cursor {
    run: usize,
    keys: Arc<[usize]>,
    blocks: std::vec::IntoIter<Block>,
    rows: Rows,
    at: usize,
}

impl Cursor {
    fn block_rows(&self) -> usize {
        self.rows[0].len()
    }

    /// The end of the rows in this block that come before the next row of `other`.
    fn end_before(&self, other: Option<&Cursor>) -> usize {
        let Some(other) = other else {
            return self.block_rows();
        };
        (self.at + 1..self.block_rows())
            .find(|&at| {
                compare(&self.rows, at, &other.rows, other.at, &self.keys)
                    .then(self.run.cmp(&other.run))
                    .is_gt()
            })
            .unwrap_or(self.block_rows())
    }
}

/// The greatest cursor is the one whose row comes first, as `BinaryHeap` wants
/// it. Rows with equal keys come in the order of their runs.
impl Ord for Cursor {
    fn cmp(&self, other: &Cursor) -> Ordering {
        compare(&other.rows, other.at, &self.rows, self.at, &self.keys)
            .then_with(|| other.run.cmp(&self.run))
    }
}

impl PartialOrd for Cursor {
    fn partial_cmp(&self, other: &Cursor) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Cursor {
    fn eq(&self, other: &Cursor) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Cursor {}

/// All runs, merged. It holds one block of each.
pub struct Merge {
    file: File,
    decompressor: zstd::bulk::Decompressor<'static>,
    packed: Vec<u8>,
    raw: Vec<u8>,
    cursors: BinaryHeap<Cursor>,
}

impl Merge {
    pub fn is_done(&self) -> bool {
        self.cursors.is_empty()
    }

    /// Appends the next rows to `rows` until it holds `limit` of them or no
    /// more are left.
    pub fn fill(&mut self, rows: &mut Rows, limit: usize) -> Result<()> {
        while rows[0].len() < limit
            && let Some(mut cursor) = self.cursors.pop()
        {
            let room = cursor.at + limit - rows[0].len();
            let end = cursor.end_before(self.cursors.peek()).min(room);
            for (to, from) in rows.iter_mut().zip(&cursor.rows) {
                to.extend_from_slice(&from[cursor.at..end]);
            }
            cursor.at = end;
            if end < cursor.block_rows() || self.load_next_block(&mut cursor)? {
                self.cursors.push(cursor);
            }
        }
        Ok(())
    }

    fn load_next_block(&mut self, cursor: &mut Cursor) -> Result<bool> {
        let Some(block) = cursor.blocks.next() else {
            return Ok(false);
        };
        self.packed.resize(block.length, 0);
        self.file.read_exact_at(&mut self.packed, block.offset)?;
        self.raw.clear();
        self.raw
            .reserve(block.rows * cursor.rows.len() * size_of::<i64>());
        self.decompressor
            .decompress_to_buffer(&self.packed, &mut self.raw)?;
        let column_bytes = block.rows * size_of::<i64>();
        for (column, raw) in cursor.rows.iter_mut().zip(self.raw.chunks(column_bytes)) {
            let (words, _) = raw.as_chunks::<8>();
            column.clear();
            column.extend(words.iter().copied().map(i64::from_le_bytes));
        }
        cursor.at = 0;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("packed_seal_{name}_{}", std::process::id()))
    }

    fn merged(runs: Runs, columns: usize, group: usize) -> Rows {
        let mut merge = runs.merge(columns).unwrap();
        let mut all: Rows = vec![Vec::new(); columns];
        while !merge.is_done() {
            let mut rows: Rows = vec![Vec::new(); columns];
            merge.fill(&mut rows, group).unwrap();
            assert!(rows[0].len() == group || merge.is_done());
            for (to, from) in all.iter_mut().zip(rows) {
                to.extend(from);
            }
        }
        all
    }

    #[test]
    fn merges_runs_as_one_stable_sort_would() {
        let mut state: u64 = 7;
        let mut next = |bound: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((state >> 33) % bound) as i64 - bound as i64 / 2
        };
        for (sizes, series, group) in [
            (vec![0, 1, 0], 1, 10),
            (vec![30_000, 9_000, 8_192, 1], 40, 7_000),
            (vec![20_000, 20_000], 1_000_000, 16_384),
        ] {
            let mut runs = Runs::create(&scratch("merge"), vec![1, 0]).unwrap();
            let mut expected = Vec::new();
            for size in sizes {
                let rows: Rows = vec![
                    (0..size).map(|_| next(9)).collect(),
                    (0..size).map(|_| next(series)).collect(),
                    (0..size).map(|_| next(1 << 30)).collect(),
                ];
                expected.extend((0..size).map(|row| (rows[1][row], rows[0][row], rows[2][row])));
                runs.write(&rows).unwrap();
            }
            expected.sort_by_key(|row| (row.0, row.1));
            let all = merged(runs, 3, group);
            let all: Vec<_> = (0..all[0].len())
                .map(|row| (all[1][row], all[0][row], all[2][row]))
                .collect();
            assert!(all == expected);
        }
    }

    #[test]
    fn a_scratch_file_has_no_name_and_takes_a_leftover_away() {
        let path = scratch("name");
        std::fs::write(&path, "").unwrap();
        let first = nameless_file(&path).unwrap();
        let second = nameless_file(&path).unwrap();
        assert!(!path.exists());
        (&first).write_all(b"first").unwrap();
        assert_eq!(second.metadata().unwrap().len(), 0);
    }
}
