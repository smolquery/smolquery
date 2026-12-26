//! Raw label run to series id, shared by every process of the node.
//!
//! The id is computed from the run, so an entry is never wrong and one that is
//! gone costs a hash. Whether the labels are stored is another question
//! (`described_series`).
//!
//! Two generations bound it. A run goes into the current one; when that holds
//! half of either limit it becomes the previous one, and the generation before
//! it is freed whole. A run found in the previous generation is copied into the
//! current one, so a series that is still written stays and one that stopped is
//! gone after two turns, with no clock and no scan.
//!
//! Every entry also names the entry that followed it last time. Senders keep
//! the order of a scrape, so the next run is nearly always that one, and one
//! comparison of bytes replaces a hash and three reads of cold memory.
//!
//! The hash only finds an entry, and the whole run is compared before its id is
//! used. Its seed comes from the operating system and is another one for each
//! cache. With a seed that is known anybody can send runs that share one hash,
//! and each of them would then be compared with all before it.

use foldhash::SharedSeed;
use foldhash::fast::SeedableRandomState;
use hashbrown::HashTable;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{LazyLock, RwLock, RwLockReadGuard, RwLockWriteGuard};

const CHUNK_BYTES: usize = 1 << 20;
const SLOT_BYTES: usize = 9;

/// The part of the seeds that `foldhash` wants to live as long as the node.
static SHARED_SEED: LazyLock<SharedSeed> = LazyLock::new(|| SharedSeed::from_u64(random()));

/// 64 bits from the keys that the operating system gave the standard library.
fn random() -> u64 {
    RandomState::new().hash_one(0)
}

struct Entry {
    series: i64,
    hash: u64,
    chunk: u32,
    start: u32,
    length: u32,
    next: AtomicU32,
}

#[derive(Default)]
pub struct Generation {
    entries: Vec<Entry>,
    slots: HashTable<u32>,
    chunks: Vec<Vec<u8>>,
    bytes: usize,
}

impl Generation {
    fn run(&self, entry: &Entry) -> &[u8] {
        let start = entry.start as usize;
        &self.chunks[entry.chunk as usize][start..start + entry.length as usize]
    }

    fn find(&self, hash: u64, run: &[u8]) -> Option<u32> {
        self.slots
            .find(hash, |slot| {
                let entry = &self.entries[*slot as usize];
                entry.hash == hash && self.run(entry) == run
            })
            .copied()
    }

    fn insert(&mut self, hash: u64, run: &[u8], series: i64) {
        if self.find(hash, run).is_some() {
            return;
        }

        let fits = self
            .chunks
            .last()
            .is_some_and(|chunk| chunk.capacity() - chunk.len() >= run.len());
        if !fits {
            self.chunks
                .push(Vec::with_capacity(CHUNK_BYTES.max(run.len())));
        }

        let slot = self.entries.len() as u32;
        let chunk_index = self.chunks.len() - 1;
        let chunk = &mut self.chunks[chunk_index];
        self.entries.push(Entry {
            series,
            hash,
            chunk: chunk_index as u32,
            start: chunk.len() as u32,
            length: run.len() as u32,
            next: AtomicU32::new(slot + 1),
        });
        chunk.extend_from_slice(run);
        self.bytes += run.len() + size_of::<Entry>() + SLOT_BYTES;

        let entries = &self.entries;
        self.slots
            .insert_unique(hash, slot, |slot| entries[*slot as usize].hash);
    }
}

#[derive(Default)]
pub struct Generations {
    current: Generation,
    previous: Generation,
}

pub enum Found {
    Current(i64),
    Previous(i64),
    Missing,
}

/// Where a walk over one body is in the cache.
#[derive(Default)]
pub struct Position {
    last: Option<u32>,
}

impl Generations {
    /// The series whose run `message` starts with, when it is the one that
    /// followed the last series found, with the length of its run.
    #[inline(always)]
    pub fn expected(&self, position: &mut Position, message: &[u8]) -> Option<(i64, usize)> {
        let last = self.current.entries.get(position.last? as usize)?;
        let slot = last.next.load(Ordering::Relaxed);
        let entry = self.current.entries.get(slot as usize)?;
        if message.starts_with(self.current.run(entry)) {
            position.last = Some(slot);
            Some((entry.series, entry.length as usize))
        } else {
            None
        }
    }

    #[inline]
    pub fn find(&self, position: &mut Position, hash: u64, run: &[u8]) -> Found {
        if let Some(slot) = self.current.find(hash, run) {
            if let Some(last) = position.last.replace(slot) {
                self.current.entries[last as usize]
                    .next
                    .store(slot, Ordering::Relaxed);
            }
            return Found::Current(self.current.entries[slot as usize].series);
        }

        position.last = None;
        match self.previous.find(hash, run) {
            Some(slot) => Found::Previous(self.previous.entries[slot as usize].series),
            None => Found::Missing,
        }
    }
}

pub struct SeriesCache {
    hasher: SeedableRandomState,
    generations: RwLock<Generations>,
    generation_entries: usize,
    generation_bytes: usize,
}

pub struct Stats {
    pub entries: usize,
    pub bytes: usize,
}

impl SeriesCache {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        SeriesCache {
            hasher: SeedableRandomState::with_seed(random(), &SHARED_SEED),
            generations: RwLock::default(),
            generation_entries: (max_entries / 2).clamp(1, u32::MAX as usize - 1),
            generation_bytes: max_bytes / 2,
        }
    }

    pub fn hash(&self, run: &[u8]) -> u64 {
        self.hasher.hash_one(run)
    }

    /// A panic while the lock was held for writing may have left a generation
    /// half changed. The cache can be rebuilt, so it is emptied.
    fn recover(&self) {
        let mut generations = self
            .generations
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *generations = Generations::default();
        self.generations.clear_poison();
    }

    pub fn read(&self) -> RwLockReadGuard<'_, Generations> {
        if self.generations.is_poisoned() {
            self.recover();
        }
        self.generations
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Generations> {
        if self.generations.is_poisoned() {
            self.recover();
        }
        self.generations
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn insert<'a>(&self, runs: impl Iterator<Item = (u64, &'a [u8], i64)>) {
        let mut expired = Vec::new();
        let mut generations = self.write();
        for (hash, run, series) in runs {
            let current = &generations.current;
            if current.entries.len() >= self.generation_entries
                || current.bytes >= self.generation_bytes
            {
                let full = std::mem::take(&mut generations.current);
                expired.push(std::mem::replace(&mut generations.previous, full));
            }
            generations.current.insert(hash, run, series);
        }
        drop(generations);
        drop(expired);
    }

    pub fn stats(&self) -> Stats {
        let generations = self.read();
        let (current, previous) = (&generations.current, &generations.previous);
        Stats {
            entries: current.entries.len() + previous.entries.len(),
            bytes: current.bytes + previous.bytes,
        }
    }
}
