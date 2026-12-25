//! The order of rows by their keys, when the first key has far fewer values
//! than there are rows: rows are counted by first key and put in place, and only
//! a first key whose rows are not in order by the other keys is compared.

use foldhash::fast::FixedState;
use hashbrown::HashMap;
use std::cmp::Ordering;

/// Puts the batches in the order of their first rows by every key but the
/// first. Writers that send consecutive spans of time arrive in any order, and
/// this makes most first keys sorted before a row is looked at.
pub fn by_first_row(batches: &mut [Vec<&[[u8; 8]]>], key_count: usize) {
    batches.sort_by_key(|batch| {
        batch[1..key_count]
            .iter()
            .map(|column| column.first().copied().map(i64::from_le_bytes))
            .collect::<Vec<_>>()
    });
}

/// The row numbers in order of `keys`. Rows with equal keys keep their order.
pub fn sorted_rows(keys: &[Vec<i64>]) -> Vec<u32> {
    let (first, others) = keys.split_first().expect("a sort needs a key");
    let Groups {
        mut group_of_row,
        starts,
    } = Groups::of(first);

    let mut next = starts.clone();
    let mut order = vec![0; first.len()];
    for (row, group) in group_of_row.drain(..).enumerate() {
        let place = &mut next[group as usize];
        order[*place as usize] = row as u32;
        *place += 1;
    }

    let compare = |left: &u32, right: &u32| {
        others.iter().fold(Ordering::Equal, |so_far, key| {
            so_far.then_with(|| key[*left as usize].cmp(&key[*right as usize]))
        })
    };
    for (&start, &end) in starts.iter().zip(&next) {
        let rows = &mut order[start as usize..end as usize];
        if !rows.is_sorted_by(|left, right| compare(left, right).is_le()) {
            rows.sort_by(compare);
        }
    }
    order
}

/// Every row's group, one group for each value of the first key, and where the
/// rows of each group start when the groups are in the order of their values.
struct Groups {
    group_of_row: Vec<u32>,
    starts: Vec<u32>,
}

impl Groups {
    fn of(first: &[i64]) -> Groups {
        let mut groups: HashMap<i64, u32, FixedState> = HashMap::default();
        let mut sizes: Vec<(i64, u32)> = Vec::new();
        let group_of_row = first
            .iter()
            .map(|&value| {
                let group = *groups.entry(value).or_insert_with(|| {
                    sizes.push((value, 0));
                    sizes.len() as u32 - 1
                });
                sizes[group as usize].1 += 1;
                group
            })
            .collect();

        let mut by_value: Vec<(i64, u32)> = sizes
            .iter()
            .enumerate()
            .map(|(group, size)| (size.0, group as u32))
            .collect();
        by_value.sort_unstable();

        let mut starts = vec![0; sizes.len()];
        let mut start = 0;
        for (_value, group) in by_value {
            starts[group as usize] = start;
            start += sizes[group as usize].1;
        }
        Groups {
            group_of_row,
            starts,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_a_stable_comparison_sort() {
        let mut state: u64 = 7;
        let mut next = |bound: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((state >> 33) % bound) as i64 - bound as i64 / 2
        };
        for (rows, series, stamps) in [(0, 1, 1), (1, 1, 1), (5_000, 40, 30), (5_000, 100_000, 9)] {
            let keys: Vec<Vec<i64>> = vec![
                (0..rows).map(|_| next(series)).collect(),
                (0..rows).map(|_| next(stamps)).collect(),
            ];
            let mut expected: Vec<u32> = (0..rows as u32).collect();
            expected.sort_by_key(|&row| (keys[0][row as usize], keys[1][row as usize]));
            assert_eq!(sorted_rows(&keys), expected);
        }
    }
}
