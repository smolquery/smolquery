//! Sorts packed 64-bit columns and finds their bounds, for
//! `Smolquery.Segments.PackedColumns`.

mod order;

use rustler::{Binary, Encoder, Env, Error, NewBinary, NifResult, Term};

mod atoms {
    rustler::atoms! { not_finite }
}

type Word = [u8; 8];

fn words<'a>(column: &'a Binary) -> NifResult<&'a [Word]> {
    match column.as_chunks::<8>() {
        (words, []) => Ok(words),
        _ => Err(Error::BadArg),
    }
}

/// `batches` holds one list of columns for each batch, the sort keys first.
#[rustler::nif(schedule = "DirtyCpu")]
fn sort<'a>(
    env: Env<'a>,
    batches: Vec<Vec<Binary<'a>>>,
    key_count: usize,
) -> NifResult<Vec<Binary<'a>>> {
    let column_count = batches.first().map_or(0, Vec::len);
    let mut batches = batches
        .iter()
        .map(|batch| batch.iter().map(words).collect::<NifResult<Vec<_>>>())
        .collect::<NifResult<Vec<_>>>()?;
    let even = |batch: &Vec<&[Word]>| {
        batch.len() == column_count && batch.iter().all(|column| column.len() == batch[0].len())
    };
    if key_count == 0 || key_count > column_count || !batches.iter().all(even) {
        return Err(Error::BadArg);
    }

    order::by_first_row(&mut batches, key_count);
    let columns: Vec<Vec<Word>> = (0..column_count)
        .map(|column| {
            batches
                .iter()
                .flat_map(|batch| batch[column])
                .copied()
                .collect()
        })
        .collect();
    let keys: Vec<Vec<i64>> = columns[..key_count]
        .iter()
        .map(|column| column.iter().copied().map(i64::from_le_bytes).collect())
        .collect();
    let order = order::sorted_rows(&keys);

    Ok(columns
        .iter()
        .map(|column| gathered(env, column, &order))
        .collect())
}

fn gathered<'a>(env: Env<'a>, column: &[Word], order: &[u32]) -> Binary<'a> {
    let mut sorted = NewBinary::new(env, column.len() * 8);
    let (places, _) = sorted.as_mut_slice().as_chunks_mut::<8>();
    for (place, &row) in places.iter_mut().zip(order) {
        *place = column[row as usize];
    }
    sorted.into()
}

#[rustler::nif]
fn integer_bounds(column: Binary) -> NifResult<(i64, i64)> {
    let words = words(&column)?;
    let first = i64::from_le_bytes(*words.first().ok_or(Error::BadArg)?);
    Ok(words.iter().fold((first, first), |(min, max), word| {
        let value = i64::from_le_bytes(*word);
        (min.min(value), max.max(value))
    }))
}

#[rustler::nif]
fn float_bounds<'a>(env: Env<'a>, column: Binary<'a>) -> NifResult<Term<'a>> {
    let words = words(&column)?;
    let first = f64::from_le_bytes(*words.first().ok_or(Error::BadArg)?);
    let mut bounds = (first, first);
    let mut finite = true;
    for word in words {
        let value = f64::from_le_bytes(*word);
        finite &= value.is_finite();
        bounds.0 = if value < bounds.0 { value } else { bounds.0 };
        bounds.1 = if value > bounds.1 { value } else { bounds.1 };
    }
    Ok(if finite {
        bounds.encode(env)
    } else {
        atoms::not_finite().encode(env)
    })
}

rustler::init!("Elixir.Smolquery.Segments.PackedColumns");
