//! The label rows of a body as NDJSON, one line for each row of the label table:
//!
//!     {"until":"2026-01-01T05:00:00.000000","series":-1,"name":"up","labels":{"job":"a"}}
//!
//! The lines are what Elixir's `JSON` and `NaiveDateTime.to_iso8601/1` would
//! make of the same rows. They are written twice: once to count their bytes, so a
//! body that needs too many is refused before anything is built, and once into a
//! binary of that size.

use crate::labels::Series;

const DAY_MS: i64 = 86_400_000;

/// A row of the label table that a body needs: the series and the `until`.
pub struct LabelRow<'a> {
    pub until_ms: i64,
    pub series: &'a Series<'a>,
}

/// Where the lines go.
trait Lines {
    fn put(&mut self, bytes: &[u8]);
}

struct Counted(usize);

impl Lines for Counted {
    fn put(&mut self, bytes: &[u8]) {
        self.0 += bytes.len();
    }
}

struct Written<'b> {
    bytes: &'b mut [u8],
    length: usize,
}

impl Lines for Written<'_> {
    fn put(&mut self, bytes: &[u8]) {
        let end = self.length + bytes.len();
        self.bytes[self.length..end].copy_from_slice(bytes);
        self.length = end;
    }
}

/// The bytes of the lines of `rows`, or `None` when they are more than
/// `max_bytes`. It stops at the first row too many: a series with a long label
/// can need a row for each of its samples.
pub fn length(rows: &[LabelRow], max_bytes: usize) -> Option<usize> {
    let mut counted = Counted(0);
    for row in rows {
        line(&mut counted, row);
        if counted.0 > max_bytes {
            return None;
        }
    }
    Some(counted.0)
}

/// Writes the lines of `rows` to `bytes`, which has their `length`.
pub fn write(rows: &[LabelRow], bytes: &mut [u8]) {
    let mut written = Written { bytes, length: 0 };
    for row in rows {
        line(&mut written, row);
    }
}

fn line(lines: &mut impl Lines, row: &LabelRow) {
    lines.put(b"{\"until\":\"");
    time(lines, row.until_ms);
    lines.put(b"\",\"series\":");
    integer(lines, row.series.id);
    lines.put(b",\"name\":");
    string(lines, row.series.name);
    lines.put(b",\"labels\":{");
    for (index, (label, value)) in row.series.labels.iter().enumerate() {
        if index > 0 {
            lines.put(b",");
        }
        string(lines, label);
        lines.put(b":");
        string(lines, value);
    }
    lines.put(b"}}\n");
}

fn string(lines: &mut impl Lines, text: &str) {
    let bytes = text.as_bytes();
    let mut plain_from = 0;
    lines.put(b"\"");
    for (at, byte) in bytes.iter().enumerate() {
        if *byte >= 0x20 && *byte != b'"' && *byte != b'\\' {
            continue;
        }
        lines.put(&bytes[plain_from..at]);
        plain_from = at + 1;
        escape(lines, *byte);
    }
    lines.put(&bytes[plain_from..]);
    lines.put(b"\"");
}

#[cold]
fn escape(lines: &mut impl Lines, byte: u8) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let short = match byte {
        b'"' | b'\\' => byte,
        0x08 => b'b',
        b'\t' => b't',
        b'\n' => b'n',
        0x0C => b'f',
        b'\r' => b'r',
        _ => {
            lines.put(b"\\u00");
            lines.put(&[HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 15)]]);
            return;
        }
    };
    lines.put(&[b'\\', short]);
}

fn integer(lines: &mut impl Lines, value: i64) {
    if value < 0 {
        lines.put(b"-");
    }
    digits(lines, value.unsigned_abs(), 1);
}

/// `value` in decimal, with zeros in front up to `width` digits.
fn digits(lines: &mut impl Lines, mut value: u64, width: usize) {
    let mut decimal = [b'0'; 20];
    let mut first = decimal.len();
    while value > 0 {
        first -= 1;
        decimal[first] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    lines.put(&decimal[first.min(decimal.len() - width)..]);
}

/// A time in UTC as ISO 8601, with microseconds and without a zone.
fn time(lines: &mut impl Lines, time_ms: i64) {
    let (year, month, day) = date(time_ms.div_euclid(DAY_MS));
    let of_day_ms = time_ms.rem_euclid(DAY_MS) as u64;
    if year < 0 {
        lines.put(b"-");
    }
    digits(lines, year.unsigned_abs(), 4);
    for (before, value, width) in [
        (b"-", month, 2),
        (b"-", day, 2),
        (b"T", of_day_ms / 3_600_000, 2),
        (b":", of_day_ms / 60_000 % 60, 2),
        (b":", of_day_ms / 1_000 % 60, 2),
        (b".", of_day_ms % 1_000 * 1_000, 6),
    ] {
        lines.put(before);
        digits(lines, value, width);
    }
}

/// The year, the month and the day of the month of a day since 1970, in the
/// Gregorian calendar. It counts in eras of 400 years from the first of March of
/// year 0, so the leap day is the last day of a year.
fn date(days: i64) -> (i64, u64, u64) {
    const ERA_DAYS: i64 = 146_097;
    let since_march_0 = days + 719_468;
    let era = since_march_0.div_euclid(ERA_DAYS);
    let of_era = since_march_0.rem_euclid(ERA_DAYS);
    let year_of_era = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let from_march = (5 * of_year + 2) / 153;
    let day = of_year - (153 * from_march + 2) / 5 + 1;
    let month = if from_march < 10 {
        from_march + 3
    } else {
        from_march - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month as u64, day as u64)
}
