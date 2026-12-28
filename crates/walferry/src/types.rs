//! Turns Postgres text values into the JSON that Debezium's Postgres connector writes.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use serde::Deserialize;
use smallvec::SmallVec;
use thiserror::Error;

use crate::json;
use crate::time::{self, DAY_US, Endless};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ValueError {
    #[error("not valid UTF-8")]
    Utf8,
    #[error("cannot read {value:?} as {wanted}")]
    Unreadable { wanted: &'static str, value: String },
}

/// `NaN` and infinity values that `decimals = "precise"` cannot hold and that were sent as null.
pub static SENT_AS_NULL: AtomicU64 = AtomicU64::new(0);

type Result<T> = std::result::Result<T, ValueError>;

fn unreadable(wanted: &'static str, value: &[u8]) -> ValueError {
    // Values can be large and private: keep only what helps to find the problem.
    ValueError::Unreadable { wanted, value: String::from_utf8_lossy(value).chars().take(24).collect() }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Decimals {
    /// Exact digits as text. The only form that can hold `NaN` and infinity.
    #[default]
    String,
    Double,
    /// Debezium's default: base64 of the unscaled integer.
    Precise,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Times {
    /// Milliseconds or microseconds, depending on the column's precision.
    #[default]
    Adaptive,
    AdaptiveTimeMicroseconds,
    /// Always milliseconds; drops microseconds, as Debezium does in this mode.
    Connect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Binary {
    #[default]
    Base64,
    Hex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Intervals {
    /// Microseconds, with a month counted as 30.4375 days.
    #[default]
    Numeric,
    /// `P1Y2M3DT4H5M6S`
    String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TypeOptions {
    pub decimals: Decimals,
    pub times: Times,
    pub binary: Binary,
    pub intervals: Intervals,
}

/// How to write one column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int,
    Float,
    Text,
    DecimalString,
    DecimalDouble,
    /// Fixed scale from the column, or `None` when each value has its own.
    DecimalPrecise(Option<i32>),
    Date,
    TimeMs,
    TimeUs,
    TimeTz,
    TimestampMs,
    TimestampUs,
    /// With this many digits after the second.
    TimestampTz(u8),
    IntervalUs,
    IntervalText,
    Base64,
    Hex,
    Bit,
    Bits,
    /// A decimal that Postgres prints like `-$1,234.50`.
    Money(Box<Self>),
    /// JSON inside a string.
    Hstore,
    Point,
    Box,
    Polygon,
    Circle,
    Array(Box<Self>, u8),
}

/// What `pg_type` says about a type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgType {
    pub name: String,
    pub schema: String,
    /// For a domain, the type it stands for.
    pub base: Option<(u32, i32)>,
    /// For an array, the type of its elements and the character between them.
    pub element: Option<(u32, u8)>,
}

pub type Catalog = HashMap<u32, PgType>;

/// Picks the [`Kind`] for a column. A type we do not know is written as the text Postgres prints:
/// nothing is lost, and nothing is left out silently.
#[must_use]
pub fn resolve(oid: u32, modifier: i32, catalog: &Catalog, options: TypeOptions) -> Kind {
    let (mut oid, mut modifier) = (oid, modifier);
    // Domains can sit on domains; the bound only guards against a damaged catalog.
    for _ in 0..32 {
        let Some(t) = catalog.get(&oid) else { return Kind::Text };
        if let Some((base, base_modifier)) = t.base {
            oid = base;
            modifier = if base_modifier >= 0 { base_modifier } else { modifier };
            continue;
        }
        if let Some((element, delimiter)) = t.element {
            return Kind::Array(Box::new(resolve(element, modifier, catalog, options)), delimiter);
        }
        if t.schema != "pg_catalog" {
            return if t.name == "hstore" { Kind::Hstore } else { Kind::Text };
        }
        return builtin(&t.name, modifier, options);
    }
    Kind::Text
}

fn builtin(name: &str, modifier: i32, options: TypeOptions) -> Kind {
    // An unset precision means the largest: microseconds.
    let coarse = (0..=3).contains(&modifier);
    match name {
        "bool" => Kind::Bool,
        "int2" | "int4" | "int8" | "oid" => Kind::Int,
        "float4" | "float8" => Kind::Float,
        "numeric" => match options.decimals {
            Decimals::String => Kind::DecimalString,
            Decimals::Double => Kind::DecimalDouble,
            // The scale is an 11-bit signed number in the low bits, after a 4-byte offset.
            Decimals::Precise => {
                Kind::DecimalPrecise((modifier >= 4).then(|| (((modifier - 4) & 0x7ff) ^ 0x400) - 0x400))
            }
        },
        "date" => Kind::Date,
        "time" => match options.times {
            Times::Connect => Kind::TimeMs,
            Times::Adaptive if coarse => Kind::TimeMs,
            _ => Kind::TimeUs,
        },
        "timetz" => Kind::TimeTz,
        "timestamp" => match options.times {
            Times::Connect => Kind::TimestampMs,
            _ if coarse => Kind::TimestampMs,
            _ => Kind::TimestampUs,
        },
        "timestamptz" => Kind::TimestampTz(u8::try_from(modifier).map_or(6, |digits| digits.min(6))),
        "interval" => match options.intervals {
            Intervals::Numeric => Kind::IntervalUs,
            Intervals::String => Kind::IntervalText,
        },
        "bytea" => match options.binary {
            Binary::Base64 => Kind::Base64,
            Binary::Hex => Kind::Hex,
        },
        "money" => Kind::Money(Box::new(match options.decimals {
            Decimals::String => Kind::DecimalString,
            Decimals::Double => Kind::DecimalDouble,
            Decimals::Precise => Kind::DecimalPrecise(Some(2)),
        })),
        "point" => Kind::Point,
        "box" => Kind::Box,
        "polygon" => Kind::Polygon,
        "circle" => Kind::Circle,
        "bit" if modifier == 1 => Kind::Bit,
        "bit" | "varbit" => Kind::Bits,
        _ => Kind::Text,
    }
}

fn utf8(text: &[u8]) -> Result<&str> {
    std::str::from_utf8(text).map_err(|_| ValueError::Utf8)
}

/// Always with a decimal point or exponent, so that readers who guess types from values see a
/// float also for 100. `NaN` and the infinities have no JSON number, so they are written as text.
fn number(out: &mut Vec<u8>, text: &[u8]) -> Result<()> {
    match text {
        b"NaN" | b"Infinity" | b"-Infinity" => json::string(out, utf8(text)?),
        _ if is_json_number(text) => {
            out.extend_from_slice(text);
            if !text.iter().any(|b| matches!(b, b'.' | b'e')) {
                out.extend_from_slice(b".0");
            }
        }
        _ => return Err(unreadable("a number", text)),
    }
    Ok(())
}

fn is_json_number(text: &[u8]) -> bool {
    let digits = |t: &[u8]| t.iter().take_while(|b| b.is_ascii_digit()).count();
    let mut t = text.strip_prefix(b"-").unwrap_or(text);
    let whole = digits(t);
    if whole == 0 || (whole > 1 && t.first() == Some(&b'0')) {
        return false;
    }
    t = t.get(whole..).unwrap_or_default();
    if let Some(rest) = t.strip_prefix(b".") {
        let n = digits(rest);
        if n == 0 {
            return false;
        }
        t = rest.get(n..).unwrap_or_default();
    }
    if let Some(rest) = t.strip_prefix(b"e") {
        let rest = rest.strip_prefix(b"+").or_else(|| rest.strip_prefix(b"-")).unwrap_or(rest);
        let n = digits(rest);
        if n == 0 {
            return false;
        }
        t = rest.get(n..).unwrap_or_default();
    }
    t.is_empty()
}

/// Values Debezium uses for `infinity` in timestamps of milliseconds.
const FUTURE_MS: i64 = 9_223_372_036_825_200_000;
const PAST_MS: i64 = -9_223_372_036_832_400_000;
/// And the same for dates (days).
const FUTURE_DAY: i64 = 2_146_033_979;
const PAST_DAY: i64 = -2_147_472_691;

pub fn write(out: &mut Vec<u8>, kind: &Kind, text: &[u8]) -> Result<()> {
    match kind {
        Kind::Text => json::string(out, utf8(text)?),
        Kind::Int => {
            let digits = text.strip_prefix(b"-").unwrap_or(text);
            if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
                return Err(unreadable("a whole number", text));
            }
            out.extend_from_slice(text);
        }
        Kind::Bool => out.extend_from_slice(match text {
            b"t" => b"true",
            b"f" => b"false",
            _ => return Err(unreadable("a boolean", text)),
        }),
        Kind::Float | Kind::DecimalDouble => number(out, text)?,
        Kind::DecimalString => json::string(
            out,
            match text {
                b"NaN" => "NAN",
                b"Infinity" => "POSITIVE_INFINITY",
                b"-Infinity" => "NEGATIVE_INFINITY",
                _ => utf8(text)?,
            },
        ),
        Kind::Money(decimal) => {
            let plain: SmallVec<[u8; 32]> =
                text.iter().copied().filter(|b| !matches!(b, b'$' | b',')).collect();
            write(out, decimal, &plain)?;
        }
        Kind::Hstore => hstore(out, text).ok_or_else(|| unreadable("an hstore", text))?,
        Kind::Point | Kind::Box | Kind::Polygon | Kind::Circle => shape(out, kind, text)?,
        Kind::DecimalPrecise(scale) => precise(out, *scale, text)?,
        Kind::Date => match time::date(text).ok_or_else(|| unreadable("a date", text))? {
            Endless::Value(days) => json::int(out, days),
            Endless::Future => json::int(out, FUTURE_DAY),
            Endless::Past => json::int(out, PAST_DAY),
        },
        Kind::TimeMs => json::int(out, time::time(text).ok_or_else(|| unreadable("a time", text))? / 1000),
        Kind::TimeUs => json::int(out, time::time(text).ok_or_else(|| unreadable("a time", text))?),
        Kind::TimeTz => {
            let us = time::time_tz(text).ok_or_else(|| unreadable("a time with time zone", text))?;
            out.push(b'"');
            clock(out, us);
            out.extend_from_slice(b"Z\"");
        }
        Kind::TimestampMs => {
            let ms = match time::timestamp(text, false).ok_or_else(|| unreadable("a timestamp", text))? {
                Endless::Value(us) => us.div_euclid(1000),
                Endless::Future => FUTURE_MS,
                Endless::Past => PAST_MS,
            };
            json::int(out, ms);
        }
        Kind::TimestampUs => {
            let us = match time::timestamp(text, false).ok_or_else(|| unreadable("a timestamp", text))? {
                Endless::Value(us) => us,
                Endless::Future => i64::MAX,
                Endless::Past => i64::MIN,
            };
            json::int(out, us);
        }
        Kind::TimestampTz(digits) => {
            match time::timestamp(text, true).ok_or_else(|| unreadable("a timestamp with time zone", text))? {
                Endless::Value(us) => {
                    out.push(b'"');
                    let (y, m, d) = time::civil(us.div_euclid(DAY_US));
                    date_text(out, y, m, d);
                    out.push(b'T');
                    let us = us.rem_euclid(DAY_US);
                    clock(out, us - us % 1_000_000);
                    if *digits > 0 {
                        out.push(b'.');
                        let start = out.len();
                        padded(out, us % 1_000_000, 6);
                        out.truncate(start + usize::from(*digits));
                    }
                    out.extend_from_slice(b"Z\"");
                }
                Endless::Future => out.extend_from_slice(b"\"infinity\""),
                Endless::Past => out.extend_from_slice(b"\"-infinity\""),
            }
        }
        Kind::IntervalUs | Kind::IntervalText => {
            let i = time::interval(text).ok_or_else(|| unreadable("an interval", text))?;
            if *kind == Kind::IntervalUs {
                // A month is 30.4375 days, which is a whole number of microseconds.
                const MONTH_US: i64 = 2_629_800_000_000;
                let total =
                    i.months.checked_mul(MONTH_US).and_then(|m| m.checked_add(i.days.checked_mul(DAY_US)?));
                let total =
                    total.and_then(|t| t.checked_add(i.us)).ok_or_else(|| unreadable("an interval", text))?;
                json::int(out, total);
            } else {
                interval_text(out, i);
            }
        }
        Kind::Base64 | Kind::Hex => {
            let hex = text.strip_prefix(b"\\x").ok_or_else(|| unreadable("bytes", b"<binary>"))?;
            if *kind == Kind::Hex {
                json::string(out, utf8(hex)?);
            } else {
                json::base64(out, &unhex(hex).ok_or_else(|| unreadable("bytes", b"<binary>"))?);
            }
        }
        Kind::Bit => out.extend_from_slice(match text {
            b"1" => b"true",
            b"0" => b"false",
            _ => return Err(unreadable("a bit", text)),
        }),
        Kind::Bits => json::base64(out, &bits(text).ok_or_else(|| unreadable("bits", text))?),
        Kind::Array(element, delimiter) => array(out, element, *delimiter, text)?,
    }
    Ok(())
}

/// `"a"=>"1", "b"=>NULL` as the text of a JSON object.
fn hstore(out: &mut Vec<u8>, text: &[u8]) -> Option<()> {
    fn quoted<'t>(text: &'t [u8], into: &mut Vec<u8>) -> Option<&'t [u8]> {
        let mut rest = text.strip_prefix(b"\"")?;
        let mut word = Vec::new();
        loop {
            let (b, after) = rest.split_first()?;
            rest = after;
            match b {
                b'"' => break,
                b'\\' => {
                    let (escaped, after) = rest.split_first()?;
                    word.push(*escaped);
                    rest = after;
                }
                _ => word.push(*b),
            }
        }
        json::string(into, std::str::from_utf8(&word).ok()?);
        Some(rest)
    }
    let mut object = b"{".to_vec();
    let mut rest = text;
    while !rest.is_empty() {
        if object.len() > 1 {
            object.push(b',');
            rest = rest.strip_prefix(b", ")?;
        }
        rest = quoted(rest, &mut object)?.strip_prefix(b"=>")?;
        object.push(b':');
        if let Some(after) = rest.strip_prefix(b"NULL") {
            object.extend_from_slice(b"null");
            rest = after;
        } else {
            rest = quoted(rest, &mut object)?;
        }
    }
    object.push(b'}');
    json::string(out, std::str::from_utf8(&object).ok()?);
    Some(())
}

/// Reads the numbers of `(1,2),(3,4)`, and also returns how they were printed.
fn coordinates(text: &[u8]) -> Result<Vec<(f64, &str)>> {
    utf8(text)?
        .split(',')
        .map(|part| {
            let part = part.trim_matches(['(', ')', '<', '>']);
            part.parse().map(|n| (n, part)).map_err(|_| unreadable("coordinates", text))
        })
        .collect()
}

/// "Well-known binary" of a shape, the standard form of the OGC: byte order, shape, then its numbers.
fn wkb(out: &mut Vec<u8>, head: &[u32], numbers: impl Iterator<Item = f64>) {
    let mut bytes = vec![1]; // lowest byte first
    head.iter().for_each(|n| bytes.extend_from_slice(&n.to_le_bytes()));
    numbers.for_each(|n| bytes.extend_from_slice(&n.to_le_bytes()));
    out.extend_from_slice(b"\"wkb\":");
    json::base64(out, &bytes);
    out.extend_from_slice(b",\"srid\":null");
}

fn point(out: &mut Vec<u8>, (x, x_text): (f64, &str), (y, y_text): (f64, &str)) -> Result<()> {
    out.extend_from_slice(b"{\"x\":");
    number(out, x_text.as_bytes())?;
    out.extend_from_slice(b",\"y\":");
    number(out, y_text.as_bytes())?;
    out.push(b',');
    wkb(out, &[1], [x, y].into_iter());
    out.push(b'}');
    Ok(())
}

fn shape(out: &mut Vec<u8>, kind: &Kind, text: &[u8]) -> Result<()> {
    let numbers = coordinates(text)?;
    let (ring, name): (Vec<f64>, _) = match (kind, numbers.as_slice()) {
        (Kind::Point, [x, y]) => return point(out, *x, *y),
        (Kind::Circle, [x, y, (_, radius)]) => {
            out.extend_from_slice(b"{\"center\":");
            point(out, *x, *y)?;
            out.extend_from_slice(b",\"radius\":");
            number(out, radius.as_bytes())?;
            out.push(b'}');
            return Ok(());
        }
        (Kind::Box, [(x1, _), (y1, _), (x2, _), (y2, _)]) => {
            (vec![*x1, *y1, *x1, *y2, *x2, *y2, *x2, *y1, *x1, *y1], "box")
        }
        // The last corner of a ring repeats the first.
        (Kind::Polygon, all @ [first, second, ..]) if all.len().is_multiple_of(2) => {
            (all.iter().chain([first, second]).map(|(n, _)| *n).collect(), "polygon")
        }
        _ => return Err(unreadable("a shape", text)),
    };
    out.push(b'{');
    let corners = u32::try_from(ring.len() / 2).map_err(|_| unreadable("a shape", text))?;
    wkb(out, &[3, 1, corners], ring.into_iter());
    out.extend_from_slice(b",\"extensions\":{\"type\":");
    json::string(out, name);
    out.extend_from_slice(b"}}");
    Ok(())
}

fn padded(out: &mut Vec<u8>, n: i64, width: usize) {
    let mut buffer = itoa::Buffer::new();
    let digits = buffer.format(n.unsigned_abs());
    out.extend(std::iter::repeat_n(b'0', width.saturating_sub(digits.len())));
    out.extend_from_slice(digits.as_bytes());
}

fn date_text(out: &mut Vec<u8>, y: i64, m: i64, d: i64) {
    if y < 0 {
        out.push(b'-');
    } else if y > 9999 {
        out.push(b'+'); // ISO 8601 asks for a sign on longer years, and Java writes and reads it
    }
    padded(out, y, 4);
    out.push(b'-');
    padded(out, m, 2);
    out.push(b'-');
    padded(out, d, 2);
}

fn clock(out: &mut Vec<u8>, us: i64) {
    let seconds = us / 1_000_000;
    padded(out, seconds / 3600, 2);
    out.push(b':');
    padded(out, seconds / 60 % 60, 2);
    out.push(b':');
    padded(out, seconds % 60, 2);
    if us % 1_000_000 != 0 {
        out.push(b'.');
        padded(out, us % 1_000_000, 6);
        while out.last() == Some(&b'0') {
            out.pop();
        }
    }
}

fn interval_text(out: &mut Vec<u8>, i: time::Interval) {
    use std::io::Write as _;
    let (h, m, s) = (i.us / 3_600_000_000, i.us / 60_000_000 % 60, i.us % 60_000_000);
    let sign = if s < 0 { "-" } else { "" };
    // Writing to memory cannot fail.
    let _ = write!(
        out,
        "\"P{}Y{}M{}DT{h}H{m}M{sign}{}",
        i.months / 12,
        i.months % 12,
        i.days,
        s.abs() / 1_000_000
    );
    if s % 1_000_000 != 0 {
        out.push(b'.');
        padded(out, s.abs() % 1_000_000, 6);
        while out.last() == Some(&b'0') {
            out.pop();
        }
    }
    out.extend_from_slice(b"S\"");
}

fn unhex(hex: &[u8]) -> Option<Vec<u8>> {
    let digit = |b: u8| char::from(b).to_digit(16).and_then(|d| u8::try_from(d).ok());
    let (pairs, rest) = hex.as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    pairs.iter().map(|[a, b]| Some(digit(*a)? << 4 | digit(*b)?)).collect()
}

/// Bits as Debezium packs them: the last bit is the lowest one, and the lowest byte comes first.
fn bits(text: &[u8]) -> Option<Vec<u8>> {
    let mut bytes = vec![0u8; text.len().div_ceil(8)];
    for (i, b) in text.iter().rev().enumerate() {
        match b {
            b'0' => {}
            b'1' => *bytes.get_mut(i / 8)? |= 1 << (i % 8),
            _ => return None,
        }
    }
    Some(bytes)
}

fn precise(out: &mut Vec<u8>, scale: Option<i32>, text: &[u8]) -> Result<()> {
    if matches!(text, b"NaN" | b"Infinity" | b"-Infinity") {
        // Stopping would block every other row for one value that this format cannot hold.
        SENT_AS_NULL.fetch_add(1, Relaxed);
        out.extend_from_slice(b"null");
        return Ok(());
    }
    let bad = || unreadable("a decimal", text);
    // Without a scale in the column, 1.10 is sent as 1.1.
    let text = if scale.is_none() && memchr::memchr(b'.', text).is_some() {
        let end = text.iter().rposition(|b| *b != b'0').map_or(0, |at| at + 1);
        let text = text.get(..end).unwrap_or_default();
        text.strip_suffix(b".").unwrap_or(text)
    } else {
        text
    };
    let negative = text.starts_with(b"-");
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    let (whole, fraction) = match memchr::memchr(b'.', digits) {
        Some(at) => (digits.get(..at).unwrap_or_default(), digits.get(at + 1..).unwrap_or_default()),
        None => (digits, &[][..]),
    };
    let printed = i32::try_from(fraction.len()).map_err(|_| bad())?;
    let mut magnitude: Vec<u8> = Vec::with_capacity(16); // lowest byte first
    let mut push_digit = |d: u8| {
        let mut carry = u16::from(d);
        for byte in &mut magnitude {
            let [low, high] = (u16::from(*byte) * 10 + carry).to_le_bytes();
            *byte = low;
            carry = high.into();
        }
        if let Ok(c @ 1..) = u8::try_from(carry) {
            magnitude.push(c);
        }
    };
    for b in whole.iter().chain(fraction) {
        push_digit(b.checked_sub(b'0').filter(|d| *d < 10).ok_or_else(bad)?);
    }
    let own_scale = scale.unwrap_or(printed);
    match own_scale - printed {
        0 => {}
        missing @ 1.. => (0..missing).for_each(|_| push_digit(0)),
        // A negative scale such as numeric(3,-2) prints its zeros; they are not part of the value.
        _ => return Err(bad()),
    }
    // Two's complement, highest byte first, with room for the sign.
    if magnitude.last().is_none_or(|b| b & 0x80 != 0) {
        magnitude.push(0);
    }
    if negative {
        let mut carry = true;
        for byte in &mut magnitude {
            let (value, overflow) = (!*byte).overflowing_add(carry.into());
            *byte = value;
            carry = overflow;
        }
        if let [.., before, last] = magnitude.as_slice()
            && *last == 0xff
            && before & 0x80 != 0
        {
            magnitude.pop();
        }
    }
    magnitude.reverse();
    if scale.is_some() {
        json::base64(out, &magnitude);
    } else {
        out.extend_from_slice(b"{\"scale\":");
        json::int(out, own_scale);
        out.extend_from_slice(b",\"value\":");
        json::base64(out, &magnitude);
        out.push(b'}');
    }
    Ok(())
}

/// `{1,NULL,"a \"b\""}` as a JSON array; arrays inside arrays become nested JSON arrays.
fn array(out: &mut Vec<u8>, element: &Kind, delimiter: u8, text: &[u8]) -> Result<()> {
    let bad = || unreadable("an array", text);
    // Bounds other than 1 are printed in front, such as `[0:1]={5,6}`.
    let mut rest = match text.first() {
        Some(b'[') => text.get(memchr::memchr(b'=', text).ok_or_else(bad)? + 1..).unwrap_or_default(),
        _ => text,
    };
    let mut depth = 0usize;
    let mut need_value = false;
    let mut item = Vec::new();
    while let Some((b, tail)) = rest.split_first() {
        match *b {
            b'{' => {
                depth += 1;
                out.push(b'[');
                rest = tail;
                need_value = tail.first() != Some(&b'}');
            }
            b'}' if !need_value => {
                depth = depth.checked_sub(1).ok_or_else(bad)?;
                out.push(b']');
                rest = tail;
                if depth == 0 {
                    return if rest.is_empty() { Ok(()) } else { Err(bad()) };
                }
            }
            b if b == delimiter && !need_value && depth > 0 => {
                out.push(b',');
                rest = tail;
                need_value = true;
            }
            b'"' if need_value && depth > 0 => {
                item.clear();
                rest = tail;
                loop {
                    let (b, tail) = rest.split_first().ok_or_else(bad)?;
                    rest = tail;
                    match b {
                        b'"' => break,
                        b'\\' => {
                            let (b, tail) = rest.split_first().ok_or_else(bad)?;
                            item.push(*b);
                            rest = tail;
                        }
                        b => item.push(*b),
                    }
                }
                write(out, element, &item)?;
                need_value = false;
            }
            _ if need_value && depth > 0 => {
                let end = rest.iter().position(|b| *b == delimiter || *b == b'}').ok_or_else(bad)?;
                if end == 0 {
                    return Err(bad()); // Postgres always quotes an empty text
                }
                let (value, tail) = rest.split_at(end);
                if value == b"NULL" {
                    out.extend_from_slice(b"null")
                } else {
                    write(out, element, value)?
                }
                rest = tail;
                need_value = false;
            }
            _ => return Err(bad()),
        }
    }
    Err(bad())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn written(kind: &Kind, text: &str) -> String {
        let mut out = Vec::new();
        match write(&mut out, kind, text.as_bytes()) {
            Ok(()) => {
                let out = String::from_utf8(out).unwrap();
                serde_json::from_str::<serde_json::Value>(&out)
                    .unwrap_or_else(|e| panic!("{text} gave {out}: {e}"));
                out
            }
            Err(_) => "error".into(),
        }
    }

    #[test]
    fn values() {
        let text = || Box::new(Kind::Text);
        for (kind, value, want) in [
            (Kind::Bool, "t", "true"),
            (Kind::Bool, "true", "error"),
            (Kind::Int, "-9223372036854775808", "-9223372036854775808"),
            (Kind::Int, "1.0", "error"),
            (Kind::Float, "1e+20", "1e+20"),
            (Kind::Float, "-0.1", "-0.1"),
            (Kind::Float, "NaN", "\"NaN\""),
            (Kind::Float, "1.", "error"),
            (Kind::DecimalString, "1.50", "\"1.50\""),
            (Kind::DecimalString, "-Infinity", "\"NEGATIVE_INFINITY\""),
            (Kind::DecimalDouble, "12", "12.0"),
            (Kind::Float, "100", "100.0"),
            (Kind::Money(Box::new(Kind::DecimalString)), "-$1,234.50", "\"-1234.50\""),
            (Kind::Hstore, "", "\"{}\""),
            (Kind::Hstore, r#""a"=>"1", "q\"k"=>NULL"#, r#""{\"a\":\"1\",\"q\\\"k\":null}""#),
            (Kind::Hstore, r#""a"=>"1" "b"=>"2""#, "error"),
            (Kind::Point, "(1.5,2)", r#"{"x":1.5,"y":2.0,"wkb":"AQEAAAAAAAAAAAD4PwAAAAAAAABA","srid":null}"#),
            (Kind::Point, "(1.5)", "error"),
            (Kind::Date, "1970-01-02", "1"),
            (Kind::Date, "infinity", "2146033979"),
            (Kind::TimeMs, "00:00:01.234567", "1234"),
            (Kind::TimeUs, "00:00:01.234567", "1234567"),
            (Kind::TimeTz, "03:04:05.6+05:30", "\"21:34:05.6Z\""),
            (Kind::TimestampUs, "1970-01-01 00:00:01", "1000000"),
            (Kind::TimestampMs, "1969-12-31 23:59:59.9995", "-1"),
            (Kind::TimestampMs, "infinity", "9223372036825200000"),
            (Kind::TimestampUs, "-infinity", "-9223372036854775808"),
            (Kind::TimestampTz(0), "2026-01-02 03:04:05+00", "\"2026-01-02T03:04:05Z\""),
            (Kind::TimestampTz(3), "2026-01-02 03:04:05.5+00", "\"2026-01-02T03:04:05.500Z\""),
            (Kind::TimestampTz(6), "2026-01-02 03:04:05.000006+00", "\"2026-01-02T03:04:05.000006Z\""),
            (Kind::TimestampTz(6), "2026-01-02 03:04:05.10+05:30", "\"2026-01-01T21:34:05.100000Z\""),
            (Kind::TimestampTz(6), "infinity", "\"infinity\""),
            (Kind::IntervalUs, "P1M", "2629800000000"),
            (Kind::IntervalText, "P1Y2M3DT4H5M6.7S", "\"P1Y2M3DT4H5M6.7S\""),
            (Kind::IntervalText, "PT-0.5S", "\"P0Y0M0DT0H0M-0.5S\""),
            (Kind::Base64, "\\x00ff", "\"AP8=\""),
            (Kind::Hex, "\\x00ff", "\"00ff\""),
            (Kind::Base64, "\\x0", "error"),
            (Kind::Bit, "1", "true"),
            (Kind::Bits, "0000000100000010", "\"AgE=\""),
            (Kind::Array(Box::new(Kind::Int), b','), "{}", "[]"),
            (Kind::Array(Box::new(Kind::Int), b','), "{1,NULL,3}", "[1,null,3]"),
            (Kind::Array(Box::new(Kind::Int), b','), "{{1,2},{3,4}}", "[[1,2],[3,4]]"),
            (Kind::Array(Box::new(Kind::Int), b','), "[0:1]={5,6}", "[5,6]"),
            (
                Kind::Array(text(), b','),
                r#"{"a,b","c\"d\\e",NULL,"NULL",f}"#,
                r#"["a,b","c\"d\\e",null,"NULL","f"]"#,
            ),
            (Kind::Array(text(), b','), r#"{"[x]=y"}"#, r#"["[x]=y"]"#),
            (Kind::Array(text(), b','), "{a", "error"),
            (Kind::Array(text(), b','), "{a,}", "error"),
            (Kind::Array(text(), b','), "{a}}", "error"),
            (Kind::Array(text(), b','), "", "error"),
        ] {
            assert_eq!(written(&kind, value), want, "{kind:?} {value}");
        }
    }

    #[test]
    fn precise_decimals() {
        use base64::Engine as _;
        let read = |json: String| {
            let text: String = serde_json::from_str(&json).unwrap();
            let bytes = base64::engine::general_purpose::STANDARD.decode(text).unwrap();
            let start = if bytes[0] & 0x80 == 0 { 0i128 } else { -1 };
            (bytes.iter().fold(start, |n, b| n << 8 | i128::from(*b)), bytes.len())
        };
        let fixed = Kind::DecimalPrecise(Some(2));
        for (text, want) in [
            ("0.00", (0, 1)),
            ("1.27", (127, 1)),
            ("1.28", (128, 2)),
            ("-1.28", (-128, 1)),
            ("-1.29", (-129, 2)),
            ("2.55", (255, 2)),
            ("-2.56", (-256, 2)),
            ("7", (700, 2)),
            ("99999999999999999999.99", (9_999_999_999_999_999_999_999, 10)),
        ] {
            assert_eq!(read(written(&fixed, text)), want, "{text}");
        }
        assert_eq!(written(&Kind::DecimalPrecise(None), "1.5"), r#"{"scale":1,"value":"Dw=="}"#);
        assert_eq!(written(&Kind::DecimalPrecise(None), "1.50"), r#"{"scale":1,"value":"Dw=="}"#);
        assert_eq!(written(&Kind::DecimalPrecise(None), "100"), r#"{"scale":0,"value":"ZA=="}"#);
        assert_eq!(written(&fixed, "NaN"), "null");
    }

    #[test]
    fn resolves_domains_arrays_and_unknown_types() {
        let t = |name: &str, schema: &str, base, element| PgType {
            name: name.into(),
            schema: schema.into(),
            base,
            element,
        };
        let catalog = Catalog::from([
            (20, t("int8", "pg_catalog", None, None)),
            (1700, t("numeric", "pg_catalog", None, None)),
            (1016, t("_int8", "pg_catalog", None, Some((20, b',')))),
            (9001, t("price", "public", Some((1700, 655_366)), None)),
            (9002, t("price2", "public", Some((9001, -1)), None)),
            (9003, t("int8", "public", None, None)),
            (9004, t("loop", "public", Some((9004, -1)), None)),
        ]);
        let precise = TypeOptions { decimals: Decimals::Precise, ..Default::default() };
        assert_eq!(resolve(20, -1, &catalog, precise), Kind::Int);
        assert_eq!(resolve(1016, -1, &catalog, precise), Kind::Array(Box::new(Kind::Int), b','));
        assert_eq!(resolve(9002, -1, &catalog, precise), Kind::DecimalPrecise(Some(2)));
        assert_eq!(
            resolve(9003, -1, &catalog, precise),
            Kind::Text,
            "a user type that borrows a built-in name"
        );
        assert_eq!(resolve(9004, -1, &catalog, precise), Kind::Text);
        assert_eq!(resolve(4242, -1, &catalog, precise), Kind::Text);
    }

    proptest! {
        #[test]
        fn text_arrays_read_back(items in proptest::collection::vec(proptest::option::of(any::<String>()), 0..8)) {
            let quoted: Vec<_> = items.iter().map(|i| i.as_ref().map_or("NULL".into(), |s| {
                format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
            })).collect();
            let mut out = Vec::new();
            write(&mut out, &Kind::Array(Box::new(Kind::Text), b','), format!("{{{}}}", quoted.join(",")).as_bytes()).unwrap();
            prop_assert_eq!(serde_json::from_slice::<Vec<Option<String>>>(&out).unwrap(), items);
        }

        /// Whatever Postgres sends, the result is an error or valid JSON; never broken output.
        #[test]
        fn garbage_gives_valid_json_or_an_error(bytes in "[-0-9{}\",\\\\ .:+eENULTPMSYDHx]{0,40}") {
            for kind in [Kind::Bool, Kind::Int, Kind::Float, Kind::Text, Kind::DecimalPrecise(Some(2)), Kind::DecimalPrecise(None), Kind::Date,
                         Kind::TimeTz, Kind::TimestampTz(6), Kind::Hstore, Kind::Circle, Kind::Polygon, Kind::Money(Box::new(Kind::DecimalPrecise(Some(2)))), Kind::TimestampMs, Kind::IntervalUs, Kind::IntervalText, Kind::Base64, Kind::Bits,
                         Kind::Array(Box::new(Kind::Float), b',')] {
                let mut out = Vec::new();
                if write(&mut out, &kind, bytes.as_bytes()).is_ok() {
                    prop_assert!(serde_json::from_slice::<serde_json::Value>(&out).is_ok(), "{:?} {:?}", kind, String::from_utf8_lossy(&out));
                }
            }
        }
    }
}
