//! Reads the text values of Postgres, and writes them as the JSON of Debezium's Postgres connector.
//! `avro.rs` uses the same readers, so the two formats cannot disagree about a value.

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
    #[error("a column of the key has no value that this format can hold")]
    NullKey,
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
    /// Real bytes in Avro. JSON has no bytes, so there it is the same as `base64`.
    #[default]
    Bytes,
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
    /// 4 bytes
    Real,
    /// 8 bytes
    Float,
    Text,
    Uuid,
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
    Bytes,
    /// Bytes that are sent as text.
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
    /// The values of an enum, in their order.
    pub labels: Vec<String>,
}

pub type Catalog = HashMap<u32, PgType>;

/// The type behind any domains, and its modifier (length, precision or scale).
#[must_use]
pub fn find(oid: u32, modifier: i32, catalog: &Catalog) -> Option<(&PgType, i32)> {
    let (mut oid, mut modifier) = (oid, modifier);
    // Domains can sit on domains; the bound only guards against a damaged catalog.
    for _ in 0..32 {
        let t = catalog.get(&oid)?;
        let Some((base, base_modifier)) = t.base else { return Some((t, modifier)) };
        oid = base;
        modifier = if base_modifier >= 0 { base_modifier } else { modifier };
    }
    None
}

/// Picks the [`Kind`] for a column. A type we do not know is written as the text Postgres prints:
/// nothing is lost, and nothing is left out silently.
#[must_use]
pub fn resolve(oid: u32, modifier: i32, catalog: &Catalog, options: TypeOptions) -> Kind {
    match find(oid, modifier, catalog) {
        None => Kind::Text,
        Some((PgType { element: Some((element, delimiter)), .. }, modifier)) => {
            Kind::Array(Box::new(resolve(*element, modifier, catalog, options)), *delimiter)
        }
        Some((t, _)) if t.schema != "pg_catalog" => {
            if t.name == "hstore" {
                Kind::Hstore
            } else {
                Kind::Text
            }
        }
        Some((t, modifier)) => builtin(&t.name, modifier, options),
    }
}

/// Precision and scale of `numeric(p,s)`.
#[must_use]
pub fn precision_and_scale(modifier: i32) -> Option<(i32, i32)> {
    // After a 4-byte offset: the precision in the high bits, the scale as an 11-bit signed number in the low ones.
    let bits = modifier.checked_sub(4).filter(|_| modifier >= 4)?;
    let (precision, scale) = (bits >> 16 & 0xffff, ((bits & 0x7ff) ^ 0x400) - 0x400);
    // numeric(3,-2) holds numbers like 12300. Postgres prints them whole, so they are sent whole.
    Some(if scale < 0 { (precision - scale, 0) } else { (precision, scale) })
}

fn builtin(name: &str, modifier: i32, options: TypeOptions) -> Kind {
    // An unset precision means the largest: microseconds.
    let coarse = (0..=3).contains(&modifier);
    match name {
        "bool" => Kind::Bool,
        "int2" | "int4" | "int8" | "oid" => Kind::Int,
        "float4" => Kind::Real,
        "float8" => Kind::Float,
        "uuid" => Kind::Uuid,
        "numeric" => match options.decimals {
            Decimals::String => Kind::DecimalString,
            Decimals::Double => Kind::DecimalDouble,
            Decimals::Precise => Kind::DecimalPrecise(precision_and_scale(modifier).map(|(_, scale)| scale)),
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
            Binary::Bytes => Kind::Bytes,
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

pub fn utf8(text: &[u8]) -> Result<&str> {
    std::str::from_utf8(text).map_err(|_| ValueError::Utf8)
}

/// Always with a decimal point or exponent, so that readers who guess types from values see a
/// float also for 100. `NaN` and the infinities have no JSON number, so they are written as text.
fn number(out: &mut Vec<u8>, text: &[u8]) -> Result<()> {
    match text {
        b"NaN" | b"Infinity" | b"-Infinity" => json::string(out, utf8(text)?),
        _ if is_json_number(text) => {
            // `numeric` can be larger than any 8-byte number, and most readers of JSON refuse that.
            if text.len() > 308 && utf8(text)?.parse::<f64>().is_ok_and(f64::is_infinite) {
                json::string(out, if text.starts_with(b"-") { "-Infinity" } else { "Infinity" });
                return Ok(());
            }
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

/// Everything that is one whole number in the message: numbers, dates, times and durations.
pub fn whole(kind: &Kind, text: &[u8]) -> Result<i64> {
    let time = || time::time(text).ok_or_else(|| unreadable("a time", text));
    let timestamp = || time::timestamp(text, false).ok_or_else(|| unreadable("a timestamp", text));
    Ok(match kind {
        Kind::Date => match time::date(text).ok_or_else(|| unreadable("a date", text))? {
            Endless::Value(days) => days,
            Endless::Future => FUTURE_DAY,
            Endless::Past => PAST_DAY,
        },
        Kind::TimeMs => time()? / 1000,
        Kind::TimeUs => time()?,
        Kind::TimestampMs => match timestamp()? {
            Endless::Value(us) => us.div_euclid(1000),
            Endless::Future => FUTURE_MS,
            Endless::Past => PAST_MS,
        },
        Kind::TimestampUs => match timestamp()? {
            Endless::Value(us) => us,
            Endless::Future => i64::MAX,
            Endless::Past => i64::MIN,
        },
        Kind::IntervalUs => {
            // A month is 30.4375 days, which is a whole number of microseconds.
            const MONTH_US: i64 = 2_629_800_000_000;
            let bad = || unreadable("an interval", text);
            let i = time::interval(text).ok_or_else(bad)?;
            let months = i.months.checked_mul(MONTH_US);
            months
                .and_then(|m| m.checked_add(i.days.checked_mul(DAY_US)?)?.checked_add(i.us))
                .ok_or_else(bad)?
        }
        _ => std::str::from_utf8(text)
            .ok()
            .and_then(|t| t.parse().ok())
            .ok_or_else(|| unreadable("a whole number", text))?,
    })
}

pub fn boolean(text: &[u8]) -> Result<bool> {
    match text {
        b"t" | b"1" => Ok(true),
        b"f" | b"0" => Ok(false),
        _ => Err(unreadable("a boolean", text)),
    }
}

/// Appends the text of a value that is a string in the message, without quotes or escapes.
pub fn words(out: &mut Vec<u8>, kind: &Kind, text: &[u8]) -> Result<()> {
    match kind {
        Kind::DecimalString => out.extend_from_slice(decimal_words(text)?.as_bytes()),
        Kind::Hstore => hstore(out, text).ok_or_else(|| unreadable("an hstore", text))?,
        Kind::Hex => out.extend_from_slice(utf8(hex_digits(text)?)?.as_bytes()),
        Kind::Base64 => json::base64_text(out, &binary(kind, text)?),
        Kind::TimeTz => {
            clock(out, time::time_tz(text).ok_or_else(|| unreadable("a time with time zone", text))?);
            out.push(b'Z');
        }
        Kind::TimestampTz(digits) => {
            match time::timestamp(text, true).ok_or_else(|| unreadable("a timestamp with time zone", text))? {
                Endless::Value(us) => {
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
                    out.push(b'Z');
                }
                Endless::Future => out.extend_from_slice(b"infinity"),
                Endless::Past => out.extend_from_slice(b"-infinity"),
            }
        }
        Kind::IntervalText => {
            interval_text(out, time::interval(text).ok_or_else(|| unreadable("an interval", text))?);
        }
        _ => out.extend_from_slice(utf8(text)?.as_bytes()),
    }
    Ok(())
}

fn decimal_words(text: &[u8]) -> Result<&str> {
    match text {
        b"NaN" => Ok("NAN"),
        b"Infinity" => Ok("POSITIVE_INFINITY"),
        b"-Infinity" => Ok("NEGATIVE_INFINITY"),
        _ => utf8(text),
    }
}

fn hex_digits(text: &[u8]) -> Result<&[u8]> {
    text.strip_prefix(b"\\x").ok_or_else(|| unreadable("bytes", b"<binary>"))
}

/// The bytes of a `bytea`, `bit` or `varbit`.
pub fn binary(kind: &Kind, text: &[u8]) -> Result<Vec<u8>> {
    if *kind == Kind::Bits {
        return bits(text).ok_or_else(|| unreadable("bits", text));
    }
    unhex(hex_digits(text)?).ok_or_else(|| unreadable("bytes", b"<binary>"))
}

/// `-$1,234.50` without the sign of the currency and the commas.
#[must_use]
pub fn plain_money(text: &[u8]) -> SmallVec<[u8; 32]> {
    text.iter().copied().filter(|b| !matches!(b, b'$' | b',')).collect()
}

/// Writes one value as JSON.
pub fn write(out: &mut Vec<u8>, kind: &Kind, text: &[u8]) -> Result<()> {
    match kind {
        Kind::Text | Kind::Uuid => json::string(out, utf8(text)?),
        Kind::Int => {
            // Already the right text, so it is only checked. JSON does not allow a zero in front of other digits.
            let digits = text.strip_prefix(b"-").unwrap_or(text);
            let zero_first = digits.len() > 1 && digits.starts_with(b"0");
            if digits.is_empty() || zero_first || !digits.iter().all(u8::is_ascii_digit) {
                return Err(unreadable("a whole number", text));
            }
            out.extend_from_slice(text);
        }
        Kind::Bool | Kind::Bit => out.extend_from_slice(if boolean(text)? { b"true" } else { b"false" }),
        Kind::Real | Kind::Float | Kind::DecimalDouble => number(out, text)?,
        Kind::Date
        | Kind::TimeMs
        | Kind::TimeUs
        | Kind::TimestampMs
        | Kind::TimestampUs
        | Kind::IntervalUs => json::int(out, whole(kind, text)?),
        // Their texts never need escapes.
        Kind::TimeTz | Kind::TimestampTz(_) | Kind::IntervalText => {
            out.push(b'"');
            words(out, kind, text)?;
            out.push(b'"');
        }
        Kind::DecimalString => json::string(out, decimal_words(text)?),
        Kind::Hex => json::string(out, utf8(hex_digits(text)?)?),
        Kind::Hstore => {
            let mut plain = Vec::with_capacity(text.len());
            words(&mut plain, kind, text)?;
            json::string(out, utf8(&plain)?);
        }
        Kind::Bytes | Kind::Base64 | Kind::Bits => json::base64(out, &binary(kind, text)?),
        Kind::Money(decimal) => write(out, decimal, &plain_money(text))?,
        Kind::DecimalPrecise(fixed) => match precise(*fixed, text)? {
            None => out.extend_from_slice(b"null"),
            Some((_, bytes)) if fixed.is_some() => json::base64(out, &bytes),
            Some((scale, bytes)) => {
                out.extend_from_slice(b"{\"scale\":");
                json::int(out, scale);
                out.extend_from_slice(b",\"value\":");
                json::base64(out, &bytes);
                out.push(b'}');
            }
        },
        Kind::Point | Kind::Box | Kind::Polygon | Kind::Circle => shape_json(out, &shape(kind, text)?)?,
        Kind::Array(element, delimiter) => walk_array(text, *delimiter, |step| {
            match step {
                Step::Open => out.push(b'['),
                Step::Close => out.push(b']'),
                Step::Comma => out.push(b','),
                Step::Item(None) => out.extend_from_slice(b"null"),
                Step::Item(Some(value)) => write(out, element, value)?,
            }
            Ok(())
        })?,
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
    out.push(b'{');
    let mut rest = text;
    while !rest.is_empty() {
        if rest.len() < text.len() {
            out.push(b',');
            rest = rest.strip_prefix(b", ")?;
        }
        rest = quoted(rest, out)?.strip_prefix(b"=>")?;
        out.push(b':');
        if let Some(after) = rest.strip_prefix(b"NULL") {
            out.extend_from_slice(b"null");
            rest = after;
        } else {
            rest = quoted(rest, out)?;
        }
    }
    out.push(b'}');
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

/// A number, and how Postgres printed it.
type Printed<'t> = (f64, &'t str);

pub enum Shape<'t> {
    Point(Printed<'t>, Printed<'t>),
    /// The centre and the radius.
    Circle(Printed<'t>, Printed<'t>, Printed<'t>),
    /// The corners of a box or polygon; the last one repeats the first.
    Ring(Vec<f64>, &'static str),
}

pub fn shape<'t>(kind: &Kind, text: &'t [u8]) -> Result<Shape<'t>> {
    let numbers = coordinates(text)?;
    Ok(match (kind, numbers.as_slice()) {
        (Kind::Point, [x, y]) => Shape::Point(*x, *y),
        (Kind::Circle, [x, y, radius]) => Shape::Circle(*x, *y, *radius),
        (Kind::Box, [(x1, _), (y1, _), (x2, _), (y2, _)]) => {
            Shape::Ring(vec![*x1, *y1, *x1, *y2, *x2, *y2, *x2, *y1, *x1, *y1], "box")
        }
        (Kind::Polygon, all @ [first, second, ..]) if all.len().is_multiple_of(2) => {
            Shape::Ring(all.iter().chain([first, second]).map(|(n, _)| *n).collect(), "polygon")
        }
        _ => return Err(unreadable("a shape", text)),
    })
}

/// "Well-known binary" of a shape, the standard form of the OGC: byte order, shape, then its numbers.
fn wkb(head: &[u32], numbers: &[f64]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(1 + head.len() * 4 + numbers.len() * 8);
    bytes.push(1); // lowest byte first
    head.iter().for_each(|n| bytes.extend_from_slice(&n.to_le_bytes()));
    numbers.iter().for_each(|n| bytes.extend_from_slice(&n.to_le_bytes()));
    bytes
}

#[must_use]
pub fn point_wkb(x: f64, y: f64) -> Vec<u8> {
    wkb(&[1], &[x, y])
}

#[must_use]
pub fn ring_wkb(corners: &[f64]) -> Vec<u8> {
    // A Postgres value is at most 1 GB, so the count always fits.
    wkb(&[3, 1, u32::try_from(corners.len() / 2).unwrap_or(u32::MAX)], corners)
}

fn shape_json(out: &mut Vec<u8>, shape: &Shape<'_>) -> Result<()> {
    let point = |out: &mut Vec<u8>, (x, x_text): Printed<'_>, (y, y_text): Printed<'_>| -> Result<()> {
        out.extend_from_slice(b"{\"x\":");
        number(out, x_text.as_bytes())?;
        out.extend_from_slice(b",\"y\":");
        number(out, y_text.as_bytes())?;
        out.extend_from_slice(b",\"wkb\":");
        json::base64(out, &point_wkb(x, y));
        out.extend_from_slice(b",\"srid\":null}");
        Ok(())
    };
    match shape {
        Shape::Point(x, y) => point(out, *x, *y)?,
        Shape::Circle(x, y, (_, radius)) => {
            out.extend_from_slice(b"{\"center\":");
            point(out, *x, *y)?;
            out.extend_from_slice(b",\"radius\":");
            number(out, radius.as_bytes())?;
            out.push(b'}');
        }
        Shape::Ring(corners, name) => {
            out.extend_from_slice(b"{\"wkb\":");
            json::base64(out, &ring_wkb(corners));
            out.extend_from_slice(b",\"srid\":null,\"extensions\":{\"type\":");
            json::string(out, name);
            out.extend_from_slice(b"}}");
        }
    }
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
    let _ =
        write!(out, "P{}Y{}M{}DT{h}H{m}M{sign}{}", i.months / 12, i.months % 12, i.days, s.abs() / 1_000_000);
    if s % 1_000_000 != 0 {
        out.push(b'.');
        padded(out, s.abs() % 1_000_000, 6);
        while out.last() == Some(&b'0') {
            out.pop();
        }
    }
    out.push(b'S');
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

/// The scale, and the unscaled number as bytes (two's complement, highest first). `None` for `NaN` and infinity.
pub fn precise(scale: Option<i32>, text: &[u8]) -> Result<Option<(i32, Vec<u8>)>> {
    if matches!(text, b"NaN" | b"Infinity" | b"-Infinity") {
        // Stopping would block every other row for one value that this format cannot hold.
        SENT_AS_NULL.fetch_add(1, Relaxed);
        return Ok(None);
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
    Ok(Some((own_scale, magnitude)))
}

/// One piece of an array.
pub enum Step<'s> {
    Open,
    Close,
    Comma,
    Item(Option<&'s [u8]>),
}

/// Reads `{1,NULL,"a \"b\""}` and gives its pieces one by one. Arrays can hold arrays.
pub fn walk_array(text: &[u8], delimiter: u8, mut step: impl FnMut(Step<'_>) -> Result<()>) -> Result<()> {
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
                step(Step::Open)?;
                rest = tail;
                need_value = tail.first() != Some(&b'}');
            }
            b'}' if !need_value => {
                depth = depth.checked_sub(1).ok_or_else(bad)?;
                step(Step::Close)?;
                rest = tail;
                if depth == 0 {
                    return if rest.is_empty() { Ok(()) } else { Err(bad()) };
                }
            }
            b if b == delimiter && !need_value && depth > 0 => {
                step(Step::Comma)?;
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
                step(Step::Item(Some(&item)))?;
                need_value = false;
            }
            _ if need_value && depth > 0 => {
                let end = rest.iter().position(|b| *b == delimiter || *b == b'}').ok_or_else(bad)?;
                if end == 0 {
                    return Err(bad()); // Postgres always quotes an empty text
                }
                let (value, tail) = rest.split_at(end);
                step(Step::Item((value != b"NULL").then_some(value)))?;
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
            (Kind::Int, "0", "0"),
            (Kind::Int, "00", "error"),
            (Kind::Int, "-07", "error"),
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
            (Kind::Bytes, "\\x00ff", "\"AP8=\""),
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
    fn numbers_larger_than_a_double() {
        assert_eq!(written(&Kind::DecimalDouble, &"9".repeat(400)), "\"Infinity\"");
        assert_eq!(written(&Kind::DecimalDouble, &format!("-{}", "9".repeat(400))), "\"-Infinity\"");
        assert!(written(&Kind::DecimalDouble, &format!("0.{}", "3".repeat(400))).starts_with("0.33"));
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
            labels: vec![],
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
        // numeric(12,2), and numeric(3,-2) that holds 12300
        assert_eq!(precision_and_scale(((12 << 16) | 2) + 4), Some((12, 2)));
        assert_eq!(precision_and_scale(((3 << 16) | 0x7fe) + 4), Some((5, 0)));
        assert_eq!(precision_and_scale(-1), None);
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
