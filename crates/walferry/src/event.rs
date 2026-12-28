//! Builds Kafka messages with the shape of Debezium's Postgres connector.

use std::fmt;

use serde::Deserialize;
use smallvec::SmallVec;
use thiserror::Error;

use crate::avro;
use crate::json;
use crate::pgoutput::Cell;
use crate::types::{self, Kind, ValueError};

/// What Debezium sends when Postgres did not include a large unchanged value.
pub const UNAVAILABLE: &str = "__debezium_unavailable_value";

/// The same as a uuid: Java's `UUID.nameUUIDFromBytes` of the placeholder.
pub const UNAVAILABLE_UUID: &str = "b68a35a7-17ad-35b3-af2a-ae46edb4545a";

pub type Row<'a> = SmallVec<[Cell<'a>; 32]>;

#[derive(Debug, Error)]
#[error("{table}, column {column}: {source}")]
pub struct EncodeError {
    pub table: String,
    pub column: String,
    pub source: ValueError,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    /// `before`, `after`, `source`, `op` and the times.
    #[default]
    Debezium,
    /// Only the row, plus `__op`, `__ts_ms` and `__deleted`: what Debezium's `ExtractNewRecordState`
    /// gives with `add.fields=op,ts_ms` and `delete.tombstone.handling.mode=rewrite`.
    Flat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    #[default]
    Json,
    /// With the schemas in a schema registry, in the form that Confluent's readers understand.
    Avro,
}

/// A log position, printed the way Postgres prints it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Hash)]
pub struct Lsn(pub u64);

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xffff_ffff)
    }
}

impl std::str::FromStr for Lsn {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let parts = s.split_once('/').and_then(|(high, low)| {
            Some((u32::from_str_radix(high, 16).ok()?, u32::from_str_radix(low, 16).ok()?))
        });
        let (high, low) = parts.ok_or_else(|| format!("not a log position: {s:?}"))?;
        Ok(Self(u64::from(high) << 32 | u64::from(low)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
    /// The place in the message key, if it is part of it.
    pub key: Option<i32>,
    label: Vec<u8>, // `"name":`, ready to copy
}

impl Column {
    #[must_use]
    pub fn new(name: &str, kind: Kind, key: Option<i32>) -> Self {
        let mut label = Vec::with_capacity(name.len() + 3);
        json::string(&mut label, name);
        label.push(b':');
        Self { name: name.to_owned(), kind, key, label }
    }
}

/// Everything about a table that is the same for each of its rows, prepared once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    pub schema: String,
    pub name: String,
    pub topic: String,
    pub columns: Vec<Column>,
    /// The key's columns, in the order of the index. The order matters: the bytes of the key
    /// choose the Kafka partition.
    key: Vec<usize>,
    /// The three fixed parts of the `source` field.
    source: [Vec<u8>; 3],
    /// Set when messages are written as Avro.
    avro: Option<avro::Prepared>,
}

impl Table {
    #[must_use]
    pub fn new(schema: &str, name: &str, prefix: &str, database: &str, columns: Vec<Column>) -> Self {
        let mut key: Vec<usize> =
            columns.iter().enumerate().filter(|(_, c)| c.key.is_some()).map(|(i, _)| i).collect();
        key.sort_by_key(|i| columns.get(*i).and_then(|c| c.key));
        let named = |start: &[u8], pairs: &[(&str, &str)]| {
            let mut out = start.to_vec();
            for (label, value) in pairs {
                out.push(b',');
                json::string(&mut out, label);
                out.push(b':');
                json::string(&mut out, value);
            }
            out
        };
        let mut start = b"\"source\":{\"version\":".to_vec();
        json::string(&mut start, env!("CARGO_PKG_VERSION"));
        let source = [
            named(&start, &[("connector", "postgresql"), ("name", prefix)]),
            named(b"", &[("db", database)]),
            named(b"", &[("schema", schema), ("table", name)]),
        ];
        Self {
            schema: schema.to_owned(),
            name: name.to_owned(),
            topic: topic_name(prefix, schema, name),
            key,
            columns,
            source,
            avro: None,
        }
    }

    /// Writes messages as Avro from now on, with these schemas.
    #[must_use]
    pub fn with_avro(mut self, prepared: avro::Prepared) -> Self {
        self.avro = Some(prepared);
        self
    }

    pub fn key_columns(&self) -> impl Iterator<Item = (usize, &Column)> {
        self.key.iter().filter_map(|i| Some((*i, self.columns.get(*i)?)))
    }

    #[must_use]
    pub fn has_key(&self) -> bool {
        self.columns.iter().any(|c| c.key.is_some())
    }

    /// The key cells of a row, to see whether an update changed the key.
    pub fn key_cells<'r, 'a>(&'r self, row: &'r [Cell<'a>]) -> impl Iterator<Item = Cell<'a>> + use<'r, 'a> {
        self.columns.iter().zip(row).filter(|(c, _)| c.key.is_some()).map(|(_, cell)| *cell)
    }

    pub(crate) fn error(&self, column: &Column, source: ValueError) -> EncodeError {
        EncodeError { table: format!("{}.{}", self.schema, self.name), column: column.name.clone(), source }
    }
}

/// Kafka allows only `a-z A-Z 0-9 . _ -`; Debezium replaces the rest with `_`.
fn topic_name(prefix: &str, schema: &str, table: &str) -> String {
    format!("{prefix}.{schema}.{table}")
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '_' })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Create,
    Update,
    Delete,
    /// A row read by a backfill.
    Read,
}

impl Op {
    pub(crate) fn letter(self) -> &'static [u8] {
        match self {
            Self::Create => b"c",
            Self::Update => b"u",
            Self::Delete => b"d",
            Self::Read => b"r",
        }
    }
}

/// Where a change comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Origin {
    pub lsn: Lsn,
    pub previous_commit: Lsn,
    pub xid: Option<u32>,
    /// When the transaction was committed, in microseconds since 1970.
    pub commit_us: i64,
    pub now_us: i64,
}

fn value(out: &mut Vec<u8>, kind: &Kind, cell: Cell<'_>) -> Result<(), ValueError> {
    match cell {
        Cell::Null => out.extend_from_slice(b"null"),
        Cell::Text(text) => types::write(out, kind, text)?,
        Cell::Unchanged => unchanged(out, kind),
    }
    Ok(())
}

/// The placeholder in the form of the column's type where that is possible, the same as Debezium's.
/// Debezium sends null for the other types, which looks like an erased value. We never do that in JSON.
fn unchanged(out: &mut Vec<u8>, kind: &Kind) {
    match kind {
        Kind::Bytes | Kind::Base64 | Kind::Bits => json::base64(out, UNAVAILABLE.as_bytes()),
        Kind::Hstore => json::string(out, &unavailable_object()),
        Kind::Array(element, _) => {
            out.push(b'[');
            match **element {
                Kind::Int | Kind::Date => {
                    for (i, b) in UNAVAILABLE.bytes().enumerate() {
                        if i > 0 {
                            out.push(b',');
                        }
                        json::int(out, b);
                    }
                }
                Kind::Uuid => json::string(out, UNAVAILABLE_UUID),
                Kind::Bytes | Kind::Base64 => json::base64(out, UNAVAILABLE.as_bytes()),
                _ => json::string(out, UNAVAILABLE),
            }
            out.push(b']');
        }
        _ => json::string(out, UNAVAILABLE),
    }
}

pub(crate) fn unavailable_object() -> String {
    format!("{{\"{UNAVAILABLE}\":\"{UNAVAILABLE}\"}}")
}

/// Appends `"a":1,"b":2`, with no braces.
fn fields<'a>(
    out: &mut Vec<u8>,
    table: &Table,
    cells: impl Iterator<Item = (&'a Column, &'a Cell<'a>)>,
) -> Result<(), EncodeError> {
    let mut first = true;
    for (column, cell) in cells {
        if !first {
            out.push(b',');
        }
        first = false;
        out.extend_from_slice(&column.label);
        value(out, &column.kind, *cell).map_err(|e| table.error(column, e))?;
    }
    Ok(())
}

/// The message key, or `false` if the table has none.
pub fn key(out: &mut Vec<u8>, table: &Table, row: &[Cell<'_>]) -> Result<bool, EncodeError> {
    out.clear();
    if !table.has_key() {
        return Ok(false);
    }
    if let Some(prepared) = &table.avro {
        avro::key(out, table, prepared, row)?;
        return Ok(true);
    }
    out.push(b'{');
    fields(out, table, table.key.iter().filter_map(|i| Some((table.columns.get(*i)?, row.get(*i)?))))?;
    out.push(b'}');
    Ok(true)
}

/// The message value. A delete has only `before`, a create or read only `after`.
pub fn message(
    out: &mut Vec<u8>,
    format: Format,
    table: &Table,
    op: Op,
    before: Option<&[Cell<'_>]>,
    after: Option<&[Cell<'_>]>,
    origin: &Origin,
) -> Result<(), EncodeError> {
    out.clear();
    if let Some(prepared) = &table.avro {
        return avro::message(out, format, table, prepared, op, before, after, origin);
    }
    match format {
        Format::Flat => {
            out.push(b'{');
            let row = after.or(before).unwrap_or_default();
            fields(out, table, table.columns.iter().zip(row))?;
            if !row.is_empty() {
                out.push(b',');
            }
            out.extend_from_slice(if op == Op::Delete {
                b"\"__deleted\":\"true\",\"__op\":\"".as_slice()
            } else {
                b"\"__deleted\":\"false\",\"__op\":\""
            });
            out.extend_from_slice(op.letter());
            out.extend_from_slice(b"\",\"__ts_ms\":");
            json::int(out, origin.now_us.div_euclid(1000));
            out.push(b'}');
        }
        Format::Debezium => {
            for (label, row) in [(b"{\"before\":".as_slice(), before), (b",\"after\":", after)] {
                out.extend_from_slice(label);
                if let Some(row) = row {
                    out.push(b'{');
                    fields(out, table, table.columns.iter().zip(row))?;
                    out.push(b'}');
                } else {
                    out.extend_from_slice(b"null");
                }
            }
            out.push(b',');
            source(out, table, op, origin);
            out.extend_from_slice(b",\"transaction\":null,\"op\":\"");
            out.extend_from_slice(op.letter());
            out.push(b'"');
            times(out, origin.now_us);
            out.push(b'}');
        }
    }
    Ok(())
}

fn times(out: &mut Vec<u8>, us: i64) {
    out.extend_from_slice(b",\"ts_ms\":");
    json::int(out, us.div_euclid(1000));
    fine_times(out, us);
}

fn fine_times(out: &mut Vec<u8>, us: i64) {
    out.extend_from_slice(b",\"ts_us\":");
    json::int(out, us);
    out.extend_from_slice(b",\"ts_ns\":");
    json::int(out, us.saturating_mul(1000));
}

/// The same fields in the same order as Debezium 3.8.
fn source(out: &mut Vec<u8>, table: &Table, op: Op, origin: &Origin) {
    let [start, database, name] = &table.source;
    out.extend_from_slice(start);
    out.extend_from_slice(b",\"ts_ms\":");
    json::int(out, origin.commit_us.div_euclid(1000));
    out.extend_from_slice(if op == Op::Read {
        b",\"snapshot\":\"incremental\"".as_slice()
    } else {
        b",\"snapshot\":\"false\""
    });
    out.extend_from_slice(database);
    out.extend_from_slice(b",\"sequence\":\"[\\\"");
    json::int(out, origin.previous_commit.0);
    out.extend_from_slice(b"\\\",\\\"");
    json::int(out, origin.lsn.0);
    out.extend_from_slice(b"\\\"]\"");
    fine_times(out, origin.commit_us);
    out.extend_from_slice(name);
    out.extend_from_slice(b",\"txId\":");
    match origin.xid {
        Some(xid) => json::int(out, xid),
        None => out.extend_from_slice(b"null"),
    }
    out.extend_from_slice(b",\"lsn\":");
    json::int(out, origin.lsn.0);
    out.extend_from_slice(b",\"xmin\":null,\"origin\":null,\"origin_lsn\":null}");
}

/// Under `REPLICA IDENTITY FULL` the old row holds the large values that the new row leaves out.
pub fn fill_unchanged<'a>(new: &mut Row<'a>, old: &[Cell<'a>]) {
    for (cell, old) in new.iter_mut().zip(old) {
        if *cell == Cell::Unchanged {
            *cell = *old;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn table() -> Table {
        let columns = vec![
            Column::new("id", Kind::Int, Some(1)),
            Column::new("no\"te", Kind::Text, None),
            Column::new("raw", Kind::Base64, None),
        ];
        Table::new("public", "orders $1", "shop", "db", columns)
    }

    const ORIGIN: Origin =
        Origin { lsn: Lsn(7), previous_commit: Lsn(5), xid: Some(3), commit_us: 1_500, now_us: 2_500_000 };

    fn built(format: Format, op: Op, before: Option<&[Cell<'_>]>, after: Option<&[Cell<'_>]>) -> Value {
        let mut out = b"left over".to_vec();
        message(&mut out, format, &table(), op, before, after, &ORIGIN).unwrap();
        serde_json::from_slice(&out).unwrap()
    }

    #[test]
    fn debezium_shape() {
        let row = [Cell::Text(b"1"), Cell::Null, Cell::Unchanged];
        let got = built(Format::Debezium, Op::Create, None, Some(&row));
        assert_eq!(got["before"], Value::Null);
        // The placeholder for bytes is itself base64, as in Debezium.
        assert_eq!(
            got["after"],
            json!({"id": 1, "no\"te": null, "raw": "X19kZWJleml1bV91bmF2YWlsYWJsZV92YWx1ZQ=="})
        );
        assert_eq!(got["op"], "c");
        assert_eq!(got["ts_ms"], 2500);
        let source = &got["source"];
        assert_eq!(source["ts_ms"], 1);
        assert_eq!(source["sequence"], "[\"5\",\"7\"]");
        assert_eq!(
            (&source["table"], &source["txId"], &source["snapshot"]),
            (&json!("orders $1"), &json!(3), &json!("false"))
        );
        assert_eq!(built(Format::Debezium, Op::Read, None, Some(&row))["source"]["snapshot"], "incremental");
    }

    #[test]
    fn flat_shape() {
        let row = [Cell::Text(b"1"), Cell::Text(b"x"), Cell::Null];
        assert_eq!(
            built(Format::Flat, Op::Delete, Some(&row), None),
            json!({"id": 1, "no\"te": "x", "raw": null, "__op": "d", "__ts_ms": 2500, "__deleted": "true"})
        );
    }

    #[test]
    fn keys_and_topics() {
        let mut out = Vec::new();
        assert!(key(&mut out, &table(), &[Cell::Text(b"1"), Cell::Null, Cell::Null]).unwrap());
        assert_eq!(out, br#"{"id":1}"#);
        assert_eq!(table().topic, "shop.public.orders__1");
        let keyless = Table::new("s", "t", "p", "d", vec![Column::new("a", Kind::Int, None)]);
        assert!(!key(&mut out, &keyless, &[Cell::Text(b"1")]).unwrap());
    }

    #[test]
    fn errors_name_the_column() {
        let bad = [Cell::Text(b"one"), Cell::Null, Cell::Null];
        let e = message(&mut Vec::new(), Format::Flat, &table(), Op::Create, None, Some(&bad), &ORIGIN)
            .unwrap_err();
        assert_eq!(e.to_string(), "public.orders $1, column id: cannot read \"one\" as a whole number");
    }

    #[test]
    fn log_positions() {
        let lsn: Lsn = "16/B374D848".parse().unwrap();
        assert_eq!(lsn.0, 0x16_B374_D848);
        assert_eq!(lsn.to_string(), "16/B374D848");
        assert!("16".parse::<Lsn>().is_err());
    }
}
