//! The same messages as `event.rs`, as Avro, with the schemas that Debezium and Confluent's converter make.
//!
//! Two things are different on purpose. Only the columns of the key are declared "never null", so a
//! delete does not need invented values for the other columns, and a registry accepts it when columns
//! come and go. And defaults from Postgres are left out: many readers put them in the place of a null.

use std::collections::HashSet;
use std::sync::atomic::Ordering::Relaxed;

use serde_json::{Value, json};

use crate::event::{self, Column, EncodeError, Format, Op, Origin, Table};
use crate::json as text;
use crate::pgoutput::Cell;
use crate::types::{
    self, Catalog, Kind, SENT_AS_NULL, Shape, Step, Times, TypeOptions, ValueError, point_wkb, ring_wkb,
};

// ---- values

/// Avro's whole numbers: small ones take one byte.
fn long(out: &mut Vec<u8>, n: i64) {
    let mut rest = (n << 1 ^ n >> 63).cast_unsigned();
    while rest >= 0x80 {
        out.push(rest.to_le_bytes()[0] | 0x80);
        rest >>= 7;
    }
    out.push(rest.to_le_bytes()[0]);
}

fn length(out: &mut Vec<u8>, n: usize) {
    // A Vec is never longer than i64::MAX.
    long(out, i64::try_from(n).unwrap_or(i64::MAX));
}

/// Bytes and strings look the same.
fn bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    length(out, bytes.len());
    out.extend_from_slice(bytes);
}

/// Runs `write`, and then puts the number that it returns in front of what it wrote.
fn counted<E>(
    out: &mut Vec<u8>,
    write: impl FnOnce(&mut Vec<u8>, usize) -> Result<usize, E>,
) -> Result<(), E> {
    let start = out.len();
    out.push(0);
    let n = write(out, start + 1)?;
    let mut number = Vec::with_capacity(10);
    length(&mut number, n);
    if let ([one], Some(place)) = (number.as_slice(), out.get_mut(start)) {
        *place = *one;
    } else {
        out.splice(start..=start, number);
    }
    Ok(())
}

fn words(out: &mut Vec<u8>, kind: &Kind, value: &[u8]) -> Result<(), ValueError> {
    counted(out, |out, start| {
        types::words(out, kind, value)?;
        Ok(out.len() - start)
    })
}

fn float(value: &[u8]) -> Result<f64, ValueError> {
    number(value, "a number")
}

fn number<T: std::str::FromStr>(value: &[u8], wanted: &'static str) -> Result<T, ValueError> {
    let text = types::utf8(value)?;
    text.parse().map_err(|_| ValueError::Unreadable { wanted, value: text.chars().take(24).collect() })
}

fn point(out: &mut Vec<u8>, x: f64, y: f64) {
    out.extend_from_slice(&x.to_le_bytes());
    out.extend_from_slice(&y.to_le_bytes());
    out.push(PRESENT);
    bytes(out, &point_wkb(x, y));
    out.push(NULL); // srid
}

/// In a union of null and something else, which of the two follows.
const NULL: u8 = 0;
const PRESENT: u8 = 2;

/// Writes a value. Returns false, and writes nothing, if this type cannot hold it.
fn value(out: &mut Vec<u8>, kind: &Kind, text: &[u8]) -> Result<bool, ValueError> {
    match kind {
        Kind::Text | Kind::Uuid => bytes(out, types::utf8(text)?.as_bytes()),
        Kind::Int
        | Kind::Date
        | Kind::TimeMs
        | Kind::TimeUs
        | Kind::TimestampMs
        | Kind::TimestampUs
        | Kind::IntervalUs => long(out, types::whole(kind, text)?),
        Kind::Bool | Kind::Bit => out.push(types::boolean(text)?.into()),
        Kind::Real => out.extend_from_slice(&number::<f32>(text, "a number")?.to_le_bytes()),
        Kind::Float | Kind::DecimalDouble => out.extend_from_slice(&float(text)?.to_le_bytes()),
        Kind::DecimalString
        | Kind::Hstore
        | Kind::Hex
        | Kind::Base64
        | Kind::TimeTz
        | Kind::TimestampTz(_)
        | Kind::IntervalText => words(out, kind, text)?,
        Kind::Bytes | Kind::Bits => bytes(out, &types::binary(kind, text)?),
        Kind::Money(decimal) => return value(out, decimal, &types::plain_money(text)),
        Kind::DecimalPrecise(fixed) => {
            let Some((scale, digits)) = types::precise(*fixed, text)? else { return Ok(false) };
            if fixed.is_none() {
                long(out, scale.into());
            }
            bytes(out, &digits);
        }
        Kind::Point | Kind::Box | Kind::Polygon | Kind::Circle => match types::shape(kind, text)? {
            Shape::Point((x, _), (y, _)) => point(out, x, y),
            Shape::Circle((x, _), (y, _), (radius, _)) => {
                point(out, x, y);
                out.extend_from_slice(&radius.to_le_bytes());
            }
            Shape::Ring(corners, name) => {
                bytes(out, &ring_wkb(&corners));
                out.push(NULL); // srid
                out.push(PRESENT);
                long(out, 1); // a map with one pair
                bytes(out, b"type");
                bytes(out, name.as_bytes());
                out.push(0);
            }
        },
        // An Avro array of numbers cannot hold arrays, so the items of all inner arrays follow each other.
        Kind::Array(element, delimiter) => {
            let start = out.len();
            let mut items = 0;
            counted(out, |out, _| {
                types::walk_array(text, *delimiter, |step| {
                    if let Step::Item(item) = step {
                        items += 1;
                        nullable(out, element, item.map_or(Cell::Null, Cell::Text))?;
                    }
                    Ok(())
                })?;
                Ok::<_, ValueError>(items)
            })?;
            if items == 0 {
                out.truncate(start);
            }
            out.push(0);
        }
    }
    Ok(true)
}

/// The placeholder for a large value that Postgres did not send again. False if this type has none.
fn unchanged(out: &mut Vec<u8>, kind: &Kind) -> bool {
    let placeholder = event::UNAVAILABLE.as_bytes();
    match kind {
        Kind::Bytes | Kind::Bits | Kind::Text | Kind::Uuid | Kind::DecimalString | Kind::Hex => {
            bytes(out, placeholder);
        }
        Kind::Base64 => {
            let mut encoded = Vec::new();
            text::base64_text(&mut encoded, placeholder);
            bytes(out, &encoded);
        }
        Kind::Hstore => bytes(out, event::unavailable_object().as_bytes()),
        Kind::Array(element, _) => {
            match **element {
                Kind::Int | Kind::Date => {
                    length(out, placeholder.len());
                    for b in placeholder {
                        out.push(PRESENT);
                        long(out, (*b).into());
                    }
                }
                Kind::Uuid => {
                    out.extend_from_slice(&[2, PRESENT]); // one item
                    bytes(out, event::UNAVAILABLE_UUID.as_bytes());
                }
                Kind::Bytes
                | Kind::Bits
                | Kind::Text
                | Kind::DecimalString
                | Kind::Hex
                | Kind::Hstore
                | Kind::Base64
                | Kind::TimeTz
                | Kind::TimestampTz(_)
                | Kind::IntervalText => {
                    out.extend_from_slice(&[2, PRESENT]);
                    unchanged(
                        out,
                        if matches!(**element, Kind::Base64 | Kind::Hstore) { element } else { &Kind::Text },
                    );
                }
                _ => return false,
            }
            out.push(0);
        }
        _ => return false,
    }
    true
}

fn nullable(out: &mut Vec<u8>, kind: &Kind, cell: Cell<'_>) -> Result<(), ValueError> {
    let start = out.len();
    out.push(PRESENT);
    let written = match cell {
        Cell::Null => false,
        Cell::Text(text) => value(out, kind, text)?,
        Cell::Unchanged => {
            let known = unchanged(out, kind);
            if !known {
                SENT_AS_NULL.fetch_add(1, Relaxed);
            }
            known
        }
    };
    if !written {
        out.truncate(start);
        out.push(NULL);
    }
    Ok(())
}

fn required(out: &mut Vec<u8>, kind: &Kind, cell: Cell<'_>) -> Result<(), ValueError> {
    let written = match cell {
        Cell::Null => false,
        Cell::Text(text) => value(out, kind, text)?,
        Cell::Unchanged => unchanged(out, kind),
    };
    if written { Ok(()) } else { Err(ValueError::NullKey) }
}

// ---- messages

/// What is the same for every message of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
    /// A zero and the number of the schema, which come before every message.
    key: [u8; 5],
    value: [u8; 5],
    /// The parts of the `source` field that do not change.
    source: [Vec<u8>; 3],
}

impl Prepared {
    #[must_use]
    pub fn new(table: &Table, prefix: &str, database: &str, key: Option<u32>, value: u32) -> Self {
        let head = |id: u32| {
            let [a, b, c, d] = id.to_be_bytes();
            [0, a, b, c, d]
        };
        let strings = |all: &[&str]| {
            let mut out = Vec::new();
            all.iter().for_each(|s| bytes(&mut out, s.as_bytes()));
            out
        };
        Self {
            key: head(key.unwrap_or_default()),
            value: head(value),
            source: [
                strings(&[env!("CARGO_PKG_VERSION"), "postgresql", prefix]),
                strings(&[database]),
                strings(&[&table.schema, &table.name]),
            ],
        }
    }
}

pub(crate) fn key(
    out: &mut Vec<u8>,
    table: &Table,
    prepared: &Prepared,
    row: &[Cell<'_>],
) -> Result<(), EncodeError> {
    out.extend_from_slice(&prepared.key);
    for (i, column) in table.key_columns() {
        required(out, &column.kind, row.get(i).copied().unwrap_or(Cell::Null))
            .map_err(|e| table.error(column, e))?;
    }
    Ok(())
}

fn row(out: &mut Vec<u8>, table: &Table, row: &[Cell<'_>]) -> Result<(), EncodeError> {
    for (i, column) in table.columns.iter().enumerate() {
        let cell = row.get(i).copied().unwrap_or(Cell::Null);
        let write = if column.key.is_some() { required } else { nullable };
        write(out, &column.kind, cell).map_err(|e| table.error(column, e))?;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments, reason = "the same as `event::message`, plus what is prepared")]
pub(crate) fn message(
    out: &mut Vec<u8>,
    format: Format,
    table: &Table,
    prepared: &Prepared,
    op: Op,
    before: Option<&[Cell<'_>]>,
    after: Option<&[Cell<'_>]>,
    origin: &Origin,
) -> Result<(), EncodeError> {
    let some_long = |out: &mut Vec<u8>, n: i64| {
        out.push(PRESENT);
        long(out, n);
    };
    out.extend_from_slice(&prepared.value);
    match format {
        Format::Flat => {
            row(out, table, after.or(before).unwrap_or_default())?;
            out.push(PRESENT);
            bytes(out, if op == Op::Delete { b"true" } else { b"false" });
            out.push(PRESENT);
            bytes(out, op.letter());
            some_long(out, origin.now_us.div_euclid(1000));
        }
        Format::Debezium => {
            for cells in [before, after] {
                match cells {
                    None => out.push(NULL),
                    Some(cells) => {
                        out.push(PRESENT);
                        row(out, table, cells)?;
                    }
                }
            }
            let [start, database, name] = &prepared.source;
            out.extend_from_slice(start);
            long(out, origin.commit_us.div_euclid(1000));
            out.push(0); // in this union the text comes first
            bytes(out, if op == Op::Read { b"incremental" } else { b"false" });
            out.extend_from_slice(database);
            out.push(PRESENT);
            let sequence = counted(out, |out, start| {
                out.extend_from_slice(b"[\"");
                text::int(out, origin.previous_commit.0);
                out.extend_from_slice(b"\",\"");
                text::int(out, origin.lsn.0);
                out.extend_from_slice(b"\"]");
                Ok::<_, std::convert::Infallible>(out.len() - start)
            });
            let Ok(()) = sequence;
            some_long(out, origin.commit_us);
            some_long(out, origin.commit_us.saturating_mul(1000));
            out.extend_from_slice(name);
            match origin.xid {
                Some(xid) => some_long(out, xid.into()),
                None => out.push(NULL),
            }
            some_long(out, origin.lsn.0.cast_signed());
            // xmin, origin, origin_lsn, and then the envelope's transaction
            out.extend_from_slice(&[NULL; 4]);
            bytes(out, op.letter());
            some_long(out, origin.now_us.div_euclid(1000));
            some_long(out, origin.now_us);
            some_long(out, origin.now_us.saturating_mul(1000));
        }
    }
    Ok(())
}

// ---- schemas

fn meaning(base: &str, name: &str) -> Value {
    json!({"type": base, "connect.version": 1, "connect.name": name})
}

fn logical(base: &str, name: &str, logical: &str) -> Value {
    json!({"type": base, "connect.version": 1, "connect.name": name, "logicalType": logical})
}

fn decimal(precision: i32, scale: i32, declared: bool) -> Value {
    let mut parameters = json!({"scale": scale.to_string()});
    if declared {
        parameters = json!({"scale": scale.to_string(), "connect.decimal.precision": precision.to_string()});
    }
    json!({"type": "bytes", "scale": scale, "precision": precision, "connect.version": 1, "logicalType": "decimal",
           "connect.parameters": parameters, "connect.name": "org.apache.kafka.connect.data.Decimal"})
}

fn optional(name: &str, of: impl Into<Value>) -> Value {
    json!({"name": name, "type": ["null", of.into()], "default": null})
}

fn point_schema() -> Value {
    json!({"type": "record", "name": "Point", "namespace": "io.debezium.data.geometry", "connect.version": 1,
           "connect.doc": "Geometry (POINT)", "connect.name": "io.debezium.data.geometry.Point",
           "fields": [{"name": "x", "type": "double"}, {"name": "y", "type": "double"}, optional("wkb", "bytes"), optional("srid", "int")]})
}

/// The schema of a column's values.
#[must_use]
pub fn column_type(oid: u32, modifier: i32, catalog: &Catalog, options: TypeOptions) -> Value {
    let Some((t, modifier)) = types::find(oid, modifier, catalog) else { return "string".into() };
    if let Some((element, _)) = t.element {
        return json!({"type": "array", "items": ["null", column_type(element, modifier, catalog, options)]});
    }
    let connect = options.times == Times::Connect;
    match types::resolve(oid, modifier, catalog, options) {
        Kind::Bool | Kind::Bit => "boolean".into(),
        Kind::Int => match t.name.as_str() {
            "int2" => json!({"type": "int", "connect.type": "int16"}),
            "int4" => "int".into(),
            _ => "long".into(),
        },
        Kind::Real => "float".into(),
        Kind::Float | Kind::DecimalDouble => "double".into(),
        Kind::DecimalPrecise(Some(scale)) => {
            decimal(types::precision_and_scale(modifier).map_or(64, |(p, _)| p), scale, true)
        }
        Kind::DecimalPrecise(None) => json!({
            "type": "record", "name": "VariableScaleDecimal", "namespace": "io.debezium.data", "connect.version": 1,
            "connect.doc": "Variable scaled decimal", "connect.name": "io.debezium.data.VariableScaleDecimal",
            "fields": [{"name": "scale", "type": "int"}, {"name": "value", "type": "bytes"}]}),
        Kind::Money(inner) => match *inner {
            Kind::DecimalPrecise(_) => decimal(64, 2, false),
            Kind::DecimalDouble => "double".into(),
            _ => "string".into(),
        },
        Kind::Date if connect => logical("int", "org.apache.kafka.connect.data.Date", "date"),
        Kind::Date => meaning("int", "io.debezium.time.Date"),
        Kind::TimeMs if connect => logical("int", "org.apache.kafka.connect.data.Time", "time-millis"),
        Kind::TimeMs => meaning("int", "io.debezium.time.Time"),
        Kind::TimeUs => meaning("long", "io.debezium.time.MicroTime"),
        Kind::TimestampMs if connect => {
            logical("long", "org.apache.kafka.connect.data.Timestamp", "timestamp-millis")
        }
        Kind::TimestampMs => meaning("long", "io.debezium.time.Timestamp"),
        Kind::TimestampUs => meaning("long", "io.debezium.time.MicroTimestamp"),
        Kind::TimeTz => meaning("string", "io.debezium.time.ZonedTime"),
        Kind::TimestampTz(_) => meaning("string", "io.debezium.time.ZonedTimestamp"),
        Kind::IntervalUs => meaning("long", "io.debezium.time.MicroDuration"),
        Kind::IntervalText => meaning("string", "io.debezium.time.Interval"),
        Kind::Bytes => "bytes".into(),
        Kind::Bits => {
            let length = if modifier < 0 { i32::MAX } else { modifier };
            json!({"type": "bytes", "connect.version": 1, "connect.name": "io.debezium.data.Bits",
                   "connect.parameters": {"length": length.to_string()}})
        }
        Kind::Hstore => meaning("string", "io.debezium.data.Json"),
        Kind::Point => point_schema(),
        Kind::Box | Kind::Polygon => json!({
            "type": "record", "name": "Geometry", "namespace": "io.debezium.data.geometry", "connect.version": 2,
            "connect.doc": "Geometry", "connect.name": "io.debezium.data.geometry.Geometry",
            "fields": [{"name": "wkb", "type": "bytes"}, optional("srid", "int"),
                       optional("extensions", json!({"type": "map", "values": "string"}))]}),
        Kind::Circle => json!({
            "type": "record", "name": "Circle", "namespace": "io.debezium.data.geometry", "connect.version": 1,
            "connect.doc": "Geometry (CIRCLE)", "connect.name": "io.debezium.data.geometry.Circle",
            "fields": [{"name": "center", "type": point_schema()}, {"name": "radius", "type": "double"}]}),
        Kind::Base64 | Kind::Hex | Kind::DecimalString | Kind::Array(..) => "string".into(),
        Kind::Uuid => meaning("string", "io.debezium.data.Uuid"),
        Kind::Text if !t.labels.is_empty() => json!({
            "type": "string", "connect.version": 1, "connect.name": "io.debezium.data.Enum",
            "connect.parameters": {"allowed": t.labels.join(",")}}),
        Kind::Text => match (t.schema.as_str(), t.name.as_str()) {
            ("pg_catalog", "json" | "jsonb") => meaning("string", "io.debezium.data.Json"),
            ("pg_catalog", "xml") => meaning("string", "io.debezium.data.Xml"),
            ("pg_catalog", "tsvector") => meaning("string", "io.debezium.data.Tsvector"),
            (_, "ltree") => meaning("string", "io.debezium.data.Ltree"),
            _ => "string".into(),
        },
    }
}

/// Avro names have only `A-Z a-z 0-9 _` and do not start with a digit.
fn valid_name(name: &str) -> String {
    let mut out: String =
        name.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).collect();
    if out.is_empty() || out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

/// Avro wants a named type written out where it comes first, and only its name after that.
fn once(schema: &mut Value, inside: &str, seen: &mut HashSet<String>) {
    match schema {
        Value::Array(all) => all.iter_mut().for_each(|s| once(s, inside, seen)),
        Value::Object(map) => {
            let text = |key: &str| map.get(key).and_then(Value::as_str).map(str::to_owned);
            if let (Some("record"), Some(name)) = (text("type").as_deref(), text("name")) {
                let space = text("namespace").unwrap_or_else(|| inside.to_owned());
                let full = format!("{space}.{name}");
                if !seen.insert(full.clone()) {
                    *schema = if space == inside { name.into() } else { full.into() };
                    return;
                }
                if space == inside {
                    map.remove("namespace");
                }
                for field in map.get_mut("fields").and_then(Value::as_array_mut).into_iter().flatten() {
                    if let Some(t) = field.get_mut("type") {
                        once(t, &space, seen);
                    }
                }
            } else if let Some(items) = map.get_mut("items") {
                once(items, inside, seen);
            }
        }
        _ => {}
    }
}

/// The schemas of a table's keys (if it has any) and values. `types` has one entry per column.
pub fn schemas(
    table: &Table,
    types: &[Value],
    prefix: &str,
    format: Format,
) -> Result<(Option<String>, String), String> {
    let space = format!("{prefix}.{}.{}", table.schema, table.name)
        .split('.')
        .map(valid_name)
        .collect::<Vec<_>>()
        .join(".");
    let mut names = HashSet::new();
    let mut fields = Vec::new();
    for (column, of) in table.columns.iter().zip(types) {
        let name = valid_name(&column.name);
        if !names.insert(name.clone()) {
            return Err(format!(
                "{}.{} has two columns that are both named {name:?} in Avro; rename one, or leave one out of the publication",
                table.schema, table.name
            ));
        }
        fields.push(if column.key.is_some() {
            json!({"name": name, "type": of})
        } else {
            optional(&name, of.clone())
        });
    }
    let whole = |mut schema: Value| {
        once(&mut schema, "", &mut HashSet::new());
        schema.to_string()
    };
    let key = table.has_key().then(|| {
        let of = |(i, c): (usize, &Column)| json!({"name": valid_name(&c.name), "type": types.get(i)});
        whole(json!({"type": "record", "name": "Key", "namespace": space, "connect.name": format!("{space}.Key"),
                     "fields": table.key_columns().map(of).collect::<Vec<_>>()}))
    });
    if format == Format::Flat {
        fields.extend([
            optional("__deleted", "string"),
            optional("__op", "string"),
            optional("__ts_ms", "long"),
        ]);
    }
    let row = json!({"type": "record", "name": "Value", "namespace": space, "fields": fields,
                     "connect.name": format!("{space}.Value")});
    if format == Format::Flat {
        return Ok((key, whole(row)));
    }
    let string = |name: &str| json!({"name": name, "type": "string"});
    let source = json!({
        "type": "record", "name": "Source", "namespace": "io.debezium.connector.postgresql",
        "connect.version": 1, "connect.name": "io.debezium.connector.postgresql.Source",
        "fields": [
            string("version"), string("connector"), string("name"), {"name": "ts_ms", "type": "long"},
            {"name": "snapshot", "default": "false", "type": [{
                "type": "string", "connect.version": 1, "connect.default": "false", "connect.name": "io.debezium.data.Enum",
                "connect.parameters": {"allowed": "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental"}
            }, "null"]},
            string("db"), optional("sequence", "string"), optional("ts_us", "long"), optional("ts_ns", "long"),
            string("schema"), string("table"), optional("txId", "long"), optional("lsn", "long"),
            optional("xmin", "long"), optional("origin", "string"), optional("origin_lsn", "long")]});
    let transaction = json!({
        "type": "record", "name": "block", "namespace": "event", "connect.version": 1, "connect.name": "event.block",
        "fields": [string("id"), {"name": "total_order", "type": "long"}, {"name": "data_collection_order", "type": "long"}]});
    let envelope = json!({
        "type": "record", "name": "Envelope", "namespace": space, "connect.version": 2,
        "connect.name": format!("{space}.Envelope"),
        "fields": [optional("before", row.clone()), optional("after", row), {"name": "source", "type": source},
                   optional("transaction", transaction), string("op"),
                   optional("ts_ms", "long"), optional("ts_us", "long"), optional("ts_ns", "long")]});
    Ok((key, whole(envelope)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Lsn;
    use crate::types::{Decimals, PgType};
    use apache_avro::types::Value as Read;
    use proptest::prelude::*;

    const ORIGIN: Origin =
        Origin { lsn: Lsn(7), previous_commit: Lsn(5), xid: Some(3), commit_us: 1_500, now_us: 2_500_000 };

    fn catalog() -> Catalog {
        let t = |name: &str, element| PgType {
            name: name.into(),
            schema: "pg_catalog".into(),
            base: None,
            element,
            labels: vec![],
        };
        Catalog::from([
            (20, t("int8", None)),
            (25, t("text", None)),
            (17, t("bytea", None)),
            (701, t("float8", None)),
            (1700, t("numeric", None)),
            (600, t("point", None)),
            (718, t("circle", None)),
            (604, t("polygon", None)),
            (1016, t("_int8", Some((20, b',')))),
            (1231, t("_numeric", Some((1700, b',')))),
            (1022, t("_float8", Some((701, b',')))),
        ])
    }

    type Fields = Vec<(String, Read)>;

    /// Builds a table, writes one message, and reads it back with the Avro project's own library.
    fn read_back(
        format: Format,
        columns: &[(&str, u32)],
        op: Op,
        before: Option<&[Cell<'_>]>,
        after: Option<&[Cell<'_>]>,
    ) -> Result<(Fields, Fields), String> {
        let (catalog, options) =
            (catalog(), TypeOptions { decimals: Decimals::Precise, ..TypeOptions::default() });
        let of = |(i, (name, oid)): (usize, &(&str, u32))| {
            Column::new(name, types::resolve(*oid, -1, &catalog, options), (i == 0).then_some(1))
        };
        let table = Table::new("public", "9 t.x", "shop", "db", columns.iter().enumerate().map(of).collect());
        let types: Vec<_> = columns.iter().map(|(_, oid)| column_type(*oid, -1, &catalog, options)).collect();
        let (key, value) = schemas(&table, &types, "shop", format)?;
        let table = {
            let prepared = Prepared::new(&table, "shop", "db", Some(258), 7);
            table.with_avro(prepared)
        };
        let read = |schema: &str, bytes: &[u8]| {
            let schema = apache_avro::Schema::parse_str(schema).unwrap();
            let mut rest = &bytes[5..];
            let value = apache_avro::reader::datum::GenericDatumReader::builder(&schema)
                .build()
                .unwrap()
                .read_value(&mut rest)
                .unwrap();
            assert!(rest.is_empty(), "bytes left over");
            let Read::Record(fields) = value else { panic!("not a record") };
            fields
        };
        let mut out = Vec::new();
        assert!(event::key(&mut out, &table, after.or(before).unwrap()).map_err(|e| e.to_string())?);
        assert_eq!(out[..5], [0, 0, 0, 1, 2]);
        let key = read(&key.unwrap(), &out);
        event::message(&mut out, format, &table, op, before, after, &ORIGIN).map_err(|e| e.to_string())?;
        assert_eq!(out[..5], [0, 0, 0, 0, 7]);
        Ok((key, read(&value, &out)))
    }

    fn inner(value: &Read) -> &Read {
        if let Read::Union(_, v) = value { v } else { value }
    }

    #[test]
    fn whole_numbers() {
        for (n, want) in
            [(0, vec![0]), (-1, vec![1]), (63, vec![126]), (64, vec![128, 1]), (-65, vec![129, 1])]
        {
            let mut out = Vec::new();
            long(&mut out, n);
            assert_eq!(out, want, "{n}");
        }
        let mut out = Vec::new();
        long(&mut out, i64::MIN);
        assert_eq!(out.len(), 10);
    }

    /// Two columns of each named type: the second may only refer to the first.
    const MANY: &[(&str, u32)] = &[
        ("id", 20),
        ("a b", 1700),
        ("c", 1700),
        ("d", 1231),
        ("e", 718),
        ("f", 600),
        ("g", 604),
        ("h", 604),
        ("i", 1016),
        ("j", 1022),
    ];

    #[test]
    fn debezium_shape() {
        let row = [
            Cell::Text(b"1"),
            Cell::Text(b"-1.50"),
            Cell::Text(b"NaN"),
            Cell::Text(b"{1.5,NULL,NaN}"),
            Cell::Text(b"<(1,2),3>"),
            Cell::Text(b"(1.5,2)"),
            Cell::Text(b"((0,0),(1,1))"),
            Cell::Null,
            Cell::Text(b"{{1,2},{3,4}}"),
            Cell::Text(b"{}"),
        ];
        let (key, value) = read_back(Format::Debezium, MANY, Op::Create, None, Some(&row)).unwrap();
        assert_eq!(key, [("id".to_owned(), Read::Long(1))]);
        assert_eq!(*inner(&value[0].1), Read::Null);
        let Read::Record(after) = inner(&value[1].1) else { panic!() };
        assert_eq!(after[1].0, "a_b");
        assert_eq!(
            *inner(&after[1].1),
            Read::Record(vec![("scale".into(), Read::Int(1)), ("value".into(), Read::Bytes(vec![0xf1]))])
        );
        assert_eq!(*inner(&after[2].1), Read::Null, "NaN has no place in this type");
        let Read::Array(items) = inner(&after[8].1) else { panic!() };
        assert_eq!(
            items.iter().map(inner).collect::<Vec<_>>(),
            [1, 2, 3, 4].map(Read::Long).iter().collect::<Vec<_>>()
        );
        assert_eq!(*inner(&after[9].1), Read::Array(vec![]));
        let Read::Record(source) = &value[2].1 else { panic!() };
        assert_eq!(source[4], ("snapshot".into(), Read::Union(0, Box::new(Read::String("false".into())))));
        assert_eq!(*inner(&source[6].1), Read::String("[\"5\",\"7\"]".into()));
        assert_eq!(value[4], ("op".into(), Read::String("c".into())));
        assert_eq!(*inner(&value[5].1), Read::Long(2500));
    }

    #[test]
    fn deletes_and_unchanged_values() {
        let before = [Cell::Text(b"1"), Cell::Null, Cell::Unchanged, Cell::Unchanged];
        let columns = [("id", 20), ("a", 25), ("b", 1016), ("c", 1022)];
        let (_, value) = read_back(Format::Flat, &columns, Op::Delete, Some(&before), None).unwrap();
        assert_eq!(*inner(&value[1].1), Read::Null);
        let Read::Array(items) = inner(&value[2].1) else { panic!() };
        assert_eq!((items.len(), inner(&items[0])), (28, &Read::Long(95)));
        assert_eq!(*inner(&value[3].1), Read::Null, "no placeholder fits an array of floats");
        assert_eq!(*inner(&value[4].1), Read::String("true".into()));
        assert_eq!(*inner(&value[5].1), Read::String("d".into()));
    }

    #[test]
    fn refuses_what_would_be_wrong() {
        let row = [Cell::Null, Cell::Null];
        let e = read_back(Format::Flat, &[("id", 20), ("a", 25)], Op::Create, None, Some(&row)).unwrap_err();
        assert!(e.contains("column id"), "{e}");
        let e =
            read_back(Format::Flat, &[("a b", 20), ("a_b", 25)], Op::Create, None, Some(&row)).unwrap_err();
        assert!(e.contains("two columns"), "{e}");
    }

    proptest! {
        #[test]
        fn any_row_reads_back(
            id in any::<i64>(), text in proptest::option::of(any::<String>()), bytes in proptest::collection::vec(any::<u8>(), 0..300),
            float in any::<f64>(), numbers in proptest::collection::vec(proptest::option::of(any::<i64>()), 0..200),
        ) {
            let hex = bytes.iter().fold("\\x".to_owned(), |s, b| format!("{s}{b:02x}"));
            let (id_text, float_text) = (id.to_string(), format!("{float:?}"));
            let list = numbers.iter().map(|n| n.map_or("NULL".into(), |n| n.to_string())).collect::<Vec<_>>().join(",");
            let list = format!("{{{list}}}");
            let row = [
                Cell::Text(id_text.as_bytes()), text.as_ref().map_or(Cell::Null, |t| Cell::Text(t.as_bytes())),
                Cell::Text(hex.as_bytes()), Cell::Text(float_text.as_bytes()), Cell::Text(list.as_bytes()),
            ];
            let columns = [("id", 20), ("t", 25), ("b", 17), ("f", 701), ("n", 1016)];
            let (key, value) = read_back(Format::Flat, &columns, Op::Read, None, Some(&row)).unwrap();
            prop_assert_eq!(&key[0].1, &Read::Long(id));
            prop_assert_eq!(inner(&value[1].1), &text.map_or(Read::Null, Read::String));
            prop_assert_eq!(inner(&value[2].1), &Read::Bytes(bytes));
            prop_assert_eq!(inner(&value[3].1), &Read::Double(float));
            let Read::Array(items) = inner(&value[4].1) else { panic!() };
            prop_assert_eq!(items.iter().map(inner).cloned().collect::<Vec<_>>(), numbers.iter().map(|n| n.map_or(Read::Null, Read::Long)).collect::<Vec<_>>());
        }
    }
}
