//! Decoder for the `pgoutput` logical replication messages (protocol version 1).
//!
//! It borrows from the network buffer: decoding a row allocates nothing. Every read is
//! bounds-checked, so a damaged message is an error and can never panic.
//!
//! Format: <https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html>

use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("the message ended too early while reading {0}")]
    Short(&'static str),
    #[error("{0} bytes were left over after the message")]
    Trailing(usize),
    #[error("unknown message type {0:?}")]
    UnknownMessage(char),
    #[error("unknown value kind {0:?}")]
    UnknownCell(char),
    #[error("unexpected tuple marker {0:?}")]
    UnexpectedTuple(char),
    #[error("a name is not valid UTF-8")]
    Name,
    #[error("a length is negative")]
    NegativeLength,
}

type Result<T> = std::result::Result<T, DecodeError>;

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize, what: &'static str) -> Result<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n).ok_or(DecodeError::Short(what))?;
        self.0 = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self, what: &'static str) -> Result<[u8; N]> {
        let (head, tail) = self.0.split_first_chunk::<N>().ok_or(DecodeError::Short(what))?;
        self.0 = tail;
        Ok(*head)
    }

    fn u8(&mut self, what: &'static str) -> Result<u8> {
        Ok(u8::from_be_bytes(self.array(what)?))
    }

    fn u16(&mut self, what: &'static str) -> Result<u16> {
        Ok(u16::from_be_bytes(self.array(what)?))
    }

    fn u32(&mut self, what: &'static str) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array(what)?))
    }

    fn i32(&mut self, what: &'static str) -> Result<i32> {
        Ok(i32::from_be_bytes(self.array(what)?))
    }

    fn name(&mut self, what: &'static str) -> Result<&'a str> {
        let end = memchr::memchr(0, self.0).ok_or(DecodeError::Short(what))?;
        let bytes = self.take(end, what)?;
        self.u8(what)?;
        std::str::from_utf8(bytes).map_err(|_| DecodeError::Name)
    }

    fn tuple(&mut self) -> Result<Tuple<'a>> {
        let columns = self.u16("the column count")?;
        let start = self.0;
        for _ in 0..columns {
            self.cell()?;
        }
        let used = start.len() - self.0.len();
        Ok(Tuple { columns, data: start.get(..used).unwrap_or_default() })
    }

    fn cell(&mut self) -> Result<Cell<'a>> {
        match self.u8("a value kind")? {
            b'n' => Ok(Cell::Null),
            b'u' => Ok(Cell::Unchanged),
            b't' => {
                let len = self.i32("a value length")?;
                let len = usize::try_from(len).map_err(|_| DecodeError::NegativeLength)?;
                Ok(Cell::Text(self.take(len, "a value")?))
            }
            other => Err(DecodeError::UnknownCell(other.into())),
        }
    }

    fn finish(&self) -> Result<()> {
        if self.0.is_empty() { Ok(()) } else { Err(DecodeError::Trailing(self.0.len())) }
    }
}

/// One column value, in Postgres's text format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cell<'a> {
    Null,
    /// A large (TOASTed) value that the update did not touch. Postgres does not send it.
    Unchanged,
    Text(&'a [u8]),
}

/// A row. Its bytes were checked when it was decoded; values are read when needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tuple<'a> {
    columns: u16,
    data: &'a [u8],
}

impl<'a> Tuple<'a> {
    #[must_use]
    pub fn len(&self) -> usize {
        self.columns.into()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns == 0
    }

    pub fn cells(&self) -> impl Iterator<Item = Cell<'a>> + use<'a> {
        let mut reader = Reader(self.data);
        (0..self.columns).map_while(move |_| reader.cell().ok())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationColumn {
    /// Part of the replica identity (the primary key, unless the table says otherwise).
    pub identity: bool,
    pub name: String,
    pub type_oid: u32,
    pub type_modifier: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    /// `d` default, `n` nothing, `f` full row, `i` a chosen index.
    pub replica_identity: u8,
    pub columns: Vec<RelationColumn>,
}

/// The old row that comes with an update or a delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Old<'a> {
    /// Only the identity columns are filled in; the others are NULL in the message.
    Key(Tuple<'a>),
    /// The whole old row (`REPLICA IDENTITY FULL`).
    Full(Tuple<'a>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message<'a> {
    Relation(Relation),
    Insert {
        relation: u32,
        new: Tuple<'a>,
    },
    Update {
        relation: u32,
        old: Option<Old<'a>>,
        new: Tuple<'a>,
    },
    Delete {
        relation: u32,
        old: Old<'a>,
    },
    Truncate {
        relations: Vec<u32>,
    },
    /// `Type` and `Origin` messages, which carry nothing we need.
    Ignored,
}

pub fn decode(data: &[u8]) -> Result<Message<'_>> {
    let mut r = Reader(data);
    let message = match r.u8("the message type")? {
        b'I' => {
            let relation = r.u32("a table id")?;
            match r.u8("a tuple marker")? {
                b'N' => Message::Insert { relation, new: r.tuple()? },
                other => return Err(DecodeError::UnexpectedTuple(other.into())),
            }
        }
        b'U' => {
            let relation = r.u32("a table id")?;
            let mut marker = r.u8("a tuple marker")?;
            let old = match marker {
                b'K' => Some(Old::Key(r.tuple()?)),
                b'O' => Some(Old::Full(r.tuple()?)),
                _ => None,
            };
            if old.is_some() {
                marker = r.u8("a tuple marker")?;
            }
            if marker != b'N' {
                return Err(DecodeError::UnexpectedTuple(marker.into()));
            }
            Message::Update { relation, old, new: r.tuple()? }
        }
        b'D' => {
            let relation = r.u32("a table id")?;
            let old = match r.u8("a tuple marker")? {
                b'K' => Old::Key(r.tuple()?),
                b'O' => Old::Full(r.tuple()?),
                other => return Err(DecodeError::UnexpectedTuple(other.into())),
            };
            Message::Delete { relation, old }
        }
        b'R' => {
            let oid = r.u32("a table id")?;
            let schema = r.name("a schema name")?;
            // Postgres sends an empty name for pg_catalog.
            let schema = if schema.is_empty() { "pg_catalog" } else { schema }.to_owned();
            let name = r.name("a table name")?.to_owned();
            let replica_identity = r.u8("the replica identity")?;
            let count = r.u16("the column count")?;
            let mut columns = Vec::with_capacity(count.into());
            for _ in 0..count {
                columns.push(RelationColumn {
                    identity: r.u8("column flags")? & 1 == 1,
                    name: r.name("a column name")?.to_owned(),
                    type_oid: r.u32("a type id")?,
                    type_modifier: r.i32("a type modifier")?,
                });
            }
            Message::Relation(Relation { oid, schema, name, replica_identity, columns })
        }
        b'T' => {
            let count = r.u32("the table count")?;
            r.u8("truncate options")?;
            let mut relations = Vec::new();
            for _ in 0..count {
                relations.push(r.u32("a table id")?);
            }
            Message::Truncate { relations }
        }
        b'Y' | b'O' => return Ok(Message::Ignored),
        other => return Err(DecodeError::UnknownMessage(other.into())),
    };
    r.finish()?;
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn tuple(cells: &[Cell<'_>]) -> Vec<u8> {
        let mut out = u16::try_from(cells.len()).unwrap().to_be_bytes().to_vec();
        for cell in cells {
            match cell {
                Cell::Null => out.push(b'n'),
                Cell::Unchanged => out.push(b'u'),
                Cell::Text(t) => {
                    out.push(b't');
                    out.extend(i32::try_from(t.len()).unwrap().to_be_bytes());
                    out.extend(*t);
                }
            }
        }
        out
    }

    fn message(kind: u8, parts: &[(u8, &[Cell<'_>])]) -> Vec<u8> {
        let mut out = vec![kind, 0, 0, 0, 7];
        for (marker, cells) in parts {
            out.push(*marker);
            out.extend(tuple(cells));
        }
        out
    }

    #[test]
    fn insert_update_delete() {
        let new = [Cell::Text(b"1"), Cell::Null, Cell::Unchanged, Cell::Text(b"")];
        let key = [Cell::Text(b"9"), Cell::Null, Cell::Null, Cell::Null];

        let data = message(b'I', &[(b'N', &new)]);
        let Message::Insert { relation: 7, new: got } = decode(&data).unwrap() else { panic!() };
        assert_eq!(got.cells().collect::<Vec<_>>(), new);

        let data = message(b'U', &[(b'N', &new)]);
        assert!(matches!(decode(&data).unwrap(), Message::Update { old: None, .. }));

        let data = message(b'U', &[(b'K', &key), (b'N', &new)]);
        let Message::Update { old: Some(Old::Key(old)), new: got, .. } = decode(&data).unwrap() else {
            panic!()
        };
        assert_eq!(old.cells().collect::<Vec<_>>(), key);
        assert_eq!(got.cells().collect::<Vec<_>>(), new);

        let data = message(b'U', &[(b'O', &key), (b'N', &new)]);
        assert!(matches!(decode(&data).unwrap(), Message::Update { old: Some(Old::Full(_)), .. }));

        let data = message(b'D', &[(b'K', &key)]);
        assert!(matches!(decode(&data).unwrap(), Message::Delete { old: Old::Key(_), .. }));
    }

    #[test]
    fn relation() {
        let mut data = vec![b'R', 0, 0, 0, 7];
        data.extend(b"public\0orders\0d\0\x02");
        data.extend(b"\x01id\0\0\0\0\x14\xff\xff\xff\xff");
        data.extend(b"\0note\0\0\0\0\x19\0\0\0\x05");
        let Message::Relation(r) = decode(&data).unwrap() else { panic!() };
        assert_eq!((r.schema.as_str(), r.name.as_str(), r.replica_identity), ("public", "orders", b'd'));
        assert_eq!(r.columns.iter().map(|c| c.identity).collect::<Vec<_>>(), [true, false]);
        assert_eq!(r.columns[1].type_modifier, 5);
        assert_eq!(r.columns[0].type_modifier, -1);
    }

    #[test]
    fn damaged_messages_are_errors() {
        let good = message(b'U', &[(b'K', &[Cell::Text(b"abc")]), (b'N', &[Cell::Text(b"abc")])]);
        for end in 0..good.len() {
            assert!(decode(&good[..end]).is_err(), "cut at {end}");
        }
        let mut long = good;
        long.push(0);
        assert_eq!(decode(&long), Err(DecodeError::Trailing(1)));
        assert_eq!(decode(b"D\0\0\0\x07N"), Err(DecodeError::UnexpectedTuple('N')));
        assert_eq!(decode(b"I\0\0\0\x07N\0\x01t\xff\xff\xff\xff"), Err(DecodeError::NegativeLength));
        assert_eq!(decode(b"I\0\0\0\x07N\0\x01b\0\0\0\0"), Err(DecodeError::UnknownCell('b')));
        // A huge announced count must not reserve memory for it.
        assert!(decode(b"T\xff\xff\xff\xff\0").is_err());
    }

    proptest! {
        #[test]
        fn random_bytes_never_panic(data in proptest::collection::vec(any::<u8>(), 0..200)) {
            let _ = decode(&data);
        }

        #[test]
        fn any_row_survives(cells in proptest::collection::vec(proptest::option::of(proptest::collection::vec(any::<u8>(), 0..50)), 0..20)) {
            let cells: Vec<_> = cells.iter().map(|c| c.as_deref().map_or(Cell::Null, Cell::Text)).collect();
            let data = message(b'I', &[(b'N', &cells)]);
            let Message::Insert { new, .. } = decode(&data).unwrap() else { panic!() };
            prop_assert_eq!(new.cells().collect::<Vec<_>>(), cells);
        }
    }
}
