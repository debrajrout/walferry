//! What walferry remembers between runs.

use std::collections::BTreeMap;

use anyhow::{Context as _, Result, ensure};
use serde::{Deserialize, Serialize};

use crate::event::Lsn;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub version: u32,
    pub system_id: String,
    pub slot: String,
    /// The server's timeline: a number that Postgres raises at every failover. Unknown in older saves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeline: Option<u32>,
    /// Every transaction that ends at or before this position is in Kafka.
    #[serde(with = "lsn_text")]
    pub lsn: Lsn,
    pub tables: BTreeMap<String, Copy>,
}

/// How far the copy of a table's existing rows is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Copy {
    Copying {
        /// The primary key of the last copied row.
        after: Option<Vec<String>>,
        rows: u64,
    },
    Done {
        rows: u64,
    },
}

impl Copy {
    pub const START: Self = Self::Copying { after: None, rows: 0 };
}

impl State {
    pub const VERSION: u32 = 1;

    pub fn read(bytes: &[u8]) -> Result<Self> {
        let state: Self = serde_json::from_slice(bytes).context("the saved progress is not readable")?;
        ensure!(
            state.version == Self::VERSION,
            "the saved progress has version {}, this walferry reads {}",
            state.version,
            Self::VERSION
        );
        Ok(state)
    }

    pub fn write(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
}

mod lsn_text {
    use super::Lsn;
    use serde::{Deserialize as _, Deserializer, Serializer, de::Error as _};

    pub fn serialize<S: Serializer>(lsn: &Lsn, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(lsn)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Lsn, D::Error> {
        String::deserialize(d)?.parse().map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_back() {
        let state = State {
            version: 1,
            system_id: "7".into(),
            slot: "s".into(),
            timeline: Some(3),
            lsn: Lsn(0x16_B374_D848),
            tables: [("public.a".into(), Copy::START), ("public.b".into(), Copy::Done { rows: 3 })].into(),
        };
        let bytes = state.write().unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("16/B374D848"));
        assert_eq!(State::read(&bytes).unwrap(), state);
        assert!(State::read(&bytes[1..]).is_err());
        let older = String::from_utf8(bytes.clone()).unwrap().replace("\"timeline\":3,", "");
        assert_eq!(State::read(older.as_bytes()).unwrap().timeline, None);
        let newer = String::from_utf8(bytes).unwrap().replace("\"version\":1", "\"version\":2");
        assert!(State::read(newer.as_bytes()).unwrap_err().to_string().contains("version 2"));
    }
}
