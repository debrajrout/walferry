//! Everything walferry asks Postgres over a normal connection.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow, ensure};
use pgwire_replication::{ReplicationConfig, TlsConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_postgres::Client;

use crate::config::{Postgres, Tls};
use crate::event::Lsn;
use crate::types::{Catalog, PgType};

/// The stream and the backfill must print values the same way, so both connections pin every
/// setting that changes how a value looks.
const SESSION: &str = "-c datestyle=ISO -c timezone=UTC -c intervalstyle=iso_8601 -c extra_float_digits=1 \
     -c bytea_output=hex -c client_encoding=UTF8 -c lc_monetary=C -c search_path=pg_catalog \
     -c statement_timeout=0 -c idle_in_transaction_session_timeout=0";

#[must_use]
pub fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Works with any setting of `standard_conforming_strings`.
#[must_use]
pub fn literal(text: &str) -> String {
    let quoted = text.replace('\'', "''");
    if quoted.contains('\\') {
        format!(" E'{}'", quoted.replace('\\', "\\\\"))
    } else {
        format!("'{quoted}'")
    }
}

/// `tls = "require"`: encrypts, but accepts any certificate, as `sslmode=require` does.
#[derive(Debug)]
struct AcceptAny(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAny {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[expect(deprecated, reason = "the replication library uses ring too; one provider for both")]
fn rustls_config(cfg: &Postgres) -> Result<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?;
    if cfg.tls != Tls::VerifyFull {
        return Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAny(provider)))
            .with_no_client_auth());
    }
    let mut roots = rustls::RootCertStore::empty();
    if let Some(path) = &cfg.ca_file {
        let certificates =
            CertificateDer::pem_file_iter(path).map_err(|e| anyhow!("reading {}: {e}", path.display()))?;
        for cert in certificates {
            roots.add(cert.map_err(|e| anyhow!("reading {}: {e}", path.display()))?)?;
        }
        ensure!(!roots.is_empty(), "{} holds no certificate", path.display());
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

pub async fn connect(cfg: &Postgres) -> Result<Client> {
    let mut pg = tokio_postgres::Config::new();
    pg.host(&cfg.host)
        .port(cfg.port)
        .dbname(&cfg.database)
        .user(&cfg.user)
        .password(cfg.password()?)
        .application_name("walferry")
        .options(SESSION)
        .connect_timeout(Duration::from_secs(15))
        .keepalives_idle(Duration::from_secs(30))
        .ssl_mode(if cfg.tls == Tls::Disable {
            tokio_postgres::config::SslMode::Disable
        } else {
            tokio_postgres::config::SslMode::Require
        });
    let tls = tokio_postgres_rustls::MakeRustlsConnect::new(rustls_config(cfg)?);
    let (client, connection) = pg.connect(tls).await.with_context(|| format!("connecting to {cfg:?}"))?;
    // It ends when the client is dropped; the client's next query reports any failure.
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::debug!(error = %e, "the control connection ended");
        }
    });
    Ok(client)
}

pub fn replication_config(
    cfg: &Postgres,
    slot: &str,
    publication: &str,
    start: Lsn,
) -> Result<ReplicationConfig> {
    let tls = match cfg.tls {
        Tls::Disable => TlsConfig::disabled(),
        Tls::Require => TlsConfig::require(),
        Tls::VerifyFull => TlsConfig::verify_full(cfg.ca_file.clone()),
    };
    Ok(ReplicationConfig::new(&cfg.host, &cfg.user, cfg.password()?, &cfg.database, slot, publication)
        .with_port(cfg.port)
        .with_tls(tls)
        .with_start_lsn(pgwire_replication::Lsn::from_u64(start.0))
        .with_status_interval(Duration::from_secs(1))
        // The queue counts messages, not bytes, so it stays short: rows can be megabytes each.
        .with_buffer_size(256)
        .with_options(SESSION)
        .with_application_name("walferry"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Server {
    /// Stays the same for the life of a database cluster, also after a failover to a replica.
    pub system_id: String,
    pub wal_end: Lsn,
}

pub async fn server(client: &Client) -> Result<Server> {
    let row = client
        .query_one(
            "select system_identifier::text, current_setting('server_version_num')::int, current_setting('wal_level'),
                    pg_is_in_recovery(),
                    (case when pg_is_in_recovery() then pg_last_wal_replay_lsn() else pg_current_wal_flush_lsn() end)::text
             from pg_control_system()",
            &[],
        )
        .await?;
    let (version, level): (i32, String) = (row.get(1), row.get(2));
    ensure!(version >= 150_000, "Postgres 15 or newer is needed; this is {version}");
    ensure!(level == "logical", "Postgres must run with wal_level = logical; it is {level:?}");
    ensure!(!row.get::<_, bool>(3), "this server is a read replica; connect to the primary");
    Ok(Server {
        system_id: row.get(0),
        wal_end: row.get::<_, String>(4).parse().map_err(|e: String| anyhow!(e))?,
    })
}

/// Makes sure only one walferry runs this pipeline. Held until the connection closes.
pub async fn lock(client: &Client, slot: &str) -> Result<bool> {
    let row = client
        .query_one("select pg_try_advisory_lock(hashtextextended('walferry:' || $1::text, 0))", &[&slot])
        .await?;
    Ok(row.get(0))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slot {
    pub confirmed: Lsn,
    /// Why Postgres no longer keeps the changes for this slot, if so.
    pub lost: Option<String>,
}

pub async fn slot(client: &Client, name: &str) -> Result<Option<Slot>> {
    let sql = "select confirmed_flush_lsn::text, wal_status, plugin, database = current_database() from pg_replication_slots
               where slot_name = $1";
    let Some(row) = client.query_opt(sql, &[&name]).await? else { return Ok(None) };
    let (confirmed, status, plugin): (Option<String>, Option<String>, Option<String>) =
        (row.get(0), row.get(1), row.get(2));
    ensure!(plugin.as_deref() == Some("pgoutput"), "slot {name} uses the plugin {plugin:?}, not pgoutput");
    ensure!(row.get::<_, Option<bool>>(3) == Some(true), "slot {name} belongs to another database");
    let lost = status.filter(|s| s == "lost");
    let confirmed = confirmed.unwrap_or_else(|| "0/0".into()).parse().map_err(|e: String| anyhow!(e))?;
    Ok(Some(Slot { confirmed, lost }))
}

pub async fn create_slot(client: &Client, name: &str) -> Result<Lsn> {
    let version: i32 =
        client.query_one("select current_setting('server_version_num')::int", &[]).await?.get(0);
    // From Postgres 17 on, a standby can keep a copy of a slot that allows it. Without standbys this changes nothing.
    let options = if version >= 170_000 { ", false, false, true" } else { "" };
    let sql = format!("select lsn::text from pg_create_logical_replication_slot($1, 'pgoutput'{options})");
    let row = client.query_one(&sql, &[&name]).await.with_context(|| format!("creating slot {name}"))?;
    row.get::<_, String>(0).parse().map_err(|e: String| anyhow!(e))
}

/// Where a server left an older timeline, from the history file of its own timeline.
/// Each line is `timeline <tab> position <tab> reason`. `None` if it never was on that timeline.
#[must_use]
pub fn left_timeline(history: &str, timeline: u32) -> Option<Lsn> {
    history.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        (parts.next()?.parse::<u32>().ok()? == timeline).then(|| parts.next()?.parse().ok()).flatten()
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    /// The columns the publication sends.
    pub columns: Vec<String>,
    /// The publication's `WHERE`, if any.
    pub filter: Option<String>,
    pub has_primary_key: bool,
    pub replica_identity: String,
}

impl Published {
    #[must_use]
    pub fn full_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }

    #[must_use]
    pub fn sql_name(&self) -> String {
        format!("{}.{}", ident(&self.schema), ident(&self.name))
    }
}

/// The tables of a publication, or `None` if there is no such publication.
pub async fn published(client: &Client, publication: &str) -> Result<Option<Vec<Published>>> {
    if client.query_opt("select 1 from pg_publication where pubname = $1", &[&publication]).await?.is_none() {
        return Ok(None);
    }
    let rows = client
        .query(
            "select c.oid, t.schemaname::text, t.tablename::text, t.attnames::text[], t.rowfilter,
                    exists (select from pg_index i where i.indrelid = c.oid and i.indisprimary), c.relreplident::text
             from pg_publication_tables t
             join pg_namespace n on n.nspname = t.schemaname
             join pg_class c on c.relnamespace = n.oid and c.relname = t.tablename
             where t.pubname = $1 order by 2, 3",
            &[&publication],
        )
        .await?;
    Ok(Some(
        rows.iter()
            .map(|r| Published {
                oid: r.get(0),
                schema: r.get(1),
                name: r.get(2),
                columns: r.get(3),
                filter: r.get(4),
                has_primary_key: r.get(5),
                replica_identity: r.get(6),
            })
            .collect(),
    ))
}

pub async fn create_publication(client: &Client, name: &str, tables: &[String]) -> Result<()> {
    let list: Vec<_> = tables
        .iter()
        .filter_map(|t| t.split_once('.'))
        .map(|(schema, table)| format!("{}.{}", ident(schema), ident(table)))
        .collect();
    let sql = format!(
        "create publication {} for table {} with (publish_via_partition_root = true)",
        ident(name),
        list.join(", ")
    );
    client.batch_execute(&sql).await.with_context(|| format!("running: {sql}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableColumn {
    pub name: String,
    pub type_oid: u32,
    pub type_modifier: i32,
    /// Such as `numeric(12,2)`, for casts.
    pub type_name: String,
    /// The place in the key, starting at 1: the replica identity index if one was chosen, else the
    /// primary key. Deletes carry only these columns.
    pub key_position: Option<i32>,
}

pub async fn columns(client: &Client, table: u32) -> Result<Vec<TableColumn>> {
    let rows = client
        .query(
            "select a.attname::text, a.atttypid, a.atttypmod, format_type(a.atttypid, a.atttypmod),
                    k.place::int
             from pg_attribute a join pg_class c on c.oid = a.attrelid
             left join pg_index i on i.indrelid = c.oid and case c.relreplident when 'i' then i.indisreplident else i.indisprimary end
             left join lateral unnest(i.indkey::int2[]) with ordinality k (attnum, place)
                 on k.attnum = a.attnum and k.place <= i.indnkeyatts
             where a.attrelid = $1 and a.attnum > 0 and not a.attisdropped order by a.attnum",
            &[&table],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| TableColumn {
            name: r.get(0),
            type_oid: r.get(1),
            type_modifier: r.get(2),
            type_name: r.get(3),
            key_position: r.get(4),
        })
        .collect())
}

/// The names that these tables have now, quoted. Dropped tables are left out.
pub async fn names(client: &Client, tables: &[u32]) -> Result<HashMap<u32, String>> {
    let sql = "select c.oid, n.nspname::text, c.relname::text from pg_class c
               join pg_namespace n on n.oid = c.relnamespace where c.oid = any($1)";
    let rows = client.query(sql, &[&tables]).await?;
    Ok(rows
        .iter()
        .map(|r| (r.get(0), format!("{}.{}", ident(r.get::<_, &str>(1)), ident(r.get::<_, &str>(2)))))
        .collect())
}

/// Adds the types we have not seen yet, together with the types they are made of.
pub async fn load_types(
    client: &Client,
    catalog: &mut Catalog,
    oids: impl Iterator<Item = u32>,
) -> Result<()> {
    let missing: Vec<u32> =
        oids.filter(|o| !catalog.contains_key(o)).collect::<HashSet<_>>().into_iter().collect();
    if missing.is_empty() {
        return Ok(());
    }
    let rows = client
        .query(
            "with recursive t as (
                 select * from pg_type where oid = any($1)
                 union
                 select p.* from t join pg_type p
                     on p.oid = t.typbasetype or (t.typcategory = 'A' and p.oid = t.typelem)
             )
             select t.oid, t.typname::text, n.nspname::text, t.typbasetype, t.typtypmod,
                    case when t.typcategory = 'A' then t.typelem else 0 end,
                    ascii(coalesce((select e.typdelim from pg_type e where e.oid = t.typelem), ',')),
                    array(select enumlabel::text from pg_enum where enumtypid = t.oid order by enumsortorder)
             from t join pg_namespace n on n.oid = t.typnamespace",
            &[&missing],
        )
        .await?;
    for r in rows {
        let (base, element): (u32, u32) = (r.get(3), r.get(5));
        let delimiter = u8::try_from(r.get::<_, i32>(6)).unwrap_or(b',');
        catalog.insert(
            r.get(0),
            PgType {
                name: r.get(1),
                schema: r.get(2),
                base: (base != 0).then(|| (base, r.get(4))),
                element: (element != 0 && base == 0).then_some((element, delimiter)),
                labels: r.get(7),
            },
        );
    }
    Ok(())
}

/// Sessions that may still hold uncommitted changes to a table.
pub async fn writers(client: &Client, table: u32) -> Result<HashSet<String>> {
    let rows = client
        .query(
            "select distinct l.virtualtransaction::text from pg_locks l
             where l.locktype = 'relation' and l.granted and l.database = (select oid from pg_database where datname = current_database())
               and l.mode in ('RowExclusiveLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock')
               and (l.relation = $1 or l.relation in (select relid from pg_partition_tree($1::regclass)))",
            &[&table],
        )
        .await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// Which transactions a query could see.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Snapshot {
    next: u32,
    running: HashSet<u32>,
}

impl Snapshot {
    /// Reads `xmin:xmax:xid,xid`. The numbers have 64 bits, but the change stream gives 32, so
    /// only the low half is kept.
    pub fn parse(text: &str) -> Option<Self> {
        let low = |s: &str| s.parse::<u64>().ok().and_then(|n| u32::try_from(n & 0xffff_ffff).ok());
        let mut parts = text.split(':');
        parts.next()?;
        let next = low(parts.next()?)?;
        let running = parts.next()?.split(',').filter(|s| !s.is_empty()).map(low).collect::<Option<_>>()?;
        Some(Self { next, running })
    }

    #[must_use]
    pub fn sees(&self, xid: u32) -> bool {
        // The numbers wrap around, so "later" is a signed distance.
        let later = xid.wrapping_sub(self.next).cast_signed() >= 0;
        !later && !self.running.contains(&xid)
    }
}

/// Transactions that are written to the log but still wait for a replica, so nobody sees them yet.
pub async fn waiting_for_replica(client: &Client) -> Result<Vec<u32>> {
    let sql = "select backend_xid::text::bigint from pg_stat_activity where wait_event = 'SyncRep' and backend_xid is not null";
    let rows = client.query(sql, &[]).await?;
    Ok(rows.iter().filter_map(|r| u32::try_from(r.get::<_, i64>(0)).ok()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoting() {
        assert_eq!(ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(literal("it's"), "'it''s'");
        assert_eq!(literal("a\\'b"), " E'a\\\\''b'");
    }

    #[test]
    fn timelines() {
        let history = "1\t0/3000148\tno recovery target specified\n\n2\t16/B374D848\tbefore 2026\n";
        assert_eq!(left_timeline(history, 1), Some(Lsn(0x300_0148)));
        assert_eq!(left_timeline(history, 2), Some(Lsn(0x16_B374_D848)));
        assert_eq!(left_timeline(history, 3), None);
        assert_eq!(left_timeline("", 1), None);
    }

    #[test]
    fn snapshots() {
        let s = Snapshot::parse("10:20:12,15").unwrap();
        let seen: Vec<_> = (9..22).filter(|x| s.sees(*x)).collect();
        assert_eq!(seen, [9, 10, 11, 13, 14, 16, 17, 18, 19]);
        assert!(Snapshot::parse("10:10:").unwrap().sees(9));
        assert!(Snapshot::parse("10:20").is_none());
        // After four billion transactions the numbers start again.
        let wrapped = Snapshot::parse("4294967290:4294967300:4294967295").unwrap();
        assert!(
            wrapped.sees(4_294_967_294)
                && !wrapped.sees(4_294_967_295)
                && wrapped.sees(3)
                && !wrapped.sees(4)
        );
    }
}
