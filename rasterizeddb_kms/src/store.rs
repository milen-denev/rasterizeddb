//! The key store: a RasterizedDB enterprise server on a unix socket, reached
//! over the native protocol with a peer login (the kernel says who connects;
//! the socket's permissions say who may).
//!
//! What is kept where:
//!
//! - **Key material** in a vault (`kms_vault`, or the one a recovery made),
//!   one secret per software key version (`kms/<key>/<version>`), **sealed
//!   under the service's master key** before it is sent: the engine stores
//!   and returns ciphertext only. The vault seals it again under a data key
//!   of its own, wrapped by its KEY PROVIDER (the root key). Scheduling a
//!   key's destruction DELETEs its secrets (the vault's `RETAIN DELETED`
//!   holds the purge back as long as the service's waiting period),
//!   cancelling RECOVERs them, and destruction PURGEs them.
//! - **The service CA's private key** in the same vault (`ca/key`), sealed
//!   the same way.
//! - **The master key** in `kms_master`, wrapped by the `master_key` provider
//!   and (with an escrow) to the escrow's public key.
//! - **The metadata** in `kms_meta`: one document per version, the newest
//!   loaded, signed under the master key (see `state`).
//! - **The lease** in `kms_lease`: which node serves.
//! - **The audit** in the ledger table `kms_audit`: append-only under a
//!   retention lock and chained by the server, chained again by this service
//!   row to row (`prev_hash`, `hash`), and each row's hash signed with an
//!   HMAC under the master key (`mac`), so a row cannot be forged by anyone
//!   who can write the store.
//!
//! Every statement that carries a secret's (sealed) value is built here and
//! its errors are cut to their SQLSTATE before they go anywhere.

use std::collections::BTreeMap;
use std::time::Duration;

use rasterizeddb_client::{Client, Login, Options, Param};
use zeroize::Zeroizing;

use crate::crypto::{hex, sha256_hex, unhex};
use crate::state::Meta;

pub const VAULT: &str = "kms_vault";
pub const AUDIT: &str = "kms_audit";

pub struct Store {
    client: Client,
}

/// What a failed statement that carried a secret may say: its SQLSTATE.
fn cut(e: rasterizeddb_client::Error) -> String {
    match e {
        rasterizeddb_client::Error::Server(m) => {
            let code: String = m.chars().take(5).collect();
            if code.len() == 5 && code.bytes().all(|b| b.is_ascii_alphanumeric()) && m[5..].starts_with(':') {
                format!("the store refused it ({code})")
            } else {
                "the store refused it".to_string()
            }
        }
        e if e.is_transport() => "the store did not answer".to_string(),
        _ => "the store's answer could not be read".to_string(),
    }
}

fn err(e: rasterizeddb_client::Error) -> String {
    format!("the store: {e}")
}

/// `s` as a SQL string literal.
fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub fn secret_name(key: &str, version: u32) -> String {
    format!("kms/{key}/{version}")
}

/// One audit row as it is chained.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct AuditRow {
    pub seq: i64,
    pub at_us: i64,
    pub request_id: String,
    pub identity: String,
    pub credential: String,
    pub peer: String,
    pub key_id: String,
    pub key_version: i64,
    pub context: String,
    pub operation: String,
    pub outcome: String,
    pub detail: String,
    /// The metadata's epoch when the row was written.
    pub epoch: i64,
    pub prev_hash: String,
    pub hash: String,
    /// HMAC of `hash` under the master key's audit subkey.
    pub mac: String,
}

/// The most audit rows one read returns: the caller pages with the last
/// row's `seq`.
pub const AUDIT_PAGE: i64 = 2000;

pub const GENESIS: &str = "0000000000000000000000000000000000000000000000000000000000000000";

impl AuditRow {
    /// SHA-256 over the previous hash and every field, each length-prefixed:
    /// no two rows (or field splits) hash alike.
    pub fn compute_hash(&self) -> String {
        let mut buf = Vec::with_capacity(512);
        let seq = self.seq.to_string();
        let at = self.at_us.to_string();
        let ver = self.key_version.to_string();
        let epoch = self.epoch.to_string();
        for part in [
            b"rdb-kms-audit-v2".as_slice(),
            self.prev_hash.as_bytes(),
            seq.as_bytes(),
            at.as_bytes(),
            self.request_id.as_bytes(),
            self.identity.as_bytes(),
            self.credential.as_bytes(),
            self.peer.as_bytes(),
            self.key_id.as_bytes(),
            ver.as_bytes(),
            self.context.as_bytes(),
            self.operation.as_bytes(),
            self.outcome.as_bytes(),
            self.detail.as_bytes(),
            epoch.as_bytes(),
        ] {
            buf.extend_from_slice(&(part.len() as u32).to_be_bytes());
            buf.extend_from_slice(part);
        }
        sha256_hex(&buf)
    }
}

const AUDIT_COLUMNS: &str =
    "seq, at_us, request_id, identity, credential, peer, key_id, key_version, context, operation, outcome, detail, epoch, prev_hash, hash, mac";

/// A master key's record: one per generation (`id`), and outside a rekey
/// only the one the metadata names.
#[derive(Clone)]
pub struct MasterRow {
    pub id: u64,
    pub wrapped: Vec<u8>,
    pub provider: String,
    pub escrowed: Vec<u8>,
    pub escrow_fp: String,
    pub check_value: String,
}

/// The lease: which node serves, until when.
#[derive(Debug, Clone)]
pub struct Lease {
    pub holder: String,
    pub expires_at: i64,
    pub mac: String,
}

impl Lease {
    pub fn text(holder: &str, expires_at: i64) -> String {
        format!("lease\n{holder}\n{expires_at}")
    }
}

impl Store {
    /// Connects, waiting up to `patience` for a store that is still starting.
    pub async fn connect(addr: &str, role: Option<&str>, patience: Duration) -> Result<Store, String> {
        let deadline = std::time::Instant::now() + patience;
        loop {
            let options = Options {
                connections: 4,
                timeout: Some(Duration::from_secs(15)),
                login: match role {
                    Some(r) => Login::PeerAs(r.to_string()),
                    None => Login::Peer,
                },
                ..Options::default()
            };
            match Client::connect(addr, options).await {
                Ok(client) => return Ok(Store { client }),
                Err(e) if std::time::Instant::now() < deadline => {
                    log::warn!("the store at {addr} does not answer yet ({e}); retrying");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(format!("the store at {addr}: {e}")),
            }
        }
    }

    async fn run(&self, sql: &str) -> Result<rasterizeddb_client::Rows, String> {
        self.client.run(sql).await.map_err(err)
    }

    async fn exec(&self, sql: &str, params: &[Param<'_>]) -> Result<u64, String> {
        self.client.execute(sql, params).await.map_err(err)
    }

    /// The text lines a VAULT statement answers.
    async fn vault_lines(&self, sql: &str, secret: bool) -> Result<Vec<Zeroizing<String>>, String> {
        let rows = self.client.run(sql).await.map_err(|e| if secret { cut(e) } else { err(e) })?;
        let mut out = Vec::new();
        for row in rows.iter() {
            out.push(Zeroizing::new(row.get_text(0).map_err(|_| "a vault answer that is not text".to_string())?.to_string()));
        }
        Ok(out)
    }

    pub async fn table_exists(&self, name: &str) -> Result<bool, String> {
        self.client.table_exists(name).await.map_err(err)
    }

    /// Makes vault `name` under `root_key`, unless it exists.
    pub async fn ensure_vault(&self, name: &str, root_key: &str, destroy_min_days: u32) -> Result<(), String> {
        if !self.table_exists(name).await? {
            self.run(&format!("CREATE VAULT {name} KEY PROVIDER {} RETAIN DELETED {destroy_min_days} DAYS", lit(root_key))).await?;
            log::info!("made the vault {name} under the configured root key");
        }
        Ok(())
    }

    /// Makes what is missing: the default vault, the tables, the audit ledger.
    pub async fn ensure_schema(&self, root_key: &str, destroy_min_days: u32, audit_retention_days: u32) -> Result<(), String> {
        self.ensure_vault(VAULT, root_key, destroy_min_days).await?;
        let tables: [(&str, &str); 3] = [
            (
                "kms_master",
                "CREATE TABLE kms_master (id BIGINT PRIMARY KEY, wrapped TEXT, provider TEXT, escrowed TEXT, escrow_fp TEXT, \
                 check_value TEXT, created_at BIGINT)",
            ),
            ("kms_meta", "CREATE TABLE kms_meta (epoch BIGINT PRIMARY KEY, at_us BIGINT, doc TEXT, mac TEXT)"),
            ("kms_lease", "CREATE TABLE kms_lease (id BIGINT PRIMARY KEY, holder TEXT, expires_at BIGINT, mac TEXT)"),
        ];
        for (name, ddl) in tables {
            if !self.table_exists(name).await? {
                self.run(ddl).await?;
            }
        }
        if self.run("SELECT id FROM kms_lease WHERE id = 1").await?.get(0).is_none() {
            // Two nodes making it at once: the key lets one row in.
            let _ = self.exec("INSERT INTO kms_lease (id, holder, expires_at, mac) VALUES (1, '', 0, '')", &[]).await;
        }
        if !self.table_exists(AUDIT).await? {
            self.run(&format!(
                "CREATE LEDGER TABLE {AUDIT} (seq BIGINT PRIMARY KEY, at_us BIGINT, request_id TEXT, identity TEXT, credential TEXT, \
                 peer TEXT, key_id TEXT, key_version BIGINT, context TEXT, operation TEXT, outcome TEXT, detail TEXT, \
                 epoch BIGINT, prev_hash TEXT, hash TEXT, mac TEXT) NO DELETE UNTIL {audit_retention_days} DAYS AFTER INSERT"
            ))
            .await?;
        }
        Ok(())
    }

    // ---- master key ---------------------------------------------------------

    /// Every master key record, the newest generation first. More than one
    /// only while a rekey is under way, or after one that did not finish.
    pub async fn masters(&self) -> Result<Vec<MasterRow>, String> {
        let rows = self.run("SELECT id, wrapped, provider, escrowed, escrow_fp, check_value FROM kms_master").await?;
        let mut out = Vec::new();
        for r in rows.iter() {
            let t = |i: usize| r.get_text(i).map(str::to_string).map_err(err);
            out.push(MasterRow {
                id: r.get_i64(0).map_err(err)?.max(0) as u64,
                wrapped: unhex(&t(1)?).ok_or("kms_master.wrapped is not hex")?,
                provider: t(2)?,
                escrowed: unhex(&t(3)?).ok_or("kms_master.escrowed is not hex")?,
                escrow_fp: t(4)?,
                check_value: t(5)?,
            });
        }
        out.sort_by(|a, b| b.id.cmp(&a.id));
        Ok(out)
    }

    /// The record of one generation.
    pub async fn master(&self, generation: u64) -> Result<Option<MasterRow>, String> {
        Ok(self.masters().await?.into_iter().find(|m| m.id == generation))
    }

    pub async fn delete_master(&self, generation: u64) -> Result<(), String> {
        self.exec("DELETE FROM kms_master WHERE id = $1", &[Param::I64(generation as i64)]).await.map(drop)
    }

    pub async fn insert_master(&self, m: &MasterRow) -> Result<(), String> {
        self.exec(
            "INSERT INTO kms_master (id, wrapped, provider, escrowed, escrow_fp, check_value, created_at) VALUES ($7, $1, $2, $3, $4, $5, $6)",
            &[
                Param::Text(&hex(&m.wrapped)),
                Param::Text(&m.provider),
                Param::Text(&hex(&m.escrowed)),
                Param::Text(&m.escrow_fp),
                Param::Text(&m.check_value),
                Param::I64(crate::state::now_micros()),
                Param::I64(m.id as i64),
            ],
        )
        .await
        .map(drop)
    }

    pub async fn update_master(&self, m: &MasterRow) -> Result<(), String> {
        let n = self
            .exec(
                "UPDATE kms_master SET wrapped = $1, provider = $2, escrowed = $3, escrow_fp = $4, check_value = $5 WHERE id = $6",
                &[
                    Param::Text(&hex(&m.wrapped)),
                    Param::Text(&m.provider),
                    Param::Text(&hex(&m.escrowed)),
                    Param::Text(&m.escrow_fp),
                    Param::Text(&m.check_value),
                    Param::I64(m.id as i64),
                ],
            )
            .await?;
        if n != 1 {
            return Err("the master key's record was not updated".to_string());
        }
        Ok(())
    }

    // ---- metadata -----------------------------------------------------------

    /// The newest version of the metadata and its MAC, unchecked.
    pub async fn load_meta(&self) -> Result<Option<(Meta, Vec<u8>, String)>, String> {
        let rows = self.run("SELECT doc, mac FROM kms_meta ORDER BY epoch DESC LIMIT 1").await?;
        let Some(r) = rows.get(0) else { return Ok(None) };
        let doc = r.get_text(0).map_err(err)?.to_string();
        let mac = r.get_text(1).map_err(err)?.to_string();
        let meta: Meta = serde_json::from_str(&doc).map_err(|e| format!("the metadata document does not parse: {e}"))?;
        let canonical = meta.canonical();
        // The bytes as stored must be the canonical bytes: nothing parsed
        // leniently, nothing extra.
        if canonical[16..] != *doc.as_bytes() {
            return Err("the metadata document is not in its canonical form: it was written by something else".to_string());
        }
        Ok(Some((meta, canonical, mac)))
    }

    /// Writes `meta` (its epoch new) with its MAC, then drops versions older
    /// than the one before. One INSERT: the change is there or it is not; the
    /// epoch is the key, so two writers of one epoch cannot both succeed.
    pub async fn save_meta(&self, meta: &Meta, mac: &str) -> Result<(), String> {
        let canonical = meta.canonical();
        let doc = std::str::from_utf8(&canonical[16..]).expect("JSON is text");
        self.exec(
            "INSERT INTO kms_meta (epoch, at_us, doc, mac) VALUES ($1, $2, $3, $4)",
            &[Param::I64(meta.epoch as i64), Param::I64(crate::state::now_micros()), Param::Text(doc), Param::Text(mac)],
        )
        .await?;
        if meta.epoch > 1 {
            if let Err(e) = self.exec("DELETE FROM kms_meta WHERE epoch < $1", &[Param::I64(meta.epoch as i64 - 1)]).await {
                log::warn!("older metadata versions were not removed: {e}");
            }
        }
        Ok(())
    }

    // ---- lease --------------------------------------------------------------

    pub async fn lease(&self) -> Result<Lease, String> {
        let rows = self.run("SELECT holder, expires_at, mac FROM kms_lease WHERE id = 1").await?;
        let r = rows.get(0).ok_or("the lease row is missing")?;
        Ok(Lease { holder: r.get_text(0).map_err(err)?.to_string(), expires_at: r.get_i64(1).map_err(err)?, mac: r.get_text(2).map_err(err)?.to_string() })
    }

    /// Takes or renews the lease for `holder` when it is free, expired or
    /// already `holder`'s (`force`: whatever it is). One UPDATE, so of two
    /// nodes at once only one succeeds.
    pub async fn take_lease(&self, holder: &str, expires_at: i64, mac: &str, now: i64, force: bool) -> Result<bool, String> {
        let n = if force {
            self.exec(
                "UPDATE kms_lease SET holder = $1, expires_at = $2, mac = $3 WHERE id = 1",
                &[Param::Text(holder), Param::I64(expires_at), Param::Text(mac)],
            )
            .await?
        } else {
            self.exec(
                "UPDATE kms_lease SET holder = $1, expires_at = $2, mac = $3 WHERE id = 1 AND (holder = $1 OR holder = '' OR expires_at < $4)",
                &[Param::Text(holder), Param::I64(expires_at), Param::Text(mac), Param::I64(now)],
            )
            .await?
        };
        Ok(n == 1)
    }

    /// Gives the lease up, if it is still `holder`'s.
    pub async fn release_lease(&self, holder: &str) -> Result<(), String> {
        self.exec("UPDATE kms_lease SET holder = '', expires_at = 0, mac = '' WHERE id = 1 AND holder = $1", &[Param::Text(holder)]).await.map(drop)
    }

    // ---- vault --------------------------------------------------------------

    /// Every active secret of `vault`, by name (sealed values).
    pub async fn secrets(&self, vault: &str) -> Result<BTreeMap<String, Vec<u8>>, String> {
        #[derive(serde::Deserialize)]
        struct Line {
            name: String,
            value: String,
        }
        let mut out = BTreeMap::new();
        for line in self.vault_lines(&format!("VAULT {vault} GET ALL"), true).await? {
            let parsed: Line = serde_json::from_str(&line).map_err(|_| "a vault answer that is not JSON".to_string())?;
            let bytes = unhex(&parsed.value).ok_or_else(|| format!("vault secret {} is not hex", parsed.name))?;
            out.insert(parsed.name, bytes);
        }
        Ok(out)
    }

    /// Puts a sealed value in `vault` under `name`.
    pub async fn put_secret(&self, vault: &str, name: &str, sealed: &[u8]) -> Result<(), String> {
        let sql = format!("VAULT {vault} SET SECRET {} = '{}'", lit(name), hex(sealed));
        self.vault_lines(&sql, true).await.map(drop)
    }

    /// One secret's sealed value (after a RECOVER).
    pub async fn get_secret(&self, vault: &str, name: &str) -> Result<Vec<u8>, String> {
        let lines = self.vault_lines(&format!("VAULT {vault} GET SECRET {}", lit(name)), true).await?;
        let line = lines.first().ok_or("the vault answered nothing")?;
        unhex(line).ok_or_else(|| "the secret is not hex".to_string())
    }

    /// DELETE, RECOVER or PURGE of every version's secret.
    pub async fn secrets_verb(&self, vault: &str, verb: &str, key: &str, latest: u32) -> Result<(), String> {
        for v in 1..=latest {
            let sql = format!("VAULT {vault} {verb} SECRET {}", lit(&secret_name(key, v)));
            match self.vault_lines(&sql, false).await {
                Ok(_) => {}
                // Already done by an attempt that did not finish.
                Err(e) if verb == "DELETE" && e.contains("is deleted") => {}
                Err(e) if verb == "RECOVER" && e.contains("is active") => {}
                Err(e) if verb == "PURGE" && e.contains("is purged") => {}
                // A version that never reached the vault (an HSM key's).
                Err(e) if e.contains("42704") || e.contains("no secret") => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Erases one secret: DELETE, then PURGE. A secret already deleted or
    /// purged, or never there, is done.
    pub async fn erase_secret(&self, vault: &str, name: &str) -> Result<(), String> {
        for verb in ["DELETE", "PURGE"] {
            match self.vault_lines(&format!("VAULT {vault} {verb} SECRET {}", lit(name)), false).await {
                Ok(_) => {}
                Err(e) if e.contains("is deleted") || e.contains("is purged") || e.contains("42704") || e.contains("no secret") => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// `VAULT v ROTATE KEY TO '<uri>'`: every data key of the vault rewrapped
    /// under a new root.
    pub async fn rotate_root(&self, vault: &str, uri: &str) -> Result<Vec<String>, String> {
        let lines = self.vault_lines(&format!("VAULT {vault} ROTATE KEY TO {}", lit(uri)), false).await?;
        Ok(lines.iter().map(|l| l.to_string()).collect())
    }

    /// `BACKUP DATABASE`: the store as it is now, archived off the host.
    /// Fails (and so does the caller) when it could not be, or when the store
    /// has no backup configured.
    pub async fn backup_barrier(&self) -> Result<(), String> {
        // A snapshot, not the log alone (`BACKUP WAL`): a vault keeps each
        // secret's data key in a file beside its table, and the ledger its
        // chain, and neither is in the log. A store restored from a
        // snapshot taken before a key was made has the key's row and
        // nothing to open it with. The store is small; a snapshot of it is
        // a few requests.
        let mut last = String::new();
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            match self.run("BACKUP DATABASE").await {
                Ok(_) => return Ok(()),
                Err(e) => last = e,
            }
        }
        Err(format!("{last} (key_durability backup needs the store's S3 backup)"))
    }

    // ---- audit --------------------------------------------------------------

    /// The last row's sequence number, hash and metadata epoch (the chain's
    /// head). `hint` is a row the caller knows of (this host's high-water
    /// mark, the head it last saw): the rows from there on are read by the
    /// table's key instead of the whole ledger. A hint past the head (a
    /// store put back) finds nothing, and the whole table is read.
    pub async fn audit_head(&self, hint: i64) -> Result<(i64, String, i64), String> {
        let read = |rows: rasterizeddb_client::Rows| -> Result<Option<(i64, String, i64)>, String> {
            match rows.get(0) {
                Some(r) => Ok(Some((r.get_i64(0).map_err(err)?, r.get_text(1).map_err(err)?.to_string(), r.get_i64(2).map_err(err)?))),
                None => Ok(None),
            }
        };
        if hint > 0 {
            let rows = self
                .client
                .query(&format!("SELECT seq, hash, epoch FROM {AUDIT} WHERE seq >= $1 ORDER BY seq DESC LIMIT 1"), &[Param::I64(hint)])
                .await
                .map_err(err)?;
            if let Some(head) = read(rows)? {
                return Ok(head);
            }
        }
        let rows = self.run(&format!("SELECT seq, hash, epoch FROM {AUDIT} ORDER BY seq DESC LIMIT 1")).await?;
        Ok(read(rows)?.unwrap_or((0, GENESIS.to_string(), 0)))
    }

    /// The hash of row `seq`, if there is one.
    pub async fn audit_hash_at(&self, seq: i64) -> Result<Option<String>, String> {
        let rows = self.client.query(&format!("SELECT hash FROM {AUDIT} WHERE seq = $1"), &[Param::I64(seq)]).await.map_err(err)?;
        match rows.get(0) {
            Some(r) => Ok(Some(r.get_text(0).map_err(err)?.to_string())),
            None => Ok(None),
        }
    }

    pub async fn append_audit(&self, row: &AuditRow) -> Result<(), String> {
        self.exec(
            &format!("INSERT INTO {AUDIT} ({AUDIT_COLUMNS}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)"),
            &[
                Param::I64(row.seq),
                Param::I64(row.at_us),
                Param::Text(&row.request_id),
                Param::Text(&row.identity),
                Param::Text(&row.credential),
                Param::Text(&row.peer),
                Param::Text(&row.key_id),
                Param::I64(row.key_version),
                Param::Text(&row.context),
                Param::Text(&row.operation),
                Param::Text(&row.outcome),
                Param::Text(&row.detail),
                Param::I64(row.epoch),
                Param::Text(&row.prev_hash),
                Param::Text(&row.hash),
                Param::Text(&row.mac),
            ],
        )
        .await
        .map(drop)
    }

    /// Rows after `after_seq`, oldest first, at most `limit`, of one key if
    /// named.
    pub async fn read_audit(&self, after_seq: i64, limit: i64, key: Option<&str>) -> Result<Vec<AuditRow>, String> {
        self.audit_rows(after_seq, limit, key, false).await
    }

    /// The newest `limit` rows (of one key if named), oldest of them first.
    pub async fn read_audit_newest(&self, limit: i64, key: Option<&str>) -> Result<Vec<AuditRow>, String> {
        let mut rows = self.audit_rows(0, limit, key, true).await?;
        rows.reverse();
        Ok(rows)
    }

    async fn audit_rows(&self, after_seq: i64, limit: i64, key: Option<&str>, newest: bool) -> Result<Vec<AuditRow>, String> {
        // A page is one message from the store (8 MiB at most), and a row
        // with a long detail is over a kilobyte.
        let limit = limit.clamp(1, AUDIT_PAGE);
        let order = if newest { "ORDER BY seq DESC" } else { "ORDER BY seq" };
        let rows = match key {
            Some(k) => {
                self.client
                    .query(
                        &format!("SELECT {AUDIT_COLUMNS} FROM {AUDIT} WHERE seq > $1 AND key_id = $2 {order} LIMIT {limit}"),
                        &[Param::I64(after_seq), Param::Text(k)],
                    )
                    .await
            }
            None => self.client.query(&format!("SELECT {AUDIT_COLUMNS} FROM {AUDIT} WHERE seq > $1 {order} LIMIT {limit}"), &[Param::I64(after_seq)]).await,
        }
        .map_err(err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows.iter() {
            let t = |i: usize| r.get_text(i).map(str::to_string).map_err(err);
            out.push(AuditRow {
                seq: r.get_i64(0).map_err(err)?,
                at_us: r.get_i64(1).map_err(err)?,
                request_id: t(2)?,
                identity: t(3)?,
                credential: t(4)?,
                peer: t(5)?,
                key_id: t(6)?,
                key_version: r.get_i64(7).map_err(err)?,
                context: t(8)?,
                operation: t(9)?,
                outcome: t(10)?,
                detail: t(11)?,
                epoch: r.get_i64(12).map_err(err)?,
                prev_hash: t(13)?,
                hash: t(14)?,
                mac: t(15)?,
            });
        }
        Ok(out)
    }


    /// The server's own check of the ledger's chain.
    pub async fn verify_ledger(&self) -> Result<Vec<String>, String> {
        let rows = self.run(&format!("VERIFY LEDGER {AUDIT}")).await?;
        let mut out = Vec::new();
        for r in rows.iter() {
            let mut cells = Vec::new();
            for i in 0..r.len() {
                cells.push(match r.get_opt_text(i) {
                    Ok(Some(t)) => t.to_string(),
                    Ok(None) => "NULL".to_string(),
                    Err(_) => r.get_opt_i64(i).ok().flatten().map(|n| n.to_string()).unwrap_or_default(),
                });
            }
            out.push(cells.join(" "));
        }
        Ok(out)
    }
}

/// Checks a run of rows read in order from the start: contiguous sequence
/// numbers, each row's hash, each row's link to the one before, and (with a
/// checker) each row's MAC. The metadata epoch a row records never goes
/// back along the chain (`prev_epoch`: the row before's, 0 at the start):
/// that is what lets the head's epoch stand for the newest the audit saw.
pub fn verify_chain(
    rows: &[AuditRow],
    mut prev_seq: i64,
    mut prev_hash: String,
    mut prev_epoch: i64,
    mac_ok: Option<&dyn Fn(&str, &str) -> bool>,
) -> Result<(), String> {
    for r in rows {
        if r.epoch < prev_epoch {
            return Err(format!("audit row {} records metadata epoch {}, older than the row before ({prev_epoch})", r.seq, r.epoch));
        }
        if r.seq != prev_seq + 1 {
            return Err(format!("audit row {} follows {prev_seq}: rows are missing", r.seq));
        }
        if r.prev_hash != prev_hash {
            return Err(format!("audit row {} does not link to row {prev_seq}", r.seq));
        }
        if r.compute_hash() != r.hash {
            return Err(format!("audit row {} was altered: its hash does not match", r.seq));
        }
        if let Some(ok) = mac_ok {
            if !ok(&r.hash, &r.mac) {
                return Err(format!("audit row {} is not signed by this service's master key: it was forged", r.seq));
            }
        }
        prev_seq = r.seq;
        prev_hash = r.hash.clone();
        prev_epoch = r.epoch;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(seq: i64, prev: &str) -> AuditRow {
        let mut r = AuditRow {
            seq,
            at_us: 1000 + seq,
            request_id: format!("r{seq}"),
            identity: "app".into(),
            operation: "wrap".into(),
            outcome: "ok".into(),
            prev_hash: prev.to_string(),
            ..Default::default()
        };
        r.hash = r.compute_hash();
        r.mac = format!("mac-of-{}", r.hash);
        r
    }

    #[test]
    fn the_chain_verifies_and_any_change_breaks_it() {
        let a = row(1, GENESIS);
        let b = row(2, &a.hash);
        let c = row(3, &b.hash);
        let rows = vec![a.clone(), b.clone(), c.clone()];
        let ok = |h: &str, m: &str| m == format!("mac-of-{h}");
        verify_chain(&rows, 0, GENESIS.to_string(), 0, Some(&ok)).unwrap();
        let mut altered = rows.clone();
        altered[1].outcome = "denied".into();
        assert!(verify_chain(&altered, 0, GENESIS.to_string(), 0, None).unwrap_err().contains("altered"));
        assert!(verify_chain(&[a.clone(), c.clone()], 0, GENESIS.to_string(), 0, None).unwrap_err().contains("missing"));
        let mut relinked = c.clone();
        relinked.prev_hash = a.hash.clone();
        relinked.seq = 2;
        relinked.hash = relinked.compute_hash();
        // A row recomputed to fit still breaks the next link.
        assert!(verify_chain(&[a.clone(), relinked.clone(), c], 0, GENESIS.to_string(), 0, None).is_err());
        // And without the master key it cannot be signed.
        assert!(verify_chain(&[a.clone(), relinked], 0, GENESIS.to_string(), 0, Some(&ok)).unwrap_err().contains("forged"));
        // An epoch that goes back is refused, even in rows that chain.
        let mut up = row(1, GENESIS);
        up.epoch = 5;
        up.hash = up.compute_hash();
        let mut down = row(2, &up.hash);
        down.epoch = 4;
        down.hash = down.compute_hash();
        assert!(verify_chain(&[up, down], 0, GENESIS.to_string(), 0, None).unwrap_err().contains("older"));
        drop(a);
        let mut e = b.clone();
        e.epoch = 9;
        assert_ne!(e.compute_hash(), b.hash, "the epoch is covered");
    }
}
