//! The key store: a RasterizedDB enterprise server on a unix socket, reached
//! over the native protocol with a peer login (the kernel says who connects;
//! the socket's permissions say who may).
//!
//! What is kept where:
//!
//! - **Key material** in the vault `kms_vault`, one secret per key version
//!   (`kms/<key>/<version>`, 64 hex digits). The vault seals each under a
//!   data key of its own, wrapped by its KEY PROVIDER: the service's root key
//!   (an HSM or TPM, OVHcloud KMS, or a file in development). The material
//!   is never in a table, the WAL, a replication stream or a backup in the
//!   clear. Scheduling a key's destruction DELETEs its secrets (the vault's
//!   `RETAIN DELETED` holds the purge back as long as the service's own
//!   waiting period), cancelling RECOVERs them, and destruction PURGEs them:
//!   their data keys leave the vault's keyring and the material can never be
//!   opened again, while the rows and the audit stay.
//! - **The service CA's private key** in the same vault (`ca/key`), its
//!   certificate in `kms_ca`.
//! - **Metadata** in plain tables: `kms_keys` (state, latest version),
//!   `kms_grants`, `kms_identities`, `kms_certs` (fingerprints),
//!   `kms_tokens` (SHA-256 of each token, never the token).
//! - **The audit** in the ledger table `kms_audit`: append-only under a
//!   retention lock and chained by the server, and chained again by this
//!   service row to row (`prev_hash`, `hash`), so the rows alone verify.
//!
//! Every statement that carries key material is built here and its errors
//! are cut to their SQLSTATE before they go anywhere.

use std::collections::BTreeMap;
use std::time::Duration;

use rasterizeddb_client::{Client, Login, Options, Param};
use zeroize::Zeroizing;

use crate::crypto::{hex, sha256_hex, unhex};
use crate::state::{Cert, Identity, Key, KeyState, Material, Ops, State, Token};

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

fn secret_name(key: &str, version: u32) -> String {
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
    pub prev_hash: String,
    pub hash: String,
}

pub const GENESIS: &str = "0000000000000000000000000000000000000000000000000000000000000000";

impl AuditRow {
    /// SHA-256 over the previous hash and every field, each length-prefixed:
    /// no two rows (or field splits) hash alike.
    pub fn compute_hash(&self) -> String {
        let mut buf = Vec::with_capacity(512);
        let seq = self.seq.to_string();
        let at = self.at_us.to_string();
        let ver = self.key_version.to_string();
        for part in [
            b"rdb-kms-audit-v1".as_slice(),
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
        ] {
            buf.extend_from_slice(&(part.len() as u32).to_be_bytes());
            buf.extend_from_slice(part);
        }
        sha256_hex(&buf)
    }
}

const AUDIT_COLUMNS: &str =
    "seq, at_us, request_id, identity, credential, peer, key_id, key_version, context, operation, outcome, detail, prev_hash, hash";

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

    /// Makes what is missing: the vault (under `root_key`), the tables, the
    /// audit ledger.
    pub async fn ensure_schema(&self, root_key: &str, destroy_min_days: u32, audit_retention_days: u32) -> Result<(), String> {
        if !self.client.table_exists(VAULT).await.map_err(err)? {
            self.run(&format!("CREATE VAULT {VAULT} KEY PROVIDER {} RETAIN DELETED {destroy_min_days} DAYS", lit(root_key)))
                .await?;
            log::info!("made the vault {VAULT} under the configured root key");
        }
        let tables: [(&str, &str); 6] = [
            (
                "kms_keys",
                "CREATE TABLE kms_keys (key_id TEXT PRIMARY KEY, state TEXT, latest_version BIGINT, created_at BIGINT, \
                 destroy_after BIGINT, description TEXT)",
            ),
            ("kms_grants", "CREATE TABLE kms_grants (key_id TEXT, identity TEXT, op TEXT)"),
            ("kms_identities", "CREATE TABLE kms_identities (name TEXT PRIMARY KEY, created_at BIGINT, note TEXT)"),
            (
                "kms_certs",
                "CREATE TABLE kms_certs (fingerprint TEXT PRIMARY KEY, identity TEXT, subject TEXT, serial TEXT, \
                 not_after BIGINT, issued_at BIGINT, revoked_at BIGINT)",
            ),
            (
                "kms_tokens",
                "CREATE TABLE kms_tokens (token_id TEXT PRIMARY KEY, identity TEXT, hash TEXT, issued_at BIGINT, revoked_at BIGINT)",
            ),
            ("kms_ca", "CREATE TABLE kms_ca (id BIGINT, cert_der TEXT, created_at BIGINT)"),
        ];
        for (name, ddl) in tables {
            if !self.client.table_exists(name).await.map_err(err)? {
                self.run(ddl).await?;
            }
        }
        if !self.client.table_exists(AUDIT).await.map_err(err)? {
            self.run(&format!(
                "CREATE LEDGER TABLE {AUDIT} (seq BIGINT, at_us BIGINT, request_id TEXT, identity TEXT, credential TEXT, \
                 peer TEXT, key_id TEXT, key_version BIGINT, context TEXT, operation TEXT, outcome TEXT, detail TEXT, \
                 prev_hash TEXT, hash TEXT) NO DELETE UNTIL {audit_retention_days} DAYS AFTER INSERT"
            ))
            .await?;
        }
        Ok(())
    }

    /// Every active secret of the vault, by name: the key material and the
    /// CA's key. Each read is in the vault's own audit too.
    async fn secrets(&self) -> Result<BTreeMap<String, Zeroizing<Vec<u8>>>, String> {
        #[derive(serde::Deserialize)]
        struct Line {
            name: String,
            value: String,
        }
        let mut out = BTreeMap::new();
        for line in self.vault_lines(&format!("VAULT {VAULT} GET ALL"), true).await? {
            let mut parsed: Line = serde_json::from_str(&line).map_err(|_| "a vault answer that is not JSON".to_string())?;
            let bytes = Zeroizing::new(unhex(&parsed.value).ok_or_else(|| format!("vault secret {} is not hex", parsed.name))?);
            zeroize::Zeroize::zeroize(&mut parsed.value);
            out.insert(parsed.name, bytes);
        }
        Ok(out)
    }

    /// Everything, read again: at start.
    pub async fn load(&self) -> Result<(State, Option<(Vec<u8>, Zeroizing<Vec<u8>>)>), String> {
        let mut state = State::default();
        let mut secrets = self.secrets().await?;
        let rows = self.run("SELECT key_id, state, latest_version, created_at, destroy_after, description FROM kms_keys").await?;
        for r in rows.iter() {
            let id = r.get_text(0).map_err(err)?.to_string();
            let st = KeyState::parse(r.get_text(1).map_err(err)?).ok_or_else(|| format!("key {id}: an unknown state"))?;
            let latest = r.get_i64(2).map_err(err)? as u32;
            let mut versions = BTreeMap::new();
            if matches!(st, KeyState::Enabled | KeyState::Disabled) {
                for v in 1..=latest {
                    let Some(bytes) = secrets.remove(&secret_name(&id, v)) else {
                        return Err(format!("key {id}: version {v}'s material is not in the vault"));
                    };
                    let arr: &[u8; 32] = bytes.as_slice().try_into().map_err(|_| format!("key {id} v{v}: not 32 bytes"))?;
                    versions.insert(v, Material::new(arr)?);
                }
            }
            state.keys.insert(
                id.clone(),
                Key {
                    id,
                    state: st,
                    latest,
                    created_at: r.get_i64(3).map_err(err)?,
                    destroy_after: r.get_i64(4).map_err(err)?,
                    description: r.get_text(5).map_err(err)?.to_string(),
                    versions,
                },
            );
        }
        for r in self.run("SELECT key_id, identity, op FROM kms_grants").await?.iter() {
            let e = state.grants.entry((r.get_text(0).map_err(err)?.to_string(), r.get_text(1).map_err(err)?.to_string())).or_default();
            match r.get_text(2).map_err(err)? {
                "wrap" => e.wrap = true,
                "unwrap" => e.unwrap = true,
                _ => {}
            }
        }
        for r in self.run("SELECT name, created_at, note FROM kms_identities").await?.iter() {
            let name = r.get_text(0).map_err(err)?.to_string();
            state.identities.insert(
                name.clone(),
                Identity { name, created_at: r.get_i64(1).map_err(err)?, note: r.get_text(2).map_err(err)?.to_string() },
            );
        }
        for r in self
            .run("SELECT fingerprint, identity, subject, serial, not_after, issued_at, revoked_at FROM kms_certs")
            .await?
            .iter()
        {
            let c = Cert {
                fingerprint: r.get_text(0).map_err(err)?.to_string(),
                identity: r.get_text(1).map_err(err)?.to_string(),
                subject: r.get_text(2).map_err(err)?.to_string(),
                serial: r.get_text(3).map_err(err)?.to_string(),
                not_after: r.get_i64(4).map_err(err)?,
                issued_at: r.get_i64(5).map_err(err)?,
                revoked_at: r.get_i64(6).map_err(err)?,
            };
            state.certs.insert(c.fingerprint.clone(), c);
        }
        for r in self.run("SELECT token_id, identity, hash, issued_at, revoked_at FROM kms_tokens").await?.iter() {
            let t = Token {
                id: r.get_text(0).map_err(err)?.to_string(),
                identity: r.get_text(1).map_err(err)?.to_string(),
                hash: r.get_text(2).map_err(err)?.to_string(),
                issued_at: r.get_i64(3).map_err(err)?,
                revoked_at: r.get_i64(4).map_err(err)?,
            };
            state.tokens.insert(t.hash.clone(), t);
        }
        let ca_rows = self.run("SELECT cert_der FROM kms_ca").await?;
        let ca = match (ca_rows.get(0), secrets.remove("ca/key")) {
            (Some(row), Some(key)) => {
                Some((unhex(row.get_text(0).map_err(err)?).ok_or("the CA certificate is not hex")?, key))
            }
            (None, None) => None,
            _ => return Err("the CA is half there: its certificate and its key are not both in the store".to_string()),
        };
        Ok((state, ca))
    }

    // ---- keys ---------------------------------------------------------------

    /// Puts a key version's material in the vault.
    pub async fn put_material(&self, key: &str, version: u32, material: &[u8; 32]) -> Result<(), String> {
        let value = Zeroizing::new(hex(material));
        let sql = Zeroizing::new(format!("VAULT {VAULT} SET SECRET {} = '{}'", lit(&secret_name(key, version)), value.as_str()));
        self.vault_lines(&sql, true).await.map(drop)
    }

    /// One version's material, read back (after a RECOVER).
    pub async fn get_material(&self, key: &str, version: u32) -> Result<Material, String> {
        let lines = self.vault_lines(&format!("VAULT {VAULT} GET SECRET {}", lit(&secret_name(key, version))), true).await?;
        let line = lines.first().ok_or("the vault answered nothing")?;
        let bytes = Zeroizing::new(unhex(line).ok_or("the material is not hex")?);
        let arr: &[u8; 32] = bytes.as_slice().try_into().map_err(|_| "the material is not 32 bytes".to_string())?;
        Material::new(arr)
    }

    /// DELETE, RECOVER or PURGE of every version's secret.
    pub async fn secrets_verb(&self, verb: &str, key: &str, latest: u32) -> Result<(), String> {
        for v in 1..=latest {
            let sql = format!("VAULT {VAULT} {verb} SECRET {}", lit(&secret_name(key, v)));
            match self.vault_lines(&sql, false).await {
                Ok(_) => {}
                // Already done by an attempt that did not finish.
                Err(e) if verb == "DELETE" && e.contains("is deleted") => {}
                Err(e) if verb == "RECOVER" && e.contains("is active") => {}
                Err(e) if verb == "PURGE" && e.contains("is purged") => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub async fn insert_key(&self, key: &Key) -> Result<(), String> {
        self.exec(
            "INSERT INTO kms_keys (key_id, state, latest_version, created_at, destroy_after, description) VALUES ($1, $2, $3, $4, $5, $6)",
            &[
                Param::Text(&key.id),
                Param::Text(key.state.as_str()),
                Param::I64(key.latest as i64),
                Param::I64(key.created_at),
                Param::I64(key.destroy_after),
                Param::Text(&key.description),
            ],
        )
        .await
        .map(drop)
    }

    pub async fn update_key(&self, id: &str, state: KeyState, latest: u32, destroy_after: i64) -> Result<(), String> {
        self.exec(
            "UPDATE kms_keys SET state = $1, latest_version = $2, destroy_after = $3 WHERE key_id = $4",
            &[Param::Text(state.as_str()), Param::I64(latest as i64), Param::I64(destroy_after), Param::Text(id)],
        )
        .await
        .map(drop)
    }

    pub async fn add_grant(&self, key: &str, identity: &str, op: &str) -> Result<(), String> {
        self.exec("INSERT INTO kms_grants (key_id, identity, op) VALUES ($1, $2, $3)", &[Param::Text(key), Param::Text(identity), Param::Text(op)])
            .await
            .map(drop)
    }

    pub async fn remove_grant(&self, key: &str, identity: &str, op: &str) -> Result<(), String> {
        self.exec(
            "DELETE FROM kms_grants WHERE key_id = $1 AND identity = $2 AND op = $3",
            &[Param::Text(key), Param::Text(identity), Param::Text(op)],
        )
        .await
        .map(drop)
    }

    pub async fn insert_identity(&self, i: &Identity) -> Result<(), String> {
        self.exec(
            "INSERT INTO kms_identities (name, created_at, note) VALUES ($1, $2, $3)",
            &[Param::Text(&i.name), Param::I64(i.created_at), Param::Text(&i.note)],
        )
        .await
        .map(drop)
    }

    pub async fn insert_cert(&self, c: &Cert) -> Result<(), String> {
        self.exec(
            "INSERT INTO kms_certs (fingerprint, identity, subject, serial, not_after, issued_at, revoked_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &[
                Param::Text(&c.fingerprint),
                Param::Text(&c.identity),
                Param::Text(&c.subject),
                Param::Text(&c.serial),
                Param::I64(c.not_after),
                Param::I64(c.issued_at),
                Param::I64(c.revoked_at),
            ],
        )
        .await
        .map(drop)
    }

    pub async fn revoke_cert(&self, fingerprint: &str, at: i64) -> Result<(), String> {
        self.exec("UPDATE kms_certs SET revoked_at = $1 WHERE fingerprint = $2", &[Param::I64(at), Param::Text(fingerprint)])
            .await
            .map(drop)
    }

    pub async fn insert_token(&self, t: &Token) -> Result<(), String> {
        self.exec(
            "INSERT INTO kms_tokens (token_id, identity, hash, issued_at, revoked_at) VALUES ($1, $2, $3, $4, $5)",
            &[Param::Text(&t.id), Param::Text(&t.identity), Param::Text(&t.hash), Param::I64(t.issued_at), Param::I64(t.revoked_at)],
        )
        .await
        .map(drop)
    }

    pub async fn revoke_token(&self, id: &str, at: i64) -> Result<(), String> {
        self.exec("UPDATE kms_tokens SET revoked_at = $1 WHERE token_id = $2", &[Param::I64(at), Param::Text(id)]).await.map(drop)
    }

    /// The CA, made once: its key into the vault first, then its certificate.
    pub async fn put_ca(&self, cert_der: &[u8], key_pkcs8: &[u8]) -> Result<(), String> {
        let value = Zeroizing::new(hex(key_pkcs8));
        let sql = Zeroizing::new(format!("VAULT {VAULT} SET SECRET 'ca/key' = '{}'", value.as_str()));
        self.vault_lines(&sql, true).await?;
        self.exec(
            "INSERT INTO kms_ca (id, cert_der, created_at) VALUES (1, $1, $2)",
            &[Param::Text(&hex(cert_der)), Param::I64(crate::state::now_micros())],
        )
        .await
        .map(drop)
    }

    /// `VAULT kms_vault ROTATE KEY TO '<uri>'`: every data key of the vault
    /// rewrapped under a new root.
    pub async fn rotate_root(&self, uri: &str) -> Result<Vec<String>, String> {
        let lines = self.vault_lines(&format!("VAULT {VAULT} ROTATE KEY TO {}", lit(uri)), false).await?;
        Ok(lines.iter().map(|l| l.to_string()).collect())
    }

    // ---- audit --------------------------------------------------------------

    /// The last row's sequence number and hash (the chain's head).
    pub async fn audit_head(&self) -> Result<(i64, String), String> {
        let rows = self.run(&format!("SELECT seq, hash FROM {AUDIT} ORDER BY seq DESC LIMIT 1")).await?;
        match rows.get(0) {
            Some(r) => Ok((r.get_i64(0).map_err(err)?, r.get_text(1).map_err(err)?.to_string())),
            None => Ok((0, GENESIS.to_string())),
        }
    }

    pub async fn append_audit(&self, row: &AuditRow) -> Result<(), String> {
        self.exec(
            &format!("INSERT INTO {AUDIT} ({AUDIT_COLUMNS}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)"),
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
                Param::Text(&row.prev_hash),
                Param::Text(&row.hash),
            ],
        )
        .await
        .map(drop)
    }

    /// Rows after `after_seq`, oldest first, at most `limit`, of one key if
    /// named.
    pub async fn read_audit(&self, after_seq: i64, limit: i64, key: Option<&str>) -> Result<Vec<AuditRow>, String> {
        let rows = match key {
            Some(k) => {
                self.client
                    .query(
                        &format!("SELECT {AUDIT_COLUMNS} FROM {AUDIT} WHERE seq > $1 AND key_id = $2 ORDER BY seq LIMIT $3"),
                        &[Param::I64(after_seq), Param::Text(k), Param::I64(limit)],
                    )
                    .await
            }
            None => {
                self.client
                    .query(
                        &format!("SELECT {AUDIT_COLUMNS} FROM {AUDIT} WHERE seq > $1 ORDER BY seq LIMIT $2"),
                        &[Param::I64(after_seq), Param::I64(limit)],
                    )
                    .await
            }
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
                prev_hash: t(12)?,
                hash: t(13)?,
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
/// numbers, each row's hash, each row's link to the one before.
pub fn verify_chain(rows: &[AuditRow], mut prev_seq: i64, mut prev_hash: String) -> Result<(), String> {
    for r in rows {
        if r.seq != prev_seq + 1 {
            return Err(format!("audit row {} follows {prev_seq}: rows are missing", r.seq));
        }
        if r.prev_hash != prev_hash {
            return Err(format!("audit row {} does not link to row {prev_seq}", r.seq));
        }
        if r.compute_hash() != r.hash {
            return Err(format!("audit row {} was altered: its hash does not match", r.seq));
        }
        prev_seq = r.seq;
        prev_hash = r.hash.clone();
    }
    Ok(())
}

/// What a grant row's op is, from what the admin names.
pub fn ops_named(s: &str) -> Result<Ops, String> {
    Ok(match s {
        "wrap" => Ops { wrap: true, unwrap: false },
        "unwrap" => Ops { wrap: false, unwrap: true },
        "both" | "wrap,unwrap" | "unwrap,wrap" => Ops { wrap: true, unwrap: true },
        other => return Err(format!("'{other}': wrap, unwrap or both")),
    })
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
        r
    }

    #[test]
    fn the_chain_verifies_and_any_change_breaks_it() {
        let a = row(1, GENESIS);
        let b = row(2, &a.hash);
        let c = row(3, &b.hash);
        let rows = vec![a.clone(), b.clone(), c.clone()];
        verify_chain(&rows, 0, GENESIS.to_string()).unwrap();
        let mut altered = rows.clone();
        altered[1].outcome = "denied".into();
        assert!(verify_chain(&altered, 0, GENESIS.to_string()).unwrap_err().contains("altered"));
        assert!(verify_chain(&[a.clone(), c.clone()], 0, GENESIS.to_string()).unwrap_err().contains("missing"));
        let mut relinked = c.clone();
        relinked.prev_hash = a.hash.clone();
        relinked.seq = 2;
        relinked.hash = relinked.compute_hash();
        // A row recomputed to fit still breaks the next link.
        assert!(verify_chain(&[a, relinked, c], 0, GENESIS.to_string()).is_err());
    }

    #[test]
    fn grant_names() {
        assert_eq!(ops_named("both").unwrap(), Ops { wrap: true, unwrap: true });
        assert!(ops_named("all").is_err());
    }
}
