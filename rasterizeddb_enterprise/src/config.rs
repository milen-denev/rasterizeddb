//! The enterprise configuration file.
//!
//! ```text
//! tenant_mode strict
//! operator_database rasterizeddb
//! limit acme connections 50
//! limit acme statement_timeout_ms 60000
//! limit acme max_bytes 21474836480
//! shard_labels 3 region=eu-west tier=dedicated
//! policy eu_dedicated 0x0 0x800000000000 require region=eu-west exclusive
//! pinned_role acme alice
//! pinned_roles_file /var/lib/rasterizeddb/rdb_pinned_roles
//! tenants_file /var/lib/rasterizeddb/rdb_tenants
//! deny_statement CREATE DATABASE
//! deny_statement COPY * PROGRAM
//! feature branching off
//! ```
//!
//! `deny_statement` and `feature` (the statement gate, `crate::gate`) need
//! `tenant_mode strict`: they hold customers' sessions, never the
//! operator's.
//!
//! `#` starts a comment. A `policy` names a range of level-0 blocks, the
//! labels a shard must carry to hold it, and `exclusive` when no other
//! policy's range may share its shards. `pinned_role` lists the
//! per-user-shard roles this shard hosts; `pinned_roles_file` keeps more,
//! one `database role` a line, added and dropped at run time by `SHARD
//! HOST|UNHOST ROLE` (what the enterprise gateway's customers API sends).

use std::collections::BTreeMap;

use rasterizeddb_core::core::policy_hooks::TenantLimits;

#[derive(Clone, Debug, Default)]
pub struct EnterpriseConfig {
    pub tenant_mode_strict: bool,
    pub operator_database: String,
    /// The operator's role, refused in customer-controlled databases
    /// (`operator_role`, default `rasterized`: the bootstrap role and the
    /// gateway's shard role).
    pub operator_role: String,
    pub limits: BTreeMap<String, TenantLimits>,
    pub shard_labels: BTreeMap<u32, Vec<String>>,
    pub policies: Vec<Policy>,
    pub pinned_roles: Vec<(String, String)>,
    pub pinned_roles_file: Option<std::path::PathBuf>,
    /// Where `CREATE TENANT` keeps the tenant directory.
    pub tenants_file: Option<std::path::PathBuf>,
    /// T9: the hosts the server may connect out to (`host`, `host:port`,
    /// `*.suffix`), under strict tenant mode. Unset, nothing is held back.
    pub outbound_hosts: Option<Vec<String>>,
    /// Where ledger chains live (`ledger_dir /mnt/disk2/ledger`): another
    /// disk than the data.
    pub ledger_dir: Option<std::path::PathBuf>,
    /// Anchor sinks every ledger chain is anchored to (`ledger_anchor
    /// s3://bucket/prefix`, `ledger_anchor dir:/mnt/worm`).
    pub ledger_anchors: Vec<String>,
    /// Vault key providers by name (`vault_key name provider-uri`): under
    /// strict tenant mode, the ones a customer's vault may open though no
    /// operator's statement named them (`crate::server_names`).
    pub vault_keys: Vec<(String, String)>,
    /// Statements no customer may run (`deny_statement WORDS…`).
    pub deny_statements: Vec<crate::gate::DenyRule>,
    /// The features on for a database that sets none itself
    /// (`feature NAME on|off`; all on unless switched off).
    pub features: u32,
    /// Whether the shard takes new databases (`admission open` /
    /// `admission locked [db …]`; open unless set).
    pub admission: crate::admission::State,
    /// Where a run-time change of it is kept (`admission_file PATH`;
    /// beside the tenants file unless named).
    pub admission_file: Option<std::path::PathBuf>,
}

#[derive(Clone, Debug)]
pub struct Policy {
    pub name: String,
    pub lo: u64,
    pub hi: u64,
    /// `key=value` labels a shard must carry.
    pub require: Vec<String>,
    pub exclusive: bool,
}

fn block(s: &str) -> Result<u64, String> {
    match s.strip_prefix("0x") {
        Some(h) => u64::from_str_radix(h, 16),
        None => s.parse(),
    }
    .map_err(|_| format!("{s:?} is not a block number"))
}

impl EnterpriseConfig {
    pub fn parse(text: &str) -> Result<EnterpriseConfig, String> {
        let mut c = EnterpriseConfig {
            operator_database: "rasterizeddb".to_string(),
            operator_role: "rasterized".to_string(),
            features: crate::gate::DEFAULT,
            ..Default::default()
        };
        for (n, raw) in text.lines().enumerate() {
            let line = raw.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let bad = |what: &str| format!("line {}: {what}: {line:?}", n + 1);
            let w: Vec<&str> = line.split_whitespace().collect();
            match w.as_slice() {
                ["tenant_mode", "strict"] => c.tenant_mode_strict = true,
                ["tenant_mode", "off"] => c.tenant_mode_strict = false,
                ["operator_database", db] => c.operator_database = db.to_string(),
                ["operator_role", role] => c.operator_role = role.to_string(),
                ["limit", db, key, value] => {
                    let v: u64 = value.parse().map_err(|_| bad("not a number"))?;
                    let l = c.limits.entry(db.to_string()).or_default();
                    match *key {
                        "connections" => l.max_connections = Some(u32::try_from(v).map_err(|_| bad("too large"))?),
                        "max_bytes" => l.max_bytes = Some(v),
                        "statement_timeout_ms" => l.statement_timeout_ms = Some(v),
                        _ => return Err(bad("unknown limit")),
                    }
                }
                ["shard_labels", shard, labels @ ..] => {
                    let id: u32 = shard.parse().map_err(|_| bad("not a shard id"))?;
                    if labels.iter().any(|l| !l.contains('=')) {
                        return Err(bad("a label is key=value"));
                    }
                    c.shard_labels.insert(id, labels.iter().map(|l| l.to_string()).collect());
                }
                ["policy", name, lo, hi, "require", rest @ ..] => {
                    let exclusive = rest.last() == Some(&"exclusive");
                    let require: Vec<String> =
                        rest.iter().filter(|l| **l != "exclusive").map(|l| l.to_string()).collect();
                    if require.iter().any(|l| !l.contains('=')) {
                        return Err(bad("a label is key=value"));
                    }
                    let (lo, hi) = (block(lo)?, block(hi)?);
                    if lo >= hi {
                        return Err(bad("an empty range"));
                    }
                    c.policies.push(Policy { name: name.to_string(), lo, hi, require, exclusive });
                }
                ["pinned_role", db, role] => c.pinned_roles.push((db.to_string(), role.to_string())),
                ["tenants_file", path] => c.tenants_file = Some(path.into()),
                ["admission", rest @ ..] => c.admission = crate::admission::State::parse(rest).map_err(|e| bad(&e))?,
                ["admission_file", path] => c.admission_file = Some(path.into()),
                ["pinned_roles_file", path] => c.pinned_roles_file = Some(path.into()),
                ["outbound_hosts", hosts @ ..] => {
                    c.outbound_hosts.get_or_insert_with(Vec::new).extend(hosts.iter().map(|h| h.to_ascii_lowercase()));
                }
                ["ledger_dir", dir] => c.ledger_dir = Some(std::path::PathBuf::from(dir)),
                ["ledger_anchor", sink] => c.ledger_anchors.push(sink.to_string()),
                ["vault_key", name, provider] => c.vault_keys.push((name.to_string(), provider.to_string())),
                ["deny_statement", words @ ..] => c.deny_statements.push(crate::gate::DenyRule::parse(words).map_err(|e| bad(&e))?),
                ["feature", name, value] => {
                    let f = crate::gate::feature(name).ok_or_else(|| bad(&crate::gate::unknown_feature(name)))?;
                    if crate::gate::on_off(value).map_err(|e| bad(&e))? {
                        c.features |= f.bit;
                    } else {
                        c.features &= !f.bit;
                    }
                }
                _ => return Err(bad("unknown setting")),
            }
        }
        if !c.tenant_mode_strict && (!c.deny_statements.is_empty() || c.features != crate::gate::DEFAULT) {
            return Err("deny_statement and feature hold tenants' sessions: they need `tenant_mode strict`".to_string());
        }
        Ok(c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_config_reads_deny_statements_and_features() {
        let c = EnterpriseConfig::parse(
            "tenant_mode strict\ndeny_statement CREATE DATABASE\ndeny_statement copy * program\nfeature kv off\nfeature branching on\n",
        )
        .unwrap();
        assert_eq!(c.deny_statements.len(), 2);
        assert_eq!(c.deny_statements[1].text(), "COPY * PROGRAM");
        assert_eq!(c.features, crate::gate::DEFAULT & !crate::gate::KV);
        assert!(EnterpriseConfig::parse("tenant_mode strict\nfeature warp on").is_err());
        assert!(EnterpriseConfig::parse("tenant_mode strict\nfeature kv maybe").is_err());
        assert!(EnterpriseConfig::parse("deny_statement BACKUP").is_err(), "the gate needs strict tenant mode");
        assert!(EnterpriseConfig::parse("tenant_mode strict\ndeny_statement").is_err());
    }
}
