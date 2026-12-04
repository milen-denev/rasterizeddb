//! A tenant's privacy mode (docs/customer-keys.md): **managed** (the
//! default: the operator keeps access for support and recovery, and the keys
//! are the service's) or **customer-controlled** (the operator cannot read
//! the customer's data):
//!
//! ```sql
//! CREATE TENANT acme OWNER acme_admin PASSWORD '…' MODE customer KEY 'kms+https://…' APPROVER 'mldsa65:…';
//! ALTER TENANT acme SET MODE customer KEY 'kms+https://…' [APPROVER 'mldsa65:…'] [APPROVAL 'rdbapprove1.…'];
//! ALTER TENANT acme SET MODE managed APPROVAL 'rdbapprove1.…';
//! ALTER TENANT acme RESET PASSWORD 'SCRAM-SHA-256$…' [APPROVAL 'rdbapprove1.…'];
//! ```
//!
//! What customer-controlled means here:
//! - **Lock-out.** The operator's roles are not in the database (the core
//!   copies only its OWNER into it, and removes the operator's at a switch),
//!   and [`crate::tenancy::StrictTenancy`] refuses any operator session into
//!   it, on every protocol and under trust login too.
//! - **Keys.** The database is encrypted at rest under its own data key,
//!   wrapped by the customer's key (`KEY`), and its backups are sealed under
//!   it (core `tde`).
//! - **The narrow path.** What the operator may still do inside the
//!   database is one statement, the owner's password reset, run by the server
//!   on its behalf (`ALTER DATABASE … ALTER ROLE … PASSWORD`), and only with
//!   the customer's approval: an Ed25519-signed token over that very
//!   verifier (`tde::approval`), the verifier computed by the customer, so
//!   the operator relays a password it never learns. Taking the database
//!   back to managed, or wrapping its key under another provider or approver,
//!   needs an approval too. Each approval is spent once.
//!
//! The approval rather than the directory alone: a reset the operator could
//! make by itself would set a password the operator knows, which is a way in;
//! the directory alone performing the statement only narrows what the
//! operator runs, not whether it can get in.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::Engine;

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum Privacy {
    #[default]
    Managed,
    Customer {
        /// The key provider the data key is wrapped by.
        provider: String,
        /// `mldsa65:<base64>` (or `ed25519:<base64>`), whose signature approves operator actions.
        approver: Option<String>,
    },
}

fn b64() -> base64::engine::GeneralPurpose {
    base64::engine::general_purpose::URL_SAFE_NO_PAD
}

impl Privacy {
    pub fn is_customer(&self) -> bool {
        matches!(self, Privacy::Customer { .. })
    }

    pub fn name(&self) -> &'static str {
        match self {
            Privacy::Managed => "managed",
            Privacy::Customer { .. } => "customer",
        }
    }

    /// The tenants file's column: `managed`, or
    /// `customer:<b64 provider>:<b64 approver | ->` (no whitespace).
    pub fn to_text(&self) -> String {
        match self {
            Privacy::Managed => "managed".to_string(),
            Privacy::Customer { provider, approver } => format!(
                "customer:{}:{}",
                b64().encode(provider),
                approver.as_ref().map_or("-".to_string(), |a| b64().encode(a))
            ),
        }
    }

    pub fn from_text(text: &str) -> Result<Privacy, String> {
        if text == "managed" {
            return Ok(Privacy::Managed);
        }
        let mut parts = text.split(':');
        let (Some("customer"), Some(provider), Some(approver), None) = (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(format!("{text:?} is not a privacy mode"));
        };
        let decode = |p: &str| {
            b64()
                .decode(p)
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .ok_or_else(|| format!("{text:?} is not a privacy mode"))
        };
        Ok(Privacy::Customer {
            provider: decode(provider)?,
            approver: if approver == "-" { None } else { Some(decode(approver)?) },
        })
    }

    /// The provider without its query, for `SHOW TENANTS`.
    pub fn shown_provider(&self) -> String {
        match self {
            Privacy::Managed => String::new(),
            Privacy::Customer { provider, .. } => provider.split('?').next().unwrap_or("").to_string(),
        }
    }
}

/// What an approval permits, armed by the tenant statement that checked it
/// and spent by the one statement it rewrote to (the policy hooks
/// `may_change_encryption` and `may_set_password`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Permit {
    /// `ALTER DATABASE name ENCRYPTION …` with this change text.
    Encryption { database: String, change: String },
    /// `ALTER DATABASE name ALTER ROLE role PASSWORD '<password>'`.
    Password { database: String, role: String, password: String },
}

/// Armed permits, each good for a minute and once.
#[derive(Default)]
pub struct Permits(Mutex<Vec<(Instant, Permit)>>);

impl Permits {
    pub fn arm(&self, permit: Permit) {
        let mut permits = self.0.lock().unwrap();
        permits.retain(|(at, _)| at.elapsed() < Duration::from_secs(60));
        permits.push((Instant::now(), permit));
    }

    /// Spends the permit equal to `wanted`, if one is armed and fresh.
    pub fn spend(&self, wanted: &Permit) -> bool {
        let mut permits = self.0.lock().unwrap();
        permits.retain(|(at, _)| at.elapsed() < Duration::from_secs(60));
        match permits.iter().position(|(_, p)| p == wanted) {
            Some(i) => {
                permits.remove(i);
                true
            }
            None => false,
        }
    }

    /// Drops what was armed for `database` (its statements failed before
    /// they spent it).
    pub fn disarm(&self, database: &str) {
        self.0.lock().unwrap().retain(|(_, p)| match p {
            Permit::Encryption { database: d, .. } | Permit::Password { database: d, .. } => d != database,
        });
    }
}

/// The nonces of approvals already used, until they expire: one line
/// `nonce expires` each, beside the tenants file, rewritten atomically. A
/// token replayed after a restart is refused too.
pub struct Spent {
    path: Option<PathBuf>,
    nonces: Mutex<BTreeMap<String, u64>>,
}

pub fn now_unix() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

impl Spent {
    pub fn open(path: Option<PathBuf>) -> Result<Spent, String> {
        let mut nonces = BTreeMap::new();
        if let Some(p) = &path {
            match std::fs::read_to_string(p) {
                Ok(text) => {
                    for line in text.lines().filter(|l| !l.trim().is_empty()) {
                        let (nonce, expires) = line
                            .split_once(' ')
                            .and_then(|(n, e)| e.trim().parse::<u64>().ok().map(|e| (n.to_string(), e)))
                            .ok_or_else(|| format!("{}: a malformed line {line:?}", p.display()))?;
                        nonces.insert(nonce, expires);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{}: {e}", p.display())),
            }
        }
        Ok(Spent { path, nonces: Mutex::new(nonces) })
    }

    /// Records `nonce` as used, durably, or refuses one already used.
    pub fn spend(&self, nonce: &str, expires: u64) -> Result<(), String> {
        let mut nonces = self.nonces.lock().unwrap();
        let now = now_unix();
        nonces.retain(|_, e| *e > now);
        if nonces.contains_key(nonce) {
            return Err("the approval token was already used".to_string());
        }
        nonces.insert(nonce.to_string(), expires);
        let Some(path) = &self.path else {
            nonces.remove(nonce);
            return Err("tenants_file is not set, so approvals cannot be recorded".to_string());
        };
        let text: String = nonces.iter().map(|(n, e)| format!("{n} {e}\n")).collect();
        let tmp = path.with_extension("approvals.tmp");
        let written = std::fs::write(&tmp, text)
            // Opened for writing: Windows refuses to flush a read-only handle.
            .and_then(|()| std::fs::OpenOptions::new().write(true).open(&tmp).and_then(|f| f.sync_all()))
            .and_then(|()| std::fs::rename(&tmp, path));
        if let Err(e) = written {
            nonces.remove(nonce);
            return Err(format!("{}: {e}", path.display()));
        }
        Ok(())
    }
}

/// The single-quoted literal following the whole word `keyword` in `t`
/// (case-insensitive), unescaped: `None` when the keyword is absent.
pub fn literal_after(t: &str, keyword: &str) -> Option<Result<String, String>> {
    let up = t.to_ascii_uppercase();
    let kw = keyword.to_ascii_uppercase();
    let mut from = 0;
    let at = loop {
        let i = up[from..].find(&kw)? + from;
        let before_ok = i == 0 || up.as_bytes()[i - 1].is_ascii_whitespace();
        let after = up.as_bytes().get(i + kw.len());
        if before_ok && after.is_some_and(|b| b.is_ascii_whitespace() || *b == b'\'') {
            break i + kw.len();
        }
        from = i + kw.len();
    };
    let rest = t[at..].trim_start();
    let Some(body) = rest.strip_prefix('\'') else {
        return Some(Err(format!("{keyword} takes a quoted string")));
    };
    let mut out = String::new();
    let mut chars = body.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            if chars.peek() == Some(&'\'') {
                out.push('\'');
                chars.next();
                continue;
            }
            return Some(Ok(out));
        }
        out.push(c);
    }
    Some(Err(format!("{keyword}'s string is not closed")))
}

/// `'…'` as SQL writes it.
pub fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Checks the customer approved `action` with `argument` on `tenant`, and
/// spends the approval.
pub fn approve(
    spent: &Spent,
    approver: Option<&str>,
    token: Option<&str>,
    tenant: &str,
    action: &str,
    argument: &str,
) -> Result<(), String> {
    let approver = approver.ok_or_else(|| {
        format!("42501: tenant \"{tenant}\" is customer-controlled and registered no approver, so nothing can approve {action}")
    })?;
    let token = token.ok_or_else(|| {
        format!("42501: tenant \"{tenant}\" is customer-controlled: {action} needs the customer's APPROVAL token")
    })?;
    #[cfg(feature = "customer_keys")]
    {
        let approved = rasterizeddb_core::core::tde::approval::verify(approver, token, tenant, action, argument, now_unix())
            .map_err(|e| format!("42501: {e}"))?;
        spent.spend(&approved.nonce, approved.expires)
    }
    #[cfg(not(feature = "customer_keys"))]
    {
        let _ = (spent, approver, token, argument);
        Err("customer-held keys are not built into this server (feature customer_keys)".to_string())
    }
}

/// Checks an approver as it is registered.
pub fn check_approver(approver: &str) -> Result<(), String> {
    #[cfg(feature = "customer_keys")]
    {
        rasterizeddb_core::core::tde::approval::parse_approver(approver).map(|_| ())
    }
    #[cfg(not(feature = "customer_keys"))]
    {
        let _ = approver;
        Err("customer-held keys are not built into this server (feature customer_keys)".to_string())
    }
}
