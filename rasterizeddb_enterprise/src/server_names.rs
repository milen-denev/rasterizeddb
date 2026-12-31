//! What a statement may name of the server's own (strict tenant mode, T8 and
//! T9): a vault's key provider and a ledger's anchor sink are paths,
//! environment variables, shared libraries, devices or hosts of the machine
//! every customer shares. Naming one is the operator's.
//!
//! - **New names.** A customer's `CREATE VAULT … KEY PROVIDER`, `VAULT …
//!   ROTATE KEY TO`, `CREATE LEDGER TABLE … ANCHOR TO` and `ALTER LEDGER
//!   TABLE … ADD ANCHOR` are refused before anything named is looked at, in
//!   the same words whatever was named: the answer never tells whether a
//!   file is there.
//! - **Stored names.** A policy record an operator's session wrote carries a
//!   mark (`policy::operator_mark`). Only what such a record names, or what
//!   the enterprise configuration names (`vault_key`, `ledger_anchor`), is
//!   opened or written. A record from before the mark, which a customer may
//!   have written, is kept as it is and its names are left alone: rows go on
//!   being chained without the sink, and a vault does not open its provider,
//!   until the operator approves them (`ALTER LEDGER TABLE t ADD ANCHOR
//!   '<sink>'`, `VAULT v ROTATE KEY`).
//! - **No session.** A replica or a Raft follower applying another server's
//!   statement does not know who ran it, and refusing it would halt its
//!   stream: the names are recorded without the mark, so nothing is done
//!   with them here. Any other statement no session is known for is taken
//!   for a customer's.
//!
//! Without a tenancy policy a new name is a superuser's to give, as a storage
//! location is; a vault's or a ledger's owner goes on with those it has, and
//! the rest of the above does not apply.

use std::borrow::Cow;
use std::sync::OnceLock;

use parking_lot::Mutex;
use rasterizeddb_core::core::ledger_hooks;
use rasterizeddb_core::core::mvcc::owner::{self, OwnerKind};
use rasterizeddb_core::core::policy_hooks;

use crate::ledger::policy::{LedgerPolicy, operator_mark};

/// The one refusal: it repeats nothing of what was named.
pub(crate) const REFUSED: &str =
    "42501: key providers and anchors are the operator's to name: this login reaches its own database only";

/// The refusal where no tenancy policy is in force.
const NOT_A_SUPERUSER: &str = "42501: naming a key provider or an anchor needs a superuser";

/// Who runs the statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Asker {
    Operator,
    Customer,
    /// Another server's session: a replica or a Raft follower applies its
    /// statement here, which that server's own guard has admitted.
    Unknown,
}

/// Whether a tenancy policy is in force.
pub(crate) fn tenancy() -> bool {
    #[cfg(test)]
    if TEST_ASKER.with(|t| t.get()).is_some() {
        return true;
    }
    policy_hooks::installed()
}

/// Who runs the statement of this task.
pub(crate) fn asker() -> Asker {
    #[cfg(test)]
    if let Some(asker) = TEST_ASKER.with(|t| t.get()) {
        return asker;
    }
    let acts_for = owner::current().map(|o| o.kind);
    if acts_for == Some(OwnerKind::Replication) {
        return Asker::Unknown;
    }
    // As the front end said it (`policy_hooks::speaks_for_the_operator`).
    match ledger_hooks::speaks_for_the_operator() {
        None => without_session(acts_for),
        Some(true) => Asker::Operator,
        Some(false) => Asker::Customer,
    }
}

/// Who runs a statement no session said (`ledger_hooks::session`), by what
/// its lock owner acts for. A Raft follower applies its leader's statements
/// in a transaction it began itself (`shard::raft_apply`), a block with no
/// session; every client's block has one. All else is a client's that a front
/// end did not name, or the engine's own, which names nothing of the
/// server's: held to what a customer may do.
fn without_session(acts_for: Option<OwnerKind>) -> Asker {
    match acts_for {
        Some(OwnerKind::Replication | OwnerKind::Block) => Asker::Unknown,
        _ => Asker::Customer,
    }
}

/// `Err` unless this statement may name something of the server's. Without a
/// tenancy policy only a session that is no superuser's is refused: what no
/// session runs is the embedding program's own, or another server's statement
/// being applied.
pub(crate) fn may_name() -> Result<(), String> {
    match tenancy() {
        true if asker() != Asker::Operator => Err(REFUSED.to_string()),
        false if ledger_hooks::speaks_for_the_operator() == Some(false) => Err(NOT_A_SUPERUSER.to_string()),
        _ => Ok(()),
    }
}

/// The line a policy record that names a sink for the ledger `id` ends with:
/// the operator's mark, or none for a statement applied from another server.
/// `Err` for a customer's.
pub(crate) fn record_mark(id: u128) -> Result<String, String> {
    if !tenancy() {
        return may_name().map(|()| String::new());
    }
    match asker() {
        Asker::Operator => Ok(operator_mark(id)),
        Asker::Unknown => Ok(String::new()),
        Asker::Customer => Err(REFUSED.to_string()),
    }
}

/// Whether what the server names (its paths, its errors) is kept from this
/// statement.
pub(crate) fn held() -> bool {
    tenancy() && asker() != Asker::Operator
}

static PROVIDERS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();

/// A key provider the enterprise configuration names (`vault_key`).
pub(crate) fn configure_provider(uri: String) {
    PROVIDERS.get_or_init(Default::default).lock().push(uri);
}

/// Whether the vault of `policy` may open the provider `uri`.
#[cfg_attr(not(feature = "vault"), allow(dead_code))]
pub(crate) fn provider_approved(policy: &LedgerPolicy, uri: &str) -> bool {
    !tenancy()
        || policy.vouched.iter().any(|v| v == uri)
        || PROVIDERS.get().is_some_and(|p| p.lock().iter().any(|v| v == uri))
}

/// The sinks of `policy` its rows are anchored to. One the configuration
/// names too is written anyway, as every chain's.
pub(crate) fn sinks(policy: &LedgerPolicy) -> Cow<'_, [String]> {
    if policy.anchors.is_empty() || !tenancy() {
        return Cow::Borrowed(&policy.anchors);
    }
    Cow::Owned(policy.anchors.iter().filter(|a| policy.vouched.contains(a)).cloned().collect())
}

/// `e` without the server's paths, for a statement they are kept from.
pub(crate) fn without_paths(store: &str, e: String) -> String {
    if store.is_empty() || store.starts_with("memory:") || !held() {
        return e;
    }
    let dir = crate::ledger::store::chain_dir(store).display().to_string();
    e.replace(&dir, "the ledger's directory").replace(store, "the database's directory")
}

#[cfg(test)]
thread_local! {
    /// Who a test says runs its statements, under a tenancy policy: the
    /// installed policy is the process's, and other tests run beside it.
    static TEST_ASKER: std::cell::Cell<Option<Asker>> = const { std::cell::Cell::new(None) };
}

/// Runs `f` as `asker` would under a tenancy policy.
#[cfg(test)]
pub(crate) fn run_as<R>(asker: Asker, f: impl FnOnce() -> R) -> R {
    struct Back(Option<Asker>);
    impl Drop for Back {
        fn drop(&mut self) {
            TEST_ASKER.with(|t| t.set(self.0));
        }
    }
    let _back = Back(TEST_ASKER.with(|t| t.replace(Some(asker))));
    f()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rasterizeddb_core::core::row::schema::SpecialTable;

    #[test]
    fn only_what_the_operator_named_is_used_under_a_tenancy_policy() {
        let mut p = LedgerPolicy::new(SpecialTable::Ledger, 0, 0);
        p.anchors = vec!["dir:/planted".to_string(), "dir:/worm".to_string()];
        p.vouched = vec!["dir:/worm".to_string(), "file:/kek".to_string()];
        assert_eq!(sinks(&p).len(), 2, "without a policy all of them");
        assert!(provider_approved(&p, "file:/planted"));
        // Whoever writes the row or reads the vault: the operator too.
        for asker in [Asker::Operator, Asker::Customer, Asker::Unknown] {
            run_as(asker, || {
                assert_eq!(sinks(&p).to_vec(), ["dir:/worm"], "{asker:?}");
                assert!(!provider_approved(&p, "file:/planted"), "{asker:?}");
                assert!(provider_approved(&p, "file:/kek"), "{asker:?}");
            });
        }
    }

    #[test]
    fn a_statement_nobody_is_known_for_is_a_customers_unless_it_is_applied() {
        assert_eq!(without_session(None), Asker::Customer);
        for kind in [OwnerKind::Native, OwnerKind::Statement, OwnerKind::Auth, OwnerKind::Importer] {
            assert_eq!(without_session(Some(kind)), Asker::Customer, "{kind:?}");
        }
        // Refused, a follower's apply would halt it.
        for kind in [OwnerKind::Replication, OwnerKind::Block] {
            assert_eq!(without_session(Some(kind)), Asker::Unknown, "{kind:?}");
        }
    }

    /// Without a tenancy policy: a superuser names them, and so does what no
    /// session runs (an embedding program, a statement applied from another
    /// server). An owner is still shown what its vault or ledger has.
    #[tokio::test]
    async fn without_a_policy_a_superuser_names_providers_and_anchors() {
        let named = |superuser: bool| ledger_hooks::with_session("app".into(), superuser, superuser, async {
            (may_name(), record_mark(7), held())
        });
        assert_eq!(named(true).await, (Ok(()), Ok(String::new()), false));
        let refused: Result<(), String> = Err(NOT_A_SUPERUSER.to_string());
        assert_eq!(named(false).await, (refused.clone(), refused.map(|()| String::new()), false));
        assert_eq!((may_name(), record_mark(7), held()), (Ok(()), Ok(String::new()), false));
    }

    #[test]
    fn a_customers_error_names_no_path() {
        let e = || "/srv/rdb/acme/rdb_ledger/chain.log: denied (/srv/rdb/acme)".to_string();
        assert_eq!(without_paths("/srv/rdb/acme", e()), e());
        assert_eq!(run_as(Asker::Operator, || without_paths("/srv/rdb/acme", e())), e());
        let told = run_as(Asker::Customer, || without_paths("/srv/rdb/acme", e()));
        assert!(!told.contains("/srv") && told.contains("denied"), "{told}");
    }

    #[test]
    fn a_new_sink_is_marked_for_the_operator_and_refused_to_a_customer() {
        assert_eq!(record_mark(7).unwrap(), "");
        assert_eq!(run_as(Asker::Operator, || record_mark(7)).unwrap(), operator_mark(7));
        assert_eq!(run_as(Asker::Unknown, || record_mark(7)).unwrap(), "", "a replica records it, unmarked");
        assert_eq!(run_as(Asker::Customer, || record_mark(7)).unwrap_err(), REFUSED);
    }
}
