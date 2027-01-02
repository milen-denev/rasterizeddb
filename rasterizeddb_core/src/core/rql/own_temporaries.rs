//! The session's temporary tables, for what lists relations by name: the
//! catalogues and `'t'::regclass`.
//!
//! The engine keeps one under a name of its own (`pgwire::temp_tables`),
//! which no catalogue lists. The session's own are listed to it as PostgreSQL
//! lists them, in a schema `pg_temp_…`; another session's are listed to
//! nobody, where PostgreSQL shows their names.

use std::sync::{Arc, Mutex};

use crate::core::rql::catalog_model::Model;

/// The schema they are listed in, and its oid.
pub(crate) const SCHEMA: &str = "pg_temp_3";
pub(crate) const SCHEMA_OID: i64 = 16_383;

/// The temporary tables, by database and real name, that have rows of their
/// own in the catalogue's tables: a trigger, a policy, an owner and grants, a
/// constraint that is not enforced.
/// Whoever drops one takes those out with it.
static WITH_ROWS: std::sync::LazyLock<dashmap::DashSet<(u64, String)>> = std::sync::LazyLock::new(dashmap::DashSet::new);

/// Notes that rows are about to be written of the temporary table `real`.
pub(crate) fn note_rows(database: u64, real: &str) {
    WITH_ROWS.insert((database, real.to_string()));
}

/// Whether [`note_rows`] was told of `real`.
pub(crate) fn has_rows(database: u64, real: &str) -> bool {
    WITH_ROWS.contains(&(database, real.to_string()))
}

/// Deletes the catalogue's rows of the temporary table `real`, which is gone.
pub(crate) async fn delete_rows(database: &rclite::Arc<crate::core::database::Database>, real: &str) {
    use crate::core::rql::{policies, privileges, triggers};
    if !has_rows(database.id, real) {
        return;
    }
    let filter = format!("relation = {}", crate::auth::quote(real));
    let mut deleted = triggers::remove_table(database, real, None).await;
    deleted = deleted.and(policies::remove(database, real, None, None).await);
    deleted = deleted.and(privileges::delete_where(database, &filter, None).await);
    deleted = deleted.and(crate::core::rql::comments::forget_unenforced(database, real).await);
    match deleted {
        Ok(()) => _ = WITH_ROWS.remove(&(database.id, real.to_string())),
        Err(e) => log::warn!("the triggers, policies and grants of a temporary table that is gone could not be deleted: {e}"),
    }
}

/// Each table as (the name the session writes, the real one).
pub(crate) type Own = Arc<[(String, String)]>;

tokio::task_local! {
    static OWN: Own;
    /// The catalogue's model of the running statement, when it lists them.
    static MODEL: Mutex<Option<Arc<Model>>>;
    /// The session that runs the statement, when it has functions in
    /// `pg_temp`.
    static SESSION: u64;
}

/// Runs `run` with `session` for [`session`]; `None` leaves what there is.
pub(crate) async fn of_session<F: std::future::Future>(session: Option<u64>, run: F) -> F::Output {
    match session {
        Some(session) => SESSION.scope(session, run).await,
        None => run.await,
    }
}

/// The number of the running statement's session, when it has functions in
/// `pg_temp`: a body calls one by a name that is another function's in
/// another session.
pub(crate) fn session() -> Option<u64> {
    SESSION.try_with(|session| *session).ok()
}

/// Runs `run` with `own` for [`all`]; `None` leaves what there is.
pub(crate) async fn listing<F: std::future::Future>(own: Option<Own>, run: F) -> F::Output {
    match own {
        Some(own) => OWN.scope(own, MODEL.scope(Mutex::new(None), run)).await,
        None => run.await,
    }
}

/// The running statement's session's temporary tables; `None` outside one,
/// where nothing says whose the statement is.
pub(crate) fn all() -> Option<Own> {
    OWN.try_with(Clone::clone).ok()
}

/// Keeps `model`, which lists them, for the functions of this statement
/// alone: the model published for the database is read by every session.
pub(crate) fn keep_model(model: Arc<Model>) {
    let _ = MODEL.try_with(|kept| *kept.lock().unwrap_or_else(|e| e.into_inner()) = Some(model));
}

/// Runs `run`, whose functions read the catalogue by `model` alone: not by the
/// one published for the database, which another session's statement replaces
/// meanwhile, and which an entry of a Raft group's log has none of.
pub(crate) async fn reading<F: std::future::Future>(model: Arc<Model>, run: F) -> F::Output {
    MODEL.scope(Mutex::new(Some(model)), run).await
}

/// [`reading`] of what waits for nothing.
#[cfg(feature = "logical_replication")]
pub(crate) fn reading_now<R>(model: Arc<Model>, run: impl FnOnce() -> R) -> R {
    MODEL.sync_scope(Mutex::new(Some(model)), run)
}

/// The model [`keep_model`] kept.
pub(crate) fn kept_model() -> Option<Arc<Model>> {
    MODEL.try_with(|kept| kept.lock().unwrap_or_else(|e| e.into_inner()).clone()).ok().flatten()
}

/// Whether `name` is one of them.
pub(crate) fn holds(name: &str) -> bool {
    OWN.try_with(|own| own.iter().any(|(n, _)| n == name)).unwrap_or(false)
}

/// The real name of the one the session calls `name`.
pub(crate) fn real_name(name: &str) -> Option<String> {
    OWN.try_with(|own| own.iter().find(|(n, _)| n == name).map(|(_, real)| real.clone())).ok().flatten()
}

/// `text` with the real name `real` as the session wrote it: the names the
/// table's indexes and constraints were given after it, and what they say.
pub(crate) fn as_written(text: &str, name: &str, real: &str) -> String {
    use crate::core::rql::catalog_views::pg_ident;
    let text = text.replace(&format!("public.{}", pg_ident(real)), &format!("{SCHEMA}.{}", pg_ident(name))).replace(real, name);
    // (An index given a name has the session's before it.)
    crate::core::rql::temp_views::as_shown(&text).unwrap_or(text)
}

/// A view's query with each of `own` in it as the session wrote it, for
/// `pg_get_viewdef`: the text kept names them by their real names, with the
/// written one after it as an alias.
pub(crate) fn as_written_by(text: &str, own: &[(String, String)]) -> String {
    let mut out = text.to_string();
    for (name, real) in own.iter().filter(|(_, real)| text.contains(real.as_str())) {
        let shown = crate::core::rql::catalog_views::pg_ident(name);
        let quoted = format!("\"{real}\"");
        for alias in [shown.as_str(), &format!("\"{}\"", name.replace('"', "\"\""))] {
            out = out.replace(&format!("{quoted} AS {alias}"), &shown);
        }
        out = out.replace(&quoted, &shown).replace(real.as_str(), &shown);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_views_query_is_shown_with_the_names_its_session_wrote() {
        let own = [("t".to_string(), "__cte_tmp_00000000000000ab_t".to_string()), ("T x".to_string(), "__cte_tmp_00000000000000ab_T x".to_string())];
        let of = |text: &str| as_written_by(text, &own);
        assert_eq!(of("SELECT t.a FROM \"__cte_tmp_00000000000000ab_t\" AS t"), "SELECT t.a FROM t");
        assert_eq!(of("SELECT u.a FROM \"__cte_tmp_00000000000000ab_t\" AS u"), "SELECT u.a FROM t AS u");
        assert_eq!(of("SELECT a FROM \"__cte_tmp_00000000000000ab_T x\" AS \"T x\""), "SELECT a FROM \"T x\"");
        assert_eq!(of("SELECT 1 AS t"), "SELECT 1 AS t");
    }
}
