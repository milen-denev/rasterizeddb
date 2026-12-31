//! Who is a superuser, where a tenancy policy holds a session to its own
//! database: decided from the operator's database alone. Asked of every role
//! and membership statement a session runs (pgwire, and with it the MySQL
//! and SQL Server ports, a `DO` block, a routine's body and `EXECUTE`; the
//! native protocol), after the engine's own rules. Without a policy nothing
//! is refused here. What the engine writes itself (a new database's roles, a
//! restore, a replica's rows) does not pass here.

use super::*;
use crate::auth::RoleStatement;
use crate::core::policy_hooks::{self, SessionContext, Standing};
use crate::core::rql::privileges::{self, AclRow, PrivilegeStatement};

pub(crate) type Refusal = (&'static str, String);

fn denied(what: &str) -> Refusal {
    ("42501", format!("permission denied: {what} is the server operator's to do"))
}

/// Whether the text running is the engine's own, not a session's.
fn engines_own(state: &SessionState) -> bool {
    !state.role_rights() || state.system_catalog || state.system_statement
}

/// The refusal of a role statement of a pgwire session.
pub(super) async fn of_role(database: &Arc<Database>, state: &SessionState, statement: &RoleStatement) -> Option<Refusal> {
    if engines_own(state) {
        return None;
    }
    role_statement(database, &state.policy_context(&database.name), state.standing(), statement, state.current_tx()).await
}

/// The refusal of `statement` run as `ctx`.
pub(crate) async fn role_statement(
    database: &Arc<Database>,
    ctx: &SessionContext<'_>,
    standing: Standing,
    statement: &RoleStatement,
    tx: Option<TxId>,
) -> Option<Refusal> {
    if !policy_hooks::held_to_its_database(ctx) {
        return None;
    }
    let names_operator = |name: &str| policy_hooks::tenancy().is_operator_role(name);
    if let Some(refusal) = made_superuser(statement, names_operator) {
        return Some(refusal);
    }
    if policy_hooks::speaks_for_the_operator(ctx, standing) || its_own(statement, ctx.role, standing) {
        return None;
    }
    for target in targets_of(statement) {
        if is_superuser(database, target, tx).await {
            return Some(denied("changing a superuser role"));
        }
    }
    None
}

/// Refuses a statement that would make a superuser, or a role of the name
/// the operator's sessions run under.
fn made_superuser(statement: &RoleStatement, names_operator: impl Fn(&str) -> bool) -> Option<Refusal> {
    match statement {
        RoleStatement::Create { is_superuser: true, .. } | RoleStatement::Alter { superuser: Some(true), .. } => {
            Some(denied("making a superuser"))
        }
        RoleStatement::Create { name, .. } | RoleStatement::Rename { to: name, .. } if names_operator(name) => {
            Some(denied("using this role name"))
        }
        _ => None,
    }
}

/// The roles a statement changes that are there already.
fn targets_of(statement: &RoleStatement) -> Vec<&str> {
    match statement {
        // (What a database's sessions start with is no role's: the operator's
        // own do not take it, `auth::role_settings`.)
        RoleStatement::Create { .. } | RoleStatement::DatabaseConfig { .. } => Vec::new(),
        RoleStatement::AlterPassword { name, .. }
        | RoleStatement::Alter { name, .. }
        | RoleStatement::Rename { name, .. }
        | RoleStatement::SetConfig { name, .. } => vec![name],
        RoleStatement::Drop { names, .. } => names.iter().map(String::as_str).collect(),
    }
}

/// A login's own password and settings are its own to change.
fn its_own(statement: &RoleStatement, role: &str, standing: Standing) -> bool {
    standing == Standing::Login
        && matches!(statement, RoleStatement::AlterPassword { name, .. } | RoleStatement::SetConfig { name, .. } if name == role)
}

async fn is_superuser(database: &Arc<Database>, role: &str, tx: Option<TxId>) -> bool {
    crate::auth::lookup_role_in(database, role, tx).await.is_some_and(|r| r.is_superuser)
}

/// The refusal of a membership in a superuser role, or in one that reaches
/// one, and of an object handed to a superuser by any but the operator. A
/// REVOKE is never refused here: it is how such a membership is ended.
pub(super) async fn of_privileges(
    database: &Arc<Database>,
    state: &SessionState,
    rows: &[AclRow],
    statement: &PrivilegeStatement,
) -> Option<Refusal> {
    let ctx = state.policy_context(&database.name);
    if engines_own(state) || !policy_hooks::held_to_its_database(&ctx) {
        return None;
    }
    let tx = state.current_tx();
    match statement {
        PrivilegeStatement::GrantRole { roles, .. } => {
            for role in reached(rows, roles) {
                if is_superuser(database, &role, tx).await {
                    return Some(denied("granting a superuser role"));
                }
            }
            None
        }
        PrivilegeStatement::OwnerTo { owner: to, .. } | PrivilegeStatement::ReassignOwned { to, .. } => {
            if policy_hooks::speaks_for_the_operator(&ctx, state.standing()) || !is_superuser(database, to, tx).await {
                return None;
            }
            Some(denied("handing an object to a superuser role"))
        }
        _ => None,
    }
}

/// `roles`, and every role one of them inherits or may take on.
fn reached(rows: &[AclRow], roles: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for role in roles {
        for r in privileges::roles_of(rows, role).into_iter().chain(privileges::settable_roles(rows, role)) {
            if !out.contains(&r) {
                out.push(r);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> RoleStatement {
        crate::auth::parse_role_statement(sql).unwrap_or_else(|| panic!("{sql}: no role statement")).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    fn refused(sql: &str) -> bool {
        made_superuser(&parsed(sql), |name| name == "operator").is_some()
    }

    #[test]
    fn every_spelling_that_makes_a_superuser_is_known() {
        for sql in [
            "CREATE ROLE a SUPERUSER",
            "CREATE USER a WITH LOGIN SUPERUSER PASSWORD 'x'",
            "create role \"A b\" createuser",
            "CREATE ROLE a -- plain\n SUPERUSER",
            "ALTER ROLE a SUPERUSER",
            "ALTER USER a WITH PASSWORD 'x' SUPERUSER",
            "CREATE ROLE operator",
            "CREATE USER \"operator\" PASSWORD 'x'",
            "ALTER ROLE a RENAME TO operator",
        ] {
            assert!(refused(sql), "{sql}");
        }
        // What the configuration API sends as the operator, and a tenant's
        // owner for itself.
        for sql in [
            "CREATE ROLE \"app\" LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB NOBYPASSRLS PASSWORD 'x'",
            "ALTER ROLE \"app\" NOSUPERUSER NOCREATEROLE CONNECTION LIMIT 5",
            "ALTER ROLE \"app\" PASSWORD 'SUPERUSER'",
            "ALTER ROLE operator PASSWORD 'x'",
            "ALTER ROLE a RENAME TO b",
            "DROP ROLE a",
        ] {
            assert!(!refused(sql), "{sql}");
        }
    }

    #[test]
    fn a_login_changes_its_own_password_and_no_role_taken_on_does() {
        let own = parsed("ALTER ROLE a PASSWORD 'x'");
        assert!(its_own(&own, "a", Standing::Login));
        assert!(!its_own(&own, "a", Standing::Acting));
        assert!(!its_own(&own, "b", Standing::Login));
        assert!(!its_own(&parsed("DROP ROLE a"), "a", Standing::Login));
    }

    #[test]
    fn a_role_reaches_what_its_memberships_do() {
        let member = |role: &str, of: &str, privilege: &str| AclRow {
            relation: format!("@role:{of}"),
            grantee: role.into(),
            privilege: privilege.into(),
            grantor: "x".into(),
            grantable: false,
        };
        let rows = [
            member("a", "b", "MEMBER"),
            member("a", "b", privileges::NOINHERIT),
            member("b", "c", "MEMBER"),
            member("d", "e", "MEMBER"),
        ];
        let found = reached(&rows, &["a".to_string()]);
        assert!(["a", "b", "c"].iter().all(|r| found.iter().any(|f| f == r)), "{found:?}");
        assert!(!found.iter().any(|f| f == "e"), "{found:?}");
    }
}
