//! Maintenance a provisioning service asks for in a tenant's database, as
//! structured actions, never as SQL text:
//!
//! | method | path | does |
//! |---|---|---|
//! | POST | `/v1/shards/{id}/tenants/{name}/optimize` | one action (below), run in the tenant's database as the shard's operator |
//!
//! ```json
//! {"action": "create_index", "table": "t", "name": "adv_t_c", "columns": ["c", "d"]}
//! {"action": "create_index", "table": "t", "name": "adv_t_body_kind", "json": {"column": "body", "key": "kind"}}
//! {"action": "drop_index", "name": "adv_t_c"}
//! {"action": "vacuum", "table": "t", "full": false}
//! {"action": "move_table", "table": "t", "to": "disk" | "kv_disk" | "kv_s3"}
//! ```
//!
//! The statement is built here from names that are letters, digits and `_`
//! only, so nothing a caller sends is ever read as SQL. What it can do is
//! bounded on purpose:
//!
//! - an index it makes or drops is named `adv_…`: it never drops an index
//!   a customer made, and its own are recognisable;
//! - an index is plain (`CREATE INDEX IF NOT EXISTS`), never `UNIQUE`: it
//!   cannot make a write fail that worked before;
//! - a table moves between the disk and the key/value stores, never into
//!   memory (its rows would not survive a restart);
//! - a customer-controlled tenant is refused, as everywhere.
//!
//! The answer names the statement that ran: `{"statement", "done": true}`.

use rasterizeddb_gateway::api::{ApiContext, Reply};
use serde_json::{Value, json};

use crate::api::{EnterpriseApi, plain_name};

/// A table, column or index name this API writes into a statement bare:
/// letters, digits and `_`, starting with a letter or `_`, at most 63.
fn bare(name: &str) -> bool {
    let mut c = name.chars();
    c.next().is_some_and(|f| f.is_ascii_alphabetic() || f == '_') && name.len() <= 63 && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The statement of an action, or why it is refused.
pub(crate) fn statement(body: &Value) -> Result<String, String> {
    let text = |k: &str| body.get(k).and_then(Value::as_str).unwrap_or("");
    let known = |keys: &[&str]| -> Result<(), String> {
        match body.as_object().and_then(|o| o.keys().find(|k| !keys.contains(&k.as_str()))) {
            Some(k) => Err(format!("{k:?} is not a field of this action")),
            None => Ok(()),
        }
    };
    let table = || -> Result<&str, String> {
        let t = text("table");
        if bare(t) { Ok(t) } else { Err("the table's name is letters, digits and _".into()) }
    };
    let ours = || -> Result<&str, String> {
        let n = text("name");
        if bare(n) && n.starts_with("adv_") && n.len() > 4 { Ok(n) } else { Err("an index made or dropped here is named adv_…: letters, digits and _".into()) }
    };
    match text("action") {
        "create_index" => {
            known(&["action", "table", "name", "columns", "json"])?;
            let (t, n) = (table()?, ours()?);
            let on = match (body.get("columns"), body.get("json")) {
                (Some(Value::Array(cols)), None) => {
                    let cols: Vec<&str> = cols.iter().filter_map(Value::as_str).collect();
                    if cols.is_empty() || cols.len() > 8 || cols.len() != body["columns"].as_array().map_or(0, Vec::len) || !cols.iter().all(|c| bare(c)) {
                        return Err("columns: one to eight column names of letters, digits and _".into());
                    }
                    cols.join(", ")
                }
                (None, Some(j)) => {
                    let (c, k) = (j.get("column").and_then(Value::as_str).unwrap_or(""), j.get("key").and_then(Value::as_str).unwrap_or(""));
                    // The key goes into a string literal: nothing that could end it.
                    let key_ok = !k.is_empty() && k.len() <= 64 && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.');
                    if !bare(c) || !key_ok || j.as_object().is_some_and(|o| o.len() != 2) {
                        return Err("json: {\"column\": a column name, \"key\": a key of letters, digits, _, - and .}".into());
                    }
                    format!("({c}->>'{k}')")
                }
                _ => return Err("an index is on \"columns\" or on a \"json\" field, one of the two".into()),
            };
            Ok(format!("CREATE INDEX IF NOT EXISTS {n} ON {t} ({on})"))
        }
        "drop_index" => {
            known(&["action", "name"])?;
            Ok(format!("DROP INDEX IF EXISTS {}", ours()?))
        }
        "vacuum" => {
            known(&["action", "table", "full"])?;
            let full = match body.get("full") {
                None | Some(Value::Bool(false)) => "",
                Some(Value::Bool(true)) => "FULL ",
                _ => return Err("full is true or false".into()),
            };
            Ok(format!("VACUUM {full}{}", table()?))
        }
        "move_table" => {
            known(&["action", "table", "to"])?;
            let to = match text("to") {
                "disk" => "disk",
                "kv_disk" => "kv:kv_disk",
                "kv_s3" => "kv:kv_s3",
                _ => return Err("a table moves to disk, kv_disk or kv_s3 (never into memory here)".into()),
            };
            Ok(format!("STORAGE MOVE TABLE {} TO '{to}'", table()?))
        }
        "" => Err("the body names an action: create_index, drop_index, vacuum or move_table".into()),
        other => Err(format!("{other:?} is not an action: create_index, drop_index, vacuum or move_table")),
    }
}

impl EnterpriseApi {
    /// `POST /v1/shards/{id}/tenants/{name}/optimize`.
    pub(crate) async fn optimize(&self, ctx: &ApiContext, shard: u32, database: &str, body: &Value) -> Reply {
        if !plain_name(database) {
            return (400, json!({ "error": "a tenant name is letters, digits and _, starting with a letter, at most 63 bytes" }));
        }
        if database == self.operator_database {
            return (400, json!({ "error": "that is the shards' operator database" }));
        }
        match self.show_tenant(ctx, shard, database).await {
            Ok(Some(t)) if t.get("mode").and_then(Value::as_str) == Some("customer") => {
                return (403, json!({ "error": "a customer-controlled tenant's tables are its own to maintain" }));
            }
            Ok(Some(_)) => {}
            Ok(None) => return (404, json!({ "error": format!("shard {shard} has no tenant {database}") })),
            Err(e) => return (502, json!({ "error": e })),
        }
        let sql = match statement(body) {
            Ok(s) => s,
            Err(e) => return (400, json!({ "error": e })),
        };
        match rasterizeddb_gateway::api::shard_query(&ctx.shared, shard, database, &self.shard_role, &[sql.clone()]).await {
            Ok(_) => (200, json!({ "database": database, "shard": shard, "statement": sql, "done": true })),
            // What the engine refused (no such table or column, a table
            // already there): the caller's to read, never a gateway fault.
            Err(e) => (409, json!({ "error": e, "statement": sql })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optimize_builds_only_the_statements_it_names() {
        let ok = |v: Value| statement(&v).unwrap();
        assert_eq!(ok(json!({ "action": "create_index", "table": "events", "name": "adv_events_at", "columns": ["at"] })), "CREATE INDEX IF NOT EXISTS adv_events_at ON events (at)");
        assert_eq!(ok(json!({ "action": "create_index", "table": "t", "name": "adv_t_a_b", "columns": ["a", "b"] })), "CREATE INDEX IF NOT EXISTS adv_t_a_b ON t (a, b)");
        assert_eq!(
            ok(json!({ "action": "create_index", "table": "events", "name": "adv_events_body_kind", "json": { "column": "body", "key": "kind" } })),
            "CREATE INDEX IF NOT EXISTS adv_events_body_kind ON events ((body->>'kind'))"
        );
        assert_eq!(ok(json!({ "action": "drop_index", "name": "adv_events_at" })), "DROP INDEX IF EXISTS adv_events_at");
        assert_eq!(ok(json!({ "action": "vacuum", "table": "events" })), "VACUUM events");
        assert_eq!(ok(json!({ "action": "vacuum", "table": "events", "full": true })), "VACUUM FULL events");
        assert_eq!(ok(json!({ "action": "move_table", "table": "events", "to": "disk" })), "STORAGE MOVE TABLE events TO 'disk'");
        assert_eq!(ok(json!({ "action": "move_table", "table": "events", "to": "kv_s3" })), "STORAGE MOVE TABLE events TO 'kv:kv_s3'");
    }

    #[test]
    fn optimize_refuses_anything_that_could_be_read_as_sql() {
        for bad in [
            json!({ "action": "create_index", "table": "t; DROP TABLE x", "name": "adv_a", "columns": ["a"] }),
            json!({ "action": "create_index", "table": "t", "name": "mine", "columns": ["a"] }),
            json!({ "action": "create_index", "table": "t", "name": "adv_", "columns": ["a"] }),
            json!({ "action": "create_index", "table": "t", "name": "adv_a", "columns": ["a) ; DROP TABLE x --"] }),
            json!({ "action": "create_index", "table": "t", "name": "adv_a", "columns": [] }),
            json!({ "action": "create_index", "table": "t", "name": "adv_a", "columns": ["a", 7] }),
            json!({ "action": "create_index", "table": "t", "name": "adv_a", "columns": ["a"], "json": { "column": "b", "key": "k" } }),
            json!({ "action": "create_index", "table": "t", "name": "adv_a", "json": { "column": "b", "key": "k') ; DROP" } }),
            json!({ "action": "create_index", "table": "t", "name": "adv_a", "json": { "column": "b", "key": "k", "x": 1 } }),
            json!({ "action": "create_index", "table": "t", "name": "adv_a", "columns": ["a"], "unique": true }),
            json!({ "action": "drop_index", "name": "orders_pkey" }),
            json!({ "action": "drop_index", "name": "adv_a", "table": "t" }),
            json!({ "action": "vacuum", "table": "t", "full": "yes" }),
            json!({ "action": "vacuum", "table": "\"t\"" }),
            json!({ "action": "move_table", "table": "t", "to": "memory" }),
            json!({ "action": "move_table", "table": "t", "to": "memory:" }),
            json!({ "action": "move_table", "table": "t", "to": "/tmp" }),
            json!({ "action": "run", "sql": "DROP TABLE t" }),
            json!({}),
            Value::Null,
        ] {
            assert!(statement(&bad).is_err(), "{bad}");
        }
    }
}
