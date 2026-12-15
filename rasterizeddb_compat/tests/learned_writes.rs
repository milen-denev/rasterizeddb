//! A prepared keyed `UPDATE` or `DELETE` that has run twice the same way is
//! run from a learned template (`pgwire::learned_write`): the text the
//! executor takes, with only the values exchanged. The template is only ever
//! allowed to be faster, never different: every write here runs prepared on
//! one table and as plain text on its twin, and the two tables and the row
//! counts must agree; the engine's count of template runs says which path
//! answered.

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::pgwire::{LEARNED_WRITE_RUNS, TlsMode};
use std::sync::atomic::Ordering;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

fn runs() -> u64 {
    LEARNED_WRITE_RUNS.load(Ordering::Relaxed)
}

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.unwrap_or_else(|e| panic!("connect {url}: {e}"));
    tokio::spawn(conn);
    c
}

/// Runs `sql` as text; the rows it affected.
async fn text(c: &Client, sql: &str) -> u64 {
    let mut n = 0;
    for m in c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")) {
        if let SimpleQueryMessage::CommandComplete(k) = m {
            n = k;
        }
    }
    n
}

async fn dump(c: &Client, table: &str) -> Vec<String> {
    let mut out = Vec::new();
    for m in c.simple_query(&format!("SELECT k, n, s FROM {table} ORDER BY k")).await.expect("dump") {
        if let SimpleQueryMessage::Row(r) = m {
            out.push((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"));
        }
    }
    out
}

async fn seed(c: &Client, table: &str) {
    text(c, &format!("CREATE TABLE {table} (k BIGINT PRIMARY KEY, n BIGINT NOT NULL, s TEXT)")).await;
    let values = (1..=40).map(|k| format!("({k}, {}, 'row {k}')", k * 10)).collect::<Vec<_>>().join(", ");
    text(c, &format!("INSERT INTO {table} VALUES {values}")).await;
}

fn quoted(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_learned_write_writes_what_the_text_writes() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c, "lw_p").await;
    seed(&c, "lw_t").await;

    let add = c.prepare("UPDATE lw_p SET n = n + $1 WHERE k = $2").await.expect("prepare add");
    let set = c.prepare("UPDATE lw_p SET s = $1 WHERE k = $2").await.expect("prepare set");
    let both = c.prepare("UPDATE lw_p SET n = n - $1, s = $2 WHERE k = $3 AND n = $4").await.expect("prepare both");
    let del = c.prepare("DELETE FROM lw_p WHERE k = $1").await.expect("prepare del");

    let before = runs();
    // Positive, negative and zero numbers, keys that are there and not.
    for (i, (delta, k)) in [(1i64, 1i64), (5, 2), (-3, 3), (7, 99), (0, 4), (-12, 1), (1_000_000_000_000, 5), (4, 2), (9, 1), (2, 77)]
        .into_iter()
        .enumerate()
    {
        let p = c.execute(&add, &[&delta, &k]).await.unwrap_or_else(|e| panic!("add {i}: {e}"));
        let t = text(&c, &format!("UPDATE lw_t SET n = n + {delta} WHERE k = {k}")).await;
        assert_eq!(p, t, "add {delta} to {k}: rows");
        assert_eq!(dump(&c, "lw_p").await, dump(&c, "lw_t").await, "after add {delta} to {k}");
    }
    assert!(runs() >= before + 3, "the adds ran from the template: {} → {}", before, runs());

    // Text values: plain, with a quote, a backslash, a `$1` inside, empty,
    // a number as text, a multi-byte character, and NULL.
    let before = runs();
    let texts: [Option<&str>; 12] = [
        Some("alpha"),
        Some("beta gamma"),
        Some("it's"),
        Some("a\\b"),
        Some("$1 and $2"),
        Some(""),
        Some("42"),
        Some("-7"),
        Some("naïve ünïcode"),
        None,
        Some("delta"),
        Some("WHERE k = 1"),
    ];
    for (i, s) in texts.into_iter().enumerate() {
        let k = (i as i64 % 6) + 1;
        let p = c.execute(&set, &[&s, &k]).await.unwrap_or_else(|e| panic!("set {s:?}: {e}"));
        let lit = s.map(quoted).unwrap_or_else(|| "NULL".to_string());
        let t = text(&c, &format!("UPDATE lw_t SET s = {lit} WHERE k = {k}")).await;
        assert_eq!(p, t, "set {s:?} at {k}: rows");
        assert_eq!(dump(&c, "lw_p").await, dump(&c, "lw_t").await, "after set {s:?} at {k}");
    }
    assert!(runs() > before, "some of the text sets ran from the template");

    // Two assignments and two conditions; the second condition often fails.
    for (i, (d, s, k)) in [(1i64, "x", 6i64), (2, "y", 7), (3, "z", 8), (4, "w", 9), (5, "v", 10), (6, "u", 6)].into_iter().enumerate() {
        let n = if i % 2 == 0 { k * 10 } else { -1 };
        let p = c.execute(&both, &[&d, &s, &k, &n]).await.unwrap_or_else(|e| panic!("both {i}: {e}"));
        let t = text(&c, &format!("UPDATE lw_t SET n = n - {d}, s = '{s}' WHERE k = {k} AND n = {n}")).await;
        assert_eq!(p, t, "both {i}: rows");
        assert_eq!(dump(&c, "lw_p").await, dump(&c, "lw_t").await, "after both {i}");
    }

    let before = runs();
    for k in [20i64, 21, 22, 22, 500, -4, 23, 24] {
        let p = c.execute(&del, &[&k]).await.unwrap_or_else(|e| panic!("del {k}: {e}"));
        let t = text(&c, &format!("DELETE FROM lw_t WHERE k = {k}")).await;
        assert_eq!(p, t, "delete {k}: rows");
        assert_eq!(dump(&c, "lw_p").await, dump(&c, "lw_t").await, "after delete {k}");
    }
    assert!(runs() >= before + 3, "the deletes ran from the template: {} → {}", before, runs());

    // Inside a block: committed, then rolled back, then a failed block.
    let before = runs();
    text(&c, "BEGIN").await;
    for k in [1i64, 2, 3] {
        c.execute(&add, &[&100i64, &k]).await.expect("add in block");
        text(&c, &format!("UPDATE lw_t SET n = n + 100 WHERE k = {k}")).await;
    }
    c.execute(&del, &[&30i64]).await.expect("delete in block");
    text(&c, "DELETE FROM lw_t WHERE k = 30").await;
    text(&c, "COMMIT").await;
    assert_eq!(dump(&c, "lw_p").await, dump(&c, "lw_t").await, "after a committed block");
    assert!(runs() >= before + 4, "writes in a block ran from the template");

    let kept = dump(&c, "lw_p").await;
    text(&c, "BEGIN").await;
    c.execute(&add, &[&1000i64, &4i64]).await.expect("add in block");
    c.execute(&del, &[&31i64]).await.expect("delete in block");
    text(&c, "ROLLBACK").await;
    assert_eq!(dump(&c, "lw_p").await, kept, "a rolled back block left nothing");

    text(&c, "BEGIN").await;
    assert!(c.simple_query("SELECT no_such_column FROM lw_p").await.is_err());
    let e = c.execute(&add, &[&1i64, &4i64]).await.expect_err("a failed block refuses a write");
    assert_eq!(e.code().map(|c| c.code().to_string()).as_deref(), Some("25P02"));
    text(&c, "ROLLBACK").await;
    assert_eq!(dump(&c, "lw_p").await, kept, "a failed block wrote nothing");

    // A read-only transaction refuses the write as the text path does.
    text(&c, "BEGIN READ ONLY").await;
    let e = c.execute(&add, &[&1i64, &4i64]).await.expect_err("read only");
    assert_eq!(e.code().map(|c| c.code().to_string()).as_deref(), Some("25006"));
    text(&c, "ROLLBACK").await;
    assert_eq!(dump(&c, "lw_p").await, kept);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_changes_under_a_learned_write_is_seen() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c, "ch_p").await;
    seed(&c, "ch_t").await;
    let add = c.prepare("UPDATE ch_p SET n = n + $1 WHERE k = $2").await.expect("prepare");
    let before = runs();
    for k in 1i64..=6 {
        c.execute(&add, &[&(k + 10), &k]).await.expect("add");
        text(&c, &format!("UPDATE ch_t SET n = n + {} WHERE k = {k}", k + 10)).await;
    }
    assert!(runs() >= before + 3, "learned");

    // A trigger made afterwards fires on the very next execution.
    for t in ["ch_p", "ch_t"] {
        text(
            &c,
            &format!(
                "CREATE FUNCTION {t}_mark() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.s := 'marked'; RETURN NEW; END; $$; \
                 CREATE TRIGGER {t}_trg BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION {t}_mark()"
            ),
        )
        .await;
    }
    for k in 1i64..=4 {
        c.execute(&add, &[&1i64, &k]).await.expect("add under a trigger");
        text(&c, &format!("UPDATE ch_t SET n = n + 1 WHERE k = {k}")).await;
    }
    assert_eq!(dump(&c, "ch_p").await, dump(&c, "ch_t").await, "under a trigger");
    assert!(dump(&c, "ch_p").await.iter().any(|r| r.ends_with("|marked")), "the trigger fired");
    text(&c, "DROP TRIGGER ch_p_trg ON ch_p; DROP TRIGGER ch_t_trg ON ch_t").await;

    // A column added, renamed and dropped: the statement still means what
    // its text says against the table as it is now.
    for t in ["ch_p", "ch_t"] {
        text(&c, &format!("ALTER TABLE {t} ADD COLUMN extra INT DEFAULT 7")).await;
    }
    for k in 1i64..=5 {
        c.execute(&add, &[&2i64, &k]).await.expect("add after ADD COLUMN");
        text(&c, &format!("UPDATE ch_t SET n = n + 2 WHERE k = {k}")).await;
    }
    assert_eq!(dump(&c, "ch_p").await, dump(&c, "ch_t").await, "after ADD COLUMN");
    text(&c, "ALTER TABLE ch_p RENAME COLUMN n TO m").await;
    assert!(c.execute(&add, &[&2i64, &1i64]).await.is_err(), "the column is gone by that name");
    text(&c, "ALTER TABLE ch_p RENAME COLUMN m TO n").await;
    for k in 1i64..=5 {
        c.execute(&add, &[&3i64, &k]).await.expect("add after the rename back");
        text(&c, &format!("UPDATE ch_t SET n = n + 3 WHERE k = {k}")).await;
    }
    assert_eq!(dump(&c, "ch_p").await, dump(&c, "ch_t").await, "after the renames");

    // A temporary table of the name takes the write, as it does for text.
    text(&c, "CREATE TEMP TABLE ch_p (k BIGINT PRIMARY KEY, n BIGINT NOT NULL, s TEXT)").await;
    text(&c, "INSERT INTO ch_p VALUES (1, 5, 'temp')").await;
    let kept = dump(&c, "ch_t").await;
    assert_eq!(c.execute(&add, &[&1i64, &1i64]).await.expect("add to the temp"), 1);
    assert_eq!(dump(&c, "ch_p").await, vec!["1|6|temp".to_string()]);
    text(&c, "DROP TABLE ch_p").await;
    assert_eq!(dump(&c, "ch_p").await, kept, "the permanent table was not written");

    // The table dropped and made again with other types.
    text(&c, "DROP TABLE ch_p").await;
    text(&c, "CREATE TABLE ch_p (k BIGINT PRIMARY KEY, n BIGINT NOT NULL, s TEXT)").await;
    text(&c, "INSERT INTO ch_p VALUES (1, 1, 'new'), (2, 2, 'new')").await;
    assert_eq!(c.execute(&add, &[&10i64, &2i64]).await.expect("add to the new table"), 1);
    assert_eq!(dump(&c, "ch_p").await, vec!["1|1|new".to_string(), "2|12|new".to_string()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_learned_write_asks_the_roles_rights_each_time() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    seed(&admin, "rr").await;
    text(&admin, "CREATE ROLE writer LOGIN PASSWORD 'pw'").await;
    text(&admin, "GRANT SELECT, UPDATE, DELETE ON rr TO writer").await;
    let w = connect(&server.url_as("writer", Some("pw"))).await;
    let add = w.prepare("UPDATE rr SET n = n + $1 WHERE k = $2").await.expect("prepare");
    let del = w.prepare("DELETE FROM rr WHERE k = $1").await.expect("prepare");
    let before = runs();
    for k in 1i64..=6 {
        assert_eq!(w.execute(&add, &[&(k + 10), &k]).await.expect("add"), 1);
        assert_eq!(w.execute(&del, &[&(k + 20)]).await.expect("del"), 1);
    }
    assert!(runs() >= before + 6, "a role's writes are learned: {} → {}", before, runs());

    text(&admin, "REVOKE UPDATE ON rr FROM writer").await;
    let e = w.execute(&add, &[&1i64, &1i64]).await.expect_err("revoked");
    assert_eq!(e.code().map(|c| c.code().to_string()).as_deref(), Some("42501"));
    assert_eq!(w.execute(&del, &[&30i64]).await.expect("delete is still granted"), 1);
    text(&admin, "GRANT UPDATE ON rr TO writer").await;
    assert_eq!(w.execute(&add, &[&1i64, &1i64]).await.expect("granted again"), 1);

    // Row-level security made afterwards hides rows from the next execution.
    text(&admin, "ALTER TABLE rr ENABLE ROW LEVEL SECURITY").await;
    text(&admin, "CREATE POLICY low ON rr USING (k <= 3)").await;
    assert_eq!(w.execute(&add, &[&1i64, &2i64]).await.expect("a visible row"), 1);
    assert_eq!(w.execute(&add, &[&1i64, &5i64]).await.expect("a hidden row"), 0);
    assert_eq!(w.execute(&del, &[&10i64]).await.expect("a hidden row"), 0);
    let rows = dump(&admin, "rr").await;
    assert!(rows.iter().any(|r| r.starts_with("10|")), "the hidden row is still there");
    assert!(rows.iter().any(|r| r.starts_with("5|65|")), "the hidden row was not changed: {rows:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn shapes_outside_the_template_still_run_as_text() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c, "sh").await;
    // RETURNING is outside the shape.
    let ret = c.prepare("UPDATE sh SET n = n + $1 WHERE k = $2 RETURNING n").await.expect("prepare");
    for k in 1i64..=5 {
        let rows = c.query(&ret, &[&1i64, &k]).await.expect("returning");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<_, i64>(0), k * 10 + 1);
    }
    // A value outside every class (a fraction into a NUMERIC) runs as text.
    text(&c, "CREATE TABLE nm (k BIGINT PRIMARY KEY, v DOUBLE PRECISION NOT NULL)").await;
    text(&c, "INSERT INTO nm VALUES (1, 0), (2, 0)").await;
    let f = c.prepare("UPDATE nm SET v = v + $1 WHERE k = $2").await.expect("prepare");
    for (i, d) in [0.5f64, 1.25, 2.0, -0.75, 1e10, 3.0].into_iter().enumerate() {
        let params: [&(dyn ToSql + Sync); 2] = [&d, &1i64];
        assert_eq!(c.execute(&f, &params).await.unwrap_or_else(|e| panic!("float {i}: {e}")), 1);
    }
    let got = c.simple_query("SELECT v FROM nm WHERE k = 1").await.expect("v");
    let v: f64 = got.iter().find_map(|m| if let SimpleQueryMessage::Row(r) = m { r.get(0).map(|s| s.parse().unwrap()) } else { None }).unwrap();
    assert_eq!(v, 0.5 + 1.25 + 2.0 - 0.75 + 1e10 + 3.0);
}
