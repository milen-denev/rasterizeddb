//! What a native-protocol statement goes through before the engine, and the
//! `ON CONFLICT` arbiter rule both protocols share.
//!
//! oxyredox, a proxy that reaches rdb over the native protocol alone, found
//! these on 2026-11-16: `CREATE UNIQUE INDEX` and `SELECT 1` were
//! "Unrecognized query"; `INSERT …; INSERT …` wrote the first row, reported
//! success and dropped the second; and `ON CONFLICT (rid) DO NOTHING`
//! reported 0 rows for a clash on a different unique column.

use rclite::Arc;

use super::*;

fn context(database: &Arc<Database>, authentication_required: bool) -> NativeContext {
    NativeContext { database: database.clone(), authentication_required, catalog: None, statement_timeout: None }
}

async fn send(context: &NativeContext, superuser: bool, sql: &str) -> Vec<u8> {
    process_incoming_queries(
        context.clone(),
        std::sync::Arc::new(rastcp::session::Principal::new("svc", superuser)),
        sql.as_bytes().to_vec(),
    )
    .await
}

/// Held by a test that turns the native path for roles on or off, or counts
/// what it answers: the switch is the process's.
static NATIVE_ROLE_PATH: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn text(response: &[u8]) -> String {
    String::from_utf8_lossy(response.get(1..).unwrap_or_default()).to_string()
}

async fn ok(context: &NativeContext, sql: &str) -> Vec<u8> {
    let r = send(context, true, sql).await;
    assert_ne!(r.first(), Some(&3), "{sql}: {}", text(&r));
    r
}

/// The rows an acknowledgement says the statement affected.
async fn affected(context: &NativeContext, sql: &str) -> u64 {
    let r = ok(context, sql).await;
    assert!(matches!(r.first(), Some(0) | Some(1)) && r.len() >= 9, "{sql}: {:?}", r);
    u64::from_le_bytes(r[1..9].try_into().expect("8 bytes"))
}

async fn refused(context: &NativeContext, sql: &str) -> String {
    let r = send(context, true, sql).await;
    assert_eq!(r.first(), Some(&3), "{sql} must fail, got {:?}", r.first());
    text(&r)
}

async fn rows(context: &NativeContext, sql: &str) -> Vec<crate::core::row::row::Row> {
    let r = ok(context, sql).await;
    assert_eq!(r.first(), Some(&2), "{sql}: {:?}", r.first());
    crate::core::row::row::vec_into_rows(&r[1..]).expect("rows")
}

async fn database() -> (tempfile::TempDir, Arc<Database>) {
    let dir = tempfile::tempdir().expect("dir");
    let database = Arc::new(Database::new(dir.path().to_str().expect("utf-8")).await);
    (dir, database)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unique_index_is_created_and_enforced_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE probe_t (id BIGINT PRIMARY KEY, c_email TEXT, c_n BIGINT)").await;
    ok(&c, "CREATE UNIQUE INDEX IF NOT EXISTS probe_t_email_uq ON probe_t (c_email)").await;
    // A re-run of a migration: tolerated, as the clause says.
    ok(&c, "CREATE UNIQUE INDEX IF NOT EXISTS probe_t_email_uq ON probe_t (c_email)").await;
    ok(&c, "CREATE UNIQUE INDEX probe_t_pair_uq ON probe_t (c_email, c_n)").await;
    // And the constraint form, with the engine's IF NOT EXISTS.
    ok(&c, "ALTER TABLE probe_t ADD CONSTRAINT IF NOT EXISTS probe_t_n_uq UNIQUE (c_n)").await;
    ok(&c, "ALTER TABLE probe_t ADD CONSTRAINT IF NOT EXISTS probe_t_n_uq UNIQUE (c_n)").await;

    assert_eq!(affected(&c, "INSERT INTO probe_t (id, c_email, c_n) VALUES (1, 'a@x', 1)").await, 1);
    let clash = refused(&c, "INSERT INTO probe_t (id, c_email, c_n) VALUES (2, 'a@x', 2)").await;
    assert!(clash.contains("duplicate"), "{clash}");
    let clash = refused(&c, "INSERT INTO probe_t (id, c_email, c_n) VALUES (3, 'b@x', 1)").await;
    assert!(clash.contains("duplicate"), "{clash}");
    let again = refused(&c, "CREATE UNIQUE INDEX probe_t_email_uq ON probe_t (c_email)").await;
    assert!(again.contains("already exists"), "{again}");

    // What a client checks at boot: every key, by name, through `pg_indexes`.
    let mut listed: Vec<String> = rows(&c, "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'probe_t'")
        .await
        .iter()
        .map(|r| String::from_utf8(r.columns[0].data.into_slice().to_vec()).expect("utf-8"))
        .collect();
    listed.sort();
    for name in ["probe_t_email_uq", "probe_t_n_uq", "probe_t_pair_uq", "probe_t_pkey"] {
        assert!(listed.iter().any(|l| l == name), "{name} missing from {listed:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_without_from_and_subqueries_answer_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE s (id BIGINT PRIMARY KEY, v TEXT)").await;
    ok(&c, "INSERT INTO s (id, v) VALUES (1, 'a')").await;

    assert_eq!(rows(&c, "SELECT 1").await.len(), 1);
    assert_eq!(rows(&c, "select 1;").await.len(), 1);
    assert_eq!(rows(&c, "SELECT now()").await.len(), 1);
    let yes = rows(&c, "SELECT EXISTS (SELECT 1 FROM s WHERE id = 1)").await;
    let no = rows(&c, "SELECT EXISTS (SELECT 1 FROM s WHERE id = 2)").await;
    assert_eq!((yes.len(), no.len()), (1, 1));
    assert_ne!(
        yes[0].columns[0].data.into_slice(),
        no[0].columns[0].data.into_slice(),
        "EXISTS must tell a present row from an absent one"
    );
    assert_eq!(rows(&c, "SELECT id FROM s WHERE id IN (SELECT id FROM s WHERE v = 'a')").await.len(), 1);
    // A comment is whitespace, wherever it sits.
    assert_eq!(rows(&c, "SELECT id FROM s -- the only row\n WHERE id = 1").await.len(), 1);
    assert_eq!(rows(&c, "SELECT id FROM s WHERE v = 'a' /* IN (SELECT ...) */").await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn several_statements_in_one_request_are_refused_and_none_runs() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)").await;

    let message = refused(&c, "INSERT INTO t (id) VALUES (10); INSERT INTO t (id) VALUES (11)").await;
    assert!(message.contains("one statement per request"), "{message}");
    refused(&c, "UPDATE t SET v = 'x' WHERE id = 10; DELETE FROM t WHERE id = 10").await;
    refused(&c, "SELECT 1; SELECT 2").await;
    assert!(rows(&c, "SELECT id FROM t").await.is_empty(), "nothing of a refused request may run");

    // One statement with a trailing `;`, or a `;` inside a string, is one.
    assert_eq!(affected(&c, "INSERT INTO t (id, v) VALUES (12, 'a;b');").await, 1);
    assert_eq!(rows(&c, "SELECT id FROM t WHERE v = 'a;b'").await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_needs_a_session_is_refused_by_name_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE t (id BIGINT PRIMARY KEY)").await;
    for sql in ["BEGIN", "begin transaction", "START TRANSACTION", "COMMIT", "ROLLBACK", "SAVEPOINT a"] {
        let m = refused(&c, sql).await;
        assert!(m.contains("transaction control"), "{sql}: {m}");
    }
    // A read with a CTE or a derived table runs since 1.2.3, as over pgwire;
    // a write with one still needs a session.
    assert_eq!(affected(&c, "INSERT INTO t (id) VALUES (1)").await, 1);
    assert_eq!(rows(&c, "WITH x AS (SELECT id FROM t) SELECT id FROM x").await.len(), 1);
    assert_eq!(rows(&c, "SELECT id FROM (SELECT id FROM t) d").await.len(), 1);
    let m = refused(&c, "WITH x AS (SELECT id FROM t) DELETE FROM t WHERE id IN (SELECT id FROM x)").await;
    assert!(m.contains("native protocol"), "{m}");
    let m = refused(&c, "INSERT INTO t (id) SELECT id + 1 FROM (SELECT id FROM t) d").await;
    assert!(m.contains("native protocol"), "{m}");
    let m = refused(&c, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE").await;
    assert!(m.contains("transaction blocks"), "{m}");
}

/// Administering the server takes a superuser over native as over pgwire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn administering_the_server_needs_a_superuser_over_native() {
    let (_dir, db) = database().await;
    let guarded = context(&db, true);
    for sql in ["BACKUP NOW", "RESTORE FROM 'x'", "SET CONFIG max_connections = 5", "KV FLUSHALL", "DROP DATABASE other"] {
        let r = send(&guarded, false, sql).await;
        assert_eq!(r.first(), Some(&3), "{sql}");
        assert!(text(&r).contains("permission denied"), "{sql}: {}", text(&r));
    }
    // Ordinary work is not gated.
    let r = send(&guarded, false, "CREATE TABLE mine (id BIGINT)").await;
    assert_ne!(r.first(), Some(&3), "{}", text(&r));
    // Nor is anything on a listener that asks nobody to authenticate.
    let open = context(&db, false);
    let r = send(&open, false, "SET CONFIG nonexistent_setting = 5").await;
    assert!(!text(&r).contains("permission denied"), "{}", text(&r));
}

/// `ON CONFLICT (k)` absorbs a clash on `k` alone; one on another unique key
/// is raised (PostgreSQL's 23505). Every path a row can take there: one row,
/// several, `INSERT … SELECT`, `ON CONSTRAINT`, `DO UPDATE`.
async fn the_arbiter_alone_is_absorbed_on(c: &NativeContext, t: &str) {
    let clash = |m: &str| m.contains("duplicate");
    // On the arbiter: absorbed.
    assert_eq!(affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id1', 1, 'a.example') ON CONFLICT (rid) DO NOTHING")).await, 1);
    assert_eq!(affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id1', 3, 'b.example') ON CONFLICT (rid) DO NOTHING")).await, 0);
    // On the arbiter and another key at once: still the arbiter's.
    assert_eq!(affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id1', 3, 'a.example') ON CONFLICT (rid) DO NOTHING")).await, 0);
    // The same when the arbiter is the key checked second: a check that
    // stopped at the first clash (the primary key) never saw it.
    assert_eq!(affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id1', 3, 'a.example') ON CONFLICT (c_domain) DO NOTHING")).await, 0);
    // On another key only: raised.
    let m = refused(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id2', 2, 'a.example') ON CONFLICT (rid) DO NOTHING")).await;
    assert!(clash(&m), "{m}");
    // No target: every key is an arbiter. The other key named: absorbed.
    assert_eq!(affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id2', 2, 'a.example') ON CONFLICT DO NOTHING")).await, 0);
    assert_eq!(affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id2', 2, 'a.example') ON CONFLICT (c_domain) DO NOTHING")).await, 0);
    // By constraint name.
    assert_eq!(
        affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id2', 2, 'a.example') ON CONFLICT ON CONSTRAINT {t}_domain_uq DO NOTHING")).await,
        0
    );
    let m = refused(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id2', 2, 'a.example') ON CONFLICT ON CONSTRAINT {t}_pkey DO NOTHING")).await;
    assert!(clash(&m), "{m}");
    // A name no constraint has is that error (42704), not the clash and not absorbed.
    for action in ["DO NOTHING", "DO UPDATE SET seq = 9"] {
        let m = refused(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id2', 2, 'a.example') ON CONFLICT ON CONSTRAINT nope {action}")).await;
        assert!(m.contains("constraint \"nope\"") && m.contains("does not exist"), "{action}: {m}");
    }
    // Several rows: the clash on the other key fails the statement.
    let m = refused(
        c,
        &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id3', 4, 'c.example'), ('id4', 5, 'a.example') ON CONFLICT (rid) DO NOTHING"),
    )
    .await;
    assert!(clash(&m), "{m}");
    assert_eq!(
        affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id1', 4, 'c.example'), ('id5', 5, 'e.example') ON CONFLICT (rid) DO NOTHING")).await,
        1
    );
    // From a SELECT.
    let m = refused(c, &format!("INSERT INTO {t} (rid, seq, c_domain) SELECT rid, seq, c_domain FROM {t}_src ON CONFLICT (rid) DO NOTHING")).await;
    assert!(clash(&m), "{m}");
    // DO UPDATE: the arbiter's row is updated; another key's clash is raised.
    let m = refused(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id6', 7, 'a.example') ON CONFLICT (rid) DO UPDATE SET seq = EXCLUDED.seq")).await;
    assert!(clash(&m), "{m}");
    assert_eq!(affected(c, &format!("INSERT INTO {t} (rid, seq, c_domain) VALUES ('id1', 9, 'z.example') ON CONFLICT (rid) DO UPDATE SET seq = EXCLUDED.seq")).await, 1);

    let mut present: Vec<String> = rows(c, &format!("SELECT rid FROM {t}"))
        .await
        .iter()
        .map(|r| String::from_utf8(r.columns[0].data.into_slice().to_vec()).expect("utf-8"))
        .collect();
    present.sort();
    assert_eq!(present, vec!["id1".to_string(), "id5".to_string()]);
    let seq = rows(c, &format!("SELECT seq FROM {t} WHERE rid = 'id1'")).await;
    assert_eq!(seq[0].columns[0].data.into_slice(), &9i64.to_le_bytes());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_conflict_absorbs_its_arbiter_alone() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE t (rid TEXT PRIMARY KEY, seq BIGINT, c_domain TEXT)").await;
    ok(&c, "ALTER TABLE t ADD CONSTRAINT t_domain_uq UNIQUE (c_domain)").await;
    ok(&c, "CREATE TABLE t_src (rid TEXT, seq BIGINT, c_domain TEXT)").await;
    ok(&c, "INSERT INTO t_src (rid, seq, c_domain) VALUES ('id7', 6, 'a.example')").await;
    the_arbiter_alone_is_absorbed_on(&c, "t").await;
}

/// The same over a partitioned table, whose keys hold the partition key: the
/// row's one partition decides, and its violation carries the same keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_conflict_absorbs_its_arbiter_alone_on_a_partitioned_table() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE p (rid TEXT NOT NULL, seq BIGINT, c_domain TEXT, PRIMARY KEY (rid)) PARTITION BY HASH (rid) PARTITIONS 4").await;
    // Every unique key of a partitioned table holds the partition key, so
    // the second key here is (rid, c_domain): a clash on it alone needs the
    // same rid, which the primary key already catches. What is left to tell
    // apart is the arbiter named by its columns against the key by its name.
    assert_eq!(affected(&c, "INSERT INTO p (rid, seq, c_domain) VALUES ('id1', 1, 'a.example') ON CONFLICT (rid) DO NOTHING").await, 1);
    assert_eq!(affected(&c, "INSERT INTO p (rid, seq, c_domain) VALUES ('id1', 2, 'b.example') ON CONFLICT (rid) DO NOTHING").await, 0);
    assert_eq!(affected(&c, "INSERT INTO p (rid, seq, c_domain) VALUES ('id1', 2, 'b.example') ON CONFLICT ON CONSTRAINT p_pkey DO NOTHING").await, 0);
    assert_eq!(
        affected(&c, "INSERT INTO p (rid, seq, c_domain) VALUES ('id1', 3, 'c.example'), ('id2', 4, 'd.example') ON CONFLICT (rid) DO NOTHING").await,
        1
    );
    assert_eq!(rows(&c, "SELECT rid FROM p").await.len(), 2);
}

/// A boolean literal as a predicate, or as one side of one: what a query
/// builder writes for an empty `IN` list or an always-true filter. They
/// failed with "Unexpected end of token stream" from the planner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn boolean_literals_are_predicates() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE s (id BIGINT PRIMARY KEY, v TEXT)").await;
    ok(&c, "INSERT INTO s (id, v) VALUES (1, 'a'), (2, 'b')").await;
    for (sql, expected) in [
        ("SELECT id FROM s WHERE false", 0),
        ("SELECT id FROM s WHERE true", 2),
        ("SELECT id FROM s WHERE FALSE", 0),
        ("SELECT id FROM s WHERE (id = 1) OR (false)", 1),
        ("SELECT id FROM s WHERE (id = 1) AND (true)", 1),
        ("SELECT id FROM s WHERE id = 1 OR false", 1),
        ("SELECT id FROM s WHERE NOT false", 2),
        ("SELECT id FROM s WHERE false OR v = 'b'", 1),
        ("SELECT id FROM s WHERE 1 = 0", 0),
    ] {
        assert_eq!(rows(&c, sql).await.len(), expected, "{sql}");
    }
    assert_eq!(affected(&c, "UPDATE s SET v = 'z' WHERE false").await, 0);
    assert_eq!(affected(&c, "DELETE FROM s WHERE false").await, 0);
    assert_eq!(rows(&c, "SELECT id FROM s").await.len(), 2);
}

/// A port another server holds is an error naming the way out, not a panic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_taken_port_is_an_error_naming_the_way_out() {
    let holder = std::net::TcpListener::bind("127.0.0.1:0").expect("a port to hold");
    let port = holder.local_addr().unwrap().port();
    let listen = NativeListen {
        addr: "127.0.0.1".to_string(),
        port,
        ..NativeListen::default()
    };
    let error = match bind_native_listener(&listen, None, None).await {
        Ok(_) => panic!("bound a port another listener holds"),
        Err(e) => e,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
    let message = error.to_string();
    for needle in ["--rdb-port", "--rdb-tcp off", &format!("grep {port}")] {
        assert!(message.contains(needle), "missing {needle:?}: {message}");
    }
    drop(holder);
}

// ---- the simple-query form (`NativeSession::run_simple`) -----------------

/// What a simple-query answer's PostgreSQL messages said.
#[derive(Debug, Default)]
struct SimpleSaid {
    /// Per result: its column names, its rows' text cells, its tag.
    results: Vec<(Vec<String>, Vec<Vec<Option<String>>>, String)>,
    errors: Vec<(String, String)>,
    /// Notices and warnings: code, message.
    notices: Vec<(String, String)>,
    /// The last `ReadyForQuery` status.
    status: u8,
}

fn read_simple(answer: &[u8]) -> SimpleSaid {
    assert_eq!(
        answer.first(),
        Some(&crate::pgwire::NativeSession::SIMPLE_ANSWER_FOR_TESTS),
        "{answer:?}"
    );
    let mut said = SimpleSaid::default();
    let (mut columns, mut rows) = (None::<Vec<String>>, Vec::new());
    let mut at = 1;
    let cstr = |b: &[u8], p: &mut usize| {
        let end = *p + b[*p..].iter().position(|c| *c == 0).expect("nul");
        let s = String::from_utf8_lossy(&b[*p..end]).to_string();
        *p = end + 1;
        s
    };
    while at < answer.len() {
        let tag = answer[at];
        let len = i32::from_be_bytes(answer[at + 1..at + 5].try_into().unwrap()) as usize;
        let body = &answer[at + 5..at + 1 + len];
        at += 1 + len;
        let mut p = 0;
        match tag {
            b'T' => {
                let n = i16::from_be_bytes(body[0..2].try_into().unwrap());
                p = 2;
                let mut names = Vec::new();
                for _ in 0..n {
                    names.push(cstr(body, &mut p));
                    p += 18;
                }
                columns = Some(names);
                rows = Vec::new();
            }
            b'D' => {
                let n = i16::from_be_bytes(body[0..2].try_into().unwrap());
                p = 2;
                let mut row = Vec::new();
                for _ in 0..n {
                    let l = i32::from_be_bytes(body[p..p + 4].try_into().unwrap());
                    p += 4;
                    if l < 0 {
                        row.push(None);
                    } else {
                        row.push(Some(
                            String::from_utf8_lossy(&body[p..p + l as usize]).to_string(),
                        ));
                        p += l as usize;
                    }
                }
                rows.push(row);
            }
            b'C' => {
                let tag = cstr(body, &mut p);
                said.results.push((
                    columns.take().unwrap_or_default(),
                    std::mem::take(&mut rows),
                    tag,
                ));
            }
            b'E' | b'N' => {
                let (mut code, mut message) = (String::new(), String::new());
                while body[p] != 0 {
                    let field = body[p];
                    p += 1;
                    let value = cstr(body, &mut p);
                    match field {
                        b'C' => code = value,
                        b'M' => message = value,
                        _ => {}
                    }
                }
                if tag == b'E' {
                    said.errors.push((code, message));
                } else {
                    said.notices.push((code, message));
                }
            }
            b'Z' => said.status = body[0],
            _ => {}
        }
    }
    said
}

fn simple_request(sql: &str) -> Vec<u8> {
    let mut request = crate::pgwire::NATIVE_SIMPLE_QUERY_PREFIX.to_vec();
    request.extend_from_slice(sql.as_bytes());
    request
}

async fn simple(
    context: &NativeContext,
    session: Option<&crate::pgwire::NativeSession>,
    sql: &str,
) -> SimpleSaid {
    let answer = process_native_request(
        context.clone(),
        std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
        session,
        simple_request(sql),
    )
    .await;
    read_simple(&answer)
}

/// Counted on a connection of its own, outside any block under test.
async fn count(context: &NativeContext, table: &str) -> i64 {
    let session =
        crate::pgwire::NativeSession::new(context.database.clone(), "svc", true, false, true);
    let said = simple(
        context,
        Some(&session),
        &format!("SELECT count(*) AS n FROM {table}"),
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    said.results[0].1[0][0]
        .as_deref()
        .expect("a count")
        .parse()
        .expect("a number")
}

/// The form answers as pgwire would: column names (aliases included), text
/// cells, a NULL as NULL, a tag per statement, and several statements in one
/// request. A CTE runs, which the plain native path refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_simple_query_answers_with_names_text_and_tags() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);

    let said = simple(
        &context,
        Some(&session),
        "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT, score NUMERIC(10,2)); \
         INSERT INTO notes (id, body, score) VALUES (1, 'one', 1.50), (2, NULL, 2.25)",
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert_eq!(said.results.len(), 2, "{said:?}");
    assert_eq!(said.results[1].2, "INSERT 0 2");
    assert_eq!(said.status, b'I');

    let said = simple(
        &context,
        Some(&session),
        "SELECT id, body AS note, score FROM notes ORDER BY id",
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    let (columns, rows, tag) = &said.results[0];
    assert_eq!(columns, &["id", "note", "score"]);
    assert_eq!(
        rows,
        &vec![
            vec![
                Some("1".to_string()),
                Some("one".to_string()),
                Some("1.50".to_string())
            ],
            vec![Some("2".to_string()), None, Some("2.25".to_string())],
        ]
    );
    assert_eq!(tag, "SELECT 2");

    let said = simple(
        &context,
        Some(&session),
        "WITH big AS (SELECT id FROM notes WHERE id > 1) SELECT count(*) AS n FROM big",
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert_eq!(said.results[0].1, vec![vec![Some("1".to_string())]]);
}

/// Several statements are one implicit transaction, as over pgwire: a
/// failure in the second takes the first back, and the error carries its
/// SQLSTATE.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_simple_query_takes_its_earlier_statements_back() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let said = simple(
        &context,
        Some(&session),
        "CREATE TABLE t (id BIGINT PRIMARY KEY)",
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);

    let said = simple(
        &context,
        Some(&session),
        "INSERT INTO t (id) VALUES (1); INSERT INTO no_such_table (id) VALUES (2)",
    )
    .await;
    assert_eq!(said.errors.len(), 1, "{said:?}");
    assert_eq!(said.errors[0].0, "42P01", "{said:?}");
    assert_eq!(
        count(&context, "t").await,
        0,
        "the first INSERT outlived the failed request"
    );
}

/// On rastcp/1 a `BEGIN` holds the connection's block across requests, of
/// either form; on rastcp/2 a block left open is rolled back and said so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_simple_query_block_belongs_to_a_dedicated_connection_only() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let dedicated = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let said = simple(
        &context,
        Some(&dedicated),
        "CREATE TABLE t (id BIGINT PRIMARY KEY)",
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);

    let said = simple(
        &context,
        Some(&dedicated),
        "BEGIN; INSERT INTO t (id) VALUES (1)",
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert_eq!(said.status, b'T');
    // The block is the connection's: a plain native request runs in it.
    let plain = process_native_request(
        context.clone(),
        std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
        Some(&dedicated),
        b"INSERT INTO t (id) VALUES (2)".to_vec(),
    )
    .await;
    assert_ne!(plain.first(), Some(&3), "{}", text(&plain));
    let said = simple(&context, Some(&dedicated), "ROLLBACK").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert_eq!(said.status, b'I');
    assert_eq!(
        count(&context, "t").await,
        0,
        "the rolled-back block's rows stayed"
    );

    let shared = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let said = simple(
        &context,
        Some(&shared),
        "BEGIN; INSERT INTO t (id) VALUES (3)",
    )
    .await;
    assert_eq!(said.errors.len(), 1, "{said:?}");
    assert_eq!(said.errors[0].0, "0A000");
    assert_eq!(said.status, b'I');
    assert_eq!(
        count(&context, "t").await,
        0,
        "a block left open on a shared connection was kept"
    );
    // A block that ends inside the request is fine there.
    let said = simple(
        &context,
        Some(&shared),
        "BEGIN; INSERT INTO t (id) VALUES (4); COMMIT",
    )
    .await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert_eq!(count(&context, "t").await, 1);
}

/// A cursor over the plain native form: typed rows, a count for a MOVE, one
/// WITH HOLD kept between requests on rastcp/1 and refused on rastcp/2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_over_the_native_protocol() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let own = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let shared = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let run = |session, sql: &'static str| {
        process_native_request(
            context.clone(),
            std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
            Some(session),
            sql.as_bytes().to_vec(),
        )
    };
    let first = |answer: &[u8]| -> Vec<Vec<u8>> {
        assert_eq!(answer.first(), Some(&2), "{}", text(answer));
        let rows = crate::core::row::row::vec_into_rows(&answer[1..]).expect("rows");
        rows.iter().map(|r| r.columns[0].data.into_slice().to_vec()).collect()
    };
    for sql in [
        "CREATE TABLE t (id BIGINT PRIMARY KEY)",
        "INSERT INTO t (id) VALUES (1), (2), (3)",
        "DECLARE c CURSOR WITH HOLD FOR SELECT id FROM t ORDER BY id",
    ] {
        let answer = run(&own, sql).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    assert_eq!(first(&run(&own, "FETCH 2 FROM c").await), [1i64.to_le_bytes().to_vec(), 2i64.to_le_bytes().to_vec()]);
    let moved = run(&own, "MOVE BACKWARD ALL IN c").await;
    assert_eq!((moved[0], &moved[1..9]), (1, &1u64.to_le_bytes()[..]));
    assert_eq!(run(&own, "CLOSE c").await.first(), Some(&0));
    assert_eq!(run(&own, "FETCH c").await.first(), Some(&3));
    let refused = run(&shared, "DECLARE c CURSOR WITH HOLD FOR SELECT id FROM t").await;
    assert_eq!(refused.first(), Some(&3), "{}", text(&refused));
}

/// The prefix is what keeps a server without the form from running the text:
/// to the plain path it is two statements, which are refused whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_prefix_makes_a_marked_request_unrunnable_on_the_plain_path() {
    let request = simple_request("DELETE FROM t");
    let text = String::from_utf8_lossy(&request);
    assert!(crate::pgwire::split_statements(&text).len() > 1, "{text:?}");

    let (_dir, database) = database().await;
    let context = context(&database, false);
    // No session: refused in the form's own answer, not as a plain error.
    let said = simple(&context, None, "SELECT 1").await;
    assert_eq!(said.errors.len(), 1);
    assert_eq!(said.errors[0].0, "0A000");
}

/// The form skips the native path's own superuser gate and relies on
/// pgwire's, inside the statement's execution. So it must refuse what the
/// native path refuses: an authenticated user who is not a superuser may not
/// administer the server, nor slip the statement in after another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_simple_query_keeps_the_superuser_gate() {
    let (_dir, database) = database().await;
    let context = context(&database, true);
    let user = crate::pgwire::NativeSession::new(database.clone(), "svc", false, true, true);
    for sql in [
        "SET CONFIG cache.size = 10",
        "CREATE ROLE intruder LOGIN PASSWORD 'x'",
        "SELECT 1; RESET QUERY STATS",
        "STORAGE REBALANCE DRY RUN",
    ] {
        let answer = process_native_request(
            context.clone(),
            std::sync::Arc::new(rastcp::session::Principal::new("svc", false)),
            Some(&user),
            simple_request(sql),
        )
        .await;
        let said = read_simple(&answer);
        assert_eq!(said.errors.len(), 1, "{sql}: {said:?}");
        assert_eq!(said.errors[0].0, "42501", "{sql}: {said:?}");
    }
}

/// A request as `user` on `session`, read as a simple-query answer.
async fn marked(
    context: &NativeContext,
    user: &str,
    session: Option<&crate::pgwire::NativeSession>,
    request: &[u8],
) -> SimpleSaid {
    let answer = process_native_request(
        context.clone(),
        std::sync::Arc::new(rastcp::session::Principal::new(user, true)),
        session,
        request.to_vec(),
    )
    .await;
    read_simple(&answer)
}

/// The header's options, and a header this server cannot read refused before
/// anything runs, so an option a client relies on is never dropped.
/// The session list shows a native request as its statement: no header, no
/// cancel token, and no secret of a `KV` or `VAULT` statement, which is
/// recognised by its first word.
#[test]
fn the_session_list_shows_the_statement_of_a_native_request() {
    use crate::pgwire::native_statement_shown as shown;
    let exec = rastcp::exec::encode("SELECT $1", &["7"], &[]).unwrap();
    let mut wrapped = b"\x01CANCELABLE:tok-1;".to_vec();
    wrapped.extend_from_slice(&exec);
    for (request, text) in [
        (&b"SELECT 1"[..], "SELECT 1"),
        (b"\x01SIMPLE;SELECT 1; SELECT 2", "SELECT 1; SELECT 2"),
        (b"\x01SIMPLE:cancel=tok-1,rows=10;SELECT 1", "SELECT 1"),
        (b"\x01CANCELABLE:tok-1;SELECT 1", "SELECT 1"),
        (b"\x01DESCRIBE;SELECT 1", "SELECT 1"),
        (&exec, "SELECT $1"),
        (&wrapped, "SELECT $1"),
        (b"\x01CANCEL;tok-1", "CANCEL"),
        (b"\x01SIMPLE:cancel=tok 1;SELECT 1", "SIMPLE"),
        (b"\x01EXEC;broken", "EXEC"),
    ] {
        assert_eq!(shown(request), text, "{}", String::from_utf8_lossy(request));
    }
    for header in ["", "\x01SIMPLE;", "\x01SIMPLE:cancel=tok-1;", "\x01CANCELABLE:tok-1;"] {
        for (statement, kept) in [
            ("KV SET card 4111", "KV SET <redacted>"),
            ("VAULT app SET pin 4111", "VAULT app SET <redacted>"),
        ] {
            let request = format!("{header}{statement}");
            assert_eq!(crate::core::redact::statement(&shown(request.as_bytes())), kept, "{header:?}");
        }
    }
}

#[test]
fn a_simple_query_header_is_read_or_refused() {
    use crate::pgwire::{
        NativeSimpleOptions as SimpleOptions, native_parse_simple as parse_simple,
    };
    assert_eq!(parse_simple(b"SELECT 1"), None);
    assert_eq!(parse_simple(b"\x01SIMPLEX;SELECT 1"), None);
    let (options, text) = parse_simple(b"\x01SIMPLE;SELECT 1").unwrap().unwrap();
    assert_eq!((options, text), (SimpleOptions::default(), &b"SELECT 1"[..]));
    let (options, text) = parse_simple(b"\x01SIMPLE:cancel=a-B_9,rows=10;SELECT 1; SELECT 2")
        .unwrap()
        .unwrap();
    assert_eq!(options.cancel.as_deref(), Some("a-B_9"));
    assert_eq!(options.rows, Some(10));
    assert_eq!(text, b"SELECT 1; SELECT 2");
    // A gateway's client names its shard so.
    #[cfg(feature = "sharding")]
    assert!(parse_simple(b"\x01SIMPLE:route=i42,rows=1;SELECT 1").unwrap().is_ok());
    for bad in [
        &b"\x01SIMPLE:rows=10"[..],
        b"\x01SIMPLE:route=42;SELECT 1",
        b"\x01SIMPLE:rows=ten;SELECT 1",
        b"\x01SIMPLE:rows=1,rows=2;SELECT 1",
        b"\x01SIMPLE:cancel=a b;SELECT 1",
        b"\x01SIMPLE:cancel=;SELECT 1",
        b"\x01SIMPLE:timeout=5;SELECT 1",
        b"\x01SIMPLE:rows;SELECT 1",
    ] {
        assert!(
            parse_simple(bad).unwrap().is_err(),
            "{}",
            String::from_utf8_lossy(bad)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_option_runs_nothing() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session =
        crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    simple(&context, Some(&session), "CREATE TABLE opt_t (id BIGINT)").await;
    let said = marked(
        &context,
        "svc",
        Some(&session),
        b"\x01SIMPLE:later=1;INSERT INTO opt_t (id) VALUES (1)",
    )
    .await;
    assert_eq!(said.errors.len(), 1, "{said:?}");
    assert_eq!(said.errors[0].0, "08P01");
    assert_eq!(count(&context, "opt_t").await, 0);
}

/// `rows=n` sends at most `n` rows of each result, and the tag still counts
/// them all. Mutation: the sink keeps every row (the first result has 5).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_cap_keeps_the_first_rows_of_each_result_and_the_full_tag() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session =
        crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let said = simple(
        &context,
        Some(&session),
        "CREATE TABLE cap_t (id BIGINT, label TEXT); \
         INSERT INTO cap_t (id, label) VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e')",
    )
    .await;
    assert!(said.errors.is_empty(), "{said:?}");
    let said = marked(
        &context,
        "svc",
        Some(&session),
        b"\x01SIMPLE:rows=2;SELECT id, label FROM cap_t ORDER BY id; \
          SELECT id FROM cap_t WHERE id > 3 ORDER BY id; SELECT 7 AS seven",
    )
    .await;
    assert!(said.errors.is_empty(), "{said:?}");
    assert_eq!(said.results.len(), 3, "{said:?}");
    let (columns, rows, tag) = &said.results[0];
    assert_eq!(columns, &["id", "label"]);
    assert_eq!(
        rows,
        &[
            vec![Some("1".to_string()), Some("a".to_string())],
            vec![Some("2".to_string()), Some("b".to_string())],
        ]
    );
    assert_eq!(tag, "SELECT 5");
    assert_eq!(said.results[1].1.len(), 2);
    assert_eq!(said.results[1].2, "SELECT 2");
    assert_eq!(said.results[2].1, vec![vec![Some("7".to_string())]]);

    // A cap of 0 sends the descriptions and tags only.
    let said = marked(
        &context,
        "svc",
        Some(&session),
        b"\x01SIMPLE:rows=0;SELECT id FROM cap_t",
    )
    .await;
    assert_eq!(said.results[0].0, ["id"]);
    assert!(said.results[0].1.is_empty());
    assert_eq!(said.results[0].2, "SELECT 5");
}

/// A query sent with `cancel=<token>` is stopped by a CANCEL carrying the
/// token from another connection of the same user, with 57014; another
/// user's CANCEL finds nothing, and the token cannot be taken twice while
/// the query runs. Here the query waits for a table lock another block
/// holds, so it runs until something stops it.
///
/// Mutations: the query runs outside the token's scope (CANCEL 0, and the
/// wait outlasts the bound); the registry ignores the user (the stranger's
/// CANCEL stops it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_token_stops_its_own_users_query_only() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let holder =
        crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let said = simple(
        &context,
        Some(&holder),
        "CREATE TABLE lock_t (id BIGINT); INSERT INTO lock_t (id) VALUES (1)",
    )
    .await;
    assert!(said.errors.is_empty(), "{said:?}");
    let said = simple(
        &context,
        Some(&holder),
        "BEGIN; LOCK TABLE lock_t IN ACCESS EXCLUSIVE MODE",
    )
    .await;
    assert!(said.errors.is_empty(), "{said:?}");
    assert_eq!(said.status, b'T');

    let waiter = std::sync::Arc::new(crate::pgwire::NativeSession::new(
        database.clone(),
        "svc",
        true,
        false,
        true,
    ));
    let started = std::time::Instant::now();
    let task = {
        let (context, waiter) = (context.clone(), waiter.clone());
        tokio::spawn(async move {
            marked(
                &context,
                "svc",
                Some(&waiter),
                b"\x01SIMPLE:cancel=tok-1;SELECT id FROM lock_t",
            )
            .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert!(!task.is_finished(), "the query did not wait for the lock");

    let other = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let said = marked(
        &context,
        "svc",
        Some(&other),
        b"\x01SIMPLE:cancel=tok-1;SELECT 1",
    )
    .await;
    assert_eq!(said.errors.first().map(|e| e.0.as_str()), Some("08P01"), "{said:?}");

    let said = marked(&context, "stranger", None, b"\x01CANCEL;tok-1").await;
    assert_eq!(said.results[0].2, "CANCEL 0", "{said:?}");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!task.is_finished(), "another user's CANCEL stopped the query");

    let said = marked(&context, "svc", None, b"\x01CANCEL;tok-1").await;
    assert_eq!(said.results[0].2, "CANCEL 1", "{said:?}");
    let said = tokio::time::timeout(std::time::Duration::from_secs(10), task)
        .await
        .expect("the cancelled query kept waiting")
        .unwrap();
    assert_eq!(said.errors.first().map(|e| e.0.as_str()), Some("57014"), "{said:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));

    // The token is free again once its query has ended.
    let said = marked(&context, "svc", None, b"\x01CANCEL;tok-1").await;
    assert_eq!(said.results[0].2, "CANCEL 0", "{said:?}");
    let said = simple(&context, Some(&holder), "COMMIT").await;
    assert!(said.errors.is_empty(), "{said:?}");
}

/// `SHOW COLUMNS` names each column's type as it was declared, length,
/// precision and element type included, in a form `CREATE TABLE` accepts
/// back: a table declared from the reported names reports the same names.
/// It read `TEXT` for a `VARCHAR(40)`, `NUMERIC` for a `NUMERIC(10,2)` and
/// `UNKNOWN` for a `DATE`, so a console editing a column offered a type the
/// column did not have.
///
/// Mutation: report the bare storage name (`TEXT`, `NUMERIC`, `UNKNOWN`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn show_columns_reports_the_declared_type_with_its_modifiers() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session =
        crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let said = simple(
        &context,
        Some(&session),
        "CREATE TABLE typmod_t (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(40), \
         code CHAR(3), price NUMERIC(10,2), plain NUMERIC, note TEXT, \
         born DATE, at TIMESTAMP(3), took INTERVAL, tags INTEGER[], \
         seen TIMESTAMPTZ)",
    )
    .await;
    assert!(said.errors.is_empty(), "{said:?}");

    async fn types(
        context: &NativeContext,
        session: &crate::pgwire::NativeSession,
        table: &str,
    ) -> Vec<(String, String)> {
        let request = format!("\x01SIMPLE;SHOW COLUMNS FROM {table}");
        let said = marked(context, "svc", Some(session), request.as_bytes()).await;
        assert!(said.errors.is_empty(), "{said:?}");
        let (columns, rows, _) = &said.results[0];
        let name = columns.iter().position(|c| c == "column_name").unwrap();
        let data_type = columns.iter().position(|c| c == "data_type").unwrap();
        rows.iter()
            .map(|r| (r[name].clone().unwrap(), r[data_type].clone().unwrap()))
            .collect()
    }

    let reported = types(&context, &session, "typmod_t").await;
    let expect = [
        ("id", "BIGINT"),
        ("name", "VARCHAR(40)"),
        ("code", "CHAR(3)"),
        ("price", "NUMERIC(10,2)"),
        ("plain", "NUMERIC"),
        ("note", "TEXT"),
        ("born", "DATE"),
        ("at", "TIMESTAMP(3)"),
        ("took", "INTERVAL"),
        ("tags", "INTEGER[]"),
        ("seen", "TIMESTAMPTZ"),
    ];
    let expect: Vec<(String, String)> =
        expect.iter().map(|(n, t)| (n.to_string(), t.to_string())).collect();
    assert_eq!(reported, expect);

    // Declared back from what was reported, the table reports the same.
    let ddl = reported
        .iter()
        .map(|(n, t)| format!("{n} {t}"))
        .collect::<Vec<_>>()
        .join(", ");
    let said = simple(&context, Some(&session), &format!("CREATE TABLE typmod_back ({ddl})")).await;
    assert!(said.errors.is_empty(), "{ddl}: {said:?}");
    assert_eq!(types(&context, &session, "typmod_back").await, expect);
}

/// The session's own values (`current_database()`, `current_user`,
/// `current_setting(…)`) answer over the plain native path as they do over
/// pgwire, where `session_values` puts them in the text. The native path did
/// not, so a native client could not ask which database it is connected to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_values_answer_over_the_plain_native_path() {
    let (_dir, database) = database().await;
    let context = context(&database, true);
    let session = crate::pgwire::NativeSession::new(database.clone(), "native_alice", true, true, true);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("native_alice", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    let contains = |answer: &[u8], needle: &str| answer.windows(needle.len()).any(|w| w == needle.as_bytes());

    let answer = ask("SELECT current_database()").await;
    assert_eq!(answer.first(), Some(&2), "{}", text(&answer));
    assert!(contains(&answer, &database.name), "{} not in {:?}", database.name, text(&answer));

    let answer = ask("SELECT current_user, current_setting('server_version_num')").await;
    assert_eq!(answer.first(), Some(&2), "{}", text(&answer));
    assert!(contains(&answer, "native_alice"), "{:?}", text(&answer));
    assert!(contains(&answer, "160003"), "{:?}", text(&answer));

    // A parameter this server does not have is refused, not read as NULL.
    let answer = ask("SELECT current_setting('no_such_parameter')").await;
    assert_eq!(answer.first(), Some(&3), "{:?}", answer.first());
}

/// A native connection counts among its database's sessions in the server's
/// catalogue for as long as it is open, as a pgwire one does: `SHOW
/// DATABASES` said `sessions` 0 over either protocol while native clients
/// were connected, and `DROP DATABASE` did not wait for them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_connection_counts_among_its_database_s_sessions() {
    let catalog = super::catalog::DatabaseCatalog::open(None, super::DEFAULT_DATABASE_NAME)
        .await
        .expect("a catalogue");
    let database = catalog.get(super::DEFAULT_DATABASE_NAME).expect("its default database");
    let context = NativeContext {
        database: database.clone(),
        authentication_required: false,
        catalog: Some(catalog.clone()),
        statement_timeout: None,
    };
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let sessions = || {
        catalog
            .listing()
            .into_iter()
            .find(|d| d.name == super::DEFAULT_DATABASE_NAME)
            .expect("listed")
            .sessions
    };
    assert_eq!(sessions(), 0);

    let one = native_session_for(&context, &principal, false);
    let two = native_session_for(&context, &principal, true);
    assert_eq!(sessions(), 2, "two native connections open");

    // Over native too, read through the connection's own session.
    let said = simple(&context, Some(&one), "SHOW DATABASES").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    let (columns, rows, _) = &said.results[0];
    let at = |name: &str| columns.iter().position(|c| c == name).expect(name);
    let row = rows
        .iter()
        .find(|r| r[at("database_name")].as_deref() == Some(super::DEFAULT_DATABASE_NAME))
        .expect("the database listed");
    assert_eq!(row[at("sessions")].as_deref(), Some("2"), "{said:?}");
    assert_eq!(row[at("is_current")].as_deref(), Some("t"), "{said:?}");

    drop(one);
    assert_eq!(sessions(), 1, "a closed connection is let go");
    drop(two);
    assert_eq!(sessions(), 0);

    // A listener serving a database of its own counts nothing anywhere.
    let alone = NativeContext { catalog: None, ..context.clone() };
    let _three = native_session_for(&alone, &principal, false);
    assert_eq!(sessions(), 0);
}

/// A native connection sees the server's catalogue, as a pgwire one does:
/// `SHOW DATABASES` lists every database with this connection's marked
/// current, and `CREATE DATABASE` / `DROP DATABASE` act on the server's
/// catalogue. Under the one-database view a native connection used to get,
/// the listing held only its own database, and `CREATE DATABASE` answered
/// success having made an in-memory database inside the view that nothing
/// else could see.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_connection_lists_and_creates_the_server_s_databases() {
    let catalog = super::catalog::DatabaseCatalog::open(None, super::DEFAULT_DATABASE_NAME)
        .await
        .expect("a catalogue");
    catalog.create("native_other").await.expect("a second database");
    let database = catalog.get(super::DEFAULT_DATABASE_NAME).expect("its default database");
    let context = NativeContext {
        database: database.clone(),
        authentication_required: false,
        catalog: Some(catalog.clone()),
        statement_timeout: None,
    };
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let session = native_session_for(&context, &principal, false);

    let listed = |said: &SimpleSaid| -> Vec<(String, String)> {
        let (columns, rows, _) = &said.results[0];
        let at = |name: &str| columns.iter().position(|c| c == name).expect(name);
        rows.iter()
            .map(|r| {
                (
                    r[at("database_name")].clone().unwrap_or_default(),
                    r[at("is_current")].clone().unwrap_or_default(),
                )
            })
            .collect()
    };

    let said = simple(&context, Some(&session), "SHOW DATABASES").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    let mut expected = vec![
        (super::DEFAULT_DATABASE_NAME.to_string(), "t".to_string()),
        ("native_other".to_string(), "f".to_string()),
    ];
    expected.sort();
    assert_eq!(listed(&said), expected, "{said:?}");

    // Created in the server's catalogue, where a pgwire connection or the
    // next native one finds it.
    let said = simple(&context, Some(&session), "CREATE DATABASE native_made").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert!(catalog.get("native_made").is_some(), "created in the server's catalogue");
    let said = simple(&context, Some(&session), "SHOW DATABASES").await;
    assert!(
        listed(&said).iter().any(|(name, _)| name == "native_made"),
        "{said:?}"
    );

    let said = simple(&context, Some(&session), "DROP DATABASE native_made").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert!(catalog.get("native_made").is_none(), "dropped from the server's catalogue");

    // The connection's own database is not dropped from under it.
    let said = simple(
        &context,
        Some(&session),
        &format!("DROP DATABASE {}", super::DEFAULT_DATABASE_NAME),
    )
    .await;
    assert!(!said.errors.is_empty(), "{said:?}");
    assert!(catalog.get(super::DEFAULT_DATABASE_NAME).is_some());

    // A listener serving a database of its own has no catalogue to create
    // one in: refused, not answered with a database only it would hold.
    let alone = NativeContext { catalog: None, ..context.clone() };
    let lone = native_session_for(&alone, &principal, false);
    let said = simple(&alone, Some(&lone), "CREATE DATABASE native_lost").await;
    assert!(!said.errors.is_empty(), "{said:?}");
    assert!(catalog.get("native_lost").is_none());
    let said = simple(&alone, Some(&lone), "SHOW DATABASES").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert_eq!(
        listed(&said),
        vec![(super::DEFAULT_DATABASE_NAME.to_string(), "t".to_string())],
        "{said:?}"
    );
}

/// With the server's catalogue, a native connection of a role that is not a
/// superuser is held to what pgwire holds it to: `CREATE DATABASE` and
/// `DROP DATABASE` are refused (42501, `pgwire::privileged_statement`),
/// inside a block as well as outside one, and `SHOW DATABASES` lists what
/// pgwire's lists for any role, the catalogue's listing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_role_without_superuser_cannot_create_or_drop_databases() {
    let catalog = super::catalog::DatabaseCatalog::open(None, super::DEFAULT_DATABASE_NAME)
        .await
        .expect("a catalogue");
    catalog.create("native_kept").await.expect("a second database");
    let database = catalog.get(super::DEFAULT_DATABASE_NAME).expect("its default database");
    let context = NativeContext {
        database: database.clone(),
        authentication_required: true,
        catalog: Some(catalog.clone()),
        statement_timeout: None,
    };
    let reader = std::sync::Arc::new(rastcp::session::Principal::new("reader", false));
    let session = native_session_for(&context, &reader, false);
    let ask = |sql: &str| {
        let context = context.clone();
        let reader = reader.clone();
        let session = &session;
        let sql = sql.to_string();
        async move {
            read_simple(
                &process_native_request(context, reader, Some(session), simple_request(&sql))
                    .await,
            )
        }
    };
    let refused = |said: &SimpleSaid| said.errors.iter().any(|(code, _)| code == "42501");

    let said = ask("CREATE DATABASE native_not_made").await;
    assert!(refused(&said), "{said:?}");
    assert!(catalog.get("native_not_made").is_none());

    let said = ask("DROP DATABASE native_kept").await;
    assert!(refused(&said), "{said:?}");
    assert!(catalog.get("native_kept").is_some());

    // Inside a block, through the session's own path.
    let said = ask("BEGIN").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    let said = ask("CREATE DATABASE native_not_made").await;
    assert!(!said.errors.is_empty(), "{said:?}");
    assert!(catalog.get("native_not_made").is_none());
    let _ = ask("ROLLBACK").await;

    let said = ask("SHOW DATABASES").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    let (columns, rows, _) = &said.results[0];
    let at = columns.iter().position(|c| c == "database_name").expect("database_name");
    let listed: Vec<String> = rows.iter().map(|r| r[at].clone().unwrap_or_default()).collect();
    let pgwire: Vec<String> = catalog.listing().into_iter().map(|d| d.name).collect();
    assert_eq!(listed, pgwire);
}

/// `ANALYZE` over native, on what PostgreSQL analyzes without complaint: a
/// temporary table (a bulk load's `CREATE TEMP TABLE; COPY; ANALYZE`), and a
/// view, skipped with a warning. Before, the temporary table's name reached
/// the existence check unrewritten and was refused as missing, and so was
/// the view. A name that is neither is still refused, and so is a statement
/// after ANALYZE. `VACUUM` of a temporary table said "Table … not found".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn analyze_takes_temporary_tables_and_skips_views() {
    let catalog = super::catalog::DatabaseCatalog::open(None, super::DEFAULT_DATABASE_NAME)
        .await
        .expect("a catalogue");
    let database = catalog.get(super::DEFAULT_DATABASE_NAME).expect("its default database");
    let context = NativeContext {
        database: database.clone(),
        authentication_required: false,
        catalog: Some(catalog.clone()),
        statement_timeout: None,
    };
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let session = native_session_for(&context, &principal, false);
    let ok = |said: &SimpleSaid, sql: &str| assert!(said.errors.is_empty(), "{sql}: {:?}", said.errors);

    for sql in [
        "CREATE TABLE analyzed (id INT PRIMARY KEY)",
        "CREATE TEMP TABLE staged (a INT)",
        "INSERT INTO staged VALUES (1)",
        "ANALYZE staged",
        "ANALYZE pg_temp.staged",
        "ANALYZE analyzed, staged",
        "VACUUM staged",
        "CREATE VIEW seen AS SELECT 1 AS x",
        "ANALYZE",
        "ANALYZE VERBOSE analyzed",
    ] {
        let said = simple(&context, Some(&session), sql).await;
        ok(&said, sql);
    }
    let said = simple(&context, Some(&session), "SELECT count(*) AS n FROM staged").await;
    ok(&said, "count");
    assert_eq!(said.results[0].1, vec![vec![Some("1".to_string())]]);

    let said = simple(&context, Some(&session), "ANALYZE seen").await;
    ok(&said, "ANALYZE seen");
    assert!(
        said.notices.iter().any(|(code, m)| code == "01000" && m.contains("cannot analyze non-tables")),
        "{said:?}"
    );

    let said = simple(&context, Some(&session), "ANALYZE no_such_relation").await;
    assert_eq!(said.errors.first().map(|e| e.0.as_str()), Some("42P01"), "{said:?}");
    let said = simple(&context, Some(&session), "ANALYZE SELECT 1").await;
    assert_eq!(said.errors.first().map(|e| e.0.as_str()), Some("42601"), "{said:?}");

    // Another connection's temporary table is not this one's.
    let other = native_session_for(&context, &principal, false);
    let said = simple(&context, Some(&other), "ANALYZE staged").await;
    assert_eq!(said.errors.first().map(|e| e.0.as_str()), Some("42P01"), "{said:?}");
}

/// A row of a native answer comes out the same whichever rows come before
/// it. A first row holding NULL in a NUMERIC, `jsonb`, `bytea` or
/// `timestamp` column made the retag read the answer as needing nothing, so
/// the rows after it went out under their storage types (the document as
/// engine bytes, the NUMERIC without its scale), while `ORDER BY … DESC`,
/// putting the value first, answered right. On the plain path and on a
/// learned parse, which decide that separately.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_null_first_row_does_not_leave_later_rows_untyped_over_native() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    ok(&context, "CREATE TABLE rt_null (id BIGINT PRIMARY KEY, n NUMERIC(10, 2), j JSONB, b BYTEA, ts TIMESTAMP)").await;
    ok(&context, "INSERT INTO rt_null (id, n, j, b, ts) VALUES (1, NULL, NULL, NULL, NULL)").await;
    ok(&context, "INSERT INTO rt_null (id, n, j, b, ts) VALUES (2, 1.5, '{\"a\": 1}', '\\x0102', '2026-01-02 03:04:05')").await;
    let rows = |answer: &[u8]| -> Vec<Vec<u8>> {
        assert_eq!(answer.first(), Some(&2), "{}", text(answer));
        crate::core::row::row::serialized_rows(&answer[1..]).map(|r| r.expect("a row").to_vec()).collect()
    };
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    for columns in ["n, j, b, ts", "id, n", "id, j", "id, b", "id, ts"] {
        for learned in [false, true] {
            let send = |sql: String| {
                let session = learned.then_some(&session);
                process_native_request(context.clone(), principal.clone(), session, sql.into_bytes())
            };
            // Twice each, so a learned parse has run by the last of them.
            let mut asc = Vec::new();
            let mut desc = Vec::new();
            for _ in 0..3 {
                asc = send(format!("SELECT {columns} FROM rt_null WHERE id >= 1 ORDER BY id")).await;
                desc = send(format!("SELECT {columns} FROM rt_null WHERE id >= 1 ORDER BY id DESC")).await;
            }
            let (asc, desc) = (rows(&asc), rows(&desc));
            assert_eq!(asc.len(), 2);
            assert_eq!(asc[1], desc[0], "{columns} (learned {learned}): the value row differs behind the NULL row");
            assert_eq!(asc[0], desc[1], "{columns} (learned {learned}): the NULL row");
        }
    }
}

/// One request with the connection's session, which learns a parse for an
/// autocommit SELECT's template (`NativeSession::text_step`), and without
/// one, which learns nothing: the two answers, byte for byte.
async fn learned_and_plain(context: &NativeContext, session: &crate::pgwire::NativeSession, sql: &str) -> Vec<u8> {
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let learned = process_native_request(context.clone(), principal.clone(), Some(session), sql.as_bytes().to_vec()).await;
    let plain = process_native_request(context.clone(), principal, None, sql.as_bytes().to_vec()).await;
    assert_eq!(learned, plain, "{sql}: the learned answer differs from the plain one ({})", text(&learned));
    learned
}

/// A native connection's learned SELECT answers exactly as the plain path:
/// while it is learned, from the learned parse, for a key that matches
/// nothing, after rows are added, after a NUMERIC column is added (its
/// scale typed by the plain path's retag), and for statements that never
/// learn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learned_native_select_answers_as_the_plain_path() {
    use std::sync::atomic::Ordering;
    let (_dir, database) = database().await;
    let context = context(&database, false);
    ok(&context, "CREATE TABLE lt (id BIGINT PRIMARY KEY, v BIGINT, s TEXT)").await;
    for id in 1..=40 {
        ok(&context, &format!("INSERT INTO lt (id, v, s) VALUES ({id}, {}, 'n{id}')", id * 10)).await;
    }
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let before = crate::pgwire::TEXT_RUNS.load(Ordering::Relaxed);
    for round in 0..3 {
        for id in [1, 2, 3, 5, 8, 13, 999] {
            learned_and_plain(&context, &session, &format!("SELECT id, v, s FROM lt WHERE id = {id}")).await;
        }
        for (a, b) in [(3, 9), (30, 45), (7, 7)] {
            learned_and_plain(&context, &session, &format!("SELECT id FROM lt WHERE id >= {a} AND id < {b} ORDER BY id")).await;
        }
        // Never learned: a LIKE, a NULL, a quote inside a string.
        learned_and_plain(&context, &session, "SELECT id FROM lt WHERE s LIKE 'n1%' ORDER BY id").await;
        learned_and_plain(&context, &session, "SELECT id FROM lt WHERE v = NULL").await;
        learned_and_plain(&context, &session, "SELECT id FROM lt WHERE s = 'it''s'").await;
        if round == 0 {
            for id in 41..=45 {
                ok(&context, &format!("INSERT INTO lt (id, v, s) VALUES ({id}, {}, 'n{id}')", id * 10)).await;
            }
        }
    }
    assert!(
        crate::pgwire::TEXT_RUNS.load(Ordering::Relaxed) > before,
        "nothing ran from a learned parse, so nothing was compared"
    );
    // A column added after the template was learned, with a scale of its own.
    ok(&context, "ALTER TABLE lt ADD COLUMN price NUMERIC(10, 2)").await;
    ok(&context, "UPDATE lt SET price = 1.25").await;
    for id in [7, 9, 44, 999] {
        let answer = learned_and_plain(&context, &session, &format!("SELECT id, v, s FROM lt WHERE id = {id}")).await;
        assert_ne!(answer.first(), Some(&3), "{}", text(&answer));
        learned_and_plain(&context, &session, &format!("SELECT * FROM lt WHERE id = {id}")).await;
        learned_and_plain(&context, &session, &format!("SELECT price, id FROM lt WHERE id = {id}")).await;
    }
}

/// A learned native SELECT is recorded for `SHOW QUERY STATS` from its
/// learned statement's answer (`query_stats::note_shape`), not by reading
/// each execution's text again; the entry is the one its text gives.
#[cfg(feature = "query_stats")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learned_native_select_is_recorded_from_its_learned_shape() {
    use crate::core::query_stats;
    use std::sync::atomic::Ordering;
    // Records statements into the process-wide log the query_stats tests
    // count exactly.
    let _serial = query_stats::TEST_SERIAL.lock();
    let (_dir, database) = database().await;
    let context = context(&database, false);
    ok(&context, "CREATE TABLE qs_shape (id BIGINT PRIMARY KEY, v BIGINT)").await;
    for id in 1..=10 {
        ok(&context, &format!("INSERT INTO qs_shape (id, v) VALUES ({id}, {id})")).await;
    }
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let served = query_stats::SHAPES_SERVED.load(Ordering::Relaxed);
    let runs = crate::pgwire::TEXT_RUNS.load(Ordering::Relaxed);
    for id in 1..=40 {
        let sql = format!("SELECT id, v FROM qs_shape WHERE id = {id}");
        let answer = process_native_request(context.clone(), principal.clone(), Some(&session), sql.into_bytes()).await;
        assert_ne!(answer.first(), Some(&3), "{}", text(&answer));
    }
    assert!(crate::pgwire::TEXT_RUNS.load(Ordering::Relaxed) > runs, "nothing ran from a learned parse");
    assert!(
        query_stats::SHAPES_SERVED.load(Ordering::Relaxed) > served,
        "no learned execution was recorded from its learned shape"
    );
}

/// A native connection's learned point read on a unique key finds its row by
/// the bound key (`row::point_key`), and answers exactly as the plain path
/// while the row it finds is updated, deleted and inserted again; a shape a
/// key would not answer (the key column under an `OR`) keeps the plain
/// path's rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learned_native_point_read_finds_its_row_by_the_key() {
    use std::sync::atomic::Ordering;
    let (_dir, database) = database().await;
    let context = context(&database, false);
    ok(&context, "CREATE TABLE pk (id BIGINT PRIMARY KEY, v BIGINT, s TEXT)").await;
    for id in 1..=40 {
        ok(&context, &format!("INSERT INTO pk (id, v, s) VALUES ({id}, {}, 'n{id}')", id % 4)).await;
    }
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let rounds = |context: NativeContext, session: &'static crate::pgwire::NativeSession| async move {
        for _ in 0..3 {
            for id in [1, 2, 3, 5, 8, 13, 999] {
                learned_and_plain(&context, session, &format!("SELECT id, v, s FROM pk WHERE id = {id}")).await;
                // Its second value varies too: a template whose values repeat
                // is never learned, and would check nothing here.
                let v = id % 3;
                learned_and_plain(&context, session, &format!("SELECT id FROM pk WHERE id = {id} OR v = {v} ORDER BY id")).await;
            }
        }
    };
    let session: &'static crate::pgwire::NativeSession = Box::leak(Box::new(session));
    let before = crate::core::row::point_key::HITS.load(Ordering::Relaxed);
    rounds(context.clone(), session).await;
    assert!(
        crate::core::row::point_key::HITS.load(Ordering::Relaxed) > before,
        "no learned native point read found its row by the key"
    );
    for change in [
        "UPDATE pk SET v = 100, s = 'moved' WHERE id = 3",
        "DELETE FROM pk WHERE id = 5",
        "INSERT INTO pk (id, v, s) VALUES (999, 7, 'late')",
    ] {
        ok(&context, change).await;
        rounds(context.clone(), session).await;
    }
}


/// An EXEC request (`rastcp::exec`) for `sql` with `literals[n - 1]` as
/// `$n`'s literal; every `$n` in `sql` is a placeholder (the statements here
/// hold no `$` in a string).
fn exec_request(sql: &str, literals: &[&str]) -> Vec<u8> {
    let b = sql.as_bytes();
    let mut spans = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'$' {
            let start = i;
            i += 1;
            let digits = i;
            while i < b.len() && b[i].is_ascii_digit() {
                i += 1;
            }
            if i > digits {
                let n: u16 = sql[digits..i].parse().unwrap();
                spans.push(rastcp::exec::Span { start: start as u32, end: i as u32, literal: n - 1 });
            }
            continue;
        }
        i += 1;
    }
    rastcp::exec::encode(sql, literals, &spans).unwrap()
}

/// `sql` with each `$n` replaced by `literals[n - 1]`, highest `n` first so
/// `$1` never eats the start of `$10`.
fn rendered(sql: &str, literals: &[&str]) -> String {
    let mut out = sql.to_string();
    for (i, literal) in literals.iter().enumerate().rev() {
        out = out.replace(&format!("${}", i + 1), literal);
    }
    out
}

/// An EXEC request answers exactly as its rendered text does on the plain
/// path (no session, nothing learned), whatever the learned path makes of
/// it: values out of order, one a class does not read, one in the select
/// list, a parameter the text never names, a write. A learned point read
/// takes its key; a malformed request is refused and runs nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exec_request_answers_as_its_rendered_text() {
    use std::sync::atomic::Ordering;
    let (_dir, database) = database().await;
    let context = context(&database, false);
    ok(&context, "CREATE TABLE ex (k BIGINT PRIMARY KEY, s TEXT, n BIGINT)").await;
    for k in 1..=40 {
        ok(&context, &format!("INSERT INTO ex (k, s, n) VALUES ({k}, 'n{k}', {})", k % 4)).await;
    }
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let cases: &[(&str, &[&[&str]])] = &[
        ("SELECT k, s, n FROM ex WHERE k = $1", &[&["5"], &["17"], &["999"], &["40"]]),
        ("SELECT k FROM ex WHERE n = $2 AND k > $1 ORDER BY k", &[&["3", "1"], &["10", "2"], &["30", "0"]]),
        ("SELECT k FROM ex WHERE s = $1", &[&["'n7'"], &["'it''s'"], &["'n9'"]]),
        ("SELECT $2, k FROM ex WHERE k = $1", &[&["5", "'x'"], &["6", "'y'"]]),
        ("SELECT k, n FROM ex WHERE k = $3", &[&["", "", "7"], &["", "", "8"]]),
        ("SELECT k FROM ex WHERE k = $1 OR n = $2 ORDER BY k", &[&["5", "1"], &["9", "2"], &["13", "3"]]),
    ];
    let hits = crate::core::row::point_key::HITS.load(Ordering::Relaxed);
    let runs = crate::pgwire::TEXT_RUNS.load(Ordering::Relaxed);
    for _round in 0..3 {
        for (sql, sets) in cases {
            for set in *sets {
                let text = rendered(sql, set);
                let plain = process_native_request(context.clone(), principal.clone(), None, text.clone().into_bytes()).await;
                let exec =
                    process_native_request(context.clone(), principal.clone(), Some(&session), exec_request(sql, set)).await;
                assert_eq!(exec, plain, "{text}: the EXEC answer differs from the text's ({})", self::text(&exec));
            }
        }
    }
    assert!(crate::pgwire::TEXT_RUNS.load(Ordering::Relaxed) > runs, "no EXEC request ran from a learned parse");
    assert!(crate::core::row::point_key::HITS.load(Ordering::Relaxed) > hits, "no EXEC point read took its key");

    // A write sent as EXEC is the write its text is.
    let answer = process_native_request(
        context.clone(),
        principal.clone(),
        Some(&session),
        exec_request("UPDATE ex SET n = $1 WHERE k = $2", &["100", "3"]),
    )
    .await;
    assert_ne!(answer.first(), Some(&3), "{}", self::text(&answer));
    let n_of = |r: &[crate::core::row::row::Row]| -> Vec<i64> {
        r.iter().map(|row| i64::from_le_bytes(row.columns[0].data.into_slice().try_into().expect("a BIGINT"))).collect()
    };
    assert_eq!(n_of(&rows(&context, "SELECT n FROM ex WHERE k = 3").await), [100]);

    // Inside the connection's transaction block an EXEC request is a
    // statement of the block, as its text would be: it reads the block's own
    // write, and after ROLLBACK it does not.
    let point = |k: &'static str| exec_request("SELECT k FROM ex WHERE k = $1", &[k]);
    let k_of = |answer: &[u8]| -> Vec<i64> {
        assert_eq!(answer.first(), Some(&2), "{}", self::text(answer));
        crate::core::row::row::vec_into_rows(&answer[1..])
            .expect("rows")
            .iter()
            .map(|row| i64::from_le_bytes(row.columns[0].data.into_slice().try_into().expect("a BIGINT")))
            .collect()
    };
    for statement in ["BEGIN", "INSERT INTO ex (k, s, n) VALUES (500, 'b', 1)"] {
        let answer = process_native_request(context.clone(), principal.clone(), Some(&session), statement.as_bytes().to_vec()).await;
        assert_ne!(answer.first(), Some(&3), "{statement}: {}", self::text(&answer));
    }
    for _ in 0..3 {
        let answer = process_native_request(context.clone(), principal.clone(), Some(&session), point("500")).await;
        assert_eq!(k_of(&answer), [500], "an EXEC read in the block missed the block's own write");
    }
    process_native_request(context.clone(), principal.clone(), Some(&session), b"ROLLBACK".to_vec()).await;
    for _ in 0..3 {
        let answer = process_native_request(context.clone(), principal.clone(), Some(&session), point("500")).await;
        assert_eq!(k_of(&answer), Vec::<i64>::new(), "an EXEC read saw a rolled-back write");
    }

    // Malformed: refused, and nothing of it runs.
    let mut bad = exec_request("UPDATE ex SET n = $1 WHERE k = $2", &["7", "4"]);
    bad.truncate(bad.len() - 3);
    let answer = process_native_request(context.clone(), principal, Some(&session), bad).await;
    assert_eq!(answer.first(), Some(&3), "a malformed EXEC request was answered");
    assert_eq!(n_of(&rows(&context, "SELECT n FROM ex WHERE k = 4").await), [0], "a malformed request wrote k = 4");
}

/// `\x01DESCRIBE;` names a statement's result columns without running it: the
/// `RowDescription` pgwire would send, then `ReadyForQuery`. A client reading
/// native answers, which carry no names, has nothing else to read them from.
///
/// Mutation: run the statement to describe it (the INSERT below then writes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_describe_request_names_the_columns_and_runs_nothing() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let made = simple(&context, Some(&session), "CREATE TABLE desc_t (id BIGINT NOT NULL PRIMARY KEY, \"Label\" TEXT, price NUMERIC(10,2))").await;
    assert!(made.errors.is_empty(), "{made:?}");

    async fn describe(context: &NativeContext, session: &crate::pgwire::NativeSession, sql: &str) -> Vec<u8> {
        let mut request = b"\x01DESCRIBE;".to_vec();
        request.extend_from_slice(sql.as_bytes());
        process_native_request(
            context.clone(),
            std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
            Some(session),
            request,
        )
        .await
    }
    let has = |answer: &[u8], needle: &[u8]| answer.windows(needle.len()).any(|w| w == needle);
    let idle: &[u8] = &[b'Z', 0, 0, 0, 5, b'I'];

    // Placeholders as written: no values are needed to name columns.
    let answer = describe(&context, &session, "SELECT id, \"Label\", price AS cost FROM desc_t WHERE id = $1").await;
    assert_eq!((answer[0], answer[1]), (crate::pgwire::NativeSession::SIMPLE_ANSWER_FOR_TESTS, b'T'), "{answer:?}");
    assert_eq!(i16::from_be_bytes([answer[6], answer[7]]), 3, "three columns");
    for name in [&b"id\0"[..], b"Label\0", b"cost\0"] {
        assert!(has(&answer, name), "{:?} in {answer:?}", String::from_utf8_lossy(name));
    }
    assert!(answer.ends_with(idle));
    assert!(!has(&answer, b"D\0"), "a described statement sends no rows");

    // A write with RETURNING is described, not run.
    let answer = describe(&context, &session, "INSERT INTO desc_t (id, \"Label\") VALUES (9, 'x') RETURNING id").await;
    assert_eq!(answer[1], b'T', "{answer:?}");
    let count = simple(&context, Some(&session), "SELECT count(*) FROM desc_t").await;
    assert_eq!(count.results[0].1[0][0].as_deref(), Some("0"), "{count:?}");

    // No rows to describe, and a statement that cannot be read.
    let answer = describe(&context, &session, "DELETE FROM desc_t WHERE id = 1").await;
    assert_eq!(answer[1], b'C', "{answer:?}");
    assert!(has(&answer, b"DESCRIBE\0"));
    // A statement that cannot be described has no description; the error is the statement's own,
    // when it is run.
    let answer = describe(&context, &session, "SELECT nope FROM no_such_table_here").await;
    assert_ne!(answer[1], b'T', "{answer:?}");
    assert!(answer.ends_with(idle));

    // Every form of RETURNING names its columns.
    for (sql, name) in [
        ("INSERT INTO desc_t (id, \"Label\") VALUES ($1, $2) RETURNING id, \"Label\" AS l", &b"l\0"[..]),
        ("UPDATE desc_t SET price = 1 WHERE id = $1 RETURNING id", b"id\0"),
        ("DELETE FROM desc_t WHERE id = 1 RETURNING *", b"price\0"),
    ] {
        let answer = describe(&context, &session, sql).await;
        assert_eq!(answer[1], b'T', "{sql}: {answer:?}");
        assert!(has(&answer, name), "{sql}: {answer:?}");
    }
}

/// A statement sent as `\x01CANCELABLE:<token>;<statement>` is answered with
/// native rows as it would be alone, and a CANCEL carrying the token stops
/// it while it runs: until now only a simple query could be stopped, so a
/// client reading native rows had to drop its connection to give up on one.
///
/// Mutations: the statement runs outside the token's scope (CANCEL 0, and
/// the wait outlasts the bound); the stopped answer loses its SQLSTATE; the
/// token outlives its statement (the last CANCEL says 1).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelable_request_runs_as_its_statement_and_stops_on_cancel() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let holder = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let said = simple(
        &context,
        Some(&holder),
        "CREATE TABLE stop_t (id BIGINT); INSERT INTO stop_t (id) VALUES (1)",
    )
    .await;
    assert!(said.errors.is_empty(), "{said:?}");

    async fn send(
        context: &NativeContext,
        session: &crate::pgwire::NativeSession,
        request: &[u8],
    ) -> Vec<u8> {
        process_native_request(
            context.clone(),
            std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
            Some(session),
            request.to_vec(),
        )
        .await
    }
    let session = std::sync::Arc::new(crate::pgwire::NativeSession::new(
        database.clone(),
        "svc",
        true,
        false,
        true,
    ));

    // Wrapped, the statement answers exactly what it answers alone.
    let alone = send(&context, &session, b"SELECT id FROM stop_t").await;
    assert_eq!(alone[0], 2, "{alone:?}");
    let wrapped = send(&context, &session, b"\x01CANCELABLE:t-0;SELECT id FROM stop_t").await;
    assert_eq!(wrapped, alone);
    // And so does its EXEC form.
    let mut exec = b"\x01CANCELABLE:t-0;".to_vec();
    exec.extend_from_slice(&exec_request("SELECT id FROM stop_t WHERE id = $1", &["1"]));
    assert_eq!(send(&context, &session, &exec).await, alone);

    // A token no client may choose, and a request that wraps another.
    for bad in [&b"\x01CANCELABLE:a b;SELECT 1"[..], b"\x01CANCELABLE:;SELECT 1", b"\x01CANCELABLE:t\x01CANCELABLE:u;SELECT 1", b"\x01CANCELABLE:t;\x01CANCELABLE:u;SELECT 1", b"\x01CANCELABLE:t"] {
        let answer = send(&context, &session, bad).await;
        assert_eq!(answer[0], 3, "{bad:?}: {answer:?}");
        assert!(answer.ends_with(b"(SQLSTATE 22023)"), "{bad:?}: {}", String::from_utf8_lossy(&answer));
    }

    let said = simple(&context, Some(&holder), "BEGIN; LOCK TABLE stop_t IN ACCESS EXCLUSIVE MODE").await;
    assert!(said.errors.is_empty(), "{said:?}");
    let started = std::time::Instant::now();
    let task = {
        let (context, session) = (context.clone(), session.clone());
        tokio::spawn(async move { send(&context, &session, b"\x01CANCELABLE:t-1;SELECT id FROM stop_t").await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert!(!task.is_finished(), "the statement did not wait for the lock");

    // The token is taken while its statement runs.
    let other = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let answer = send(&context, &other, b"\x01CANCELABLE:t-1;SELECT 1").await;
    assert!(answer[0] == 3 && answer.ends_with(b"(SQLSTATE 08P01)"), "{}", String::from_utf8_lossy(&answer));

    let said = marked(&context, "stranger", None, b"\x01CANCEL;t-1").await;
    assert_eq!(said.results[0].2, "CANCEL 0", "{said:?}");
    let said = marked(&context, "svc", None, b"\x01CANCEL;t-1").await;
    assert_eq!(said.results[0].2, "CANCEL 1", "{said:?}");
    let answer = tokio::time::timeout(std::time::Duration::from_secs(10), task)
        .await
        .expect("the cancelled statement kept waiting")
        .unwrap();
    assert_eq!(answer[0], 3, "{answer:?}");
    assert!(answer.ends_with(b"(SQLSTATE 57014)"), "{}", String::from_utf8_lossy(&answer));
    assert!(started.elapsed() < std::time::Duration::from_secs(10));

    // The token is free again, and the connection goes on.
    let said = marked(&context, "svc", None, b"\x01CANCEL;t-1").await;
    assert_eq!(said.results[0].2, "CANCEL 0", "{said:?}");
    let said = simple(&context, Some(&holder), "COMMIT").await;
    assert!(said.errors.is_empty(), "{said:?}");
    assert_eq!(send(&context, &session, b"\x01CANCELABLE:t-1;SELECT id FROM stop_t").await, alone);
}

/// A statement sent as EXEC whose template runs from its learned parse
/// skips the checks of its text made when it was learned
/// (`NativeSession::text_ready`), and answers as it does with every check
/// made. What its words do not decide is still asked each time: inside an
/// open block it is the block's statement and sees the block's writes, and a
/// temporary table made under the name it reads is what it then reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learned_exec_statement_skips_only_what_its_text_decides() {
    use std::sync::atomic::Ordering;
    let (_dir, database) = database().await;
    let context = context(&database, false);
    ok(&context, "CREATE TABLE ln (k BIGINT PRIMARY KEY, s TEXT, n BIGINT)").await;
    for k in 1..=40 {
        ok(&context, &format!("INSERT INTO ln (k, s, n) VALUES ({k}, 'n{k}', {})", k % 4)).await;
    }
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
    let point = "SELECT k, s, n FROM ln WHERE k = $1";
    let range = "SELECT k, s FROM ln WHERE n = $1 AND k > $2 ORDER BY k";
    let exec = |sql: &'static str, set: &'static [&'static str]| {
        process_native_request(context.clone(), principal.clone(), Some(&session), exec_request(sql, set))
    };
    let plain = |text: String| process_native_request(context.clone(), principal.clone(), None, text.into_bytes());

    // Learned, then taken, and the same answer with the lane off.
    let taken = NATIVE_LEARNED_LANE.load(Ordering::Relaxed);
    for _round in 0..4 {
        for set in [&["5"][..], &["17"], &["999"], &["40"]] {
            let set: &'static [&'static str] = Box::leak(set.to_vec().into_boxed_slice());
            let want = plain(rendered(point, set)).await;
            for lane in [true, false, true] {
                set_native_learned_lane(lane);
                assert_eq!(exec(point, set).await, want, "{point} {set:?} (lane {lane})");
            }
        }
        for set in [&["1", "3"][..], &["2", "10"], &["0", "30"]] {
            let set: &'static [&'static str] = Box::leak(set.to_vec().into_boxed_slice());
            let want = plain(rendered(range, set)).await;
            for lane in [true, false, true] {
                set_native_learned_lane(lane);
                assert_eq!(exec(range, set).await, want, "{range} {set:?} (lane {lane})");
            }
        }
    }
    set_native_learned_lane(true);
    assert!(NATIVE_LEARNED_LANE.load(Ordering::Relaxed) > taken + 10, "no learned EXEC statement took the lane");

    // A value that is not a plain literal is not the statement that was
    // learned: it goes the whole way, and is answered as its text is. (The
    // lane's count is the process's, and other tests send EXEC requests,
    // so what is checked from here on is what the statement answers.)
    let odd = exec(point, &["5 OR k = 6"]).await;
    assert_eq!(odd, plain(rendered(point, &["5 OR k = 6"])).await);
    // Nor is a second statement behind the value: refused, as its text is.
    let two = exec(point, &["5; DELETE FROM ln"]).await;
    assert_eq!(two.first(), Some(&3), "{}", text(&two));
    assert_eq!(count(&context, "ln").await, 40);

    // In an open block the statement is the block's: it sees what the block
    // wrote, and the lane is not taken.
    let said = simple(&context, Some(&session), "BEGIN; UPDATE ln SET s = 'inblock' WHERE k = 7").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    let inside = exec(point, &["7"]).await;
    assert!(text(&inside).contains("inblock"), "the block's write is not seen: {}", text(&inside));
    let said = simple(&context, Some(&session), "ROLLBACK").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    let after = exec(point, &["7"]).await;
    assert!(text(&after).contains("n7") && !text(&after).contains("inblock"), "{}", text(&after));

    // A temporary table of this connection under the name: the statement
    // reads it, not the table its parse was learned on.
    for sql in ["CREATE TEMP TABLE ln (k BIGINT, s TEXT, n BIGINT)", "INSERT INTO ln VALUES (5, 'temporary', 0)"] {
        let said = simple(&context, Some(&session), sql).await;
        assert!(said.errors.is_empty(), "{sql}: {:?}", said.errors);
    }
    let shadowed = exec(point, &["5"]).await;
    assert!(text(&shadowed).contains("temporary"), "the temporary table is not what was read: {}", text(&shadowed));
}

/// A range or list partitioned table over a native connection: its
/// statements reach pgwire's path (`NativeSession::needs_session_path`), so
/// the parent routes, prunes and moves rows as it does over PostgreSQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_parent_answers_over_a_native_connection() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    for sql in [
        "CREATE TABLE ev (id BIGINT, y INT NOT NULL, m INT NOT NULL, PRIMARY KEY (id, y, m)) PARTITION BY RANGE (y, m)",
        "CREATE TABLE ev_a PARTITION OF ev FOR VALUES FROM (2026, 1) TO (2026, 7)",
        "CREATE TABLE ev_b PARTITION OF ev FOR VALUES FROM (2026, 7) TO (2027, MINVALUE)",
        "INSERT INTO ev VALUES (1, 2026, 2), (2, 2026, 9), (3, 2026, 6)",
        "UPDATE ev SET m = 10 WHERE id = 3",
        "CREATE INDEX ev_id ON ev (id)",
    ] {
        let answer = ask(sql).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    let answer = ask("SELECT id FROM ev WHERE y = 2026 AND m >= 7 ORDER BY id").await;
    assert_eq!(answer.first(), Some(&2), "{}", text(&answer));
    let ids: Vec<i64> = crate::core::row::row::vec_into_rows(&answer[1..])
        .expect("rows")
        .iter()
        .map(|r| {
            let cell = &r.columns[0];
            i64::from_le_bytes(cell.data.into_slice()[..8].try_into().expect("8 bytes"))
        })
        .collect();
    assert_eq!(ids, [2, 3]);
    // The moved row is in its new partition and out of its old one.
    assert_eq!(count(&context, "ev_b").await, 2);
    assert_eq!(count(&context, "ev_a").await, 1);
    // A row no partition takes is refused with its code.
    let answer = ask("INSERT INTO ev VALUES (4, 2030, 1)").await;
    assert_eq!(answer.first(), Some(&3));
    assert!(text(&answer).contains("23514"), "{}", text(&answer));
    // SHOW DECLARED PARTITIONS lists the parent, then each partition with
    // its bound as written: the catalogue itself is a protected table.
    let answer = ask("SHOW DECLARED PARTITIONS").await;
    assert_eq!(answer.first(), Some(&2), "{}", text(&answer));
    let listed: Vec<Vec<String>> = crate::core::row::row::vec_into_rows(&answer[1..])
        .expect("rows")
        .iter()
        .map(|r| r.columns.iter().map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned()).collect())
        .collect();
    assert_eq!(listed.len(), 3, "{listed:?}");
    assert_eq!(listed[0][..4], ["ev", "", "range", "y, m"]);
    assert_eq!(listed[1][1], "ev_a");
    assert!(listed[1][4].contains("FROM (2026, 1)"), "{listed:?}");
    assert!(listed[2][4].contains("MINVALUE"), "{listed:?}");
    // DETACH leaves a plain table the native path reads on its own.
    let answer = ask("ALTER TABLE ev DETACH PARTITION ev_a").await;
    assert_ne!(answer.first(), Some(&3), "{}", text(&answer));
    assert_eq!(count(&context, "ev").await, 2);
}

/// SHOW SCHEMA MAP says when a foreign key is checked, so a console can mark
/// a deferred one; the default says nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_schema_map_says_how_a_key_is_deferred() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    for sql in [
        "CREATE TABLE par (id BIGINT PRIMARY KEY)",
        "CREATE TABLE kid (id BIGINT PRIMARY KEY, p BIGINT, q BIGINT, \
         CONSTRAINT kid_p FOREIGN KEY (p) REFERENCES par (id) DEFERRABLE INITIALLY DEFERRED, \
         CONSTRAINT kid_q FOREIGN KEY (q) REFERENCES par (id))",
    ] {
        let answer = ask(sql).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    let answer = ask("SHOW SCHEMA MAP").await;
    assert_eq!(answer.first(), Some(&2), "{}", text(&answer));
    let rows: Vec<Vec<String>> = crate::core::row::row::vec_into_rows(&answer[1..])
        .expect("rows")
        .iter()
        .map(|r| r.columns.iter().map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned()).collect())
        .collect();
    let deferral = |name: &str| rows.iter().find(|r| r[5] == name).map(|r| r[8].clone());
    assert_eq!(deferral("kid_p").as_deref(), Some("DEFERRABLE INITIALLY DEFERRED"), "{rows:?}");
    assert_eq!(deferral("kid_q").as_deref(), Some(""), "{rows:?}");
}

/// The comments query rdb_studio sends (dialect::comments_sql) reads a
/// table's comment and its columns' by name, over a native connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_studio_comments_query_reads_back_comments() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    for sql in [
        "CREATE TABLE cm (id BIGINT PRIMARY KEY, total BIGINT, note TEXT)",
        "COMMENT ON TABLE cm IS 'orders by day'",
        "COMMENT ON COLUMN cm.note IS 'free text'",
    ] {
        let answer = ask(sql).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    let answer = ask(
        "SELECT d.objsubid AS sub, coalesce(a.attname::text, '') AS column_name, \
         d.description AS comment \
         FROM pg_description d \
         JOIN pg_class c ON c.oid = d.objoid \
         LEFT JOIN pg_attribute a ON a.attrelid = d.objoid AND a.attnum = d.objsubid \
         WHERE c.relname = 'cm' AND d.classoid = 1259",
    )
    .await;
    assert_eq!(answer.first(), Some(&2), "{}", text(&answer));
    let mut rows: Vec<Vec<String>> = crate::core::row::row::vec_into_rows(&answer[1..])
        .expect("rows")
        .iter()
        .map(|r| {
            r.columns
                .iter()
                .map(|c| match c.column_type {
                    crate::core::db_type::DbType::I32 => {
                        i32::from_le_bytes(c.data.into_slice()[..4].try_into().unwrap()).to_string()
                    }
                    crate::core::db_type::DbType::I64 => {
                        i64::from_le_bytes(c.data.into_slice()[..8].try_into().unwrap()).to_string()
                    }
                    _ => String::from_utf8_lossy(c.data.into_slice()).into_owned(),
                })
                .collect()
        })
        .collect();
    rows.sort();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0][1..], ["", "orders by day"], "{rows:?}");
    assert_eq!(rows[1][1..], ["note", "free text"], "{rows:?}");
}

/// rdb_studio's CHECK INDEXES and VERIFY send these over its native
/// connection: each answers its rows there as it does over PostgreSQL's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn index_check_and_verify_answer_over_native() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    for sql in ["CREATE TABLE vt (id BIGINT PRIMARY KEY, n TEXT)", "INSERT INTO vt VALUES (1, 'a'), (2, 'b')"] {
        let answer = ask(sql).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    for sql in ["SELECT rdb_index_check('vt')", "SELECT rdb_verify_table('vt')", "SELECT rdb_verify_database()"] {
        let answer = ask(sql).await;
        assert_eq!(answer.first(), Some(&2), "{sql}: {}", text(&answer));
    }
}

/// Every native error ends with the SQLSTATE pgwire sends for it, so a
/// client tells a unique violation or a missing table by its code, not its
/// words; one that carried a code already keeps it, once.
#[tokio::test]
async fn native_errors_end_with_their_sqlstate() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    for sql in ["CREATE TABLE u (id BIGINT PRIMARY KEY, n TEXT)", "INSERT INTO u VALUES (1, 'a')"] {
        let answer = ask(sql).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    for (sql, code) in [
        ("INSERT INTO u VALUES (1, 'b')", "23505"),
        ("SELECT * FROM no_such_table", "42P01"),
        ("SELECT nosuch FROM u", "42703"),
        ("SELEC 1", "42601"),
        ("INSERT INTO u VALUES (2, 'x'); INSERT INTO u VALUES (3, 'y')", "XX000"),
    ] {
        let answer = ask(sql).await;
        assert_eq!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
        let message = text(&answer);
        assert!(message.ends_with(&format!("(SQLSTATE {code})")), "{sql}: {message}");
        assert_eq!(message.matches("(SQLSTATE ").count(), 1, "{sql}: {message}");
    }
}

/// `RETURNING` rows are typed as a `SELECT` of the same columns is, in
/// autocommit and inside a block: a NUMERIC carries its column's scale and a
/// `jsonb` is its JSON text, not the engine's stored bytes.
#[tokio::test]
async fn returning_rows_are_typed_as_a_select_is() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    let cells = |answer: &[u8]| -> Vec<(crate::core::db_type::DbType, Vec<u8>)> {
        assert_eq!(answer.first(), Some(&2), "{}", text(answer));
        crate::core::row::row::vec_into_rows(&answer[1..])
            .expect("rows")
            .iter()
            .flat_map(|r| r.columns.iter().map(|c| (c.column_type.clone(), c.data.into_slice().to_vec())).collect::<Vec<_>>())
            .collect()
    };
    let made = ask("CREATE TABLE r (id BIGINT PRIMARY KEY, n NUMERIC(10,2), j JSONB)").await;
    assert_ne!(made.first(), Some(&3), "{}", text(&made));
    let select = "SELECT n, j FROM r WHERE id = 1";

    let inserted = cells(&ask("INSERT INTO r VALUES (1, 12.5, '{\"a\":1}') RETURNING n, j").await);
    assert_eq!(inserted, cells(&ask(select).await));
    assert_eq!(inserted[0].1.len(), 17, "a NUMERIC carries its scale: {inserted:?}");
    assert_eq!(inserted[0].1[16], 2);
    assert_eq!(inserted[1].0, crate::core::db_type::DbType::JSON);
    assert_eq!(String::from_utf8_lossy(&inserted[1].1), "{\"a\": 1}");

    let updated = cells(&ask("UPDATE r SET n = 3.25, j = '[1,2]' WHERE id = 1 RETURNING n, j").await);
    assert_eq!(updated, cells(&ask(select).await));

    // Inside a block the session's path answers; the same.
    let begun = ask("BEGIN").await;
    assert_ne!(begun.first(), Some(&3), "{}", text(&begun));
    let in_block = cells(&ask("UPDATE r SET n = 7.5 WHERE id = 1 RETURNING n, j").await);
    assert_eq!(in_block, cells(&ask(select).await));
    assert_eq!(in_block[0].1.len(), 17, "{in_block:?}");
    let deleted = cells(&ask("DELETE FROM r WHERE id = 1 RETURNING n, j").await);
    assert_eq!(deleted, in_block);
    assert_ne!(ask("ROLLBACK").await.first(), Some(&3));

    let deleted = cells(&ask("DELETE FROM r WHERE id = 1 RETURNING n, j").await);
    assert_eq!(deleted, updated);
}

/// DESCRIBE of a write with `RETURNING` gives each echoed column its typmod,
/// as PostgreSQL does (no table or column number): `numeric(10,2)` is
/// 655366, so a client can read the value at its scale; a computed item -1.
#[tokio::test]
async fn describe_of_returning_carries_the_column_typmod() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    ok(&context, "CREATE TABLE d (id BIGINT PRIMARY KEY, n NUMERIC(10,2), v VARCHAR(20))").await;
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    // (name, table oid, attnum, type oid, typmod) of each described column.
    let described = |answer: &[u8]| -> Vec<(String, i32, i16, i32, i32)> {
        assert_eq!(answer.get(1), Some(&b'T'), "{answer:?}");
        let body = &answer[6..];
        let count = i16::from_be_bytes([body[0], body[1]]) as usize;
        let mut at = 2;
        let mut out = Vec::new();
        for _ in 0..count {
            let nul = body[at..].iter().position(|b| *b == 0).unwrap();
            let name = String::from_utf8_lossy(&body[at..at + nul]).to_string();
            at += nul + 1;
            let i32_at = |p: usize| i32::from_be_bytes(body[p..p + 4].try_into().unwrap());
            let table = i32_at(at);
            let attnum = i16::from_be_bytes([body[at + 4], body[at + 5]]);
            let oid = i32_at(at + 6);
            let typmod = i32_at(at + 12);
            at += 18;
            out.push((name, table, attnum, oid, typmod));
        }
        out
    };
    for sql in [
        "INSERT INTO d VALUES (1, 2.5, 'x') RETURNING id, n, v, n * 2",
        "UPDATE d SET n = 1 WHERE id = 1 RETURNING id, n, v, n * 2",
        "DELETE FROM d WHERE id = 1 RETURNING id, n, v, n * 2",
    ] {
        let columns = described(&session.describe(sql).await);
        let typmods: Vec<i32> = columns.iter().map(|c| c.4).collect();
        assert_eq!(typmods, [-1, (10 << 16) + 2 + 4, 20 + 4, -1], "{sql}: {columns:?}");
        assert!(columns.iter().all(|c| c.1 == 0 && c.2 == 0), "{sql}: {columns:?}");
        assert_eq!(columns[2].3, 1043, "varchar keeps its type: {columns:?}");
    }
    assert_eq!(count(&context, "d").await, 0, "describing ran nothing");
}

/// A non-superuser's statements answer the same on the native path as on
/// pgwire's (`NativeSession::checked_on_native_path`): what its grants
/// allow runs natively and returns the same rows; what they refuse is
/// refused; a column grant reaches only its columns; a table under
/// row-level security goes to pgwire's path and shows the role its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_non_superuser_answers_the_same_on_the_native_path() {
    let _path = NATIVE_ROLE_PATH.lock().await;
    let (_dir, database) = database().await;
    let context = context(&database, true);
    let admin = crate::pgwire::NativeSession::new(database.clone(), "rasterized", true, true, false);
    let reader = crate::pgwire::NativeSession::new(database.clone(), "reader", false, true, false);
    for sql in [
        "CREATE ROLE reader LOGIN PASSWORD 'pw'",
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
        "CREATE TABLE u (id INT PRIMARY KEY)",
        "INSERT INTO u VALUES (1)",
        "CREATE TABLE c (id INT PRIMARY KEY, secret TEXT)",
        "INSERT INTO c VALUES (1, 's')",
        "CREATE TABLE docs (id INT PRIMARY KEY, owner_name TEXT)",
        "INSERT INTO docs VALUES (1, 'reader'), (2, 'someone')",
        "GRANT SELECT, UPDATE ON t TO reader",
        "GRANT SELECT (id) ON c TO reader",
        "GRANT SELECT ON docs TO reader",
        "CREATE TABLE \"my notes\" (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO \"my notes\" VALUES (1, 'n')",
        "CREATE TABLE \"our notes\" (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO \"our notes\" VALUES (1, 'o')",
        "GRANT SELECT ON \"our notes\" TO reader",
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON docs USING (owner_name = current_user)",
    ] {
        let said = read_simple(
            &process_native_request(
                context.clone(),
                std::sync::Arc::new(rastcp::session::Principal::new("rasterized", true)),
                Some(&admin),
                simple_request(sql),
            )
            .await,
        );
        assert!(said.errors.is_empty(), "{sql}: {:?}", said.errors);
    }
    let ask = |sql: &'static str| {
        let context = context.clone();
        let reader = &reader;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("reader", false)),
                Some(reader),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    // (statement, whether it is the native path's, whether it is refused)
    for (sql, native, refused) in [
        ("SELECT id, name FROM t WHERE id = 1", true, false),
        ("SELECT name FROM t ORDER BY id", true, false),
        ("UPDATE t SET name = 'c' WHERE id = 2", true, false),
        ("SELECT id FROM c WHERE id = 1", true, false),
        ("SELECT secret FROM c", false, true),
        ("SELECT id FROM u", false, true),
        ("INSERT INTO t VALUES (3, 'x')", false, true),
        ("DELETE FROM t WHERE id = 1", false, true),
        ("SELECT id FROM docs ORDER BY id", false, false),
        // Read as it is run, not as it is written.
        ("SELECT id, name FROM \"our notes\"", true, false),
        ("SELECT id FROM t /* a /* note */ here */ WHERE id = 1;", true, false),
        ("SELECT name FROM t WHERE name = E'a'", false, false),
        ("SELECT id FROM \"my notes\"", false, true),
        ("UPDATE \"my notes\" SET name = 'x'", false, true),
        ("DELETE FROM \"my notes\"", false, true),
        ("SELECT id FROM t UNION ALL TABLE u", false, true),
        ("SELECT id FROM t WHERE id IN (TABLE u)", false, true),
        ("SELECT id, name FROM t UNION ALL TABLE t", true, false),
    ] {
        crate::pgwire::set_native_role_fast_path(false);
        let before = ask(sql).await;
        crate::pgwire::set_native_role_fast_path(true);
        // This session's count: the process-wide one moves with every test
        // running beside this one.
        let taken = reader.fast_path_taken();
        let after = ask(sql).await;
        let took = reader.fast_path_taken() > taken;
        assert_eq!(after, before, "{sql}: {} against {}", text(&after), text(&before));
        assert_eq!(after.first() == Some(&3), refused, "{sql}: {}", text(&after));
        if refused {
            assert!(text(&after).contains("42501") || text(&after).contains("permission denied"), "{sql}: {}", text(&after));
        }
        if native {
            assert!(took, "{sql} ran on the native path");
        } else if !refused {
            assert!(!took, "{sql} went to pgwire's path");
        }
    }
    // A comment ends where PostgreSQL ends it, on either path; one that is
    // left open is refused.
    let answer = ask("SELECT id FROM t WHERE id = 1 /* /* */ UNION ALL SELECT id FROM u --*/").await;
    assert_eq!(crate::core::row::row::vec_into_rows(&answer[1..]).expect("rows").len(), 1);
    for sql in [
        "SELECT id FROM t WHERE id = 1 /* /* */ UNION ALL SELECT id FROM u",
        "/* /* */ SELECT id FROM t WHERE id = 1 /* a /* b */ UNION ALL SELECT id FROM u --*/",
    ] {
        let answer = ask(sql).await;
        assert_eq!(answer.first(), Some(&3), "{sql}");
    }
    // Row-level security showed the role its own row alone.
    let rows = crate::core::row::row::vec_into_rows(&ask("SELECT id FROM docs ORDER BY id").await[1..]).expect("rows");
    assert_eq!(rows.len(), 1);
}

/// A relation the check of a statement's text says nothing of is refused as
/// it is opened, on the native path too (`core::rights`), and opened for a
/// role that holds the right.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_native_statement_is_held_to_its_checks_as_it_opens_a_table() {
    // (That mode refuses nothing.)
    if crate::core::rights::shadowing() {
        return;
    }
    let (_dir, database) = database().await;
    let context = context(&database, true);
    let admin = crate::pgwire::NativeSession::new(database.clone(), "rasterized", true, true, false);
    let reader = crate::pgwire::NativeSession::new(database.clone(), "reader", false, true, false);
    let setup = [
        "CREATE ROLE reader LOGIN PASSWORD 'pw'",
        "CREATE TABLE guard_native_kept (id INT PRIMARY KEY, n INT)",
        "INSERT INTO guard_native_kept VALUES (1, 10)",
        "CREATE TABLE guard_native_open (id INT PRIMARY KEY)",
        "INSERT INTO guard_native_open VALUES (1)",
        "GRANT SELECT ON guard_native_open TO reader",
    ];
    let granted = ["GRANT SELECT, INSERT, UPDATE, DELETE ON guard_native_kept TO reader"];
    crate::core::rights::test_hooks::pass_over("guard_native_kept");
    for (given, refused) in [(&setup[..], true), (&granted[..], false)] {
        for sql in given {
            let said = read_simple(
                &process_native_request(
                    context.clone(),
                    std::sync::Arc::new(rastcp::session::Principal::new("rasterized", true)),
                    Some(&admin),
                    simple_request(sql),
                )
                .await,
            );
            assert!(said.errors.is_empty(), "{sql}: {:?}", said.errors);
        }
        for (sql, refused) in [
            ("SELECT id FROM guard_native_open WHERE id = 1", false),
            ("SELECT n FROM guard_native_kept WHERE id = 1", refused),
            ("SELECT n FROM guard_native_kept WHERE id = 1", refused),
            ("SELECT count(*) FROM guard_native_kept", refused),
            ("SELECT o.id FROM guard_native_open o JOIN guard_native_kept k ON k.id = o.id", refused),
            ("INSERT INTO guard_native_kept VALUES (2, 20)", refused),
            ("UPDATE guard_native_kept SET n = 11 WHERE id = 1", refused),
            ("DELETE FROM guard_native_kept WHERE id = 2", refused),
        ] {
            let answer = process_native_request(
                context.clone(),
                std::sync::Arc::new(rastcp::session::Principal::new("reader", false)),
                Some(&reader),
                sql.as_bytes().to_vec(),
            )
            .await;
            assert_eq!(answer.first() == Some(&3), refused, "{sql}: {}", text(&answer));
            assert!(!refused || text(&answer).contains("permission denied"), "{sql}: {}", text(&answer));
        }
    }
}

/// A view's columns are listed for a role that may read the view and not
/// what its subqueries read, over either protocol.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_views_columns_are_listed_whatever_its_subqueries_read() {
    let _path = NATIVE_ROLE_PATH.lock().await;
    let (_dir, database) = database().await;
    let context = context(&database, true);
    let admin = crate::pgwire::NativeSession::new(database.clone(), "rasterized", true, true, false);
    let reader = crate::pgwire::NativeSession::new(database.clone(), "reader", false, true, false);
    for sql in [
        "CREATE ROLE reader LOGIN PASSWORD 'pw'",
        "CREATE TABLE listed_t (id INT PRIMARY KEY)",
        "CREATE TABLE listed_kept (x INT)",
        "CREATE VIEW listed_v AS SELECT id, (SELECT max(x) FROM listed_kept) AS m FROM listed_t",
        "GRANT SELECT ON listed_v TO reader",
    ] {
        let said = read_simple(
            &process_native_request(
                context.clone(),
                std::sync::Arc::new(rastcp::session::Principal::new("rasterized", true)),
                Some(&admin),
                simple_request(sql),
            )
            .await,
        );
        assert!(said.errors.is_empty(), "{sql}: {:?}", said.errors);
    }
    for sql in [
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'listed_v'",
        "SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = 'listed_v'",
    ] {
        let mut answers = Vec::new();
        // On pgwire's path, then on the native one.
        for native in [false, true] {
            crate::pgwire::set_native_role_fast_path(native);
            let answer = process_native_request(
                context.clone(),
                std::sync::Arc::new(rastcp::session::Principal::new("reader", false)),
                Some(&reader),
                sql.as_bytes().to_vec(),
            )
            .await;
            assert_eq!(answer.first(), Some(&2), "{sql}: {}", text(&answer));
            let mut listed: Vec<Vec<Vec<u8>>> = crate::core::row::row::vec_into_rows(&answer[1..])
                .expect("rows")
                .iter()
                .map(|r| r.columns.iter().map(|c| c.data.into_slice().to_vec()).collect())
                .collect();
            listed.sort();
            assert_eq!(listed.len(), 2, "{sql}, native: {native}");
            answers.push(listed);
        }
        assert_eq!(answers[0], answers[1], "{sql}");
    }
}

/// `ALTER ROLE … SET statement_timeout` reaches a native connection of that
/// role, as it reaches one over pgwire: a statement waiting on a lock stops
/// with 57014 once the role's timeout passes, while a role without the
/// setting goes on waiting.
///
/// Mutations: the native path ignores the role's settings (the wait outlasts
/// the bound); the setting is read for the wrong role (`patient` stops too).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_role_statement_timeout_reaches_the_native_path() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let holder = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    for sql in [
        "CREATE TABLE role_t (id BIGINT); INSERT INTO role_t (id) VALUES (1)",
        "CREATE ROLE slow LOGIN PASSWORD 'pw'",
        "CREATE ROLE patient LOGIN PASSWORD 'pw'",
        "ALTER ROLE slow SET statement_timeout = '300ms'",
        "GRANT SELECT ON role_t TO slow",
        "GRANT SELECT ON role_t TO patient",
    ] {
        let said = simple(&context, Some(&holder), sql).await;
        assert!(said.errors.is_empty(), "{sql}: {said:?}");
    }
    async fn send(context: &NativeContext, session: &(&str, std::sync::Arc<crate::pgwire::NativeSession>), sql: &str) -> Vec<u8> {
        let (user, session) = session;
        process_native_request(
            context.clone(),
            std::sync::Arc::new(rastcp::session::Principal::new(*user, false)),
            Some(&**session),
            sql.as_bytes().to_vec(),
        )
        .await
    }
    let slow = ("slow", std::sync::Arc::new(crate::pgwire::NativeSession::new(database.clone(), "slow", false, true, false)));
    let patient = ("patient", std::sync::Arc::new(crate::pgwire::NativeSession::new(database.clone(), "patient", false, true, false)));
    // Unlocked, both read the row.
    assert_eq!(send(&context, &slow, "SELECT id FROM role_t").await[0], 2);
    assert_eq!(send(&context, &patient, "SELECT id FROM role_t").await[0], 2);

    let said = simple(&context, Some(&holder), "BEGIN; LOCK TABLE role_t IN ACCESS EXCLUSIVE MODE").await;
    assert!(said.errors.is_empty(), "{said:?}");
    let waiting = {
        let (context, patient) = (context.clone(), patient.clone());
        tokio::spawn(async move { send(&context, &patient, "SELECT id FROM role_t").await })
    };
    let started = std::time::Instant::now();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(10), send(&context, &slow, "SELECT id FROM role_t"))
        .await
        .expect("the role's statement_timeout did not stop the wait");
    assert_eq!(answer[0], 3, "{answer:?}");
    assert!(answer.ends_with(b"(SQLSTATE 57014)"), "{}", String::from_utf8_lossy(&answer));
    assert!(started.elapsed() >= std::time::Duration::from_millis(250), "{:?}", started.elapsed());
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert!(!waiting.is_finished(), "a role without the setting stopped waiting");

    let said = simple(&context, Some(&holder), "COMMIT").await;
    assert!(said.errors.is_empty(), "{said:?}");
    let answer = tokio::time::timeout(std::time::Duration::from_secs(10), waiting).await.unwrap().unwrap();
    assert_eq!(answer[0], 2, "{}", String::from_utf8_lossy(&answer));
}

/// A statement's final `;` is no part of it. Read as part of the last
/// branch, TPC-H Q19 failed over native alone ("operand size does not match
/// the column type being evaluated"): the branch was no group in brackets
/// any more, and its `10 + 10` was not folded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_final_semicolon_is_no_part_of_the_last_condition() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE line (id BIGINT PRIMARY KEY, part BIGINT, quantity NUMERIC(15,2), price NUMERIC(15,2))").await;
    ok(&c, "CREATE TABLE part (partkey BIGINT PRIMARY KEY, brand CHAR(10), size BIGINT)").await;
    ok(&c, "INSERT INTO part (partkey, brand, size) VALUES (1, 'Brand#31', 3), (2, 'Brand#32', 7)").await;
    ok(&c, "INSERT INTO line (id, part, quantity, price) VALUES (1, 1, 5, 100), (2, 1, 12, 100), (3, 2, 20, 50), (4, 2, 21, 70)").await;
    let joined = "SELECT id FROM line, part WHERE (partkey = part AND brand = 'Brand#31' AND quantity >= 1 AND quantity <= 1 + 10) \
                  OR (partkey = part AND brand = 'Brand#32' AND quantity >= 10 AND quantity <= 10 + 10)";
    for end in ["", ";", " ; ", ";\n-- done; really", "; /* ; */"] {
        assert_eq!(rows(&c, &format!("{joined}{end}")).await.len(), 2, "{end:?}");
        assert_eq!(rows(&c, &format!("SELECT id FROM line WHERE (quantity <= 1 + 10){end}")).await.len(), 1, "{end:?}");
        assert_eq!(rows(&c, &format!("SELECT brand FROM part WHERE brand <> ';'{end}")).await.len(), 2, "{end:?}");
        assert_eq!(affected(&c, &format!("UPDATE line SET price = price + 1 WHERE (quantity > 10 + 10){end}")).await, 1, "{end:?}");
    }
}

/// A write that reaches a table with triggers only through a foreign key's
/// action fires them over native as over pgwire: the parent has no trigger
/// of its own, and the write was run by the engine, which fires none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cascade_fires_the_childs_triggers_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    let session = crate::pgwire::NativeSession::new(db.clone(), "svc", true, false, false);
    for sql in [
        "CREATE TABLE lg (id SERIAL PRIMARY KEY, m TEXT)",
        "CREATE TABLE p (id INT PRIMARY KEY, v TEXT)",
        "CREATE TABLE kid (id INT PRIMARY KEY, pid INT REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE)",
        "INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
        "INSERT INTO kid VALUES (10, 1), (20, 2), (30, 3), (40, 4)",
        "CREATE FUNCTION lgf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO lg (m) VALUES (TG_OP || ' ' || OLD.id::text); RETURN OLD; END $$",
        "CREATE TRIGGER t AFTER UPDATE OR DELETE ON kid FOR EACH ROW EXECUTE FUNCTION lgf()",
    ] {
        let said = simple(&c, Some(&session), sql).await;
        assert!(said.errors.is_empty(), "{sql}: {said:?}");
    }
    for sql in [
        "DELETE FROM p WHERE id = 1",
        "DELETE FROM p WHERE id = 2",
        "UPDATE p SET v = 'z' WHERE id = 3",
        "UPDATE p SET id = 30 WHERE id = 3",
        "INSERT INTO p VALUES (4, 'e') ON CONFLICT (id) DO UPDATE SET id = 40",
    ] {
        let answer = process_native_request(
            c.clone(),
            std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
            Some(&session),
            sql.as_bytes().to_vec(),
        )
        .await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    let said = simple(&c, Some(&session), "SELECT string_agg(m, ',' ORDER BY id) FROM lg").await;
    assert_eq!(said.results[0].1[0][0].as_deref(), Some("DELETE 10,DELETE 20,UPDATE 30,UPDATE 40"), "{said:?}");
    let said = simple(&c, Some(&session), "SELECT string_agg(pid::text, ',' ORDER BY id) FROM kid").await;
    assert_eq!(said.results[0].1[0][0].as_deref(), Some("30,40"), "{said:?}");
}

/// The native error has no field for the code: it ends the message, and does
/// not lead it as well.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_names_its_code_once_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE dz (id INT, v BIGINT, w BIGINT) USING column_only").await;
    ok(&c, "INSERT INTO dz (id, v, w) SELECT g, g, 0 FROM generate_series(1, 5) g").await;
    assert_eq!(refused(&c, "SELECT sum(v / w) FROM dz").await, "division by zero (SQLSTATE 22012)");
    let e = refused(&c, "CREATE INDEX dz_v ON dz (v)").await;
    assert!(e.ends_with(" (SQLSTATE 0A000)") && !e.starts_with("0A000"), "{e}");
}

/// In a `BEGIN READ ONLY`, a sequence named by a column is refused as one
/// named by a constant is, whichever form the request has. Breaks when a
/// statement of an open block takes the autocommit path, which knows of no
/// read-only block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_only_block_refuses_a_computed_nextval() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    for sql in ["CREATE SEQUENCE sq", "CREATE TABLE names (n TEXT PRIMARY KEY)", "INSERT INTO names VALUES ('sq')"] {
        let said = simple(&context, Some(&session), sql).await;
        assert!(said.errors.is_empty(), "{sql}: {:?}", said.errors);
    }
    let plain = |sql: &'static str| {
        process_native_request(
            context.clone(),
            std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
            Some(&session),
            sql.as_bytes().to_vec(),
        )
    };
    let refusal = "cannot execute nextval() in a read-only transaction";

    let begun = simple(&context, Some(&session), "BEGIN READ ONLY").await;
    assert!(begun.errors.is_empty(), "{:?}", begun.errors);
    let said = simple(&context, Some(&session), "SELECT nextval(n) FROM names").await;
    assert_eq!(said.errors.len(), 1, "{said:?}");
    assert_eq!((said.errors[0].0.as_str(), said.errors[0].1.as_str()), ("25006", refusal));
    simple(&context, Some(&session), "ROLLBACK").await;

    let begun = plain("BEGIN READ ONLY").await;
    assert_ne!(begun.first(), Some(&3), "{}", text(&begun));
    let refused = plain("SELECT nextval(n) FROM names").await;
    assert_eq!(refused.first(), Some(&3), "answered in a read-only block");
    assert!(text(&refused).contains(refusal), "{}", text(&refused));
    simple(&context, Some(&session), "ROLLBACK").await;

    // Nothing was taken from the sequence, and outside a block it is read.
    let said = simple(&context, Some(&session), "SELECT nextval(n) FROM names").await;
    assert!(said.errors.is_empty(), "{:?}", said.errors);
    assert_eq!(said.results[0].1[0][0].as_deref(), Some("1"));
}

/// A default whose function reads a table is worked out for each write over
/// the native protocol too, in its transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_default_that_reads_a_table_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    let session = crate::pgwire::NativeSession::new(db.clone(), "svc", true, false, false);
    for sql in [
        "CREATE TABLE s (id INT PRIMARY KEY, v INT)",
        "INSERT INTO s VALUES (1, 10), (2, 20)",
        "CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$",
        "CREATE TABLE df (id INT PRIMARY KEY, v INT DEFAULT g_s(2))",
        "INSERT INTO df (id) VALUES (1)",
        "UPDATE s SET v = 21 WHERE id = 2",
        "INSERT INTO df (id) VALUES (2), (3)",
        "BEGIN; UPDATE s SET v = 22 WHERE id = 2; INSERT INTO df (id) VALUES (4); COMMIT",
        "UPDATE df SET v = DEFAULT WHERE id = 1",
    ] {
        let said = simple(&c, Some(&session), sql).await;
        assert!(said.errors.is_empty(), "{sql}: {said:?}");
    }
    let said = simple(&c, Some(&session), "SELECT string_agg(v::text, ',' ORDER BY id) FROM df").await;
    assert_eq!(said.results[0].1[0][0].as_deref(), Some("22,21,21,22"), "{said:?}");
}

/// The role that writes over the native path is asked for what such a
/// default reads, as over pgwire: a plain `INSERT` is run there with no
/// session of pgwire's to say whose it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_default_is_no_way_to_read_a_table_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, true);
    let admin = crate::pgwire::NativeSession::new(db.clone(), "svc", true, true, false);
    for sql in [
        "CREATE ROLE writer LOGIN PASSWORD 'pw'",
        "CREATE TABLE s (id INT PRIMARY KEY, v INT)",
        "INSERT INTO s VALUES (1, 10)",
        "CREATE FUNCTION g_s(k int) RETURNS int LANGUAGE sql AS $$ SELECT v FROM s WHERE id = k $$",
        "CREATE TABLE df (id INT PRIMARY KEY, v INT DEFAULT g_s(1))",
        "GRANT SELECT, INSERT ON df TO writer",
    ] {
        let said = simple(&c, Some(&admin), sql).await;
        assert!(said.errors.is_empty(), "{sql}: {said:?}");
    }
    let writer = crate::pgwire::NativeSession::new(db.clone(), "writer", false, true, false);
    let ask = |sql: &'static str| {
        let (c, writer) = (c.clone(), &writer);
        async move {
            let role = std::sync::Arc::new(rastcp::session::Principal::new("writer", false));
            process_native_request(c, role, Some(writer), sql.as_bytes().to_vec()).await
        }
    };
    let refused = ask("INSERT INTO df (id) VALUES (1)").await;
    assert_eq!(refused.first(), Some(&3), "{}", text(&refused));
    assert!(text(&refused).contains("permission denied"), "{}", text(&refused));
    let given = ask("INSERT INTO df (id, v) VALUES (2, 5)").await;
    assert_ne!(given.first(), Some(&3), "{}", text(&given));
    let said = simple(&c, Some(&admin), "GRANT SELECT ON s TO writer").await;
    assert!(said.errors.is_empty(), "{said:?}");
    let taken = ask("INSERT INTO df (id) VALUES (3)").await;
    assert_ne!(taken.first(), Some(&3), "{}", text(&taken));
}

/// Statements of types and domains, and a column changed to one, run on a
/// native connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn types_and_domains_are_made_over_a_native_connection() {
    let (_dir, database) = database().await;
    let context = context(&database, false);
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, true);
    let ask = |sql: &'static str| {
        let context = context.clone();
        let session = &session;
        async move {
            process_native_request(
                context,
                std::sync::Arc::new(rastcp::session::Principal::new("svc", true)),
                Some(session),
                sql.as_bytes().to_vec(),
            )
            .await
        }
    };
    for sql in [
        "CREATE TYPE mood AS ENUM ('sad', 'ok')",
        "ALTER TYPE mood ADD VALUE 'happy'",
        "CREATE DOMAIN pos AS int CHECK (VALUE > 0)",
        "CREATE TABLE nt (id INT, m mood, p pos, t TEXT)",
        "INSERT INTO nt VALUES (1, 'happy', 5, 'ok'), (2, 'ok', 6, 'sad')",
        "ALTER TABLE nt ALTER COLUMN t TYPE mood USING t::mood",
        "ALTER DOMAIN pos ADD CONSTRAINT big CHECK (VALUE > 5) NOT VALID",
    ] {
        let answer = ask(sql).await;
        assert_ne!(answer.first(), Some(&3), "{sql}: {}", text(&answer));
    }
    for sql in ["UPDATE nt SET t = 'nosuch'", "INSERT INTO nt VALUES (3, 'ok', 5, 'ok')", "DROP TYPE mood"] {
        assert_eq!(ask(sql).await.first(), Some(&3), "{sql}");
    }
    let answer = ask("DROP TYPE mood CASCADE").await;
    assert_ne!(answer.first(), Some(&3), "{}", text(&answer));
    assert_eq!(ask("SELECT m FROM nt").await.first(), Some(&3));
    let answer = ask("SELECT p FROM nt ORDER BY id").await;
    assert_eq!(answer.first(), Some(&2), "{}", text(&answer));
}

/// A `UNION ALL` of reads by key, over native: each branch from its own
/// learned parse, the answer that of the statement path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_union_of_point_reads_answers_as_the_reads_do() {
    let (_dir, database) = database().await;
    let session = crate::pgwire::NativeSession::new(database.clone(), "svc", true, false, false);
    for sql in [
        "CREATE TABLE native_union (id INT PRIMARY KEY, v TEXT, n NUMERIC(10,2))",
        "INSERT INTO native_union (id, v, n) VALUES (1, 'a', 1.5), (2, 'b', 2.5), (3, NULL, 3.5), (4, 'd', NULL)",
    ] {
        let out = run_native_query(sql, database.clone()).await;
        assert_ne!(out.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&out));
    }
    let cells = |answer: &[u8]| -> Vec<Vec<Option<String>>> {
        assert_eq!(answer.first(), Some(&2), "{}", text(answer));
        crate::core::row::row::vec_into_rows(&answer[1..])
            .unwrap()
            .iter()
            .map(|r| {
                r.columns
                    .iter()
                    .map(|c| crate::core::rql::subquery::value_to_literal(&c.column_type, c.data.into_slice()))
                    .collect()
            })
            .collect()
    };
    for (a, b) in [(1, 2), (2, 3), (3, 4), (4, 4), (9, 1), (2, 1), (1, 4)] {
        let sql = format!("SELECT v, n FROM native_union WHERE id = {a} UNION ALL SELECT v, n FROM native_union WHERE id = {b}");
        let plain = run_native_query(&sql, database.clone()).await;
        let learned = run_native_query_learning(&sql, database.clone(), &session, None, None).await;
        assert_eq!(cells(&learned), cells(&plain), "{sql}");
    }
    if crate::core::storage_providers::file_sync::MAPS_FILES {
        let answered = || crate::core::rql::express::test_counters::answered_on("native_union");
        let sql = "SELECT v, n FROM native_union WHERE id = 1 UNION ALL SELECT v, n FROM native_union WHERE id = 2";
        // (The lane may leave one read to the statement path, on a busy machine.)
        let mut taken = false;
        for _ in 0..20 {
            let before = answered();
            run_native_query_learning(sql, database.clone(), &session, None, None).await;
            taken |= answered() == before + 2;
        }
        assert!(taken, "the lane answers no such union");
    }
}

/// An `ALTER TABLE` of several changes is one: where a later one fails, the
/// table is as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alter_of_several_changes_is_undone_whole_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    // As a connection sends it: the block it runs in is its session's.
    let session = crate::pgwire::NativeSession::new(db.clone(), "svc", true, false, false);
    let alter = async |sql: &str| {
        let principal = std::sync::Arc::new(rastcp::session::Principal::new("svc", true));
        process_native_request(c.clone(), principal, Some(&session), sql.as_bytes().to_vec()).await
    };
    ok(&c, "CREATE TABLE sc (a INT, b TEXT)").await;
    ok(&c, "INSERT INTO sc (a, b) VALUES (1, 'x'), (2, 'x')").await;
    let failed = alter("ALTER TABLE sc ADD COLUMN c INT DEFAULT 1, ADD CONSTRAINT sc_u UNIQUE (b)").await;
    assert_eq!(failed.first(), Some(&3), "{}", text(&failed));
    let missing = refused(&c, "SELECT c FROM sc").await;
    assert!(missing.contains('c'), "{missing}");
    let failed = alter("-- two changes\nALTER TABLE sc ALTER COLUMN a SET DEFAULT 5, ALTER COLUMN b TYPE INT USING b::INT").await;
    assert_eq!(failed.first(), Some(&3), "{}", text(&failed));
    ok(&c, "INSERT INTO sc (b) VALUES ('y')").await;
    assert_eq!(rows(&c, "SELECT b FROM sc WHERE a IS NULL").await.len(), 1);
    let done = alter("ALTER TABLE sc ADD COLUMN c INT DEFAULT 1, ADD COLUMN d INT").await;
    assert_ne!(done.first(), Some(&3), "{}", text(&done));
    assert_eq!(rows(&c, "SELECT b FROM sc WHERE c = 1 AND d IS NULL").await.len(), 3);
}

/// A query in an expression a table keeps is refused, as over pgwire: its
/// value of the moment was what every later row was held to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_in_a_declaration_is_refused_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE qs (v INT)").await;
    ok(&c, "INSERT INTO qs (v) VALUES (1)").await;
    for (sql, place) in [
        ("CREATE TABLE qt (v INT CHECK (v > (SELECT max(v) FROM qs)))", "check constraint"),
        ("CREATE TABLE qt (v INT DEFAULT (SELECT max(v) FROM qs))", "DEFAULT expression"),
        ("CREATE TABLE qt (v INT, w INT GENERATED ALWAYS AS (v + (SELECT 1)) STORED)", "column generation expression"),
        ("ALTER TABLE qs ADD CHECK (v > (SELECT 0))", "check constraint"),
        ("ALTER TABLE qs ALTER v TYPE BIGINT USING v + (SELECT 1)", "transform expression"),
        ("CREATE UNIQUE INDEX qs_v ON qs (v) WHERE v > (SELECT 0)", "index predicate"),
    ] {
        let e = refused(&c, sql).await;
        assert_eq!(e, format!("cannot use subquery in {place} (SQLSTATE 0A000)"), "{sql}");
    }
    ok(&c, "CREATE TABLE qt (v INT DEFAULT 1 CHECK (v > 0))").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn words_that_belong_to_nothing_are_refused_over_native() {
    let (_dir, db) = database().await;
    let c = context(&db, false);
    ok(&c, "CREATE TABLE dw (id BIGINT PRIMARY KEY, v BIGINT)").await;
    ok(&c, "INSERT INTO dw (id, v) VALUES (1, 1), (2, 2)").await;
    for sql in ["ALTER TABLE dw DROP COLUMN v garbage", "TRUNCATE dw,", "DROP TABLE dw garbage", "ALTER TABLE dw RENAME TO dx garbage"] {
        let said = refused(&c, sql).await;
        // (Nothing follows the comma: PostgreSQL's words for the end of the text.)
        let place = if sql.ends_with(',') { "syntax error at end of input" } else { "syntax error at or near" };
        assert!(said.contains(place) && said.contains("42601"), "{sql}: {said}");
        assert_eq!(rows(&c, "SELECT v FROM dw").await.len(), 2, "after {sql}");
    }
    ok(&c, "ALTER TABLE dw DROP COLUMN v CASCADE").await;
    ok(&c, "TRUNCATE TABLE dw").await;
    ok(&c, "DROP TABLE dw").await;
}

/// A column's default that computes its sequence's name asks who writes the
/// row on the native path too; one that names it asks nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_computed_default_is_asked_about_over_native() {
    let _path = NATIVE_ROLE_PATH.lock().await;
    let (_dir, database) = database().await;
    let context = context(&database, true);
    let session = |role: &str| crate::pgwire::NativeSession::new(database.clone(), role, role == "rasterized", true, false);
    let (admin, na, nb) = (session("rasterized"), session("na"), session("nb"));
    let ask = |role: &'static str, request: Vec<u8>| {
        let (context, session) = (context.clone(), match role {
            "na" => &na,
            "nb" => &nb,
            _ => &admin,
        });
        async move {
            let principal = std::sync::Arc::new(rastcp::session::Principal::new(role, role == "rasterized"));
            process_native_request(context, principal, Some(session), request).await
        }
    };
    for (role, sql) in [
        ("rasterized", "CREATE ROLE na LOGIN PASSWORD 'pw'"),
        ("rasterized", "CREATE ROLE nb LOGIN PASSWORD 'pw'"),
        ("rasterized", "GRANT CREATE ON SCHEMA public TO na"),
        ("rasterized", "CREATE SEQUENCE ns_seq"),
        ("na", "CREATE SEQUENCE na_seq"),
        ("na", "CREATE TABLE nset (id INT, x BIGINT DEFAULT setval(replace('ns_valseq', 'val', ''), 77))"),
        ("na", "CREATE TABLE nnext (id INT, x BIGINT DEFAULT 1 + nextval(replace('ns_valseq', 'val', '')))"),
        ("na", "CREATE TABLE nown (id SERIAL, x BIGINT DEFAULT 1 + nextval(replace('na_valseq', 'val', '')), a INT)"),
        ("na", "CREATE TABLE nnamed (id SERIAL, y BIGINT DEFAULT nextval('na_seq'), a INT)"),
        ("na", "GRANT INSERT ON nown, nnamed TO nb"),
    ] {
        let said = read_simple(&ask(role, simple_request(sql)).await);
        assert!(said.errors.is_empty(), "{sql}: {:?}", said.errors);
    }
    crate::pgwire::set_native_role_fast_path(true);
    for (role, sql, refused) in [
        ("na", "INSERT INTO nset (id) VALUES (1)", true),
        ("na", "INSERT INTO nnext (id) VALUES (1)", true),
        ("na", "INSERT INTO nown (a) VALUES (1)", false),
        ("nb", "INSERT INTO nown (a) VALUES (1)", true),
        ("nb", "INSERT INTO nnamed (a) VALUES (1)", false),
    ] {
        let session = if role == "na" { &na } else { &nb };
        let taken = session.fast_path_taken();
        let answer = ask(role, sql.as_bytes().to_vec()).await;
        assert!(session.fast_path_taken() > taken, "{role}: {sql} ran on the native path");
        assert_eq!(answer.first() == Some(&3), refused, "{role}: {sql}: {}", text(&answer));
        assert!(!refused || text(&answer).contains("permission denied for sequence"), "{role}: {sql}: {}", text(&answer));
    }
    // Nothing was taken from it.
    let left = crate::core::rql::sequence::explicit(database.id, "ns_seq").expect("the sequence");
    assert!(!left.called.load(std::sync::atomic::Ordering::SeqCst));
}
