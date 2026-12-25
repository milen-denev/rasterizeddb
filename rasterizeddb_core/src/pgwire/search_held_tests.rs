//! `search(...)` beside other conditions: under row-level security, whose
//! policies are conditions the statement does not show, and by meaning,
//! where the index's nearest rows may all be ones another condition drops.
//!
//! The vectors are made here (`semantic::give_query`, `__rdb_search_store`):
//! no model is needed.

use super::feature_round_tests::{column, db, ok, q};
use super::owner_tests::{Session, session};
use super::*;

async fn all(db: &Arc<Database>, s: &mut Session, statements: &[&str]) {
    for sql in statements {
        ok(db, s, sql).await;
    }
}

fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// The first column of the answer, sorted.
async fn found(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    let mut ids = column(&ok(db, s, sql).await);
    ids.sort();
    ids
}

/// `sql` fails, with `code` and `says` in the error.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str, code: &str, says: &str) {
    match q(db, s, sql).await {
        Ok(rows) => panic!("{sql}: expected {code}, got {rows:?}"),
        Err(e) => assert!(e.contains(code) && e.contains(says), "{sql}: {e}"),
    }
}

/// Two tenants' texts, a policy that keeps each to its own, and a session
/// of the second. What the first tenant's rows hold makes an unguarded
/// condition fail: `kind` is no number there, `tenant_id - 1` is zero.
async fn tenants(db: &Arc<Database>, s: &mut Session) {
    all(
        db,
        s,
        &[
            "CREATE ROLE app LOGIN PASSWORD 'pw'",
            "CREATE TABLE docs (id text PRIMARY KEY, tenant_id int NOT NULL, kind text NOT NULL, body search_text('simple'))",
            "INSERT INTO docs VALUES \
             ('a1', 1, 'x', 'password hidden alpha'), \
             ('a2', 1, 'y', 'password password password'), \
             ('b1', 2, '3', 'reset a forgotten password'), \
             ('b2', 2, '4', 'upload an invoice'), \
             ('b3', 2, '5', 'a password written in a rather longer text than the others')",
            "CREATE TABLE own (tid int PRIMARY KEY, who text)",
            "INSERT INTO own VALUES (2, 'app'), (1, 'other')",
            "GRANT SELECT, UPDATE, DELETE ON docs TO app",
            "GRANT SELECT ON own TO app",
            "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY t ON docs USING (tenant_id = current_setting('app.tenant', true)::int)",
        ],
    )
    .await;
    act_as(s, Some("app"));
    ok(db, s, "SET app.tenant = '2'").await;
}

/// The searches of [`tenants`], each with the rows its second tenant is to
/// find, whichever way the policy is put into the statement.
const SEARCHES: &[(&str, &[&str])] = &[
    ("SELECT id FROM docs WHERE search(body, 'password', mode => 'keyword') ORDER BY search_score() DESC LIMIT 5", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE search(body, 'password')", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE search(body, 'pasword') ORDER BY search_score() DESC", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE search(body, 'passw') LIMIT 5", &["b1", "b3"]),
    // Conditions that are plain, and ones that name no row they may not see.
    ("SELECT id FROM docs WHERE search(body, 'password') AND kind <> '5' ORDER BY search_score() DESC LIMIT 5", &["b1"]),
    ("SELECT id FROM docs WHERE search(body, 'password') AND tenant_id = 1", &[]),
    ("SELECT id FROM docs WHERE search(body, 'password') AND (tenant_id = 1 OR id = 'b3')", &["b3"]),
    ("SELECT id FROM docs WHERE search(body, 'password') OR tenant_id = 1", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE tenant_id = 1 OR search(body, 'password') OR true", &["b1", "b2", "b3"]),
    ("SELECT id FROM docs WHERE NOT search(body, 'password')", &["b2"]),
    // Conditions a hidden row would fail.
    ("SELECT id FROM docs WHERE search(body, 'password') AND kind::int > 0", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE kind::int > 3 AND search(body, 'password') ORDER BY search_score() DESC LIMIT 5", &["b3"]),
    ("SELECT id FROM docs WHERE search(body, 'password') AND 10 / (tenant_id - 1) = 10", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE 10 / (tenant_id - 1) = 10 OR search(body, 'password')", &["b1", "b2", "b3"]),
    ("SELECT id FROM docs WHERE search(body, 'password') ORDER BY 1 / (tenant_id - 1), search_score()", &["b1", "b3"]),
    // Names: an alias, quotes, a qualifier, an output column of a policy's
    // column.
    ("SELECT d.id FROM docs AS d WHERE search(d.body, 'password') ORDER BY search_score() DESC LIMIT 5", &["b1", "b3"]),
    ("SELECT d.id FROM docs d WHERE search(body, 'password')", &["b1", "b3"]),
    ("SELECT \"docs\".\"id\" FROM \"docs\" WHERE search(\"docs\".\"body\", 'password')", &["b1", "b3"]),
    ("SELECT id FROM public.docs WHERE search(body, 'password')", &["b1", "b3"]),
    ("SELECT id, 2 AS tenant_id FROM docs WHERE search(body, 'password')", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE search(body, 'password') -- the last word\n", &["b1", "b3"]),
    // Other relations.
    ("SELECT d.id FROM docs d JOIN own o ON o.tid = d.tenant_id WHERE search(d.body, 'password')", &["b1", "b3"]),
    ("SELECT d.id FROM docs d, own o WHERE search(d.body, 'password') AND o.tid = d.tenant_id ORDER BY search_score() DESC", &["b1", "b3"]),
    ("SELECT id FROM own JOIN docs ON tid = tenant_id WHERE search(body, 'password')", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE search(body, 'password') AND tenant_id IN (SELECT tid FROM own)", &["b1", "b3"]),
    ("SELECT tid FROM own WHERE tid IN (SELECT tenant_id FROM docs WHERE search(body, 'password'))", &["2"]),
    ("SELECT q.id FROM (SELECT id, search_score() AS s FROM docs WHERE search(body, 'password')) q WHERE q.s > 0", &["b1", "b3"]),
    ("SELECT id FROM docs WHERE search(body, 'password') FOR UPDATE", &["b1", "b3"]),
    ("SELECT count(*) FROM docs WHERE search(body, 'password')", &["2"]),
    ("SELECT max(id) FROM docs WHERE search(body, 'password') GROUP BY tenant_id", &["b3"]),
];

/// A role held to a policy searches, and finds its own rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_under_a_policy_finds_the_roles_own_rows() {
    let db = db().await;
    let mut s = session(&db);
    tenants(&db, &mut s).await;
    for (sql, wanted) in SEARCHES {
        assert_eq!(found(&db, &mut s, sql).await, *wanted, "{sql}");
    }
    // What the search marks and scores is the found rows' own.
    let rows = ok(&db, &mut s, "SELECT search_highlight(body), search_snippet(body, 4), search_score() FROM docs WHERE search(body, 'password') AND id = 'b1'").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("reset a forgotten <mark>password</mark>"));
    assert!(rows[0][1].as_deref().unwrap().contains("<mark>password</mark>"), "{rows:?}");
    assert!(rows[0][2].as_deref().unwrap().parse::<f64>().unwrap() > 0.0, "{rows:?}");
    // The same rows with a condition the policy's own read is kept for.
    let marked = ok(&db, &mut s, "SELECT search_highlight(d.body) FROM docs d JOIN own o ON o.tid = d.tenant_id WHERE search(d.body, 'forgotten')").await;
    assert_eq!(column(&marked), ["reset a <mark>forgotten</mark> password"]);
    // No companion comes with a copied row.
    let star = ok(&db, &mut s, "SELECT * FROM docs d JOIN own o ON o.tid = d.tenant_id WHERE search(d.body, 'forgotten')").await;
    assert_eq!(star[0].len(), 6, "{star:?}");
    // Without a tenant there is no row, and with the other the others.
    ok(&db, &mut s, "SET app.tenant = '1'").await;
    assert_eq!(found(&db, &mut s, "SELECT id FROM docs WHERE search(body, 'password') ORDER BY search_score() DESC LIMIT 5").await, ["a1", "a2"]);
    ok(&db, &mut s, "SET app.tenant = '3'").await;
    for (sql, _) in SEARCHES.iter().filter(|(sql, _)| !sql.contains("count(")) {
        assert_eq!(found(&db, &mut s, sql).await, Vec::<String>::new(), "{sql}");
    }
}

/// What a role's own rows score does not move with the rows it cannot see.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_score_is_of_the_rows_the_policies_let_through() {
    const SCORES: &[&str] = &[
        "SELECT id, search_score() FROM docs WHERE search(body, 'password invoice', match => 'any') ORDER BY search_score() DESC, id LIMIT 5",
        "SELECT id, search_score() FROM docs WHERE search(body, 'password invoice', match => 'any') AND kind::int > 0 ORDER BY id",
        "SELECT d.id, search_score() FROM docs d JOIN own o ON o.tid = d.tenant_id WHERE search(d.body, 'password invoice', match => 'any') ORDER BY d.id",
    ];
    let db = db().await;
    let mut s = session(&db);
    tenants(&db, &mut s).await;
    let mut before = Vec::new();
    for sql in SCORES {
        let rows = ok(&db, &mut s, sql).await;
        assert_eq!(rows.len(), 3, "{sql}: {rows:?}");
        before.push(rows);
    }
    act_as(&mut s, None);
    for i in 0..20 {
        ok(&db, &mut s, &format!("INSERT INTO docs VALUES ('h{i}', 1, 'x', 'invoice {}')", "of a hidden text ".repeat(i))).await;
    }
    act_as(&mut s, Some("app"));
    for (sql, before) in SCORES.iter().zip(before) {
        assert_eq!(ok(&db, &mut s, sql).await, before, "{sql}");
    }
}

/// A word with a short stem finds the rows it finds without a policy, and a
/// write writes those.
///
/// Mutation: `compile` forgiving by the typed length where not `measured`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stemmed_word_under_a_policy_finds_no_other_word() {
    let db = db().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE ROLE app LOGIN PASSWORD 'pw'",
            "CREATE TABLE runs (id int PRIMARY KEY, tenant_id int NOT NULL, n int, body search_text)",
            "INSERT INTO runs VALUES (1, 2, 0, 'running in the park'), (2, 2, 0, 'the sun and a gun'), (3, 1, 0, 'she runs')",
            "GRANT SELECT, UPDATE, DELETE ON runs TO app",
        ],
    )
    .await;
    let sql = "SELECT id FROM runs WHERE search(body, 'running')";
    assert_eq!(found(&db, &mut s, sql).await, ["1", "3"]);
    all(&db, &mut s, &["ALTER TABLE runs ENABLE ROW LEVEL SECURITY", "CREATE POLICY t ON runs USING (tenant_id = 2)"]).await;
    act_as(&mut s, Some("app"));
    assert_eq!(found(&db, &mut s, sql).await, ["1"]);
    assert_eq!(found(&db, &mut s, "SELECT id FROM runs WHERE search(body, 'running') AND n + 0 = 0").await, ["1"]);
    assert_eq!(found(&db, &mut s, "SELECT id FROM runs WHERE search(body, 'running') FOR UPDATE").await, ["1"]);
    ok(&db, &mut s, "UPDATE runs SET n = 1 WHERE search(body, 'running')").await;
    assert_eq!(found(&db, &mut s, "SELECT id FROM runs WHERE n = 1").await, ["1"]);
    ok(&db, &mut s, "DELETE FROM runs WHERE search(body, 'running')").await;
    act_as(&mut s, None);
    assert_eq!(found(&db, &mut s, "SELECT id FROM runs").await, ["2", "3"]);
}

/// An argument left out is an error of the statement, not of the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_search_with_no_column_is_an_error() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t (id int PRIMARY KEY, body search_text)").await;
    for sql in ["SELECT id FROM t WHERE search(, 'x')", "SELECT id FROM t WHERE search(body,, 'x')", "SELECT id FROM t WHERE search(,)"] {
        q(&db, &mut s, sql).await.expect_err(sql);
    }
    ok(&db, &mut s, "SELECT id FROM t WHERE search(body, 'x')").await;
}

/// Prepared, a held search is the same search.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_search_is_held_to_the_policy() {
    let db = db().await;
    let mut s = session(&db);
    tenants(&db, &mut s).await;
    ok(&db, &mut s, "PREPARE p(text) AS SELECT id FROM docs WHERE search(body, $1) ORDER BY search_score() DESC LIMIT 5").await;
    for _ in 0..3 {
        assert_eq!(found(&db, &mut s, "EXECUTE p('password')").await, ["b1", "b3"]);
        assert_eq!(found(&db, &mut s, "EXECUTE p('hidden')").await, Vec::<String>::new());
        assert_eq!(found(&db, &mut s, "EXECUTE p('invoice')").await, ["b2"]);
    }
    ok(&db, &mut s, "SET app.tenant = '1'").await;
    assert_eq!(found(&db, &mut s, "EXECUTE p('hidden')").await, ["a1"]);
    // An embedded search text that is SQL is still a text.
    for text in ["password'') OR (true", "password) OR (1=1", "OR", "__rdb_search_match(1)"] {
        let sql = format!("SELECT id FROM docs WHERE search(body, '{text}', match => 'any') AND tenant_id = 2");
        assert_eq!(found(&db, &mut s, &sql).await, Vec::<String>::new(), "{sql}");
    }
}

/// Several policies, permissive ones joined by `OR` and a restrictive one
/// beside them, and one that reads another table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_is_held_to_every_kind_of_policy() {
    let db = db().await;
    let mut s = session(&db);
    tenants(&db, &mut s).await;
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE POLICY more ON docs USING (kind = 'x')").await;
    act_as(&mut s, Some("app"));
    let ranked = "SELECT id FROM docs WHERE search(body, 'password') ORDER BY search_score() DESC LIMIT 5";
    assert_eq!(found(&db, &mut s, ranked).await, ["a1", "b1", "b3"]);
    act_as(&mut s, None);
    ok(&db, &mut s, "CREATE POLICY less ON docs AS RESTRICTIVE USING (id <> 'b3')").await;
    act_as(&mut s, Some("app"));
    assert_eq!(found(&db, &mut s, ranked).await, ["a1", "b1"]);
    assert_eq!(found(&db, &mut s, "SELECT id FROM docs WHERE search(body, 'password') OR true").await, ["a1", "b1", "b2"]);
    act_as(&mut s, None);
    all(
        &db,
        &mut s,
        &[
            "DROP POLICY more ON docs",
            "DROP POLICY less ON docs",
            "DROP POLICY t ON docs",
            "CREATE POLICY m ON docs USING (EXISTS (SELECT 1 FROM own WHERE own.tid = docs.tenant_id AND own.who = current_user))",
        ],
    )
    .await;
    act_as(&mut s, Some("app"));
    for (sql, wanted) in SEARCHES.iter().filter(|(sql, _)| !sql.contains("FOR UPDATE")) {
        assert_eq!(found(&db, &mut s, sql).await, *wanted, "{sql}");
    }
}

/// A write finds its rows by a search among those the policy lets through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_with_a_search_is_held_to_the_policy() {
    let db = db().await;
    let mut s = session(&db);
    tenants(&db, &mut s).await;
    ok(&db, &mut s, "UPDATE docs SET kind = '9' WHERE search(body, 'password')").await;
    ok(&db, &mut s, "DELETE FROM docs WHERE search(body, 'longer')").await;
    act_as(&mut s, None);
    assert_eq!(found(&db, &mut s, "SELECT id || kind FROM docs").await, ["a1x", "a2y", "b19", "b24"]);
}

/// A held table read beside a write's target, with a column of the same
/// name as the policy's, and the `WHERE` of an `ON CONFLICT`.
///
/// Mutation: `selects` left out; `after` left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_beside_a_writes_target() {
    let db = db().await;
    let mut s = session(&db);
    tenants(&db, &mut s).await;
    act_as(&mut s, None);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE notes (id int PRIMARY KEY, tenant_id int, body text, n int)",
            "INSERT INTO notes VALUES (1, 1, '', 0)",
            "GRANT SELECT, UPDATE ON notes TO app",
            "CREATE TABLE arch (id text PRIMARY KEY, body search_text('simple'))",
            "GRANT SELECT, INSERT, UPDATE ON arch TO app",
        ],
    )
    .await;
    act_as(&mut s, Some("app"));
    let visible = found(&db, &mut s, "SELECT id FROM docs").await;
    let matching = found(&db, &mut s, "SELECT id FROM docs WHERE search(body, 'password')").await;
    assert!(matching.len() < visible.len() && !matching.is_empty());
    ok(&db, &mut s, "UPDATE notes SET body = docs.id, n = (SELECT 1) FROM docs WHERE search(docs.body, 'password')").await;
    let written = found(&db, &mut s, "SELECT body FROM notes").await;
    assert!(matching.contains(&written[0]), "{written:?} of {matching:?}");
    ok(
        &db,
        &mut s,
        "INSERT INTO arch AS docs (id, body) SELECT id, body FROM docs ON CONFLICT (id) DO UPDATE SET body = 'x' WHERE search(docs.body, 'password')",
    )
    .await;
    assert_eq!(found(&db, &mut s, "SELECT id FROM arch").await, visible);
}

/// Rows copied whole keep what a search reads: a view, a derived table. One
/// that gives a column of another making under the name is refused, in words
/// that say why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_and_a_derived_table_are_searched() {
    let db = db().await;
    let mut s = session(&db);
    tenants(&db, &mut s).await;
    act_as(&mut s, None);
    all(
        &db,
        &mut s,
        &[
            "CREATE VIEW v AS SELECT * FROM docs WHERE kind <> 'y'",
            "CREATE VIEW brief AS SELECT id, body FROM docs",
            "CREATE VIEW made AS SELECT id, upper(kind) AS body FROM docs",
            "GRANT SELECT ON v TO app",
        ],
    )
    .await;
    assert_eq!(found(&db, &mut s, "SELECT id FROM v WHERE search(body, 'password') ORDER BY search_score() DESC LIMIT 5").await, ["a1", "b1", "b3"]);
    assert_eq!(found(&db, &mut s, "SELECT id FROM brief WHERE search(body, 'pasword')").await, ["a1", "a2", "b1", "b3"]);
    assert_eq!(found(&db, &mut s, "SELECT id FROM (SELECT * FROM docs) d WHERE search(d.body, 'invoice')").await, ["b2"]);
    // An alias that begins as the name of a session's temporary table goes on.
    assert_eq!(found(&db, &mut s, "SELECT tmp_d.id FROM (SELECT * FROM docs) tmp_d WHERE search(tmp_d.body, 'invoice')").await, ["b2"]);
    let made = [
        "SELECT id FROM made WHERE search(body, 'password')",
        "SELECT id FROM (SELECT id, kind AS body FROM docs) d WHERE search(body, 'password')",
        "SELECT id FROM (SELECT DISTINCT id, body FROM docs) d WHERE search(body, 'password')",
    ];
    for sql in made {
        refused(&db, &mut s, sql, "0A000", "row-level security").await;
    }
    act_as(&mut s, Some("app"));
    // The view's rows as the role sees them, whatever rights it reads with.
    let seen = found(&db, &mut s, "SELECT id FROM v WHERE body LIKE '%password%'").await;
    assert_eq!(found(&db, &mut s, "SELECT id FROM v WHERE search(body, 'password') ORDER BY search_score() DESC LIMIT 5").await, seen);
    assert_eq!(found(&db, &mut s, "SELECT id FROM (SELECT * FROM docs) d WHERE search(d.body, 'password')").await, ["b1", "b3"]);
    let joined = "SELECT tmp_d.id FROM docs tmp_d JOIN own o ON o.tid = tmp_d.tenant_id WHERE search(tmp_d.body, 'password')";
    assert_eq!(found(&db, &mut s, joined).await, ["b1", "b3"]);
}

/// A partitioned table is searched through its partitions, typing errors
/// and unfinished words included, and held to its policies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partitioned_table_is_searched() {
    let db = db().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE ROLE app LOGIN PASSWORD 'pw'",
            "CREATE TABLE ev (id int NOT NULL, tenant_id int NOT NULL, body search_text('simple'), PRIMARY KEY (id, tenant_id)) PARTITION BY RANGE (id)",
            "CREATE TABLE ev1 PARTITION OF ev FOR VALUES FROM (0) TO (100)",
            "CREATE TABLE ev2 PARTITION OF ev FOR VALUES FROM (100) TO (200)",
            "INSERT INTO ev VALUES (1, 1, 'password one'), (2, 2, 'password two'), (101, 1, 'password three'), (102, 2, 'other'), (103, 2, 'a password')",
            "GRANT SELECT ON ev TO app",
        ],
    )
    .await;
    let searches = |s: &str| {
        [
            format!("SELECT id FROM ev WHERE search(body, '{s}')"),
            format!("SELECT id FROM ev WHERE search(body, '{s}') ORDER BY search_score() DESC LIMIT 10"),
            format!("SELECT e.id FROM ev e WHERE search(e.body, '{s}') AND e.id > 0"),
        ]
    };
    for text in ["password", "pasword", "passw"] {
        for sql in searches(text) {
            assert_eq!(found(&db, &mut s, &sql).await, ["1", "101", "103", "2"], "{sql}");
        }
        assert_eq!(found(&db, &mut s, &format!("SELECT id FROM ev WHERE search(body, '{text}') AND id < 50")).await, ["1", "2"], "{text}");
        assert_eq!(found(&db, &mut s, &format!("SELECT count(*) FROM ev WHERE search(body, '{text}')")).await, ["4"], "{text}");
    }
    all(&db, &mut s, &["ALTER TABLE ev ENABLE ROW LEVEL SECURITY", "CREATE POLICY t ON ev USING (tenant_id = 2)"]).await;
    act_as(&mut s, Some("app"));
    for text in ["password", "pasword"] {
        for sql in searches(text) {
            assert_eq!(found(&db, &mut s, &sql).await, ["103", "2"], "{sql}");
        }
        assert_eq!(found(&db, &mut s, &format!("SELECT id FROM ev WHERE search(body, '{text}') AND id < 50")).await, ["2"], "{text}");
        assert_eq!(found(&db, &mut s, &format!("SELECT count(*) FROM ev WHERE search(body, '{text}')")).await, ["2"], "{text}");
    }
}

/// A search of one of two joined tables corrects and completes its words
/// with that table's, whichever of the two is partitioned or named first.
///
/// Mutation: `with_lexicons_of` not asking whose lexicons a column has;
/// `labels` left out of `read_call`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_joined_to_a_partitioned_one_is_searched_by_its_own_words() {
    let db = db().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE docs (id int PRIMARY KEY, body search_text('simple'))",
            "INSERT INTO docs VALUES (1, 'password reset'), (2, 'nothing')",
            "CREATE TABLE ev (id int NOT NULL, body search_text('simple'), PRIMARY KEY (id)) PARTITION BY RANGE (id)",
            "CREATE TABLE ev1 PARTITION OF ev FOR VALUES FROM (0) TO (100)",
            "INSERT INTO ev VALUES (1, 'other words'), (2, 'an invoice')",
        ],
    )
    .await;
    for from in ["docs d JOIN ev e ON e.id = d.id", "ev e JOIN docs d ON e.id = d.id"] {
        for text in ["password", "pasword", "passw"] {
            let sql = format!("SELECT d.id FROM {from} WHERE search(d.body, '{text}')");
            assert_eq!(found(&db, &mut s, &sql).await, ["1"], "{sql}");
        }
        for text in ["invoice", "invioce", "invo"] {
            let sql = format!("SELECT e.id FROM {from} WHERE search(e.body, '{text}')");
            assert_eq!(found(&db, &mut s, &sql).await, ["2"], "{sql}");
        }
    }
}

// -------------------------------------------------------------- by meaning

/// A vector whose cosine to the first axis is `near`, the rest of it along
/// the axis `other`.
fn vector(near: f32, other: usize) -> Vec<f32> {
    let mut v = vec![0f32; crate::core::semantic::DIMS];
    v[0] = near;
    v[1 + other % (crate::core::semantic::DIMS - 1)] = (1.0 - near * near).sqrt();
    v
}

/// `near`: `many` rows of tenant 1 near to `text`, and five of tenant 2 of
/// which 9001 and 9002 are near enough to be found, farther than every row
/// of tenant 1.
async fn neighbours(db: &Arc<Database>, s: &mut Session, text: &str, many: usize) {
    crate::core::semantic::give_query(text, vector(1.0, 0));
    ok(db, s, "CREATE TABLE near (id int PRIMARY KEY, tenant_id int NOT NULL, body search_text('simple', semantic))").await;
    let mut rows: Vec<(usize, usize, f32)> = (0..many).map(|i| (i, 1, 0.94 - 0.04 * i as f32 / many as f32)).collect();
    rows.extend([(9001, 2, 0.88), (9002, 2, 0.82), (9003, 2, 0.6), (9004, 2, 0.3), (9005, 2, 0.1)]);
    let values: Vec<String> = rows.iter().map(|(id, tenant, _)| format!("({id}, {tenant}, 'row {id}')")).collect();
    ok(db, s, &format!("INSERT INTO near VALUES {}", values.join(", "))).await;
    for (id, _, alike) in rows {
        let numbers: Vec<String> = vector(alike, id).iter().map(f32::to_string).collect();
        ok(db, s, &format!("UPDATE near SET __sv_body = __rdb_search_store('[{}]') WHERE id = {id}", numbers.join(","))).await;
    }
}

/// A page of the nearest rows another condition keeps is complete, though
/// none of them is among the nearest of the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_search_by_meaning_finds_every_row() {
    let db = db().await;
    let mut s = session(&db);
    let text = "zz change it";
    neighbours(&db, &mut s, text, 600).await;
    let meaning = format!("search(body, '{text}', mode => 'semantic')");
    let hybrid = format!("search(body, '{text}')");
    let widened = || {
        use std::sync::atomic::Ordering::Relaxed;
        crate::core::rql::executor::SEARCH_TOP_RESCANS.load(Relaxed)
    };
    // Alone: the nearest, best first; and no more than are asked for by a
    // statement that says no number.
    let best = column(&ok(&db, &mut s, &format!("SELECT id FROM near WHERE {meaning} ORDER BY search_score() DESC LIMIT 5")).await);
    assert_eq!(best, ["0", "1", "2", "3", "4"]);
    let counted: usize = found(&db, &mut s, &format!("SELECT count(*) FROM near WHERE {meaning}")).await[0].parse().unwrap();
    assert!((100..=602).contains(&counted), "{counted}");
    for round in ["no index", "an index on the tenant"] {
        let before = widened();
        for search in [&meaning, &hybrid] {
            for sql in [
                format!("SELECT id FROM near WHERE {search} AND tenant_id = 2 ORDER BY search_score() DESC LIMIT 5"),
                format!("SELECT id FROM near WHERE tenant_id = 2 AND {search} ORDER BY search_score() DESC"),
                format!("SELECT id FROM near WHERE {search} AND tenant_id = 2"),
                format!("SELECT id FROM near WHERE {search} AND tenant_id = 2 LIMIT 5"),
                format!("SELECT id FROM near WHERE {search} AND (tenant_id = 2 OR id = -1) ORDER BY search_score() DESC LIMIT 5"),
                format!("SELECT id FROM near WHERE {search} AND tenant_id + 0 = 2 ORDER BY search_score() DESC LIMIT 5"),
                format!("SELECT q.id FROM (SELECT * FROM near WHERE {search}) q WHERE q.tenant_id = 2"),
                format!("SELECT n.id FROM near n JOIN (SELECT 2 AS t) x ON x.t = n.tenant_id WHERE {}", search.replace("body", "n.body")),
            ] {
                assert_eq!(found(&db, &mut s, &sql).await, ["9001", "9002"], "{round}: {sql}");
            }
            assert_eq!(found(&db, &mut s, &format!("SELECT count(*) FROM near WHERE {search} AND tenant_id = 2")).await, ["2"], "{round}");
            // Best first, and a page that the first ones fill.
            let sql = format!("SELECT id FROM near WHERE {search} AND tenant_id = 2 ORDER BY search_score() DESC LIMIT 1");
            assert_eq!(column(&ok(&db, &mut s, &sql).await), ["9001"], "{round}: {sql}");
            // Every row of the other tenant is near enough.
            assert_eq!(found(&db, &mut s, &format!("SELECT count(*) FROM near WHERE {search} AND tenant_id = 1")).await, ["600"], "{round}");
        }
        if round == "no index" {
            assert!(widened() > before, "a short page was not read from the rows");
            ok(&db, &mut s, "CREATE INDEX near_tenant ON near (tenant_id)").await;
        }
    }
    // Under a policy the tenant is the condition nobody wrote.
    all(
        &db,
        &mut s,
        &[
            "CREATE ROLE app LOGIN PASSWORD 'pw'",
            "GRANT SELECT ON near TO app",
            "ALTER TABLE near ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY t ON near USING (tenant_id = current_setting('app.tenant', true)::int)",
        ],
    )
    .await;
    act_as(&mut s, Some("app"));
    ok(&db, &mut s, "SET app.tenant = '2'").await;
    for search in [&meaning, &hybrid] {
        for sql in [
            format!("SELECT id FROM near WHERE {search} ORDER BY search_score() DESC LIMIT 5"),
            format!("SELECT id FROM near WHERE {search}"),
            format!("SELECT id FROM near WHERE {search} AND lower(body) LIKE 'row%' ORDER BY search_score() DESC LIMIT 5"),
            format!("SELECT n.id FROM near n JOIN (SELECT 2 AS t) x ON x.t = n.tenant_id WHERE {} ORDER BY search_score() DESC", search.replace("body", "n.body")),
        ] {
            assert_eq!(found(&db, &mut s, &sql).await, ["9001", "9002"], "{sql}");
        }
    }
}

/// What chooses among the rows of a search is not always a condition of its
/// own query, nor a table: every row near enough is asked for there too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_by_meaning_beside_another_row_source_finds_every_row() {
    let db = db().await;
    let mut s = session(&db);
    let text = "zz beside it";
    neighbours(&db, &mut s, text, 600).await;
    all(&db, &mut s, &["CREATE VIEW seen AS SELECT * FROM near", "CREATE TABLE two (t int PRIMARY KEY)", "INSERT INTO two VALUES (2)"]).await;
    let meaning = format!("search(n.body, '{text}', mode => 'semantic')");
    for round in ["no index", "an index on the tenant"] {
        for search in [meaning.clone(), format!("search(n.body, '{text}')")] {
            for sql in [
                format!("SELECT n.id FROM near n JOIN two x ON x.t = n.tenant_id WHERE {search}"),
                format!("SELECT n.id FROM (SELECT 2 AS t) x JOIN near n ON x.t = n.tenant_id WHERE {search}"),
                format!("SELECT n.id FROM (SELECT 2 AS t) x JOIN near n ON x.t = n.tenant_id AND {search}"),
                format!("SELECT n.id FROM near n JOIN (VALUES (2)) x(t) ON x.t = n.tenant_id WHERE {search}"),
                format!("SELECT n.id FROM near n JOIN generate_series(2, 2) g(v) ON g.v = n.tenant_id WHERE {search}"),
                format!("SELECT n.id FROM near n, (SELECT 2 AS t) x WHERE x.t = n.tenant_id AND {search}"),
                format!("SELECT n.id FROM near n JOIN (SELECT 2 AS t) x ON x.t = n.tenant_id WHERE {search} ORDER BY search_score() DESC LIMIT 5"),
                format!("WITH x AS (SELECT 2 AS t) SELECT n.id FROM near n JOIN x ON x.t = n.tenant_id WHERE {search}"),
                format!("WITH q AS (SELECT * FROM near n WHERE {search}) SELECT id FROM q WHERE tenant_id = 2"),
                format!("SELECT n.id FROM near n WHERE {search} AND n.tenant_id IN (SELECT 2)"),
                format!("SELECT n.id FROM near n WHERE {search} INTERSECT SELECT * FROM (VALUES (9001), (9002), (9005)) v(i)"),
                format!("SELECT n.id FROM seen n JOIN (SELECT 2 AS t) x ON x.t = n.tenant_id WHERE {search}"),
            ] {
                assert_eq!(found(&db, &mut s, &sql).await, ["9001", "9002"], "{round}: {sql}");
            }
            let sql = format!("SELECT n.tenant_id FROM near n WHERE {search} GROUP BY n.tenant_id HAVING n.tenant_id = 2");
            assert_eq!(found(&db, &mut s, &sql).await, ["2"], "{round}: {sql}");
        }
        // By its words alone a search has no number to stop at.
        let words = "search(n.body, 'row', mode => 'keyword')";
        for from in ["near n JOIN (SELECT 2 AS t) x ON x.t = n.tenant_id", "near n JOIN (VALUES (2)) x(t) ON x.t = n.tenant_id"] {
            let sql = format!("SELECT n.id FROM {from} WHERE {words}");
            assert_eq!(found(&db, &mut s, &sql).await, ["9001", "9002", "9003", "9004", "9005"], "{round}: {sql}");
        }
        if round == "no index" {
            ok(&db, &mut s, "CREATE INDEX near_tenant ON near (tenant_id)").await;
        }
    }
}

/// A NULL test is a condition like another, a policy's or the statement's.
///
/// Mutation: `has_other_conditions` passing over every NULL flag.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_null_test_beside_a_search_by_meaning_finds_every_row() {
    let db = db().await;
    let mut s = session(&db);
    let text = "zz gone or not";
    neighbours(&db, &mut s, text, 600).await;
    all(
        &db,
        &mut s,
        &[
            "ALTER TABLE near ADD COLUMN gone int",
            "UPDATE near SET gone = 1 WHERE tenant_id = 1",
            "CREATE ROLE app LOGIN PASSWORD 'pw'",
            "GRANT SELECT ON near TO app",
        ],
    )
    .await;
    let meaning = format!("search(body, '{text}', mode => 'semantic')");
    for search in [meaning.clone(), format!("search(body, '{text}')")] {
        let sql = format!("SELECT id FROM near WHERE {search} AND gone IS NULL");
        assert_eq!(found(&db, &mut s, &sql).await, ["9001", "9002"], "{sql}");
        let sql = format!("SELECT count(*) FROM near WHERE {search} AND gone IS NOT NULL");
        assert_eq!(found(&db, &mut s, &sql).await, ["600"], "{sql}");
    }
    all(&db, &mut s, &["ALTER TABLE near ENABLE ROW LEVEL SECURITY", "CREATE POLICY g ON near USING (gone IS NULL)"]).await;
    act_as(&mut s, Some("app"));
    assert_eq!(found(&db, &mut s, &format!("SELECT id FROM near WHERE {meaning}")).await, ["9001", "9002"]);
    assert_eq!(found(&db, &mut s, &format!("SELECT count(*) FROM near WHERE {meaning}")).await, ["2"]);
}

/// A page's few proposed rows are not kept as the clause's answer. The
/// query cache is on for the whole process or off: this test says something
/// only when run by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_is_not_cached_as_the_answer() {
    let _ = crate::cache::query_cache::ENABLE_CACHE.set(true);
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE many (id int PRIMARY KEY, body search_text('simple'))").await;
    let values: Vec<String> = (0..3000).map(|i| format!("({i}, 'common word {i}')")).collect();
    ok(&db, &mut s, &format!("INSERT INTO many VALUES {}", values.join(", "))).await;
    let clause = "search(body, 'common')";
    for _ in 0..2 {
        assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM many WHERE {clause} ORDER BY search_score() DESC LIMIT 5")).await.len(), 5);
        assert_eq!(found(&db, &mut s, &format!("SELECT count(*) FROM many WHERE {clause}")).await, ["3000"]);
        assert_eq!(ok(&db, &mut s, &format!("SELECT id FROM many WHERE {clause}")).await.len(), 3000);
    }
}
