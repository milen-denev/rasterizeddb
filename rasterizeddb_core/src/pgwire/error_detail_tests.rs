//! What the errors of a key and of a check say besides their message: the
//! DETAIL, and the schema, table and constraint as fields of their own.
//! Every answer is PostgreSQL 18.7's.

use super::feature_round_tests::{db, ok, q};
use super::owner_tests::{Session, session};
use super::type_round_tests::{said, storages};
use super::*;

/// The fields an error is sent with: code, message, DETAIL, schema, table and
/// constraint, `-` for one there is none of.
async fn fields(db: &Arc<Database>, s: &mut Session, sql: &str) -> [String; 6] {
    let error = match q(db, s, sql).await {
        Ok(rows) => panic!("{sql}: {rows:?}"),
        Err(error) => error,
    };
    ['C', 'M', 'D', 's', 't', 'n'].map(|k| error.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("-").to_string())
}

fn role(name: &str) -> Principal {
    Principal { name: name.to_string(), superuser: false, authenticated: true }
}

/// A row that breaks a check, by an INSERT, an UPDATE, a function's
/// statement and a table with triggers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_check_tells_its_row() {
    for using in storages() {
        let db = db().await;
        let mut s = session(&db);
        for sql in [
            "CREATE TABLE er (id int, n int CONSTRAINT er_n CHECK (n > 0), c char(4), t text DEFAULT 'd', a int[], ta text[], v numeric(6,2), b bool, d timestamp){u}",
            "INSERT INTO er VALUES (1, 1, 'x', 'y', '{1}', '{q}', 1, true, '2020-01-02 03:04:05')",
        ] {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        let broken = "new row for relation \"er\" violates check constraint \"er_n\"";
        let told = |detail: &str| ["23514", broken, detail, "public", "er", "er_n"].map(str::to_string);
        for (sql, detail) in [
            (
                "INSERT INTO er VALUES (2, -1, 'ab', NULL, '{1,2}', '{\"a b\",NULL,c}', 1.5, false, '2020-01-01')",
                "Failing row contains (2, -1, ab  , null, {1,2}, {\"a b\",NULL,c}, 1.50, f, 2020-01-01 00:00:00).",
            ),
            ("INSERT INTO er (id, n, t) VALUES (3, 0, '')", "Failing row contains (3, 0, null, , null, null, null, null, null)."),
            ("INSERT INTO er (id, n) VALUES (3, 0)", "Failing row contains (3, 0, null, d, null, null, null, null, null)."),
            ("UPDATE er SET n = -n", "Failing row contains (1, -1, x   , y, {1}, {q}, 1.00, t, 2020-01-02 03:04:05)."),
        ] {
            assert_eq!(fields(&db, &mut s, sql).await, told(detail), "{using}: {sql}");
        }
        // Past 64 bytes a value is cut.
        let long = format!("INSERT INTO er (id, n, t) VALUES (4, 0, '{}')", "é".repeat(40));
        let detail = format!("Failing row contains (4, 0, null, {}..., null, null, null, null, null).", "é".repeat(32));
        assert_eq!(fields(&db, &mut s, &long).await, told(&detail), "{using}");
        // What says "DETAIL" itself is a value as any other.
        let odd = "INSERT INTO er (id, n, t) VALUES (4, 0, 'x (DETAIL: y) (HINT: z)')";
        let detail = "Failing row contains (4, 0, null, x (DETAIL: y) (HINT: z), null, null, null, null, null).";
        assert_eq!(fields(&db, &mut s, odd).await, told(detail), "{using}");
        assert_eq!(said(q(&db, &mut s, "SELECT count(*) FROM er").await), "1", "{using}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_check_tells_its_row_through_functions_and_triggers() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE er (id int PRIMARY KEY, n int CONSTRAINT er_n CHECK (n > 0), c char(4), t text DEFAULT 'd')",
        "CREATE FUNCTION er_p() RETURNS text LANGUAGE plpgsql AS $$ DECLARE d text; m text; BEGIN \
         INSERT INTO er (id, n, c) VALUES (5, -1, 'ab'); \
         EXCEPTION WHEN check_violation THEN GET STACKED DIAGNOSTICS d = PG_EXCEPTION_DETAIL, m = MESSAGE_TEXT; \
         RETURN m || '/' || d || '/' || SQLERRM; END $$",
        "CREATE FUNCTION er_i() RETURNS void LANGUAGE plpgsql AS $$ BEGIN INSERT INTO er (id, n) VALUES (5, -1); END $$",
        "CREATE FUNCTION er_b() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN new; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let broken = "new row for relation \"er\" violates check constraint \"er_n\"";
    let told = |detail: &str| ["23514", broken, detail, "public", "er", "er_n"].map(str::to_string);
    assert_eq!(said(q(&db, &mut s, "SELECT er_p()").await), format!("{broken}/Failing row contains (5, -1, ab  , d)./{broken}"));
    assert_eq!(fields(&db, &mut s, "SELECT er_i()").await, told("Failing row contains (5, -1, null, d)."));
    ok(&db, &mut s, "CREATE TRIGGER er_tb BEFORE INSERT ON er FOR EACH ROW EXECUTE FUNCTION er_b()").await;
    assert_eq!(fields(&db, &mut s, "INSERT INTO er (id, n, c) VALUES (3, -1, 'a')").await, told("Failing row contains (3, -1, a   , d)."));
}

/// To a role: the columns it may read and those the statement wrote, and
/// nothing under row security.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_role_is_told_what_it_may_read_or_wrote() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE er (id int PRIMARY KEY, n int CONSTRAINT er_n CHECK (n > 0), c char(4), t text DEFAULT 'd')",
        "INSERT INTO er VALUES (1, 1, 'x', 'y')",
        "CREATE VIEW erv AS SELECT id, n, t FROM er WHERE n < 10 WITH CHECK OPTION",
        "CREATE TABLE fk (a int REFERENCES er (id))",
        "INSERT INTO fk VALUES (1)",
        "CREATE ROLE r9t_x",
        "CREATE ROLE r9t_e",
        "CREATE ROLE r9t_d",
        "GRANT INSERT (id, n, t), UPDATE (n), SELECT (id) ON er TO r9t_x",
        "GRANT INSERT, SELECT, UPDATE ON erv TO r9t_x",
        "GRANT INSERT, DELETE ON er TO r9t_e",
        "GRANT INSERT ON fk TO r9t_e",
        "GRANT INSERT, SELECT ON er TO r9t_d",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let all = s.state.principal.clone();
    let told = |s: Vec<String>| s.join("|");
    // The code and the DETAIL.
    let cases: &[(&str, &str, &str)] = &[
        ("r9t_x", "INSERT INTO er (id, n, t) VALUES (3, -1, 'secret')", "23514|Failing row contains (id, n, t) = (3, -1, secret)."),
        ("r9t_x", "INSERT INTO er (id, n) VALUES (3, -1)", "23514|Failing row contains (id, n) = (3, -1)."),
        ("r9t_x", "UPDATE er SET n = -5 WHERE id = 1", "23514|Failing row contains (id, n) = (1, -5)."),
        ("r9t_x", "INSERT INTO er (id, n) VALUES (1, 1)", "23505|Key (id)=(1) already exists."),
        ("r9t_x", "INSERT INTO erv VALUES (6, 50, 'y')", "44000|Failing row contains (id, n, t) = (6, 50, y)."),
        ("r9t_x", "INSERT INTO erv (id, n) VALUES (6, 50)", "44000|Failing row contains (id, n) = (6, 50)."),
        ("r9t_x", "UPDATE erv SET n = 11 WHERE id = 1", "44000|Failing row contains (id, n) = (1, 11)."),
        ("r9t_e", "INSERT INTO er VALUES (3, -1)", "23514|Failing row contains (id, n) = (3, -1)."),
        ("r9t_e", "INSERT INTO er (id) VALUES (1)", "23505|-"),
        ("r9t_e", "INSERT INTO fk VALUES (77)", "23503|Key is not present in table \"er\"."),
        ("r9t_e", "DELETE FROM er", "23503|Key is still referenced from table \"fk\"."),
        ("r9t_d", "INSERT INTO er (id, n, t) VALUES (3, -1, 'secret')", "23514|Failing row contains (3, -1, null, secret)."),
        ("", "INSERT INTO er (id, n, t) VALUES (3, -1, 'secret')", "23514|Failing row contains (3, -1, null, secret)."),
        ("", "UPDATE erv SET n = 11 WHERE id = 1", "44000|Failing row contains (1, 11, x   , y)."),
        ("", "INSERT INTO fk VALUES (77)", "23503|Key (a)=(77) is not present in table \"er\"."),
        ("", "DELETE FROM er", "23503|Key (id)=(1) is still referenced from table \"fk\"."),
    ];
    for (who, sql, expected) in cases {
        s.state.principal = if who.is_empty() { all.clone() } else { role(who) };
        let [code, _, detail, ..] = fields(&db, &mut s, sql).await;
        assert_eq!(told(vec![code, detail]), *expected, "{who}: {sql}");
    }
    s.state.principal = all.clone();
    for sql in ["ALTER TABLE er ENABLE ROW LEVEL SECURITY", "CREATE POLICY er_all ON er USING (true) WITH CHECK (true)"] {
        ok(&db, &mut s, sql).await;
    }
    for (who, sql, expected) in [
        ("r9t_d", "INSERT INTO er (id, n, t) VALUES (3, -1, 'secret')", "23514|-"),
        ("r9t_d", "INSERT INTO er (id, n) VALUES (1, 1)", "23505|-"),
        ("r9t_x", "INSERT INTO er (id, n) VALUES (3, -1)", "23514|-"),
    ] {
        s.state.principal = role(who);
        let [code, _, detail, ..] = fields(&db, &mut s, sql).await;
        assert_eq!(told(vec![code, detail]), expected, "under a policy, {who}: {sql}");
    }
}

/// The same of a write a trigger's body does, and of a row that a trigger
/// changes: the columns the statement that writes it names. A body run as its
/// owner is told what the owner is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_role_is_told_what_a_body_wrote() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE inr (id int PRIMARY KEY, a int NOT NULL, b int CHECK (b < 10))",
        "INSERT INTO inr VALUES (1, 1, 1)",
        "CREATE TABLE outr (id int, v int)",
        "CREATE TABLE dfr (id int, v int)",
        "CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         IF new.id = 1 THEN INSERT INTO inr VALUES (101, 1, new.v); \
         ELSIF new.id = 2 THEN UPDATE inr SET b = new.v WHERE id = 1; \
         ELSIF new.id = 3 THEN INSERT INTO inr (id, a) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET b = 77; \
         ELSIF new.id = 4 THEN EXECUTE 'INSERT INTO inr (id, b, a) VALUES (9, 77, 1)'; \
         ELSE INSERT INTO inr VALUES (1, 1, 5); END IF; RETURN new; END $$",
        "CREATE FUNCTION td() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN \
         INSERT INTO inr VALUES (CASE WHEN new.id = 1 THEN 101 ELSE 1 END, 1, new.v); RETURN new; END $$",
        "CREATE TRIGGER t BEFORE INSERT ON outr FOR EACH ROW EXECUTE FUNCTION tf()",
        "CREATE TRIGGER t BEFORE INSERT ON dfr FOR EACH ROW EXECUTE FUNCTION td()",
        "CREATE TABLE own (id int PRIMARY KEY, a int, b int CHECK (b < 10), c int DEFAULT 1)",
        "INSERT INTO own VALUES (9, 9, 9)",
        "CREATE FUNCTION tb() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN new.b := 77; RETURN new; END $$",
        "CREATE TRIGGER t BEFORE INSERT OR UPDATE ON own FOR EACH ROW EXECUTE FUNCTION tb()",
        "CREATE ROLE r9t_b",
        "GRANT INSERT ON outr, dfr TO r9t_b",
        "GRANT INSERT, UPDATE, SELECT (id) ON inr TO r9t_b",
        "GRANT INSERT (id, a), UPDATE (a), SELECT (id) ON own TO r9t_b",
        "CREATE ROLE r9t_n",
        "GRANT INSERT ON outr, dfr, inr TO r9t_n",
        "CREATE TABLE bt (id int PRIMARY KEY, a int, b int CHECK (b < 10), c int DEFAULT 1)",
        "INSERT INTO bt VALUES (9, 9, 9, 9)",
        "CREATE VIEW bv AS SELECT id, a, b AS bb, c FROM bt",
        "CREATE TABLE o2 (id int)",
        "CREATE FUNCTION tv() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO bv (id, bb) VALUES (3, 60); RETURN new; END $$",
        "CREATE TRIGGER t BEFORE INSERT ON o2 FOR EACH ROW EXECUTE FUNCTION tv()",
        "GRANT INSERT, UPDATE, SELECT ON bv TO r9t_b",
        "GRANT SELECT (id) ON bt TO r9t_b",
        "GRANT INSERT ON o2 TO r9t_b",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (who, sql, expected) in [
        ("r9t_b", "INSERT INTO outr VALUES (1, 50)", "23514|Failing row contains (id, a, b) = (101, 1, 50)."),
        ("r9t_b", "INSERT INTO outr VALUES (2, 50)", "23514|Failing row contains (id, b) = (1, 50)."),
        ("r9t_b", "INSERT INTO outr VALUES (3, 1)", "23514|Failing row contains (id, a, b) = (1, 1, 77)."),
        ("r9t_b", "INSERT INTO outr VALUES (4, 1)", "23514|Failing row contains (id, a, b) = (9, 1, 77)."),
        ("r9t_b", "INSERT INTO outr VALUES (5, 1)", "23505|Key (id)=(1) already exists."),
        ("r9t_n", "INSERT INTO outr VALUES (5, 1)", "23505|-"),
        ("r9t_n", "INSERT INTO dfr VALUES (1, 50)", "23514|Failing row contains (101, 1, 50)."),
        ("r9t_n", "INSERT INTO dfr VALUES (5, 1)", "23505|Key (id)=(1) already exists."),
        ("r9t_b", "INSERT INTO own (id, a) VALUES (1, 2)", "23514|Failing row contains (id, a) = (1, 2)."),
        ("r9t_b", "UPDATE own SET a = 3 WHERE id = 9", "23514|Failing row contains (id, a) = (9, 3)."),
        // Through a view, whose columns have other names.
        ("r9t_b", "INSERT INTO bv (id, bb) VALUES (1, 50)", "23514|Failing row contains (id, b) = (1, 50)."),
        ("r9t_b", "UPDATE bv SET bb = 50 WHERE id = 9", "23514|Failing row contains (id, b) = (9, 50)."),
        ("r9t_b", "INSERT INTO o2 VALUES (1)", "23514|Failing row contains (id, b) = (3, 60)."),
    ] {
        s.state.principal = role(who);
        let [code, _, detail, ..] = fields(&db, &mut s, sql).await;
        assert_eq!([code, detail].join("|"), expected, "{who}: {sql}");
    }
}

/// A write done row by row, and what a `COMMIT` finds, answer as a plain
/// statement does: alone, in a block and at its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_of_a_row_is_told_alike_in_a_block_and_out_of_one() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id int PRIMARY KEY, n int)",
        "INSERT INTO p VALUES (41, 1)",
        "CREATE TABLE c (a int CONSTRAINT c_fk REFERENCES p (id))",
        "INSERT INTO c VALUES (41)",
        "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN coalesce(new, old); END $$",
        "CREATE TRIGGER p_first BEFORE INSERT OR DELETE ON p FOR EACH ROW EXECUTE FUNCTION same()",
        "CREATE VIEW pv AS SELECT id, n FROM p WHERE n < 10 WITH CHECK OPTION",
        "CREATE TABLE p2 (id int PRIMARY KEY)",
        "INSERT INTO p2 VALUES (7)",
        "CREATE TABLE c2 (a int CONSTRAINT c2_fk REFERENCES p2 (id) DEFERRABLE INITIALLY DEFERRED)",
        "INSERT INTO c2 VALUES (7)",
        "CREATE ROLE r9t_e",
        "GRANT DELETE, INSERT ON p TO r9t_e",
        "GRANT DELETE, INSERT ON p2 TO r9t_e",
        "GRANT DELETE, INSERT ON c2 TO r9t_e",
        "GRANT INSERT ON pv TO r9t_e",
        "CREATE TABLE p3 (id int PRIMARY KEY, n int)",
        "INSERT INTO p3 VALUES (41, 1)",
        "ALTER TABLE p3 ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p3_all ON p3 USING (true) WITH CHECK (true)",
        "GRANT SELECT, INSERT ON p3 TO r9t_e",
        "GRANT CREATE ON SCHEMA public TO r9t_e",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let all = s.state.principal.clone();
    // The code, the DETAIL and the table, to the role and to a superuser.
    let cases = [
        (
            "DELETE FROM p",
            "23503|Key is still referenced from table \"c\".|c",
            "23503|Key (id)=(41) is still referenced from table \"c\".|c",
        ),
        ("INSERT INTO p VALUES (41, 2)", "23505|-|p", "23505|Key (id)=(41) already exists.|p"),
        (
            "MERGE INTO p3 USING (VALUES (41)) AS s(i) ON p3.id = s.i + 1 WHEN NOT MATCHED THEN INSERT VALUES (s.i, 3)",
            "23505|-|p3",
            "23505|Key (id)=(41) already exists.|p3",
        ),
        ("INSERT INTO pv (id, n) VALUES (5, 50)", "44000|Failing row contains (id, n) = (5, 50).|-", "44000|Failing row contains (5, 50).|-"),
    ];
    for (sql, to_role, to_all) in cases {
        for (who, expected) in [("r9t_e", to_role), ("", to_all)] {
            for block in [false, true] {
                s.state.principal = if who.is_empty() { all.clone() } else { role(who) };
                if block {
                    ok(&db, &mut s, "BEGIN").await;
                }
                let [code, _, detail, _, table, _] = fields(&db, &mut s, sql).await;
                assert_eq!([code, detail, table].join("|"), expected, "{who:?}, in a block: {block}: {sql}");
                if block {
                    ok(&db, &mut s, "ROLLBACK").await;
                }
            }
        }
    }
    // Put off to the end of the block, and asked before it.
    for end in ["COMMIT", "SET CONSTRAINTS ALL IMMEDIATE"] {
        for (sql, to_role, to_all) in [
            (
                "DELETE FROM p2",
                "23503|Key is still referenced from table \"c2\".|c2",
                "23503|Key (id)=(7) is still referenced from table \"c2\".|c2",
            ),
            (
                "INSERT INTO c2 VALUES (99)",
                "23503|Key is not present in table \"p2\".|c2",
                "23503|Key (a)=(99) is not present in table \"p2\".|c2",
            ),
        ] {
            for (who, expected) in [("r9t_e", to_role), ("", to_all)] {
                s.state.principal = if who.is_empty() { all.clone() } else { role(who) };
                ok(&db, &mut s, "BEGIN").await;
                ok(&db, &mut s, sql).await;
                let [code, _, detail, _, table, _] = fields(&db, &mut s, end).await;
                assert_eq!([code, detail, table].join("|"), expected, "{who:?}: {sql}; {end}");
                ok(&db, &mut s, "ROLLBACK").await;
                assert_eq!(said(q(&db, &mut s, "SELECT 1").await), "1");
            }
        }
    }
    // What stands after a COMMIT that failed is not run, in a text or in a
    // batch, whose messages are left out up to its Sync.
    s.state.principal = all.clone();
    let text = "BEGIN; INSERT INTO c2 VALUES (99); COMMIT; INSERT INTO c2 VALUES (7)";
    let [code, ..] = fields(&db, &mut s, text).await;
    assert_eq!(code, "23503");
    assert!(s.state.error_in_batch && s.state.transaction.is_none());
    assert_eq!(said(q(&db, &mut s, "SELECT count(*) FROM c2").await), "1");
    // The block's own tables, gone when the error is sent.
    s.state.principal = role("r9t_e");
    for sql in [
        "BEGIN",
        "CREATE TABLE mp (id int PRIMARY KEY)",
        "CREATE TABLE mc (a int CONSTRAINT mc_fk REFERENCES mp (id) DEFERRABLE INITIALLY DEFERRED)",
        "INSERT INTO mc VALUES (5)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let [code, _, detail, ..] = fields(&db, &mut s, "COMMIT").await;
    assert_eq!([code, detail].join("|"), "23503|Key (a)=(5) is not present in table \"mp\".");
}

/// A key that waited is asked of its parents as an immediate one is: they are
/// locked to the end of the block. One of two columns too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_parents_of_a_key_that_waited_stay_to_the_end_of_the_block() {
    let db = db().await;
    let (mut s, mut other) = (session(&db), session(&db));
    for sql in [
        "CREATE TABLE lp (a int, b int, PRIMARY KEY (a, b))",
        "INSERT INTO lp VALUES (1, 1), (1, 2)",
        "CREATE TABLE lc (id int PRIMARY KEY, a int, b int, \
         CONSTRAINT lc_k FOREIGN KEY (a, b) REFERENCES lp (a, b) DEFERRABLE INITIALLY DEFERRED)",
        "BEGIN",
        "INSERT INTO lc VALUES (1, 1, 1), (2, NULL, 9), (3, 1, 1)",
        "SET CONSTRAINTS ALL IMMEDIATE",
    ] {
        ok(&db, &mut s, sql).await;
    }
    ok(&db, &mut other, "SET lock_timeout = '300ms'").await;
    ok(&db, &mut other, "DELETE FROM lp WHERE b = 2").await;
    let [code, ..] = fields(&db, &mut other, "DELETE FROM lp WHERE b = 1").await;
    assert_eq!(code, "55P03");
    ok(&db, &mut s, "COMMIT").await;
    let [code, ..] = fields(&db, &mut other, "DELETE FROM lp WHERE b = 1").await;
    assert_eq!(code, "23503");
}

/// Every error with words of the engine in it goes through `fail_statement`,
/// which settles what is told of a key and a row. What is sent past it is a
/// text of its own: this looks at the source for any other.
#[test]
fn no_error_is_sent_past_the_place_that_words_it() {
    fn files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            match path.is_dir() {
                true => files(&path, out),
                false if path.extension().is_some_and(|e| e == "rs") && !path.to_string_lossy().ends_with("_tests.rs") => out.push(path),
                false => {}
            }
        }
    }
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut within = Vec::new();
    files(&src.join("pgwire"), &mut within);
    assert!(within.len() > 50, "{within:?}");
    for path in within {
        let text = std::fs::read_to_string(&path).unwrap();
        for past in ["send_error_response", "refuse_message"] {
            assert!(!text.contains(past), "{}: use fail_statement", path.display());
        }
    }
    let text = std::fs::read_to_string(src.join("pgwire.rs")).unwrap();
    let mut others = Vec::new();
    let sent = text.match_indices("send_error_response(").map(|(at, call)| (at, call, 1));
    // (Told the session's `error_in_batch` before the stream.)
    let refused = text.match_indices("refuse_message(").map(|(at, call)| (at, call, 2));
    for (at, call, before) in sent.chain(refused) {
        if text[..at].ends_with("fn ") {
            continue;
        }
        let given = &text[at + call.len()..];
        let mut given = given.splitn(before + 2, ',').map(str::trim_start).skip(before);
        let (code, message) = (given.next().unwrap_or_default(), given.next().unwrap_or_default());
        // (What `refuse_message` itself was told.)
        if code == "sqlstate" {
            continue;
        }
        if !code.starts_with('"') || !(message.starts_with('"') || message.starts_with("&format!(")) {
            others.push(format!("{code}, {}", message.lines().next().unwrap_or_default()));
        }
    }
    // A file of a savepoint's DDL that could not be put back.
    assert_eq!(others, ["\"XX000\", &e).await?;"], "use fail_statement or fail_commit");
}

/// A duplicate key names its table, and an index over rows that share a key
/// says which.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_duplicate_names_its_table_and_its_key() {
    for using in storages() {
        let db = db().await;
        let mut s = session(&db);
        for sql in ["CREATE TABLE du (a int, b text, c varchar(4)){u}", "INSERT INTO du VALUES (1, 'x', NULL), (1, 'x', 'c'), (2, NULL, 'c'), (2, NULL, 'c')"] {
            ok(&db, &mut s, &sql.replace("{u}", using)).await;
        }
        for (sql, name, detail) in [
            ("CREATE UNIQUE INDEX du_i ON du (a, b)", "du_i", "Key (a, b)=(1, x) is duplicated."),
            ("ALTER TABLE du ADD CONSTRAINT du_u UNIQUE (c)", "du_u", "Key (c)=(c) is duplicated."),
            ("ALTER TABLE du ADD UNIQUE (a, b)", "du_a_b_key", "Key (a, b)=(1, x) is duplicated."),
        ] {
            let expected = ["23505", &format!("could not create unique index \"{name}\""), detail, "public", "du", name].map(str::to_string);
            assert_eq!(fields(&db, &mut s, sql).await, expected, "{using}: {sql}");
        }
        for sql in ["DELETE FROM du", "ALTER TABLE du ADD CONSTRAINT du_u UNIQUE (a, c)", "INSERT INTO du VALUES (1, 'x', 'c')"] {
            ok(&db, &mut s, sql).await;
        }
        let twice = "duplicate key value violates unique constraint \"du_u\"";
        let expected = ["23505", twice, "Key (a, c)=(1, c) already exists.", "public", "du", "du_u"].map(str::to_string);
        assert_eq!(fields(&db, &mut s, "INSERT INTO du VALUES (1, 'y', 'c')").await, expected, "{using}");
    }
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ex (a int, b text)").await;
    ok(&db, &mut s, "INSERT INTO ex VALUES (1, 'X'), (1, 'x'), (2, 'q')").await;
    let expected = ["23505", "could not create unique index \"ex_l\"", "Key (lower(b))=(x) is duplicated.", "public", "ex", "ex_l"].map(str::to_string);
    assert_eq!(fields(&db, &mut s, "CREATE UNIQUE INDEX ex_l ON ex (lower(b))").await, expected);
}
