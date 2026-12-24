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
