//! What a row-level security policy means, whatever the statement around it
//! and the names it uses. Each expected answer is PostgreSQL 18's, but for a
//! partition's: held to its parent's policies and its own at once, it shows
//! no row that either of them hides.

use super::owner_tests::{Session, ok, send, session};
use super::*;

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// Acts as `role` (not a superuser) from now on; `None` is the superuser.
fn act_as(s: &mut Session, role: Option<&str>) {
    s.state.session_user = None;
    s.state.principal = match role {
        Some(name) => Principal { name: name.to_string(), superuser: false, authenticated: true },
        None => Principal { name: "rasterized".to_string(), superuser: true, authenticated: false },
    };
}

/// The error of `sql`, which must fail and name `code`.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str, code: &str) -> String {
    match send(db, s, sql).await {
        Ok(rows) => panic!("{sql}: expected {code}, got {rows} rows"),
        Err(e) => {
            assert!(e.contains(code), "{sql}: expected {code}, got {e}");
            e
        }
    }
}

async fn all(db: &Arc<Database>, s: &mut Session, statements: &[&str]) {
    for sql in statements {
        ok(db, s, sql).await;
    }
}

/// `docs`: rows 1 and 3 are `ra`'s, 2 is `rb`'s, and each sees its own.
async fn docs(db: &Arc<Database>, s: &mut Session) {
    all(
        db,
        s,
        &[
            "CREATE ROLE ra LOGIN PASSWORD 'pw'",
            "CREATE ROLE rb LOGIN PASSWORD 'pw'",
            "CREATE TABLE docs (id INT PRIMARY KEY, owner_name TEXT, body TEXT)",
            "INSERT INTO docs VALUES (1, 'ra', 'x'), (2, 'rb', 'y'), (3, 'ra', 'z')",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON docs TO ra, rb",
            "ALTER TABLE docs ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY own ON docs USING (owner_name = current_user)",
        ],
    )
    .await;
}

/// `docs` whose policy reads the table `members`: `ra` may see 1 only.
async fn docs_by_members(db: &Arc<Database>, s: &mut Session) {
    docs(db, s).await;
    all(
        db,
        s,
        &[
            "CREATE TABLE members (doc INT PRIMARY KEY, who TEXT)",
            "INSERT INTO members VALUES (1, 'ra'), (2, 'rb')",
            "GRANT SELECT ON members TO ra",
            "DROP POLICY own ON docs",
            "CREATE POLICY m ON docs USING (id IN (SELECT doc FROM members WHERE who = current_user))",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_condition_cannot_close_the_policys_parentheses() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    all(&db, &mut s, &["CREATE TABLE other (id INT PRIMARY KEY)", "INSERT INTO other VALUES (1), (2)", "GRANT SELECT, UPDATE ON other TO ra"]).await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "DELETE FROM docs WHERE id = 1) OR (id = 2",
        "UPDATE docs SET body = 'taken' WHERE id = 1) OR (id = 2",
        "SELECT id FROM docs WHERE id = 1) OR (id = 2 FOR UPDATE",
        "SELECT d.id FROM docs d JOIN other o ON o.id = d.id WHERE d.id = 1) OR (1 = 1 FOR UPDATE OF d",
        "DELETE FROM docs WHERE (id = 1",
        "DELETE FROM docs WHERE id = 1 /* left open",
        "DELETE FROM docs WHERE body = 'left open",
        "DELETE FROM docs WHERE id = 1$$ ( $$",
        "SELECT id FROM docs WHERE id = (ARRAY[1, 2)]",
    ] {
        refused(&db, &mut s, sql, "42601").await;
    }
    // Parentheses inside a literal, a name or a comment are none.
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body <> ') OR (' /* ( */").await, 2);
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body <> 'taken'").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_item_never_stands_in_for_what_a_policy_reads() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    act_as(&mut s, Some("ra"));
    let forged = "WITH members AS (SELECT 2 AS doc, 'ra' AS who)";
    assert_eq!(ok(&db, &mut s, &format!("{forged} SELECT id FROM docs")).await, 1);
    assert_eq!(ok(&db, &mut s, &format!("{forged} SELECT id FROM docs WHERE id = 2")).await, 0);
    // The statement's own reads of the item are still the item's.
    assert_eq!(ok(&db, &mut s, &format!("{forged} SELECT members.doc FROM members WHERE members.doc = 2")).await, 1);
    assert_eq!(ok(&db, &mut s, &format!("{forged} SELECT d.id FROM docs d JOIN members ON members.doc = d.id + 1")).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_item_named_like_a_held_table_is_read_as_the_item() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "WITH docs AS (SELECT * FROM docs) SELECT id FROM docs").await, 2, "the table inside, the item outside");
    assert_eq!(ok(&db, &mut s, "WITH docs AS (SELECT * FROM docs) SELECT id FROM \"docs\"").await, 2, "quoted");
    assert_eq!(ok(&db, &mut s, "WITH docs AS (SELECT 7 AS id) SELECT docs.id FROM docs WHERE docs.id = 7").await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_temporary_table_never_stands_in_for_what_a_policy_reads() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    act_as(&mut s, Some("ra"));
    all(
        &db,
        &mut s,
        &["CREATE TEMP TABLE members (doc INT PRIMARY KEY, who TEXT)", "INSERT INTO members VALUES (1, 'ra'), (2, 'ra'), (3, 'ra'), (9, 'ra')"],
    )
    .await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 1);
    ok(&db, &mut s, "UPDATE docs SET body = 'taken'").await;
    refused(&db, &mut s, "INSERT INTO docs VALUES (9, 'ra', 'n')", "42501").await;
    ok(&db, &mut s, "DELETE FROM docs WHERE id > 1").await;
    // The session's own name still reads its own table.
    assert_eq!(ok(&db, &mut s, "SELECT doc FROM members").await, 4);
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'taken'").await, 1);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_is_held_to_its_parents_policies_and_its_own() {
    let db = db().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE ROLE ra LOGIN PASSWORD 'pw'",
            "CREATE TABLE ev (id INT, org INT, hidden INT, at DATE, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)",
            "CREATE TABLE ev_25 PARTITION OF ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
            "INSERT INTO ev VALUES (1, 1, 0, '2025-05-01'), (2, 2, 0, '2025-05-01'), (3, 1, 1, '2025-05-01')",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ev, ev_25 TO ra",
            "ALTER TABLE ev ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON ev USING (org = 1)",
            "ALTER TABLE ev_25 ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY p ON ev_25 USING (hidden = 0)",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    // Only row 1 passes both. PostgreSQL asks those of the table named alone.
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ev_25").await, 1);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ev").await, 1);
    // A write that reaches no partition changes nothing, and is no error.
    ok(&db, &mut s, "DELETE FROM ev WHERE at = '2031-01-01'").await;
    ok(&db, &mut s, "UPDATE ev SET hidden = 0 WHERE at = '2031-01-01'").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM ev").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_with_a_check_alone_shows_nothing() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    all(&db, &mut s, &["DROP POLICY own ON docs", "CREATE POLICY c ON docs WITH CHECK (owner_name = current_user)"]).await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 0);
    ok(&db, &mut s, "INSERT INTO docs VALUES (4, 'ra', 'n')").await;
    refused(&db, &mut s, "INSERT INTO docs VALUES (5, 'rb', 'n')", "42501").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn row_locks_are_held_to_the_policies() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE tags (id INT PRIMARY KEY, doc INT)",
            "INSERT INTO tags VALUES (1, 1), (2, 2), (3, 3)",
            "GRANT SELECT ON tags TO ra",
            "DROP POLICY own ON docs",
            "CREATE POLICY see ON docs FOR SELECT USING (owner_name = current_user)",
            "CREATE POLICY change ON docs FOR UPDATE USING (owner_name = current_user AND id < 3)",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    // The rows a lock takes are those the UPDATE policies admit too.
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 2);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs FOR UPDATE").await, 1);
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(ok(&db, &mut s, "SELECT d.id FROM docs d JOIN tags t ON t.doc = d.id FOR UPDATE OF d").await, 1);
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(ok(&db, &mut s, "SELECT q.id FROM (SELECT id FROM docs ORDER BY id FOR UPDATE SKIP LOCKED) q").await, 1);
    // A lock needs UPDATE on the table it locks.
    refused(&db, &mut s, "SELECT d.id FROM docs d JOIN tags t ON t.doc = d.id FOR UPDATE OF t", "42501").await;
    // A queue's claim: the subquery's lock is a read of the written table.
    ok(&db, &mut s, "UPDATE docs SET body = 'claimed' WHERE id = (SELECT id FROM docs ORDER BY id DESC LIMIT 1 FOR UPDATE SKIP LOCKED)").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'claimed' AND id = 1").await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aliased_tables_policy_keeps_its_subquerys_own_names() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE acl (doc INT PRIMARY KEY, who TEXT)",
            "INSERT INTO acl VALUES (1, 'ra'), (2, 'rb')",
            "GRANT SELECT ON acl TO ra",
            "DROP POLICY own ON docs",
            // Inside the subquery `docs` is `acl`.
            "CREATE POLICY m ON docs USING (id IN (SELECT docs.doc FROM acl docs WHERE docs.who = current_user))",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT d.id FROM docs d").await, 1);
    ok(&db, &mut s, "DELETE FROM docs d WHERE d.id > 0").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 2);
}

/// The SELECT policies hold a write that reads the table, and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_is_held_to_the_select_policies_when_it_reads() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "DROP POLICY own ON docs",
            "CREATE POLICY see ON docs FOR SELECT USING (owner_name = current_user)",
            "CREATE POLICY put ON docs FOR INSERT WITH CHECK (true)",
            "CREATE POLICY change ON docs FOR UPDATE USING (true)",
            "CREATE POLICY gone ON docs FOR DELETE USING (true)",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "INSERT INTO docs VALUES (10, 'rb', 'n')").await;
    refused(&db, &mut s, "INSERT INTO docs VALUES (11, 'rb', 'n') RETURNING id", "42501").await;
    assert_eq!(ok(&db, &mut s, "INSERT INTO docs VALUES (12, 'ra', 'n') RETURNING id").await, 1);
    // Reads a column: its own rows only, and none may leave its sight.
    ok(&db, &mut s, "UPDATE docs SET body = 'read' WHERE id > 0").await;
    refused(&db, &mut s, "UPDATE docs SET owner_name = 'rb' WHERE id = 1", "42501").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'read'").await, 3);
    act_as(&mut s, Some("ra"));
    // Reads none: every row the UPDATE and DELETE policies admit.
    ok(&db, &mut s, "UPDATE docs SET body = 'all'").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'all'").await, 5);
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "DELETE FROM docs").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_follows_its_roles_name_and_holds_its_drop() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    ok(&db, &mut s, "CREATE POLICY less ON docs AS RESTRICTIVE TO rb USING (id > 100)").await;
    ok(&db, &mut s, "ALTER ROLE rb RENAME TO rc").await;
    ok(&db, &mut s, "UPDATE docs SET owner_name = 'rc' WHERE id = 2").await;
    act_as(&mut s, Some("rc"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 0, "the restrictive policy still holds it");
    act_as(&mut s, None);
    let e = refused(&db, &mut s, "DROP ROLE rc", "2BP01").await;
    assert!(e.contains("policy less on table docs"), "{e}");
    all(&db, &mut s, &["DROP OWNED BY rc", "DROP ROLE rc"]).await;
    // Its only role gone, the policy went with it.
    refused(&db, &mut s, "DROP POLICY less ON docs", "does not exist").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_calls_functions_and_reads_views() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE FUNCTION mine(o TEXT) RETURNS boolean LANGUAGE sql AS 'SELECT o = current_user'",
            "DROP POLICY m ON docs",
            "CREATE POLICY f ON docs USING (mine(owner_name))",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 2, "a function");
    act_as(&mut s, None);
    all(
        &db,
        &mut s,
        &[
            "CREATE VIEW seen AS SELECT doc, who FROM members",
            "GRANT SELECT ON seen TO ra",
            "REVOKE SELECT ON members FROM ra",
            "DROP POLICY f ON docs",
            "CREATE POLICY v ON docs USING (id IN (SELECT doc FROM seen WHERE who = current_user))",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 1, "a view, read with its owner's rights");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_policy_reads_needs_the_querying_roles_privileges() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    act_as(&mut s, Some("rb"));
    let e = refused(&db, &mut s, "SELECT id FROM docs", "42501").await;
    assert!(e.contains("permission denied for table members"), "{e}");
    act_as(&mut s, None);
    ok(&db, &mut s, "GRANT SELECT ON members TO rb").await;
    act_as(&mut s, Some("rb"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_follows_a_renamed_column() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE POLICY o ON docs AS RESTRICTIVE USING (docs.owner_name = current_user)",
            "ALTER TABLE docs RENAME COLUMN owner_name TO held_by",
            // The column of a table a policy's subquery reads.
            "ALTER TABLE members RENAME COLUMN doc TO doc_id",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 1);
    act_as(&mut s, None);
    // Behind a derived table the text does not say whose the name is.
    ok(&db, &mut s, "CREATE POLICY d ON docs USING (id IN (SELECT x.doc_id FROM (SELECT doc_id FROM members) x))").await;
    refused(&db, &mut s, "ALTER TABLE members RENAME COLUMN doc_id TO doc", "0A000").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policys_names_fold_as_a_statements_do() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &["DROP POLICY m ON docs", "CREATE POLICY u ON docs USING (ID IN (SELECT Doc FROM Members WHERE Who = CURRENT_USER))"],
    )
    .await;
    act_as(&mut s, Some("ra"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM Docs").await, 1);
}

/// To PostgreSQL a no-break space is part of a name, so `docs` followed by
/// one is no table of the database. Here the statement is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_space_that_is_not_ascii_hides_no_table() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    all(&db, &mut s, &["CREATE TABLE secret (id INT PRIMARY KEY)", "INSERT INTO secret VALUES (1)"]).await;
    act_as(&mut s, Some("ra"));
    for sql in [
        "SELECT id FROM docs\u{a0}",
        "SELECT id FROM \u{a0}docs WHERE id = 2",
        "SELECT id FROM secret\u{2003}",
        "UPDATE docs\u{a0} SET body = 'taken'",
        "DELETE FROM docs\u{a0}",
        "WITH members\u{a0}AS (SELECT 2 AS doc, 'ra' AS who) SELECT id FROM docs",
    ] {
        refused(&db, &mut s, sql, "42601").await;
    }
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body <> '\u{a0}'").await, 1, "inside a string it is data");
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body <> 'taken'").await, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_write_reads_what_its_policies_read() {
    let db = db().await;
    let mut s = session(&db);
    docs_by_members(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE VIEW seen AS SELECT doc, who FROM members",
            "GRANT SELECT ON seen TO ra",
            "REVOKE SELECT ON members FROM ra",
            "DROP POLICY m ON docs",
            "CREATE POLICY v ON docs USING (id IN (SELECT doc FROM seen WHERE who = current_user))",
            "INSERT INTO members VALUES (4, 'ra')",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    // `ra` holds nothing on the table under the view, before and after.
    refused(&db, &mut s, "SELECT doc FROM members", "42501").await;
    ok(&db, &mut s, "UPDATE docs SET body = 'mine' WHERE id < 9").await;
    ok(&db, &mut s, "INSERT INTO docs VALUES (4, 'ra', 'mine')").await;
    refused(&db, &mut s, "INSERT INTO docs VALUES (5, 'ra', 'n')", "42501").await;
    refused(&db, &mut s, "UPDATE docs SET body = (SELECT min(who) FROM members)", "42501").await;
    refused(&db, &mut s, "SELECT doc FROM members", "42501").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'mine'").await, 2);
    act_as(&mut s, None);
    // A trigger's body reads with the role's own privileges.
    all(
        &db,
        &mut s,
        &[
            "CREATE FUNCTION peek() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN NEW.body := (SELECT min(who) FROM members); RETURN NEW; END'",
            "CREATE TRIGGER peek BEFORE UPDATE ON docs FOR EACH ROW EXECUTE FUNCTION peek()",
        ],
    )
    .await;
    act_as(&mut s, Some("ra"));
    refused(&db, &mut s, "UPDATE docs SET body = 'b' WHERE id = 1", "42501").await;
    act_as(&mut s, None);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs WHERE body = 'mine'").await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_write_goes_to_the_table_named() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    act_as(&mut s, Some("ra"));
    ok(&db, &mut s, "CREATE TEMP TABLE docs (id INT PRIMARY KEY, owner_name TEXT, body TEXT)").await;
    ok(&db, &mut s, "INSERT INTO public.docs VALUES (4, 'ra', 'n')").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 0, "the temporary table");
    assert_eq!(ok(&db, &mut s, "SELECT id FROM public.docs").await, 3, "the permanent one");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_is_given_to_roles_that_exist() {
    let db = db().await;
    let mut s = session(&db);
    docs(&db, &mut s).await;
    refused(&db, &mut s, "ALTER POLICY own ON docs TO nobody_here", "does not exist").await;
    ok(&db, &mut s, "ALTER POLICY own ON docs TO ra").await;
    act_as(&mut s, Some("rb"));
    assert_eq!(ok(&db, &mut s, "SELECT id FROM docs").await, 0);
}

/// A write that fires triggers goes to the table it names, also when the
/// session has a temporary table of the same name: the rows went there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_triggered_write_goes_to_the_table_named() {
    let db = db().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE tk (id INT PRIMARY KEY, v INT)",
            "INSERT INTO tk VALUES (1, 1), (2, 2)",
            "CREATE FUNCTION up() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 100; RETURN NEW; END $$",
            "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END $$",
            "CREATE TRIGGER w BEFORE INSERT OR UPDATE ON tk FOR EACH ROW EXECUTE FUNCTION up()",
            "CREATE TRIGGER d BEFORE DELETE ON tk FOR EACH ROW EXECUTE FUNCTION same()",
            "CREATE TEMP TABLE tk (id INT PRIMARY KEY, v INT)",
            "INSERT INTO tk VALUES (1, 7), (2, 7), (3, 7)",
            "INSERT INTO public.tk VALUES (4, 4)",
            "UPDATE public.tk SET v = v + 1 WHERE id = 1",
            "DELETE FROM public.tk WHERE id = 2",
        ],
    )
    .await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM tk WHERE v = 7").await, 3, "the temporary table is as it was");
    assert_eq!(ok(&db, &mut s, "SELECT id FROM tk").await, 3);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM public.tk").await, 2);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM public.tk WHERE (id = 1 AND v = 102) OR (id = 4 AND v = 104)").await, 2);
    // The temporary table is still what its bare name reads.
    ok(&db, &mut s, "INSERT INTO public.tk SELECT id + 10, v FROM tk").await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM public.tk WHERE id > 10 AND v = 107").await, 3);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM tk").await, 3);
    ok(&db, &mut s, "DELETE FROM public.tk WHERE id > 10").await;
    // So is one that a function of the session's own reads.
    all(
        &db,
        &mut s,
        &[
            "CREATE TEMP TABLE cfg (v INT)",
            "INSERT INTO cfg VALUES (40)",
            "CREATE FUNCTION setting() RETURNS INT LANGUAGE sql AS 'SELECT v FROM cfg'",
            "UPDATE public.tk SET v = setting() WHERE id = 4",
            "INSERT INTO public.tk VALUES (5, setting())",
        ],
    )
    .await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM public.tk WHERE id IN (4, 5) AND v = 140").await, 2);
    ok(&db, &mut s, "DELETE FROM public.tk WHERE id = 5").await;
    // The temporary table's name is not the trigger's table's.
    refused(&db, &mut s, "DROP TRIGGER d ON tk", "trigger \"d\" for table \"tk\" does not exist").await;
    refused(&db, &mut s, "DROP TRIGGER d ON Tk", "trigger \"d\" for table \"tk\" does not exist").await;
    refused(&db, &mut s, "ALTER TABLE tk DISABLE TRIGGER d", "trigger \"d\" for table \"tk\" does not exist").await;
    ok(&db, &mut s, "DROP TRIGGER IF EXISTS d ON tk").await;
    // No trigger for the event: run again as an ordinary statement.
    all(&db, &mut s, &["DROP TRIGGER d ON public.tk", "DELETE FROM public.tk WHERE id = 4"]).await;
    assert_eq!(ok(&db, &mut s, "SELECT id FROM tk").await, 3);
    assert_eq!(ok(&db, &mut s, "SELECT id FROM public.tk").await, 1);
}

/// A block that keeps one snapshot does not see the partition made beside
/// it for a new week, and wrote and read it held to no policy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_made_beside_a_block_is_held_to_its_parents_policies() {
    let db = db().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE ROLE ra LOGIN PASSWORD 'pw'",
            "CREATE ANALYTICS TABLE ev (ts TIMESTAMPTZ NOT NULL, tenant TEXT, v INT) WITH (partition_interval = '1 day')",
            "INSERT INTO ev VALUES ('2030-01-01', 'ra', 1), ('2030-01-01', 'rb', 2)",
            "GRANT SELECT, INSERT ON ev TO ra",
            "ALTER TABLE ev ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY own ON ev USING (tenant = current_user)",
        ],
    )
    .await;
    let mut other = session(&db);
    for level in ["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"] {
        let day = match level {
            "READ COMMITTED" => "2031-01-01",
            "REPEATABLE READ" => "2031-02-01",
            _ => "2031-03-01",
        };
        act_as(&mut s, Some("ra"));
        ok(&db, &mut s, &format!("BEGIN ISOLATION LEVEL {level}")).await;
        assert_eq!(ok(&db, &mut s, "SELECT v FROM ev").await, 1, "{level}");
        refused(&db, &mut s, &format!("INSERT INTO ev VALUES ('{day}', 'rb', 3)"), "row-level security").await;
        ok(&db, &mut s, "ROLLBACK").await;
        // Its own row is stored, and only its own is read back.
        let day = day.replace("2031", "2032");
        ok(&db, &mut s, &format!("BEGIN ISOLATION LEVEL {level}")).await;
        assert_eq!(ok(&db, &mut s, "SELECT v FROM ev").await, 1, "{level}");
        ok(&db, &mut s, &format!("INSERT INTO ev VALUES ('{day}', 'ra', 4)")).await;
        assert_eq!(ok(&db, &mut s, "SELECT v FROM ev WHERE v = 4").await, 1, "{level}");
        refused(&db, &mut s, &format!("INSERT INTO ev VALUES ('{day}', 'rb', 5)"), "row-level security").await;
        ok(&db, &mut s, "ROLLBACK").await;
    }
    assert_eq!(ok(&db, &mut other, "SELECT v FROM ev").await, 2, "nothing of another tenant was stored");
}
