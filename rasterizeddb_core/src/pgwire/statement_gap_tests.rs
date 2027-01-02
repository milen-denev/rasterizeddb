//! Statements that were refused, or answered otherwise than by PostgreSQL,
//! until 1.3.0. Every answer is PostgreSQL 18's, written as in
//! `type_round_tests`.

use super::feature_round_tests::{db, db_for, q};
use super::owner_tests::{Session, session};
use super::type_round_tests::said;
use super::*;

/// Runs `steps` one after another in one session of a database of their own;
/// all that differ are reported.
async fn in_order(steps: &[(&str, &str)]) {
    let db = db_for(&steps.iter().map(|(sql, _)| *sql).collect::<Vec<_>>().join(";\n")).await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in steps {
        let got = one(&db, &mut s, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n  expected {expected}\n  got      {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    said(q(db, s, sql).await)
}

/// Breaks when a window without a `FROM` is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_needs_no_from() {
    in_order(&[
        ("SELECT count(*) OVER ()", "1"),
        ("SELECT row_number() OVER (), 5 AS x", "1|5"),
        ("SELECT count(*) OVER () WHERE false", ""),
        ("SELECT * FROM (SELECT sum(3) OVER () AS s) AS t", "3"),
    ])
    .await;
}

/// Breaks when a temporary table has no triggers, policies or grants, or they
/// outlive it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_temporary_table_has_triggers_policies_and_grants() {
    in_order(&[
        ("CREATE ROLE gap_r", ""),
        ("CREATE TEMP TABLE tt (a int primary key, b text)", ""),
        (
            "CREATE FUNCTION tgf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.b := NEW.b || TG_TABLE_NAME || TG_OP; RETURN NEW; END $$",
            "",
        ),
        ("CREATE TRIGGER g BEFORE INSERT ON tt FOR EACH ROW EXECUTE FUNCTION tgf()", ""),
        ("INSERT INTO tt VALUES (1, 'x') RETURNING b", "xttINSERT"),
        ("SELECT tgname, tgrelid::regclass FROM pg_trigger", "g|tt"),
        (
            "SELECT pg_get_triggerdef(oid) FROM pg_trigger",
            "CREATE TRIGGER g BEFORE INSERT ON pg_temp.tt FOR EACH ROW EXECUTE FUNCTION tgf()",
        ),
        ("SELECT trigger_name, event_object_table FROM information_schema.triggers", "g|tt"),
        ("ALTER TABLE tt DISABLE TRIGGER g", ""),
        ("INSERT INTO tt VALUES (7, 'z') RETURNING b", "z"),
        ("DROP TRIGGER g ON tt", ""),
        ("GRANT SELECT ON tt TO gap_r", ""),
        ("SELECT relacl::text LIKE '%gap_r=r/%' FROM pg_class WHERE relname = 'tt'", "t"),
        ("CREATE POLICY p ON tt USING (a > 5)", ""),
        ("ALTER TABLE tt ENABLE ROW LEVEL SECURITY", ""),
        ("SELECT tablename, policyname FROM pg_policies", "tt|p"),
        ("SET ROLE gap_r", ""),
        ("SELECT a FROM tt", "7"),
        ("RESET ROLE", ""),
        ("DROP TRIGGER g ON tt", "!42704 trigger \"g\" for table \"tt\" does not exist"),
        ("DROP TABLE tt", ""),
        ("SELECT policyname FROM pg_policies", ""),
        ("CREATE TEMP TABLE tt (a int)", ""),
        ("SELECT relacl IS NULL FROM pg_class WHERE relname = 'tt'", "t"),
        ("INSERT INTO tt VALUES (1)", ""),
        ("SET ROLE gap_r", ""),
        ("SELECT a FROM tt", "1"),
    ])
    .await;
}

/// Breaks when `REPLICA IDENTITY` is not kept, not shown, or is given an index
/// that cannot be one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_has_the_replica_identity_it_was_given() {
    let shown = "SELECT relreplident FROM pg_class WHERE relname = 'ri'";
    let index = "SELECT indexrelid::regclass FROM pg_index WHERE indisreplident";
    in_order(&[
        ("CREATE TABLE ri (a int primary key, b int not null unique, c int unique, d int not null, e int not null)", ""),
        ("CREATE UNIQUE INDEX ri_part ON ri (d) WHERE d > 0", ""),
        ("CREATE INDEX ri_n ON ri (d)", ""),
        ("CREATE UNIQUE INDEX ri_de ON ri (d, e)", ""),
        (shown, "d"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_part", "!0A000 cannot use partial index \"ri_part\" as replica identity"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_n", "!42809 cannot use non-unique index \"ri_n\" as replica identity"),
        (
            "ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_c_key",
            "!42809 index \"ri_c_key\" cannot be used as replica identity because column \"c\" is nullable",
        ),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX nope", "!42704 index \"nope\" for table \"ri\" does not exist"),
        ("ALTER TABLE ri REPLICA IDENTITY foo", "!42601 syntax error at or near \"foo\""),
        ("ALTER TABLE ONLY ri REPLICA IDENTITY FULL", ""),
        (shown, "f"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_de", ""),
        (shown, "i"),
        ("ALTER INDEX ri_de RENAME TO ri_dex", ""),
        ("ALTER TABLE ri RENAME COLUMN d TO dd", ""),
        (index, "ri_dex"),
        ("ALTER TABLE ri ALTER e DROP NOT NULL", "!42P16 column \"e\" is in index used as replica identity"),
        ("DROP INDEX ri_dex", ""),
        (shown, "i"),
        (index, ""),
        ("BEGIN", ""),
        ("ALTER TABLE ri REPLICA IDENTITY NOTHING", ""),
        (shown, "n"),
        ("ROLLBACK", ""),
        (shown, "i"),
        ("ALTER TABLE ri REPLICA IDENTITY USING INDEX ri_pkey", ""),
        (index, "ri_pkey"),
        ("ALTER TABLE ri REPLICA IDENTITY DEFAULT", ""),
        (shown, "d"),
        (index, ""),
    ])
    .await;
}

/// Breaks when the stream does not name an old row as the table's replica
/// identity says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stream_names_an_old_row_by_the_replica_identity() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE ri (a int primary key, b int not null unique, c text)",
        "INSERT INTO ri VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 30, 'z')",
        "SELECT pg_create_logical_replication_slot('gap_ri', 'test_decoding', true)",
    ] {
        assert!(!one(&db, &mut s, sql).await.starts_with('!'), "{sql}");
    }
    let steps = [
        ("DEFAULT", "DELETE FROM ri WHERE a = 1", "DELETE: a[integer]:1"),
        (
            "FULL",
            "UPDATE ri SET c = 'w' WHERE a = 2",
            "UPDATE: old-key: a[integer]:2 b[integer]:20 c[text]:'y' new-tuple: a[integer]:2 b[integer]:20 c[text]:'w'",
        ),
        ("FULL", "DELETE FROM ri WHERE a = 2", "DELETE: a[integer]:2 b[integer]:20 c[text]:'w'"),
        ("USING INDEX ri_b_key", "DELETE FROM ri WHERE a = 3", "DELETE: b[integer]:30"),
    ];
    for (identity, change, told) in steps {
        assert_eq!(one(&db, &mut s, &format!("ALTER TABLE ri REPLICA IDENTITY {identity}")).await, "", "{identity}");
        assert_eq!(one(&db, &mut s, change).await, "", "{change}");
        let changes = one(&db, &mut s, "SELECT data FROM pg_logical_slot_get_changes('gap_ri', NULL, NULL)").await;
        let lines: Vec<&str> = changes.split(" / ").filter_map(|l| l.strip_prefix("table public.ri: ")).collect();
        assert_eq!(lines, [told], "{identity}: {change}");
    }
    one(&db, &mut s, "SELECT pg_drop_replication_slot('gap_ri')").await;
}

/// Breaks when an error about a temporary table's row does not name the table
/// and its schema, at the statement and at the `COMMIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_names_the_temporary_table_it_is_about() {
    let db = db().await;
    let mut s = session(&db);
    let ok = one(&db, &mut s, "CREATE TEMP TABLE tq (a int primary key, b int check (b > 0), c int unique deferrable initially deferred)").await;
    assert_eq!(ok, "");
    assert_eq!(one(&db, &mut s, "INSERT INTO tq VALUES (1, 1, 1)").await, "");
    for (begin, sql, constraint) in [
        ("", "INSERT INTO tq VALUES (1, 1, 2)", "tq_pkey"),
        ("", "INSERT INTO tq VALUES (2, -1, 2)", "tq_b_check"),
        ("INSERT INTO tq VALUES (2, 1, 1)", "COMMIT", "tq_c_key"),
    ] {
        if !begin.is_empty() {
            assert_eq!(one(&db, &mut s, "BEGIN").await, "");
            assert_eq!(one(&db, &mut s, begin).await, "");
        }
        let error = q(&db, &mut s, sql).await.expect_err(sql);
        let field = |k: char| error.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("").to_string();
        assert_eq!((field('s'), field('t'), field('n')), ("pg_temp_3".to_string(), "tq".to_string(), constraint.to_string()), "{sql}");
    }
}

/// Breaks when a text a collation compares by its key is compared with a
/// number, or the refusal names the key's function.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collated_text_is_not_compared_with_a_number() {
    let none = "!42883 operator does not exist: text = integer";
    in_order(&[
        ("CREATE TABLE ci (t text COLLATE rdb_ci, n int)", ""),
        ("INSERT INTO ci VALUES ('5', 5), ('A', 1)", ""),
        ("SELECT n FROM ci WHERE t = 5", none),
        ("SELECT n FROM ci WHERE t IN (1, 2)", none),
        ("SELECT n FROM ci WHERE t LIKE 5", "!42883 operator does not exist: text ~~ integer"),
        ("SELECT n FROM ci WHERE t BETWEEN 1 AND 2", "!42883 operator does not exist: text >= integer"),
        ("SELECT ci.n FROM ci JOIN ci c2 ON ci.t = c2.n", none),
        ("SELECT n FROM ci WHERE t IS DISTINCT FROM 5", none),
        ("UPDATE ci SET n = 1 WHERE t = 5", none),
        ("DELETE FROM ci WHERE t = 5 AND true", none),
        ("SELECT n FROM ci WHERE t = '5'", "5"),
        ("SELECT n FROM ci WHERE t = 'a' AND n = 1", "1"),
        ("SELECT n FROM ci WHERE t LIKE 'a%'", "1"),
        ("SELECT n FROM ci WHERE t = n::text", "5"),
        ("SELECT t || 1 FROM ci WHERE n = 1", "A1"),
        ("SELECT count(*) FROM ci WHERE length(t) = 1", "2"),
    ])
    .await;
}

/// Breaks when a `NOT NULL` is not listed as a constraint, loses the name it
/// was given, or is not renamed and dropped by it. PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_not_null_is_a_constraint_with_a_name() {
    in_order(&[
        ("CREATE TABLE nn (a int PRIMARY KEY, b int NOT NULL, c int CONSTRAINT given NOT NULL, d int, CONSTRAINT dn NOT NULL d)", ""),
        (
            "SELECT conname, conenforced, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'nn'::regclass AND contype = 'n' ORDER BY 1",
            "dn|t|NOT NULL d / given|t|NOT NULL c / nn_a_not_null|t|NOT NULL a / nn_b_not_null|t|NOT NULL b",
        ),
        (
            "SELECT constraint_name, constraint_type FROM information_schema.table_constraints WHERE table_name = 'nn' ORDER BY 1",
            "dn|CHECK / given|CHECK / nn_a_not_null|CHECK / nn_b_not_null|CHECK / nn_pkey|PRIMARY KEY",
        ),
        ("SELECT check_clause FROM information_schema.check_constraints WHERE constraint_name = 'given'", "c IS NOT NULL"),
        ("CREATE TABLE nl (LIKE nn)", ""),
        (
            "SELECT string_agg(conname, ' ' ORDER BY conname) FROM pg_constraint WHERE conrelid = 'nl'::regclass",
            "dn given nn_a_not_null nn_b_not_null",
        ),
        ("ALTER TABLE nn RENAME CONSTRAINT nn_b_not_null TO nb", ""),
        ("ALTER TABLE nn RENAME CONSTRAINT nb TO given", "!42710 constraint \"given\" for relation \"nn\" already exists"),
        ("ALTER TABLE nn RENAME COLUMN b TO bb", ""),
        ("ALTER TABLE nn DROP CONSTRAINT nn_a_not_null", "!42P16 column \"a\" is in a primary key"),
        ("ALTER TABLE nn DROP CONSTRAINT nn_pkey, DROP CONSTRAINT nn_a_not_null", ""),
        ("ALTER TABLE nn DROP CONSTRAINT nb", ""),
        ("INSERT INTO nn VALUES (NULL, NULL, 1, 1)", ""),
        ("DELETE FROM nn", ""),
        ("ALTER TABLE nn ADD CONSTRAINT q NOT NULL bb", ""),
        ("ALTER TABLE nn ADD COLUMN g int DEFAULT 1 CONSTRAINT gn NOT NULL", ""),
        ("ALTER TABLE nn ALTER c DROP NOT NULL", ""),
        ("ALTER TABLE nn ALTER c SET NOT NULL", ""),
        ("ALTER TABLE nn DROP COLUMN d", ""),
        ("SELECT string_agg(conname, ' ' ORDER BY conname) FROM pg_constraint WHERE conrelid = 'nn'::regclass", "gn nn_c_not_null q"),
        ("CREATE TABLE nt (a int CONSTRAINT x NOT NULL, b int CONSTRAINT x NOT NULL)", "!42710 constraint \"x\" for relation \"nt\" already exists"),
        ("CREATE TABLE nu (a int NOT NULL, CONSTRAINT nu_a_not_null CHECK (a > 0))", ""),
        (
            "SELECT string_agg(conname || contype::text, ' ' ORDER BY conname) FROM pg_constraint WHERE conrelid = 'nu'::regclass",
            "nu_a_not_nullc nu_a_not_null1n",
        ),
        ("CREATE DOMAIN nd AS int NOT NULL", ""),
        ("SELECT conname, contype, pg_get_constraintdef(oid) FROM pg_constraint WHERE contypid = 'nd'::regtype", "nd_not_null|n|NOT NULL"),
        ("CREATE TEMP TABLE nm (a int NOT NULL)", ""),
        ("ALTER TABLE nm DROP CONSTRAINT nm_a_not_null", ""),
        ("INSERT INTO nm VALUES (NULL)", ""),
    ])
    .await;
}

/// Breaks when a block's `CREATE TABLE IF NOT EXISTS` leaves its table after a
/// `ROLLBACK` because another session dropped the one that was there while the
/// statement was on its way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_made_after_anothers_drop_goes_with_the_block() {
    use crate::core::mvcc::owner::{OwnerKind, under};
    let db = db().await;
    let (mut s, mut other) = (session(&db), session(&db));
    const CREATE: &str = "CREATE TABLE IF NOT EXISTS late (a int)";
    for commits in [false, true] {
        assert_eq!(one(&db, &mut other, "CREATE TABLE late (a int, b int)").await, "");
        assert_eq!(one(&db, &mut s, "BEGIN").await, "");
        let root = s.state.transaction.as_ref().expect("a block").id;
        // The statement's two steps, with the DROP between them.
        let prepared = under(&db.transactions, root, OwnerKind::Block, db.block_ddl_prepare(root, CREATE)).await;
        assert_eq!(prepared, Ok(true));
        assert_eq!(one(&db, &mut other, "DROP TABLE late").await, "");
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(CREATE).expect("a CREATE TABLE");
        let made = crate::core::rql::executor::execute_in_txn(purpose, db.clone(), root).await;
        assert_ne!(made.first(), Some(&3), "{}", String::from_utf8_lossy(&made));
        assert!(db.has_table("late"));
        assert_eq!(one(&db, &mut s, if commits { "COMMIT" } else { "ROLLBACK" }).await, "");
        assert_eq!(db.has_table("late"), commits);
    }
}

/// Breaks when the columns of a `*` are not counted where a branch of a set
/// operation has no rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_without_rows_is_counted_in_a_set_operation() {
    let refused = |op: &str| format!("!42601 each {op} query must have the same number of columns");
    let (union, except, intersect) = (refused("UNION"), refused("EXCEPT"), refused("INTERSECT"));
    in_order(&[
        ("CREATE TABLE sa (a int, b int)", ""),
        ("CREATE TABLE sb (a int, b text, c int)", ""),
        ("CREATE VIEW sv AS SELECT * FROM sa", ""),
        ("SELECT * FROM sa UNION SELECT * FROM sb", &union),
        ("SELECT * FROM sa UNION ALL SELECT a FROM sb", &union),
        ("SELECT sa.* FROM sa UNION ALL SELECT 1", &union),
        ("SELECT *, 1 FROM sa UNION ALL SELECT a, b FROM sa", &union),
        ("SELECT a FROM sa EXCEPT SELECT * FROM sa", &except),
        ("SELECT a FROM sa INTERSECT (SELECT * FROM sa)", &intersect),
        ("SELECT * FROM (SELECT * FROM sa UNION SELECT 1) x", &union),
        ("WITH w AS (SELECT * FROM sa UNION SELECT 1) SELECT * FROM w", &union),
        ("SELECT * FROM sv UNION SELECT 1", &union),
        ("SELECT * FROM sa JOIN sb ON true UNION SELECT 1", &union),
        ("INSERT INTO sa SELECT * FROM sa UNION SELECT 1", &union),
        ("VALUES (1, 2) UNION SELECT * FROM sb", &union),
        ("SELECT * FROM sa UNION SELECT 1, 2", "1|2"),
        ("SELECT sb.*, sa.a FROM sa, sb UNION ALL SELECT 1, '2', 3, 4", "1|2|3|4"),
        ("SELECT * FROM sa JOIN sb USING (a) UNION SELECT 1, 2, '3', 4", "1|2|3|4"),
    ])
    .await;
}

/// Breaks when a `RANGE` frame's offset with a fraction, or over a time or an
/// interval, is refused, or reaches other rows than PostgreSQL's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_frame_takes_the_offsets_of_its_key() {
    let of = |key: &str, frame: &str| format!("SELECT string_agg(c::text, ' ' ORDER BY id) FROM (SELECT id, count(*) OVER (ORDER BY {key} {frame}) AS c FROM fr) q");
    let refused = |key: &str, by: &str| {
        format!("!0A000 RANGE with offset PRECEDING/FOLLOWING is not supported for column type {key} and offset type {by}")
    };
    let invalid = "!22013 invalid preceding or following size in window function".to_string();
    let same = |s: &str| s.to_string();
    let mut steps = vec![
        (same("CREATE TABLE fr (id int, v numeric, f float8, d date, tt time, iv interval)"), String::new()),
        (
            same(
                "INSERT INTO fr VALUES (1, 1.5, 1.5, '2026-01-01', '10:00', '1 day'), (2, 2.5, 2.25, '2026-01-02', '11:00', '2 day'), \
                 (3, 3.75, 4, '2026-01-05', '14:00', '5 day'), (4, 4, 4.5, '2026-01-06', '15:30', '6 day')",
            ),
            String::new(),
        ),
    ];
    for (key, frame, expected) in [
        ("v", "RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW", same("1 2 2 3")),
        ("v", "RANGE BETWEEN 0.5 PRECEDING AND 0.5 FOLLOWING", same("1 1 2 2")),
        ("v DESC", "RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW", same("2 3 2 1")),
        ("v", "RANGE BETWEEN 1 + 0.5 PRECEDING AND CURRENT ROW", same("1 2 2 3")),
        ("v", "RANGE BETWEEN 1.5::numeric PRECEDING AND CURRENT ROW", same("1 2 2 3")),
        ("v", "ROWS BETWEEN 1.5 PRECEDING AND CURRENT ROW", same("1 2 3 3")),
        ("v", "GROUPS BETWEEN 1.5 PRECEDING AND CURRENT ROW", same("1 2 3 3")),
        ("f", "RANGE BETWEEN 1 PRECEDING AND 0.75 FOLLOWING", same("2 2 2 2")),
        ("f", "RANGE BETWEEN '1.5' PRECEDING AND CURRENT ROW", same("1 2 1 2")),
        ("tt", "RANGE BETWEEN interval '1 hour' PRECEDING AND CURRENT ROW", same("1 2 1 1")),
        ("iv", "RANGE BETWEEN interval '1 day' PRECEDING AND CURRENT ROW", same("1 2 1 2")),
        ("v", "RANGE BETWEEN -1.5 PRECEDING AND CURRENT ROW", invalid),
        ("v", "RANGE BETWEEN NULL PRECEDING AND CURRENT ROW", same("!22004 frame starting offset must not be null")),
        ("id", "RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW", refused("integer", "numeric")),
        ("v", "RANGE BETWEEN 1.5::float8 PRECEDING AND CURRENT ROW", refused("numeric", "double precision")),
        ("d", "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW", refused("date", "integer")),
    ] {
        steps.push((of(key, frame), expected));
    }
    in_order(&steps.iter().map(|(sql, expected)| (sql.as_str(), expected.as_str())).collect::<Vec<_>>()).await;
}

/// Breaks when a bound of a `tsrange` is no `timestamp` to an operator, or is
/// shown as a `timestamptz`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bounds_of_a_tsrange_are_timestamps() {
    in_order(&[
        ("CREATE TABLE rr (id int, r tsrange)", ""),
        ("INSERT INTO rr VALUES (1, '[2026-01-01,2026-01-02 06:00)'), (2, 'empty')", ""),
        ("SELECT id, upper(r) - lower(r) FROM rr ORDER BY 1", "1|1 day 06:00:00 / 2|NULL"),
        ("SELECT upper(r) + interval '1 day' FROM rr WHERE id = 1", "2026-01-03 06:00:00"),
        ("SELECT upper(r) - '2026-01-01'::timestamp FROM rr WHERE id = 1", "1 day 06:00:00"),
        ("SELECT id FROM rr WHERE upper(r) - lower(r) > interval '1 day'", "1"),
        ("SELECT id FROM rr WHERE upper(r) > '2026-01-02'", "1"),
        ("SELECT sum(upper(r) - lower(r)) FROM rr", "1 day 06:00:00"),
        ("SELECT extract(epoch FROM upper(r) - lower(r)) FROM rr WHERE id = 1", "108000.000000"),
        ("SELECT date_trunc('day', upper(r)), pg_typeof(upper(r)) FROM rr WHERE id = 1", "2026-01-02 00:00:00|timestamp without time zone"),
        ("SELECT upper(tsrange('2026-01-01', '2026-01-03')) - lower(tsrange('2026-01-01', '2026-01-03'))", "2 days"),
        ("SELECT id FROM rr ORDER BY upper(r) - lower(r) NULLS FIRST", "2 / 1"),
        ("SET TIME ZONE 'America/New_York'", ""),
        ("SELECT upper(r), upper(r)::timestamptz FROM rr WHERE id = 1", "2026-01-02 06:00:00|2026-01-02 06:00:00-05"),
        ("UPDATE rr SET r = tsrange(lower(r), upper(r) + interval '1 day') WHERE id = 1", ""),
        ("SELECT upper(r) FROM rr WHERE id = 1", "2026-01-03 06:00:00"),
    ])
    .await;
}

/// Breaks when a `to_reg…` of an oid is NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_to_reg_of_a_number_is_what_has_the_oid() {
    in_order(&[
        ("SELECT to_regclass('1259'), to_regproc('1299'), to_regprocedure('1299'), to_regtype('23')", "pg_class|now|now()|integer"),
        ("SELECT to_regclass('999999'), to_regproc('88888888'), to_regprocedure('88888888')", "999999|88888888|88888888"),
        ("SELECT to_regclass('-'), to_regproc('-'), to_regprocedure('-'), to_regtype('-')", "-|-|-|-"),
        ("SELECT to_regclass('1259')::oid, to_regclass('-')::oid, to_regproc('1299')::oid, to_regprocedure('-')::oid", "1259|0|1299|0"),
        ("SELECT to_regclass('99999999999'), to_regproc('99999999999')", "NULL|NULL"),
        ("SELECT pg_blocking_pids(NULL), pg_blocking_pids(0)", "NULL|{}"),
        ("SELECT pg_safe_snapshot_blocking_pids(NULL), pg_safe_snapshot_blocking_pids(0)", "NULL|{}"),
    ])
    .await;
}

/// Breaks when `SEARCH` or `CYCLE` of a recursive `WITH` is refused, orders
/// the rows another way or goes round a cycle for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recursive_with_is_searched_and_stops_at_a_cycle() {
    let edges = "(SELECT f, t FROM ge WHERE f = 1 UNION ALL SELECT c.f, c.t FROM ge c, s WHERE c.f = s.t)";
    let on = |clause: &str, query: &str| format!("WITH RECURSIVE s AS {edges} {clause} {query}");
    let tree = |clause: &str| {
        format!(
            "WITH RECURSIVE t(id, name) AS (SELECT id, name FROM gt WHERE link IS NULL UNION ALL SELECT gt.id, gt.name FROM gt JOIN t ON gt.link = t.id) \
             {clause} SELECT id, o FROM t ORDER BY o"
        )
    };
    let refused = |clause: &str| on(clause, "SELECT * FROM s");
    let steps: Vec<(String, &str)> = vec![
        ("CREATE TABLE gt (id int, link int, name text)".into(), ""),
        ("INSERT INTO gt VALUES (1, NULL, 'a'), (2, 1, 'b'), (3, 1, 'c'), (4, 2, 'd'), (5, 3, 'e')".into(), ""),
        ("CREATE TABLE ge (f int, t int)".into(), ""),
        ("INSERT INTO ge VALUES (1, 2), (2, 3), (3, 1), (1, 4)".into(), ""),
        (tree("SEARCH DEPTH FIRST BY id SET o"), "1|{(1)} / 2|{(1),(2)} / 4|{(1),(2),(4)} / 3|{(1),(3)} / 5|{(1),(3),(5)}"),
        (tree("SEARCH BREADTH FIRST BY id SET o"), "1|(0,1) / 2|(1,2) / 3|(1,3) / 4|(2,4) / 5|(2,5)"),
        (
            on("CYCLE f, t SET ic USING p", "SELECT * FROM s ORDER BY p"),
            "1|2|f|{\"(1,2)\"} / 2|3|f|{\"(1,2)\",\"(2,3)\"} / 3|1|f|{\"(1,2)\",\"(2,3)\",\"(3,1)\"} / \
             1|2|t|{\"(1,2)\",\"(2,3)\",\"(3,1)\",\"(1,2)\"} / 1|4|f|{\"(1,2)\",\"(2,3)\",\"(3,1)\",\"(1,4)\"} / 1|4|f|{\"(1,4)\"}",
        ),
        (
            on("CYCLE f SET ic TO 'Y' DEFAULT 'N' USING p", "SELECT f, t, ic FROM s ORDER BY p, t"),
            "1|2|N / 1|4|N / 2|3|N / 3|1|N / 1|2|Y / 1|4|Y",
        ),
        (
            on("SEARCH BREADTH FIRST BY f, t SET o CYCLE f, t SET ic USING p", "SELECT f, t, ic, o FROM s ORDER BY o"),
            "1|2|f|(0,1,2) / 1|4|f|(0,1,4) / 2|3|f|(1,2,3) / 3|1|f|(2,3,1) / 1|2|t|(3,1,2) / 1|4|f|(3,1,4)",
        ),
        (on("CYCLE f, t SET ic USING p", "SELECT count(*) FROM s WHERE NOT ic"), "5"),
        ("WITH RECURSIVE s AS (SELECT 1 AS a UNION ALL SELECT * FROM s) CYCLE a SET ic USING p SELECT * FROM s".into(), "1|f|{(1)} / 1|t|{(1),(1)}"),
        (
            "WITH RECURSIVE s AS (VALUES (1, 2) UNION ALL SELECT c.f, c.t FROM ge c, s WHERE c.f = s.column2) CYCLE column1 SET ic USING p \
             SELECT column1, column2, ic FROM s ORDER BY p, 2"
                .into(),
            "1|2|f / 2|3|f / 3|1|f / 1|2|t / 1|4|t",
        ),
        (
            "SELECT * FROM (WITH RECURSIVE s AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM s WHERE a < 3) SEARCH BREADTH FIRST BY a SET o \
             SELECT a FROM s ORDER BY o DESC) q"
                .into(),
            "3 / 2 / 1",
        ),
        (format!("CREATE VIEW gv AS {}", on("CYCLE f, t SET ic USING p", "SELECT f, t, ic FROM s")), ""),
        ("SELECT * FROM gv ORDER BY 1, 2, 3".into(), "1|2|f / 1|2|t / 1|4|f / 1|4|f / 2|3|f / 3|1|f"),
        (
            "WITH RECURSIVE s AS (SELECT f, t FROM ge) SEARCH BREADTH FIRST BY f SET o SELECT * FROM s".into(),
            "!42601 WITH query is not recursive",
        ),
        (refused("SEARCH BREADTH FIRST BY zz SET o"), "!42601 search column \"zz\" not in WITH query column list"),
        (refused("SEARCH BREADTH FIRST BY f, f SET o"), "!42701 search column \"f\" specified more than once"),
        (refused("CYCLE f SET f USING p"), "!42601 cycle mark column name \"f\" already used in WITH query column list"),
        (refused("CYCLE f SET o USING o"), "!42601 cycle mark column name and cycle path column name are the same"),
        (
            "WITH RECURSIVE s AS (SELECT f, t FROM ge UNION ALL SELECT * FROM (SELECT c.f, c.t FROM ge c JOIN s ON c.f = s.t) q) \
             CYCLE f SET o USING p SELECT * FROM s"
                .into(),
            "!0A000 with a SEARCH or CYCLE clause, the recursive reference to WITH query \"s\" must be at the top level of its right-hand SELECT",
        ),
    ];
    in_order(&steps.iter().map(|(sql, expected)| (sql.as_str(), *expected)).collect::<Vec<_>>()).await;
}

/// Breaks when `[NOT] ENFORCED` of a constraint that takes none is taken, or
/// is refused in other words than PostgreSQL's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_is_neither_enforced_nor_not_enforced() {
    in_order(&[
        ("CREATE TABLE ne (a int UNIQUE NOT ENFORCED)", "!42601 misplaced NOT ENFORCED clause"),
        ("CREATE TABLE ne (a int PRIMARY KEY NOT ENFORCED)", "!42601 misplaced NOT ENFORCED clause"),
        ("CREATE TABLE ne (a int UNIQUE ENFORCED)", "!42601 misplaced ENFORCED clause"),
        ("CREATE TABLE ne (a int NOT NULL ENFORCED)", "!42601 misplaced ENFORCED clause"),
        ("CREATE TABLE ne (a int, UNIQUE (a) NOT ENFORCED)", "!0A000 UNIQUE constraints cannot be marked NOT ENFORCED"),
        ("CREATE TABLE ne (a int, UNIQUE (a) ENFORCED)", "!0A000 UNIQUE constraints cannot be marked ENFORCED"),
        ("CREATE TABLE ne (a int, CONSTRAINT k PRIMARY KEY (a) NOT ENFORCED)", "!0A000 PRIMARY KEY constraints cannot be marked NOT ENFORCED"),
        ("CREATE TABLE ne (a int, NOT NULL a NOT ENFORCED)", "!0A000 NOT NULL constraints cannot be marked NOT ENFORCED"),
        ("CREATE TABLE nc (a int, CHECK (a > 0) NOT ENFORCED)", ""),
        ("INSERT INTO nc VALUES (-1) RETURNING a", "-1"),
        ("ALTER TABLE nc ALTER CONSTRAINT nc_a_check ENFORCED", "!42809 cannot alter enforceability of constraint \"nc_a_check\" of relation \"nc\""),
        // A `CHECK` takes it, and is then not asked of a row.
        ("CREATE TABLE ne (a int, CHECK (a > 0) NOT ENFORCED)", ""),
        ("INSERT INTO ne VALUES (-1) RETURNING a", "-1"),
        ("DROP TABLE ne", ""),
        ("CREATE TABLE ne (enforced boolean UNIQUE, a int CONSTRAINT c CHECK (a > 0) ENFORCED, UNIQUE (a, enforced))", ""),
        ("ALTER TABLE ne ADD UNIQUE (a) NOT ENFORCED", "!0A000 UNIQUE constraints cannot be marked NOT ENFORCED"),
        ("ALTER TABLE ne ALTER CONSTRAINT c NOT ENFORCED", "!42809 cannot alter enforceability of constraint \"c\" of relation \"ne\""),
        (
            "ALTER TABLE ne ALTER CONSTRAINT ne_enforced_key NOT ENFORCED",
            "!42809 cannot alter enforceability of constraint \"ne_enforced_key\" of relation \"ne\"",
        ),
        ("ALTER TABLE ne ALTER CONSTRAINT ne_enforced_key DEFERRABLE", "!42809 constraint \"ne_enforced_key\" of relation \"ne\" is not a foreign key constraint"),
        ("ALTER TABLE ne ALTER CONSTRAINT nosuch NOT ENFORCED", "!42704 constraint \"nosuch\" of relation \"ne\" does not exist"),
    ])
    .await;
}

/// Breaks when an option of an identity column's sequence is refused, starts
/// the column's numbers again, or is left when the identity goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_columns_sequence_takes_every_option() {
    let options = "SELECT identity_generation, identity_start, identity_increment, identity_maximum, identity_minimum, identity_cycle \
                   FROM information_schema.columns WHERE table_name = 'iq' AND column_name = 'id'";
    in_order(&[
        ("CREATE TABLE iq (id int GENERATED ALWAYS AS IDENTITY, v int)", ""),
        ("INSERT INTO iq (v) VALUES (1), (2)", ""),
        ("ALTER TABLE iq ALTER COLUMN id SET INCREMENT 5", ""),
        ("INSERT INTO iq (v) VALUES (3) RETURNING id", "7"),
        ("ALTER TABLE iq ALTER COLUMN id SET INCREMENT BY 2 SET START WITH 100 SET CACHE 1", ""),
        ("INSERT INTO iq (v) VALUES (4) RETURNING id", "9"),
        ("ALTER TABLE iq ALTER COLUMN id SET MAXVALUE 1000 SET MINVALUE 1 SET CYCLE", ""),
        ("ALTER TABLE iq ALTER COLUMN id SET NO CYCLE", ""),
        ("ALTER TABLE iq ALTER COLUMN id SET GENERATED BY DEFAULT SET INCREMENT 3 RESTART WITH 50", ""),
        ("INSERT INTO iq (v) VALUES (5) RETURNING id", "50"),
        ("ALTER TABLE iq ALTER id RESTART", ""),
        ("INSERT INTO iq (v) VALUES (6) RETURNING id", "100"),
        (options, "BY DEFAULT|100|3|1000|1|NO"),
        ("ALTER TABLE iq ALTER COLUMN v SET INCREMENT 5", "!55000 column \"v\" of relation \"iq\" is not an identity column"),
        ("ALTER TABLE iq ALTER COLUMN id SET INCREMENT 0", "!22023 INCREMENT must not be zero"),
        ("ALTER TABLE iq ALTER COLUMN id SET MAXVALUE 5 SET MINVALUE 10", "!22023 MINVALUE (10) must be less than MAXVALUE (5)"),
        ("ALTER TABLE iq ALTER COLUMN id SET INCREMENT 5 SET INCREMENT 6", "!42601 conflicting or redundant options"),
        ("ALTER TABLE iq ALTER COLUMN id SET OWNED BY NONE", "!42601 sequence option \"owned_by\" not supported here"),
        ("ALTER TABLE iq ALTER COLUMN id SET INCREMENT 7, ALTER v SET DEFAULT 3", ""),
        ("INSERT INTO iq DEFAULT VALUES RETURNING id, v", "107|3"),
        ("ALTER TABLE iq ALTER COLUMN id DROP IDENTITY", ""),
        ("SELECT to_regclass('iq_id_seq')", "NULL"),
        ("ALTER TABLE iq ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (START WITH 500 INCREMENT BY 10)", ""),
        ("INSERT INTO iq (v) VALUES (1), (2) RETURNING id", "500 / 510"),
        ("DROP TABLE iq", ""),
        ("CREATE TABLE iq (id bigint GENERATED ALWAYS AS IDENTITY (START WITH 100 INCREMENT BY -10 MINVALUE -50 MAXVALUE 100), v int)", ""),
        ("INSERT INTO iq (v) VALUES (1), (2) RETURNING id", "100 / 90"),
        ("TRUNCATE iq RESTART IDENTITY", ""),
        ("INSERT INTO iq (v) VALUES (1) RETURNING id", "100"),
        ("DROP TABLE iq", ""),
        ("SELECT to_regclass('iq_id_seq')", "NULL"),
        // A `SERIAL` column's, and one whose change is taken back.
        ("CREATE TABLE sq (id serial, v int)", ""),
        ("INSERT INTO sq (v) VALUES (1)", ""),
        ("BEGIN", ""),
        ("ALTER SEQUENCE sq_id_seq INCREMENT 10", ""),
        ("INSERT INTO sq (v) VALUES (2) RETURNING id", "11"),
        ("ROLLBACK", ""),
        ("INSERT INTO sq (v) VALUES (2) RETURNING id", "2"),
    ])
    .await;
}

/// Breaks when a renamed column of a materialized view is left under its old
/// name in the view's rows, its REFRESH or a view that reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_materialized_views_column_is_renamed() {
    in_order(&[
        ("CREATE TABLE mr (a int, b int)", ""),
        ("INSERT INTO mr VALUES (1, 2)", ""),
        ("CREATE MATERIALIZED VIEW mrv AS SELECT a, b FROM mr", ""),
        ("ALTER MATERIALIZED VIEW mrv RENAME COLUMN b TO c", ""),
        ("SELECT c FROM mrv", "2"),
        ("INSERT INTO mr VALUES (3, 4)", ""),
        ("REFRESH MATERIALIZED VIEW mrv", ""),
        ("SELECT a, c FROM mrv ORDER BY 1", "1|2 / 3|4"),
        ("CREATE VIEW mrr AS SELECT c FROM mrv", ""),
        ("ALTER MATERIALIZED VIEW mrv RENAME c TO e", ""),
        ("SELECT c FROM mrr ORDER BY 1", "2 / 4"),
        ("ALTER MATERIALIZED VIEW mrv RENAME COLUMN zz TO d", "!42703 column \"zz\" does not exist"),
        ("ALTER MATERIALIZED VIEW mrv RENAME COLUMN a TO e", "!42701 column \"e\" of relation \"mrv\" already exists"),
        ("ALTER MATERIALIZED VIEW IF EXISTS mrn RENAME a TO b", ""),
        ("ALTER MATERIALIZED VIEW mrn RENAME a TO b", "!42P01 relation \"mrn\" does not exist"),
        ("ALTER MATERIALIZED VIEW mrr RENAME c TO b", "!42809 \"mrr\" is not a materialized view"),
        ("ALTER VIEW mrv RENAME COLUMN e TO f", ""),
        ("ALTER TABLE mrv RENAME COLUMN f TO g", ""),
        ("SELECT a, g FROM mrv ORDER BY 1", "1|2 / 3|4"),
        ("BEGIN", ""),
        ("ALTER MATERIALIZED VIEW mrv RENAME g TO h", ""),
        ("ROLLBACK", ""),
        ("REFRESH MATERIALIZED VIEW mrv", ""),
        ("SELECT a, g FROM mrv ORDER BY 1", "1|2 / 3|4"),
    ])
    .await;
}

/// Breaks when the refusal of a name already taken does not say which one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_that_exists_is_named() {
    in_order(&[
        ("CREATE TABLE te (a int)", ""),
        ("CREATE TABLE te (a int)", "!42P07 relation \"te\" already exists"),
        ("CREATE TABLE te AS SELECT 1 AS a", "!42P07 relation \"te\" already exists"),
        ("CREATE TEMP TABLE tt (a int)", ""),
        ("CREATE TEMP TABLE tt (a int)", "!42P07 relation \"tt\" already exists"),
        ("CREATE TABLE tp (a int) PARTITION BY HASH (a) PARTITIONS 2", ""),
        ("CREATE TABLE tp (a int) PARTITION BY HASH (a) PARTITIONS 2", "!42P07 relation \"tp\" already exists"),
    ])
    .await;
}

/// Breaks when an aggregate or a window function where none may stand is told
/// as an unknown column or an unsupported function.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_misplaced_aggregate_is_told_by_its_clause() {
    in_order(&[
        ("CREATE TABLE ma (a int, b int)", ""),
        ("INSERT INTO ma VALUES (1, 2)", ""),
        ("SELECT a FROM ma WHERE count(*) > 1", "!42803 aggregate functions are not allowed in WHERE"),
        ("SELECT a FROM ma WHERE a = (SELECT b FROM ma g WHERE sum(g.b) > 1)", "!42803 aggregate functions are not allowed in WHERE"),
        ("WITH q AS (SELECT b FROM ma WHERE sum(b) > 1) SELECT * FROM q", "!42803 aggregate functions are not allowed in WHERE"),
        ("DELETE FROM ma WHERE max(a) = 1", "!42803 aggregate functions are not allowed in WHERE"),
        ("UPDATE ma SET a = max(a)", "!42803 aggregate functions are not allowed in UPDATE"),
        ("SELECT x.a FROM ma x JOIN ma y ON count(*) = 1", "!42803 aggregate functions are not allowed in JOIN conditions"),
        ("SELECT a FROM ma GROUP BY count(*)", "!42803 aggregate functions are not allowed in GROUP BY"),
        ("SELECT sum(count(*)) FROM ma", "!42803 aggregate function calls cannot be nested"),
        ("SELECT a FROM ma WHERE row_number() OVER () = 1", "!42P20 window functions are not allowed in WHERE"),
        ("SELECT a FROM ma WHERE sum(nosuch) > 1", "!42703 column \"nosuch\" does not exist"),
    ])
    .await;
}

/// Breaks when a text that is no document is refused in the reader's words.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_that_is_no_document_is_refused_as_postgresql_does() {
    in_order(&[
        ("CREATE TABLE jb (j jsonb, t json)", ""),
        ("INSERT INTO jb VALUES ('{\"a\":1}', '[1]')", ""),
        ("SELECT '{\"a\":1,}'::jsonb", "!22P02 invalid input syntax for type json"),
        ("SELECT 'x y'::json", "!22P02 invalid input syntax for type json"),
        ("INSERT INTO jb VALUES ('{bad', '1')", "!22P02 invalid input syntax for type json"),
        ("SELECT 1 FROM jb WHERE j @> '{x'", "!22P02 invalid input syntax for type json"),
        ("SELECT ('{' || 'a')::jsonb", "!22P02 invalid input syntax for type json"),
    ])
    .await;
}

/// The CONTEXT `sql` fails with, `-` for none.
async fn context(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match q(db, s, sql).await {
        Ok(rows) => format!("no error: {rows:?}"),
        Err(error) => error.split('\0').find_map(|f| f.strip_prefix('W')).unwrap_or("-").to_string(),
    }
}

/// Breaks when an error in PL/pgSQL does not tell its function, line and
/// statement, or keeps the place of one that was handled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_error_tells_where_in_plpgsql_it_was_raised() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE ii (a int PRIMARY KEY)",
        "INSERT INTO ii VALUES (1)",
        "CREATE FUNCTION g1() RETURNS int LANGUAGE plpgsql AS $$\nDECLARE x int; r record;\nBEGIN\n  /* a\n     b */\n  \
         FOR r IN SELECT 1/(a-1) AS z FROM ii LOOP\n    NULL;\n  END LOOP;\n  RETURN 1;\nEND $$",
        "CREATE FUNCTION g2() RETURNS SETOF int LANGUAGE plpgsql AS $$\nBEGIN\n  RETURN QUERY SELECT 1/(a-1) FROM ii;\nEND $$",
        "CREATE PROCEDURE g3(n int, t text) LANGUAGE plpgsql AS $$\nBEGIN\n  RAISE EXCEPTION 'p';\nEND $$",
        "CREATE FUNCTION g6(n int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN PERFORM a FROM ii; END $$",
        "CREATE FUNCTION g7() RETURNS text LANGUAGE plpgsql AS $$ DECLARE c text; BEGIN\n CALL g3(1, 'a'); RETURN 1;\n\
         EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS c = PG_EXCEPTION_CONTEXT; RETURN c; END $$",
        "CREATE TABLE tg (a int)",
        "CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN\n RAISE EXCEPTION 'no %', NEW.a; END $$",
        "CREATE TRIGGER tg1 BEFORE INSERT ON tg FOR EACH ROW EXECUTE FUNCTION tf()",
    ] {
        said(q(&db, &mut s, sql).await);
    }
    let block = "PL/pgSQL function inline_code_block line";
    for (sql, told) in [
        ("SELECT g1()", "PL/pgSQL function g1() line 6 at FOR over SELECT rows".to_string()),
        ("SELECT * FROM g2()", "SQL statement \"SELECT 1/(a-1) FROM ii\"\nPL/pgSQL function g2() line 3 at RETURN QUERY".to_string()),
        ("CALL g3(1, 'a')", "PL/pgSQL function g3(integer,text) line 3 at RAISE".to_string()),
        ("SELECT g6(1)", "PL/pgSQL function g6(integer)".to_string()),
        ("INSERT INTO tg VALUES (1)", "PL/pgSQL function tf() line 2 at RAISE".to_string()),
        (
            "DO $$ BEGIN\n CALL g3(1, 'a'); END $$",
            format!("PL/pgSQL function g3(integer,text) line 3 at RAISE\nSQL statement \"CALL g3(1, 'a')\"\n{block} 2 at CALL"),
        ),
        ("DO $$ BEGIN\n EXECUTE 'INSERT INTO ii VALUES (1)'; END $$", format!("SQL statement \"INSERT INTO ii VALUES (1)\"\n{block} 2 at EXECUTE")),
        (
            "DO $$ DECLARE x int; BEGIN\n EXECUTE 'SELECT 1/(a-1) FROM ii' INTO x; END $$",
            format!("SQL statement \"SELECT 1/(a-1) FROM ii\"\n{block} 2 at EXECUTE"),
        ),
        ("DO $$ DECLARE x int; BEGIN\n <<l>>\n FOR i IN 1..3 LOOP\n  x := 1/(i-2);\n END LOOP; END $$", format!("{block} 4 at assignment")),
        ("DO $$ DECLARE x int := 0; BEGIN\n CASE x WHEN 1 THEN NULL; END CASE; END $$", format!("{block} 2 at CASE")),
        ("DO $$ BEGIN\n PERFORM a FROM ii WHERE nosuch = 1; END $$", format!("{block} 2 at PERFORM")),
        (
            "DO $$ BEGIN\n BEGIN\n  RAISE EXCEPTION 'a';\n EXCEPTION WHEN OTHERS THEN\n  RAISE EXCEPTION 'b';\n END; END $$",
            format!("{block} 5 at RAISE"),
        ),
        ("DO $$ BEGIN\n BEGIN\n  RAISE EXCEPTION 'a';\n EXCEPTION WHEN OTHERS THEN\n  RAISE;\n END; END $$", format!("{block} 3 at RAISE")),
        ("SELECT 1/0", "-".to_string()),
        ("SELECT '{a'::json", "JSON data, line 1: {a".to_string()),
    ] {
        assert_eq!(context(&db, &mut s, sql).await, told, "{sql}");
    }
    let taken = "PL/pgSQL function g3(integer,text) line 3 at RAISE\nSQL statement \"CALL g3(1, 'a')\"\nPL/pgSQL function g7() line 2 at CALL";
    assert_eq!(one(&db, &mut s, "SELECT g7()").await, taken);
    assert_eq!(one(&db, &mut s, "SELECT g6(1)").await, "!2F005 control reached end of function without RETURN");
}

/// Breaks when a read-only transaction refuses a value of a temporary
/// sequence, which PostgreSQL gives, or gives one of a permanent sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_only_transaction_advances_a_temporary_sequence_alone() {
    let no = |f: &str| format!("!25006 cannot execute {f}() in a read-only transaction");
    let (nextval, setval) = (no("nextval"), no("setval"));
    let (nextval, setval) = (nextval.as_str(), setval.as_str());
    in_order(&[
        ("CREATE SEQUENCE kept", ""),
        ("CREATE TEMP SEQUENCE own", ""),
        ("CREATE TEMP TABLE tt (id serial, v int)", ""),
        ("BEGIN READ ONLY", ""),
        ("SELECT nextval('own')", "1"),
        ("SELECT nextval('pg_temp.own')", "2"),
        ("SELECT setval('own', 10)", "10"),
        ("SELECT CASE WHEN true THEN nextval('own') END", "11"),
        ("SELECT currval('own')", "11"),
        ("SELECT nextval('tt_id_seq')", "1"),
        ("SELECT nextval('kept')", nextval),
        ("ROLLBACK", ""),
        ("BEGIN", ""),
        ("SET TRANSACTION READ ONLY", ""),
        ("SELECT nextval('own')", "12"),
        // One of the two is permanent.
        ("SELECT nextval('own'), nextval('kept')", nextval),
        ("ROLLBACK", ""),
        ("SET default_transaction_read_only = on", ""),
        ("SELECT setval('own', 20, false)", "20"),
        ("SELECT nextval('own')", "20"),
        ("SELECT setval('kept', 5)", setval),
        ("SELECT CASE WHEN true THEN nextval('kept') END", nextval),
        ("SET default_transaction_read_only = off", ""),
        ("SELECT nextval('kept')", "1"),
        ("DROP SEQUENCE own", ""),
        // The name is the permanent one's again, and so is the rule.
        ("CREATE SEQUENCE own", ""),
        ("BEGIN READ ONLY", ""),
        ("SELECT nextval('own')", nextval),
        ("ROLLBACK", ""),
    ])
    .await;
}

/// Breaks when a change of the session's own sequences is taken for one of
/// the shard's schema, or one of a permanent sequence for the session's.
#[cfg(feature = "sharding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_the_sessions_own_sequences_is_told_from_the_others() {
    let db = db().await;
    let mut s = session(&db);
    for sql in ["CREATE SEQUENCE kept", "CREATE TEMP SEQUENCE own", "CREATE TEMP SEQUENCE own2", "CREATE TEMP TABLE tt (id serial)"] {
        assert_eq!(one(&db, &mut s, sql).await, "", "{sql}");
    }
    let own = |sql: &str| temp_sequences::changes_own_alone(&db, s.state.temp_session, &s.state.temp_tables, sql);
    for sql in [
        "ALTER SEQUENCE own RESTART",
        "DROP SEQUENCE IF EXISTS own, own2 CASCADE",
        "drop sequence pg_temp.anything",
        "ALTER SEQUENCE tt_id_seq RESTART WITH 5",
    ] {
        assert!(own(sql), "{sql}");
    }
    for sql in ["ALTER SEQUENCE kept RESTART", "DROP SEQUENCE own, kept", "DROP SEQUENCE public.own", "DROP TABLE own", "CREATE SEQUENCE own"] {
        assert!(!own(sql), "{sql}");
    }
}

/// What each statement of `steps` answers, "; " between them and those that
/// answer nothing left out; `?` stands for `next`, the others follow `alter`.
async fn altered(db: &Arc<Database>, s: &mut Session, steps: &str, next: &str, alter: &str) -> String {
    let mut said = Vec::new();
    for step in steps.split("; ") {
        let sql = match step {
            "?" => next.to_string(),
            step if step.starts_with("SELECT") => step.to_string(),
            step => format!("{alter} {step}"),
        };
        said.push(one(db, s, &sql).await);
    }
    said.retain(|answer| !answer.is_empty());
    said.join("; ")
}

/// Every order of the options of `ALTER SEQUENCE`, after three values. The
/// answers are PostgreSQL 18's.
///
/// Mutations: `apply` that takes a type's bounds in place of every other, that
/// checks no `RESTART` value it was not asked for, or that counts a step from
/// a value still to be given.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sequences_options_come_in_any_order() {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (made, steps, expected) in [
        ("", "INCREMENT 2; RESTART 7; ?", "7 / 9"),
        ("", "RESTART 7; INCREMENT 2; ?", "7 / 9"),
        ("", "INCREMENT 2 RESTART WITH 7; ?", "7 / 9"),
        ("", "RESTART 7 INCREMENT 2; ?", "7 / 9"),
        ("", "START 20; RESTART; ?", "20 / 21"),
        ("", "RESTART; START 20; ?", "1 / 2"),
        ("", "START 20 RESTART; ?", "20 / 21"),
        ("", "START 20; INCREMENT 5; ?", "8 / 13"),
        ("", "INCREMENT -1; ?", "2 / 1"),
        ("", "INCREMENT -1; RESTART 10; ?", "10 / 9"),
        ("", "RESTART 10; INCREMENT -3 MINVALUE -5; ?", "10 / 7"),
        ("", "INCREMENT -1 MAXVALUE 100 RESTART 100; ?", "100 / 99"),
        ("", "MAXVALUE 4 CYCLE; ?", "4 / 1"),
        ("", "MAXVALUE 4; RESTART 4; ?", "!2200H nextval: reached maximum value of sequence \"s\" (4)"),
        ("", "MINVALUE 3; RESTART; ?", "!22023 START value (1) cannot be less than MINVALUE (3); 1 / 2"),
        ("", "MINVALUE 3 START 3 RESTART; ?", "3 / 4"),
        ("", "MINVALUE 5; ?", "!22023 START value (1) cannot be less than MINVALUE (5); 4 / 5"),
        ("", "MAXVALUE 2; ?", "!22023 RESTART value (3) cannot be greater than MAXVALUE (2); 4 / 5"),
        ("", "RESTART 0; ?", "!22023 RESTART value (0) cannot be less than MINVALUE (1); 4 / 5"),
        ("", "MAXVALUE 9; RESTART 10; ?", "!22023 RESTART value (10) cannot be greater than MAXVALUE (9); 4 / 5"),
        ("", "AS smallint RESTART 7; ?", "7 / 8"),
        ("", "AS smallint; RESTART 40000; ?", "!22023 RESTART value (40000) cannot be greater than MAXVALUE (32767); 4 / 5"),
        ("", "MAXVALUE 50; AS integer; RESTART 51; ?", "!22023 RESTART value (51) cannot be greater than MAXVALUE (50); 4 / 5"),
        ("", "MAXVALUE 40000; AS smallint; ?", "!22023 MAXVALUE (40000) is out of range for sequence data type smallint; 4 / 5"),
        ("INCREMENT -2", "RESTART -9; ?; INCREMENT 4; ?", "-9 / -11; -7 / -3"),
    ] {
        assert_eq!(one(&db, &mut s, &format!("CREATE SEQUENCE s {made}")).await, "");
        one(&db, &mut s, "SELECT nextval('s') FROM generate_series(1, 3)").await;
        let got = altered(&db, &mut s, steps, "SELECT nextval('s') FROM generate_series(1, 2)", "ALTER SEQUENCE s").await;
        if got != expected {
            wrong.push(format!("{made} {steps}\n  expected {expected}\n  got      {got}"));
        }
        assert_eq!(one(&db, &mut s, "DROP SEQUENCE s").await, "");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same of an identity column's sequence and a `SERIAL` one's, which are
/// counters until an option makes them a sequence with a row.
///
/// Mutations: `with_a_row` without `is_uncalled` (54 for 50); a counter's
/// `RESTART` without bounds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_columns_sequence_takes_its_options_in_any_order() {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (kind, steps, expected) in [
        ("identity", "RESTART WITH 50; SET INCREMENT 5; ?", "50 / 55"),
        ("identity", "SET INCREMENT 5; RESTART WITH 50; ?", "50 / 55"),
        ("identity", "RESTART WITH 50 SET INCREMENT 5; ?", "50 / 55"),
        ("identity", "SET INCREMENT 5 RESTART WITH 50; ?", "50 / 55"),
        ("identity", "SET START WITH 30; RESTART; ?", "30 / 31"),
        ("identity", "RESTART; SET START WITH 30; ?", "1 / 2"),
        ("identity", "RESTART WITH 50; SET START WITH 30; ?", "50 / 51"),
        ("identity", "RESTART WITH 50; SET START WITH 30; SET INCREMENT 5; RESTART; ?", "30 / 35"),
        ("identity", "RESTART; SET INCREMENT 5; ?", "1 / 6"),
        ("identity", "RESTART WITH 1; SET MAXVALUE 2; ?", "1 / 2"),
        ("identity", "RESTART WITH 0; ?", "!22023 RESTART value (0) cannot be less than MINVALUE (1); 4 / 5"),
        ("identity", "RESTART WITH 3000000000; ?", "!22023 RESTART value (3000000000) cannot be greater than MAXVALUE (2147483647); 4 / 5"),
        ("serial", "RESTART 50; INCREMENT 5; ?", "50 / 55"),
        ("serial", "INCREMENT 5; RESTART 50; ?", "50 / 55"),
        ("serial", "SELECT setval('t_id_seq', 50, false); INCREMENT 5; ?", "50; 50 / 55"),
        ("serial", "SELECT setval('t_id_seq', 50); INCREMENT 5; ?", "50; 55 / 60"),
        ("serial", "RESTART 50; SELECT nextval('t_id_seq'); INCREMENT 5; ?", "50; 55 / 60"),
        ("serial", "START 30; RESTART; ?", "30 / 31"),
    ] {
        let (column, alter) = match kind {
            "serial" => ("serial", "ALTER SEQUENCE t_id_seq"),
            _ => ("int GENERATED BY DEFAULT AS IDENTITY", "ALTER TABLE t ALTER COLUMN id"),
        };
        assert_eq!(one(&db, &mut s, &format!("CREATE TABLE t (id {column}, v int)")).await, "");
        assert_eq!(one(&db, &mut s, "INSERT INTO t (v) VALUES (1), (2), (3)").await, "");
        let got = altered(&db, &mut s, steps, "INSERT INTO t (v) VALUES (4), (5) RETURNING id", alter).await;
        if got != expected {
            wrong.push(format!("{kind} {steps}\n  expected {expected}\n  got      {got}"));
        }
        assert_eq!(one(&db, &mut s, "DROP TABLE t").await, "");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `RESTART` below the ids a table holds is what was asked for, and an id
/// written explicitly does not move the sequence. As PostgreSQL 18 has it.
///
/// Mutation: `restart_counter` without `keep_floors`, or `seed_from` that
/// raises a sequence that was put where it is (4 for 2, 51 for 20).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_below_the_rows_is_kept() {
    in_order(&[
        ("CREATE TABLE r (id serial, v int)", ""),
        ("INSERT INTO r (v) VALUES (1), (2), (3)", ""),
        ("ALTER SEQUENCE r_id_seq RESTART WITH 2", ""),
        ("INSERT INTO r (v) VALUES (4), (5) RETURNING id", "2 / 3"),
        ("ALTER SEQUENCE r_id_seq INCREMENT 10", ""),
        ("ALTER SEQUENCE r_id_seq RESTART WITH 2", ""),
        ("INSERT INTO r (v) VALUES (6), (7) RETURNING id", "2 / 12"),
        ("CREATE SEQUENCE q", ""),
        ("CREATE TABLE u (id bigint DEFAULT nextval('q'), v int)", ""),
        ("INSERT INTO u VALUES (50, 1)", ""),
        ("INSERT INTO u (v) VALUES (2) RETURNING id", "1"),
        ("ALTER SEQUENCE q RESTART 20", ""),
        ("INSERT INTO u (v) VALUES (3) RETURNING id", "20"),
    ])
    .await;
}

/// Breaks when a call at the head of an item of an `INSERT … SELECT` without
/// a FROM is stored for the whole item.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_select_without_from_stores_whole_items() {
    in_order(&[
        ("CREATE TABLE w (id int PRIMARY KEY, e timestamptz, t text)", ""),
        ("INSERT INTO w (id, e) SELECT 1, now() + interval '1 day'", ""),
        ("INSERT INTO w (id, e) SELECT 2, now() - interval '30 days' WHERE NOT EXISTS (SELECT 1 FROM w WHERE id = 2)", ""),
        ("WITH a AS (SELECT 1) INSERT INTO w (id, e) SELECT 3, clock_timestamp() + interval '1 day'", ""),
        ("INSERT INTO w (id, e) SELECT 4, now( ) AS e", ""),
        ("INSERT INTO w (id, t) SELECT 5, gen_random_uuid() || 'abc'", ""),
        ("INSERT INTO w (id, t) SELECT 6, gen_random_uuid()::text || gen_random_uuid()", ""),
        ("SELECT id, round(extract(epoch FROM e - now()) / 86400), length(t) FROM w ORDER BY id", "1|1|NULL / 2|-30|NULL / 3|1|NULL / 4|0|NULL / 5|NULL|39 / 6|NULL|72"),
    ])
    .await;
}
