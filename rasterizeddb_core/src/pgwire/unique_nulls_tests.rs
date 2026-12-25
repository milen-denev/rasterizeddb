//! `UNIQUE NULLS NOT DISTINCT` on every kind of table. The answers are
//! PostgreSQL 18's.

use super::columnar_marks_tests::{SWITCH, line, move_now, on_disk};
use super::columnar_tests::tag;
use super::owner_tests::{Session, ok, session};
use super::*;
use std::time::Duration;

/// The tag of `sql`, or its error's code, message and DETAIL.
async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match tag(db, s, sql).await {
        Ok(tag) => tag,
        Err(text) => {
            let field = |f: char| text.split('\0').find_map(|p| p.strip_prefix(f)).unwrap_or_default().to_string();
            match field('D') {
                detail if detail.is_empty() => format!("{} {}", field('C'), field('M')),
                detail => format!("{} {} | {detail}", field('C'), field('M')),
            }
        }
    }
}

fn twice(constraint: &str, detail: &str) -> String {
    format!("23505 duplicate key value violates unique constraint \"{constraint}\" | Key {detail} already exists.")
}

/// A table of each kind, and one whose rows are in row groups.
const KINDS: [(&str, &str); 4] = [("heap", "heap"), ("columnar", "columnar"), ("waits", "column_only"), ("groups", "column_only")];

/// A NULL equals a NULL and neither `''` nor 0, for each statement that
/// writes a row.
#[tokio::test(flavor = "multi_thread")]
async fn a_null_meets_a_null_by_every_statement() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (kind, using) in KINDS {
        let t = format!("ne_{kind}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, a INT, b TEXT, UNIQUE NULLS NOT DISTINCT (a, b)) USING {using}")).await;
        for row in ["1, 1, NULL", "2, NULL, NULL", "3, NULL, 'x'", "4, 0, NULL", "5, 0, ''", "6, NULL, ''"] {
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ({row})")).await;
        }
        if kind == "groups" {
            move_now(&db, &t).await;
        }
        let key = format!("{t}_a_b_key");
        let second = "21000 ON CONFLICT DO UPDATE command cannot affect row a second time";
        for (sql, want) in [
            ("INSERT INTO {t} VALUES (7, 1, NULL)", twice(&key, "(a, b)=(1, null)")),
            ("INSERT INTO {t} VALUES (7, NULL, NULL)", twice(&key, "(a, b)=(null, null)")),
            ("INSERT INTO {t} (id) VALUES (7)", twice(&key, "(a, b)=(null, null)")),
            ("INSERT INTO {t} VALUES (7, NULL, '')", twice(&key, "(a, b)=(null, )")),
            ("INSERT INTO {t} VALUES (7, 2, NULL), (8, 2, NULL)", twice(&key, "(a, b)=(2, null)")),
            ("INSERT INTO {t} SELECT i, 2, NULL FROM generate_series(7, 8) i", twice(&key, "(a, b)=(2, null)")),
            ("INSERT INTO {t} SELECT 7, a, b FROM {t} WHERE id = 1", twice(&key, "(a, b)=(1, null)")),
            ("UPDATE {t} SET a = NULL WHERE id = 5", twice(&key, "(a, b)=(null, )")),
            ("UPDATE {t} SET a = NULL WHERE id = 4", twice(&key, "(a, b)=(null, null)")),
            ("UPDATE {t} SET b = NULL WHERE id = 6", twice(&key, "(a, b)=(null, null)")),
            // Its own key again.
            ("UPDATE {t} SET a = NULL, b = NULL WHERE id = 2", "UPDATE 1".to_string()),
            ("UPDATE {t} SET a = 9 WHERE id = 2", "UPDATE 1".to_string()),
            ("INSERT INTO {t} VALUES (7, NULL, NULL)", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (8, NULL, NULL) ON CONFLICT DO NOTHING", "INSERT 0 0".to_string()),
            ("INSERT INTO {t} VALUES (8, NULL, NULL) ON CONFLICT (a, b) DO NOTHING", "INSERT 0 0".to_string()),
            ("INSERT INTO {t} VALUES (8, NULL, NULL) ON CONFLICT (a, b) DO UPDATE SET id = 100", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} (id) VALUES (8) ON CONFLICT (a, b) DO UPDATE SET id = 101", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (8, NULL::int, NULL::text) ON CONFLICT (b, a) DO UPDATE SET id = 102", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (8, 77, NULL), (9, 77, NULL) ON CONFLICT (a, b) DO UPDATE SET id = excluded.id + 1", second.to_string()),
            ("INSERT INTO {t} VALUES (8, NULL, NULL), (9, NULL, NULL) ON CONFLICT (a, b) DO UPDATE SET id = excluded.id", second.to_string()),
            ("DELETE FROM {t} WHERE id = 3", "DELETE 1".to_string()),
            ("INSERT INTO {t} VALUES (3, NULL, 'x')", "INSERT 0 1".to_string()),
            ("BEGIN", "BEGIN".to_string()),
            ("DELETE FROM {t} WHERE a IS NULL AND b IS NULL", "DELETE 1".to_string()),
            ("INSERT INTO {t} VALUES (10, NULL, NULL)", "INSERT 0 1".to_string()),
            ("INSERT INTO {t} VALUES (11, NULL, NULL)", twice(&key, "(a, b)=(null, null)")),
            ("ROLLBACK", "ROLLBACK".to_string()),
        ] {
            let sql = sql.replace("{t}", &t);
            let got = said(&db, &mut s, &sql).await;
            // (The rest of this message is a hint in PostgreSQL.)
            assert!(got == want || want == second && got.starts_with(second), "{sql}: {got}, not {want}");
        }
        let rows = format!("SELECT string_agg(id || '|' || coalesce(a::text, 'n') || '|' || coalesce('<' || b || '>', 'n'), ',' ORDER BY id) FROM {t}");
        assert_eq!(line(&db, &mut s, &rows).await, "1|1|n,2|9|n,3|n|<x>,4|0|n,5|0|<>,6|n|<>,102|n|n", "{t}");
        ok(&db, &mut s, &format!("DROP TABLE {t}")).await;
    }
}

/// Of each type one NULL is taken beside the value whose stored form is
/// nearest to it, by an `INSERT`, an `UPDATE` and a load.
#[tokio::test(flavor = "multi_thread")]
async fn one_null_of_each_type() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let types = [
        ("INT", "0"),
        ("BIGINT", "0"),
        ("BOOLEAN", "false"),
        ("DOUBLE PRECISION", "0"),
        ("NUMERIC(10,2)", "0"),
        ("NUMERIC", "0"),
        ("TEXT", "''"),
        ("VARCHAR(5)", "''"),
        ("BYTEA", "''"),
        ("UUID", "'00000000-0000-0000-0000-000000000000'"),
        ("DATE", "'1970-01-01'"),
        ("TIMESTAMP", "'1970-01-01 00:00:00'"),
        ("TIMESTAMPTZ", "'2000-01-01 00:00:00+00'"),
        ("TIME", "'00:00:00'"),
        ("INTERVAL", "'0'"),
        ("JSONB", "'null'"),
        ("INT[]", "'{}'"),
        ("INET", "'0.0.0.0'"),
        ("INT4RANGE", "'empty'"),
    ];
    for (at, (ty, zero)) in types.into_iter().enumerate() {
        for (kind, using) in KINDS {
            let t = format!("ot_{at}_{kind}");
            // (A column-only table does not take every type.)
            if using == "column_only" && at >= 14 {
                continue;
            }
            let case = format!("{ty} {kind}");
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, v {ty} UNIQUE NULLS NOT DISTINCT) USING {using}")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, NULL)")).await;
            if kind == "groups" {
                move_now(&db, &t).await;
            }
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (2, {zero})")).await;
            for sql in [
                format!("INSERT INTO {t} VALUES (3, NULL)"),
                format!("INSERT INTO {t} (id) VALUES (3)"),
                format!("INSERT INTO {t} VALUES (3, {zero})"),
                format!("INSERT INTO {t} SELECT 3, NULL::{ty} FROM generate_series(1, 1)"),
                format!("UPDATE {t} SET v = NULL WHERE id = 2"),
                format!("UPDATE {t} SET v = {zero} WHERE id = 1"),
            ] {
                assert!(said(&db, &mut s, &sql).await.starts_with("23505"), "{case}: {sql}");
            }
            ok(&db, &mut s, &format!("DELETE FROM {t} WHERE id = 1")).await;
            ok(&db, &mut s, &format!("UPDATE {t} SET v = NULL WHERE id = 2")).await;
            assert!(said(&db, &mut s, &format!("INSERT INTO {t} VALUES (4, NULL)")).await.starts_with("23505"), "{case}");
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (4, {zero})")).await;
            assert_eq!(line(&db, &mut s, &format!("SELECT count(*), count(v) FROM {t}")).await, "2|1", "{case}");
            ok(&db, &mut s, &format!("DROP TABLE {t}")).await;
        }
    }
}

/// A key given to a table that has rows, as a constraint, an index, a partial
/// one and with a column; and a plain one beside it, which takes any number.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_is_added_and_told_of() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (kind, using) in KINDS {
        let t = format!("na_{kind}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, a INT, b TEXT, c INT) USING {using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, NULL, 1), (2, 1, NULL, 2), (3, 0, 'x', NULL)")).await;
        if kind == "groups" {
            move_now(&db, &t).await;
        }
        for sql in [
            "ALTER TABLE {t} ADD UNIQUE NULLS NOT DISTINCT (a, b)",
            "ALTER TABLE {t} ADD CONSTRAINT k UNIQUE NULLS NOT DISTINCT (b)",
            "CREATE UNIQUE INDEX {t}_i ON {t} (a, b) NULLS NOT DISTINCT",
            "ALTER TABLE {t} ADD COLUMN d INT UNIQUE NULLS NOT DISTINCT",
        ] {
            let got = said(&db, &mut s, &sql.replace("{t}", &t)).await;
            assert!(got.starts_with("23505"), "{t}: {sql}: {got}");
        }
        assert_eq!(line(&db, &mut s, &format!("SELECT count(*) FROM pg_attribute WHERE attrelid = '{t}'::regclass AND attname = 'd'")).await, "0", "{t}");
        for sql in [
            "ALTER TABLE {t} ADD CONSTRAINT {t}_plain UNIQUE (a, b)",
            "ALTER TABLE {t} DROP CONSTRAINT {t}_plain",
            "ALTER TABLE {t} ADD UNIQUE NULLS DISTINCT (a, b)",
            "UPDATE {t} SET a = 2 WHERE id = 2",
            "ALTER TABLE {t} ADD CONSTRAINT {t}_equal UNIQUE NULLS NOT DISTINCT (a, b)",
            "CREATE UNIQUE INDEX {t}_i ON {t} (c) NULLS NOT DISTINCT",
        ] {
            ok(&db, &mut s, &sql.replace("{t}", &t)).await;
        }
        let got = said(&db, &mut s, &format!("INSERT INTO {t} VALUES (4, 5, 'y', NULL)")).await;
        assert_eq!(got, twice(&format!("{t}_i"), "(c)=(null)"));
        let got = said(&db, &mut s, &format!("INSERT INTO {t} VALUES (4, 2, NULL, 4)")).await;
        assert_eq!(got, twice(&format!("{t}_equal"), "(a, b)=(2, null)"));
        for (sql, want) in [
            (
                "SELECT string_agg(conname || ' ' || pg_get_constraintdef(oid), '; ' ORDER BY conname) FROM pg_constraint WHERE conrelid = '{t}'::regclass AND contype = 'u'",
                "{t}_a_b_key UNIQUE (a, b); {t}_equal UNIQUE NULLS NOT DISTINCT (a, b)",
            ),
            (
                "SELECT string_agg(c.relname || ' ' || i.indnullsnotdistinct::text, '; ' ORDER BY c.relname) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = '{t}'::regclass",
                "{t}_a_b_key false; {t}_equal true; {t}_i true",
            ),
            ("SELECT pg_get_indexdef('{t}_i'::regclass)", "CREATE UNIQUE INDEX {t}_i ON public.{t} USING btree (c) NULLS NOT DISTINCT"),
            ("SELECT indexdef FROM pg_indexes WHERE indexname = '{t}_equal'", "CREATE UNIQUE INDEX {t}_equal ON public.{t} USING btree (a, b) NULLS NOT DISTINCT"),
            (
                "SELECT string_agg(constraint_name || ' ' || nulls_distinct, '; ' ORDER BY constraint_name) FROM information_schema.table_constraints WHERE table_name = '{t}' AND constraint_type = 'UNIQUE'",
                "{t}_a_b_key YES; {t}_equal NO",
            ),
        ] {
            assert_eq!(line(&db, &mut s, &sql.replace("{t}", &t)).await, want.replace("{t}", &t), "{sql}");
        }
        // Copied, renamed and taken away.
        ok(&db, &mut s, &format!("CREATE TABLE {t}_l (LIKE {t} INCLUDING ALL)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t}_l VALUES (1, NULL, NULL, 1)")).await;
        let got = said(&db, &mut s, &format!("INSERT INTO {t}_l VALUES (2, NULL, NULL, 2)")).await;
        assert!(got.starts_with("23505"), "{t}: {got}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} RENAME COLUMN c TO e")).await;
        assert_eq!(said(&db, &mut s, &format!("INSERT INTO {t} VALUES (4, 5, 'y', NULL)")).await, twice(&format!("{t}_i"), "(e)=(null)"));
        ok(&db, &mut s, &format!("DROP INDEX {t}_i")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (4, 5, 'y', NULL)")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP CONSTRAINT {t}_equal")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (5, 2, NULL, 4)")).await;
        ok(&db, &mut s, &format!("DROP TABLE {t}, {t}_l")).await;
    }
    // Under a predicate, and over an expression.
    ok(&db, &mut s, "CREATE TABLE np (id INT PRIMARY KEY, a INT, gone BOOLEAN NOT NULL)").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX np_i ON np (a) NULLS NOT DISTINCT WHERE NOT gone").await;
    ok(&db, &mut s, "CREATE UNIQUE INDEX np_e ON np ((a + id)) NULLS NOT DISTINCT WHERE NOT gone").await;
    ok(&db, &mut s, "INSERT INTO np VALUES (1, NULL, true), (2, NULL, true), (3, NULL, false)").await;
    assert_eq!(said(&db, &mut s, "INSERT INTO np VALUES (4, NULL, false)").await, twice("np_i", "(a)=(null)"));
    assert_eq!(said(&db, &mut s, "UPDATE np SET gone = false WHERE id = 1").await, twice("np_i", "(a)=(null)"));
    ok(&db, &mut s, "DROP INDEX np_i").await;
    assert!(said(&db, &mut s, "INSERT INTO np VALUES (4, NULL, false)").await.starts_with("23505"));
    ok(&db, &mut s, "INSERT INTO np VALUES (4, 1, false)").await;
    // Where the grammar has it, and nowhere else.
    for sql in [
        "CREATE TABLE nx (a INT, PRIMARY KEY NULLS NOT DISTINCT (a))",
        "CREATE TABLE nx (a INT, UNIQUE (a) NULLS NOT DISTINCT)",
    ] {
        assert!(said(&db, &mut s, sql).await.starts_with("42601"), "{sql}");
    }
}

/// A NULL another session has not settled is waited for, and its upsert goes
/// on from what that one left; of many sessions one has it.
#[tokio::test(flavor = "multi_thread")]
async fn a_null_of_another_session_is_waited_for() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (kind, using) in KINDS {
        let t = format!("nw_{kind}");
        ok(&db, &mut a, &format!("CREATE TABLE {t} (k INT, j INT, n INT, UNIQUE NULLS NOT DISTINCT (k, j)) USING {using}")).await;
        for (end, want) in [("ROLLBACK", "INSERT 0 1".to_string()), ("COMMIT", twice(&format!("{t}_k_j_key"), "(k, j)=(1, null)"))] {
            ok(&db, &mut a, "BEGIN").await;
            ok(&db, &mut a, &format!("INSERT INTO {t} VALUES (1, NULL, 0)")).await;
            let second = format!("INSERT INTO {t} VALUES (1, NULL, 1)");
            let (got, ()) = tokio::join!(said(&db, &mut b, &second), async {
                tokio::time::sleep(Duration::from_millis(150)).await;
                ok(&db, &mut a, end).await;
            });
            assert_eq!(got, want, "{t}: {end}");
            if end == "ROLLBACK" {
                ok(&db, &mut a, &format!("DELETE FROM {t}")).await;
            }
        }
        if kind == "groups" {
            move_now(&db, &t).await;
        }
        let mut writers = Vec::new();
        for _ in 0..4 {
            let (db, t) = (db.clone(), t.clone());
            writers.push(tokio::spawn(async move {
                let mut s = session(&db);
                for _ in 0..25 {
                    let sql = format!("INSERT INTO {t} AS x VALUES (NULL, NULL, 1) ON CONFLICT (k, j) DO UPDATE SET n = x.n + 1");
                    ok(&db, &mut s, &sql).await;
                }
            }));
        }
        for w in writers {
            w.await.unwrap();
        }
        assert_eq!(line(&db, &mut a, &format!("SELECT count(*), sum(n) FROM {t} WHERE k IS NULL")).await, "1|100", "{t}");
    }
}

/// With a trigger, an upsert finds the row whose NULL it met.
#[tokio::test(flavor = "multi_thread")]
async fn an_upsert_with_a_trigger_meets_a_null() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE FUNCTION nt_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.seen := NEW.seen + 1; RETURN NEW; END $$").await;
    for (kind, using) in KINDS {
        let t = format!("nt_{kind}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (a INT, b TEXT, n INT, seen INT, UNIQUE NULLS NOT DISTINCT (a, b)) USING {using}")).await;
        ok(&db, &mut s, &format!("CREATE TRIGGER tr BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION nt_f()")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, NULL, 0, 0), (1, '', 0, 0), (NULL, NULL, 0, 0)")).await;
        if kind == "groups" {
            move_now(&db, &t).await;
        }
        for row in ["1, NULL", "NULL, NULL", "NULL, NULL", "2, NULL"] {
            ok(&db, &mut s, &format!("INSERT INTO {t} AS x VALUES ({row}, 1, 0) ON CONFLICT (a, b) DO UPDATE SET n = x.n + 1")).await;
        }
        let rows = format!("SELECT string_agg(coalesce(a::text, 'n') || coalesce('<' || b || '>', 'n') || n || seen, ',' ORDER BY a, b) FROM {t}");
        assert_eq!(line(&db, &mut s, &rows).await, "1<>00,1n11,2n10,nn22", "{t}");
    }
}

/// After a restart the key is what it was, and the directory is one that an
/// older release does not open; of a table without such a key it stays one
/// that it does.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_is_kept_by_the_files() {
    let _on = SWITCH.read().await;
    let dir = tempfile::tempdir().unwrap();
    let marked = || crate::core::database::incompat::flags(dir.path()).unwrap().iter().any(|f| f == "unique_nulls_not_distinct_v1");
    {
        let db = on_disk(dir.path(), "nulls_again").await;
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE TABLE plain (a INT UNIQUE NULLS DISTINCT, b INT, UNIQUE (a, b))").await;
        assert!(!marked());
        for (kind, using) in KINDS {
            ok(&db, &mut s, &format!("CREATE TABLE nr_{kind} (id INT PRIMARY KEY, v TEXT) USING {using}")).await;
            ok(&db, &mut s, &format!("CREATE UNIQUE INDEX nr_{kind}_i ON nr_{kind} (v) NULLS NOT DISTINCT")).await;
            assert!(marked());
            ok(&db, &mut s, &format!("INSERT INTO nr_{kind} VALUES (1, NULL), (2, '')")).await;
        }
        move_now(&db, "nr_groups").await;
    }
    // (As a restore to a point in time leaves it, which brings the key and
    // not the mark.)
    std::fs::remove_file(dir.path().join(crate::core::database::incompat::FILE_NAME)).unwrap();
    let db = on_disk(dir.path(), "nulls_again").await;
    assert!(marked());
    let mut s = session(&db);
    for (kind, _) in KINDS {
        assert_eq!(said(&db, &mut s, &format!("INSERT INTO nr_{kind} VALUES (3, NULL)")).await, twice(&format!("nr_{kind}_i"), "(v)=(null)"));
        ok(&db, &mut s, &format!("DELETE FROM nr_{kind} WHERE id = 1")).await;
        ok(&db, &mut s, &format!("INSERT INTO nr_{kind} VALUES (3, NULL)")).await;
    }
}

/// The key of a partitioned table is that of each partition, the one for
/// NULLs among them; and a type change that makes two keys one is refused.
#[tokio::test(flavor = "multi_thread")]
async fn partitions_and_a_type_change_keep_the_key() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE npl (k INT, v INT, UNIQUE NULLS NOT DISTINCT (k, v)) PARTITION BY LIST (k)").await;
    ok(&db, &mut s, "CREATE TABLE npl_n PARTITION OF npl FOR VALUES IN (NULL)").await;
    ok(&db, &mut s, "CREATE TABLE npl_1 PARTITION OF npl FOR VALUES IN (1)").await;
    ok(&db, &mut s, "INSERT INTO npl VALUES (NULL, NULL), (1, NULL)").await;
    for row in ["NULL, NULL", "1, NULL"] {
        assert!(said(&db, &mut s, &format!("INSERT INTO npl VALUES ({row})")).await.starts_with("23505"), "{row}");
    }
    let keys = "SELECT count(*) FROM pg_index WHERE indnullsnotdistinct AND indrelid IN ('npl_n'::regclass, 'npl_1'::regclass)";
    assert_eq!(line(&db, &mut s, keys).await, "2");

    for (kind, using) in KINDS {
        let t = format!("ny_{kind}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, a TEXT, b INT, UNIQUE NULLS NOT DISTINCT (a, b)) USING {using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, NULL, 1), (2, '0', 1), (3, NULL, NULL)")).await;
        if kind == "groups" {
            move_now(&db, &t).await;
        }
        let got = said(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN a TYPE INT USING nullif(a, '0')::int")).await;
        assert!(got.starts_with("23505"), "{t}: {got}");
        ok(&db, &mut s, &format!("ALTER TABLE {t} ALTER COLUMN a TYPE INT USING a::int")).await;
        for (row, want) in [("4, NULL, 1", "23505"), ("4, 0, 1", "23505"), ("4, NULL, NULL", "23505"), ("4, 0, NULL", "INSERT 0 1")] {
            let got = said(&db, &mut s, &format!("INSERT INTO {t} VALUES ({row})")).await;
            assert!(got.starts_with(want), "{t}: {row}: {got}");
        }
    }
}
