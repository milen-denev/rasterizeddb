//! Forms of statements PostgreSQL takes and this server refused or read
//! another way. Every expected answer is PostgreSQL 18's.

use super::feature_round_tests::{Rows, db, ok, q};
use super::owner_tests::{Session, session};
use super::param_type_tests::described;
use super::*;

/// The rows as text, `|` between columns and `;` between rows; an error as
/// its code and message.
pub(super) async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match q(db, s, sql).await {
        Ok(rows) => text_of(&rows),
        Err(e) => {
            let field = |tag: char| e.split('\0').find_map(|f| f.strip_prefix(tag)).unwrap_or("").to_string();
            format!("{} {}", field('C'), field('M'))
        }
    }
}

pub(super) fn text_of(rows: &Rows) -> String {
    let row = |r: &Vec<Option<String>>| r.iter().map(|v| v.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join("|");
    rows.iter().map(row).collect::<Vec<_>>().join(";")
}

/// How a table is stored, for tests that run over each kind.
#[cfg(feature = "columnar")]
const STORED: &[&str] = &["", " USING columnar"];
#[cfg(not(feature = "columnar"))]
const STORED: &[&str] = &[""];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_using_needs_no_where() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id int PRIMARY KEY, w text)").await;
    ok(&db, &mut s, "CREATE TABLE none_t (id int PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (1, 'x')").await;
    for stored in STORED {
        ok(&db, &mut s, &format!("CREATE TABLE goes (id int PRIMARY KEY, v int){stored}")).await;
        for (sql, answer, left) in [
            ("DELETE FROM goes USING none_t", "", "2"),
            ("DELETE FROM goes g USING src, none_t", "", "2"),
            ("DELETE FROM goes USING src", "", "0"),
            ("DELETE FROM goes g USING src s, src r", "", "0"),
            ("DELETE FROM goes g USING (SELECT id FROM src WHERE id = 9) q", "", "2"),
            ("WITH d AS (DELETE FROM goes USING src RETURNING goes.v) SELECT sum(v) FROM d", "30", "0"),
            ("DELETE FROM goes USING src RETURNING goes.v / 10 * 0 AS n, src.w", "0|x;0|x", "0"),
        ] {
            ok(&db, &mut s, "DELETE FROM goes").await;
            ok(&db, &mut s, "INSERT INTO goes VALUES (1, 10), (2, 20)").await;
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
            assert_eq!(said(&db, &mut s, "SELECT count(*) FROM goes").await, left, "{sql}{stored}");
        }
        ok(&db, &mut s, "DROP TABLE goes").await;
    }
    assert!(said(&db, &mut s, "DELETE FROM src USING nosuch").await.starts_with("42P01 "));
}

/// An error's code, message and detail.
async fn refusal(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let e = q(db, s, sql).await.expect_err(sql);
    let field = |tag: char| e.split('\0').find_map(|f| f.strip_prefix(tag)).unwrap_or("").to_string();
    format!("{} {} / {}", field('C'), field('M'), field('D'))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restrict_refuses_with_a_code_and_words_of_its_own() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE fp (id int PRIMARY KEY, a int, b text, UNIQUE (a, b))",
        "INSERT INTO fp VALUES (1, 1, 'x'), (2, 2, 'it''s'), (3, 3, 'z')",
        "CREATE TABLE fr (cid int, pid int REFERENCES fp ON DELETE RESTRICT ON UPDATE RESTRICT, ca int, cb text, \
         CONSTRAINT two FOREIGN KEY (ca, cb) REFERENCES fp (a, b) ON DELETE RESTRICT ON UPDATE RESTRICT)",
        "CREATE TABLE fna (cid int, na int REFERENCES fp)",
        "INSERT INTO fr VALUES (1, 1, NULL, NULL), (2, NULL, 2, 'it''s')",
        "INSERT INTO fna VALUES (1, 3)",
        "CREATE TABLE rs (id int PRIMARY KEY, p int REFERENCES rs (id) ON DELETE RESTRICT ON UPDATE RESTRICT)",
        "INSERT INTO rs VALUES (4, 4), (5, 4)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let one = "23001 update or delete on table \"fp\" violates RESTRICT setting of foreign key constraint \"fr_pid_fkey\" on table \"fr\" \
               / Key (id)=(1) is referenced from table \"fr\".";
    let two = "23001 update or delete on table \"fp\" violates RESTRICT setting of foreign key constraint \"two\" on table \"fr\" \
               / Key (a, b)=(2, it's) is referenced from table \"fr\".";
    let none = "23503 update or delete on table \"fp\" violates foreign key constraint \"fna_na_fkey\" on table \"fna\" \
                / Key (id)=(3) is still referenced from table \"fna\".";
    let own = "23001 update or delete on table \"rs\" violates RESTRICT setting of foreign key constraint \"rs_p_fkey\" on table \"rs\" \
               / Key (id)=(4) is referenced from table \"rs\".";
    for (sql, want) in [
        ("DELETE FROM fp WHERE id = 1", one),
        ("UPDATE fp SET id = 9 WHERE id = 1", one),
        ("DELETE FROM fp WHERE id = 2", two),
        ("UPDATE fp SET a = 9 WHERE id = 2", two),
        ("DELETE FROM fp WHERE id = 3", none),
        ("UPDATE fp SET id = 9 WHERE id = 3", none),
        ("DELETE FROM rs WHERE id = 4", own),
        ("UPDATE rs SET id = 40, p = 40 WHERE id = 4", own),
    ] {
        assert_eq!(refusal(&db, &mut s, sql).await, want, "{sql}");
    }
    ok(&db, &mut s, "UPDATE fp SET id = id, a = a").await;
    ok(
        &db,
        &mut s,
        "DO $$ BEGIN DELETE FROM fp WHERE id = 1; EXCEPTION WHEN restrict_violation THEN DELETE FROM fr; END $$",
    )
    .await;
    ok(&db, &mut s, "DELETE FROM fp WHERE id IN (1, 2)").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_type_of_several_words_ends_where_postgresql_ends_it() {
    let db = db().await;
    let mut s = session(&db);
    for stored in STORED {
        ok(&db, &mut s, &format!("CREATE TABLE tn (id int, w numeric, ts timestamptz, s text, b varbit){stored}")).await;
        ok(
            &db,
            &mut s,
            "INSERT INTO tn VALUES (1, 1.5, '2024-01-01 10:00:00.6+00', 'abcdef', b'10110'), (2, 2.5, '2024-01-02 10:00:00+00', 'xy', b'1')",
        )
        .await;
        for (sql, answer) in [
            ("SELECT w::double precision d, row_number() OVER (ORDER BY w::double precision) FROM tn", "1.5|1;2.5|2"),
            ("SELECT w::double precision x, count(*) FROM tn GROUP BY w::double precision ORDER BY w::double precision", "1.5|1;2.5|1"),
            ("SELECT ts::timestamp(0) with time zone p FROM tn ORDER BY id", "2024-01-01 10:00:01+00;2024-01-02 10:00:00+00"),
            ("SELECT ts::timestamp with time zone - ts::timestamp with time zone d FROM tn ORDER BY id", "00:00:00;00:00:00"),
            ("SELECT s::character varying(3) v, s::national character varying(2) n, b::bit varying(2) b2 FROM tn ORDER BY id", "abc|ab|10;xy|xy|1"),
            ("SELECT q.d FROM (SELECT w::double precision d FROM tn UNION ALL SELECT 1::double precision) q ORDER BY 1", "1;1.5;2.5"),
            ("SELECT '3'::interval hour, '3'::interval day d, '3:04'::interval minute to second m", "03:00:00|3 days|00:03:04"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
        }
        for (sql, names) in [
            ("SELECT w::double precision d, ts::timestamp(0) with time zone p FROM tn", "d:701 p:1184"),
            ("SELECT w::double precision AS d, ts::timestamp without time zone AS p FROM tn", "d:701 p:1114"),
            ("SELECT w::double precision, ts::timestamp with time zone, b::bit varying(2) FROM tn", "w:701 ts:1184 b:1562"),
        ] {
            let (_, columns) = described(&db, &mut s, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let shown: Vec<String> = columns.unwrap().iter().map(|(name, oid)| format!("{name}:{oid}")).collect();
            assert_eq!(shown.join(" "), names, "{sql}{stored}");
        }
        ok(&db, &mut s, "CREATE TABLE tn2 AS SELECT w::double precision d, ts::timestamp with time zone t FROM tn").await;
        assert_eq!(said(&db, &mut s, "SELECT d FROM tn2 ORDER BY 1").await, "1.5;2.5");
        ok(&db, &mut s, "DROP TABLE tn, tn2").await;
    }
    let sql = "SELECT 1::double precision, 'x'::character varying(3), '10:00'::time without time zone, '1 day'::interval day to second";
    let (_, columns) = described(&db, &mut s, sql).await.unwrap();
    let names: Vec<String> = columns.unwrap().into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["float8", "varchar", "time", "interval"]);
    // A view keeps its text as it was written, and reads as the table does.
    ok(&db, &mut s, "CREATE TABLE tv (w numeric)").await;
    ok(&db, &mut s, "INSERT INTO tv VALUES (1.5)").await;
    ok(&db, &mut s, "CREATE VIEW vv AS SELECT w::double precision d, w::character varying(2) c FROM tv").await;
    assert_eq!(said(&db, &mut s, "SELECT d, c FROM vv").await, "1.5|1.");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_value_is_counted_by_its_fields() {
    let db = db().await;
    let mut s = session(&db);
    let columns = "(id int, a int, b text, n numeric, f float8, g int, iv interval)";
    ok(&db, &mut s, &format!("CREATE TABLE parted {columns} PARTITION BY RANGE (id)")).await;
    ok(&db, &mut s, "CREATE TABLE parted1 PARTITION OF parted FOR VALUES FROM (0) TO (4)").await;
    ok(&db, &mut s, "CREATE TABLE parted2 PARTITION OF parted FOR VALUES FROM (4) TO (100)").await;
    ok(&db, &mut s, &format!("CREATE TABLE heap {columns}")).await;
    let mut tables = vec!["parted", "heap"];
    #[cfg(feature = "columnar")]
    for (table, stored) in [("beside", "columnar"), ("alone", "column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} {columns} USING {stored}")).await;
        tables.push(table);
    }
    for table in tables {
        ok(
            &db,
            &mut s,
            &format!(
                "INSERT INTO {table} VALUES (1, 1, 'x', 1.0, 0.0, 1, '1 day'), (2, 1, 'x', 1.00, '-0', 1, '24:00:00'), \
                 (3, 1, NULL, 2, 'nan', 2, NULL), (4, NULL, NULL, NULL, NULL, 2, NULL), (5, NULL, NULL, 2.0, 'nan', 1, NULL), \
                 (6, 2, 'x', 3, 1, 2, '2 days')"
            ),
        )
        .await;
        for (sql, answer) in [
            ("SELECT count(DISTINCT (a, b)) FROM t", "4"),
            ("SELECT count(DISTINCT (n, a)), count(DISTINCT (f, 1)), count(DISTINCT (iv, 1)) FROM t", "5|4|3"),
            ("SELECT count(DISTINCT (n::text, n)) FROM t", "6"),
            ("SELECT g, count(DISTINCT (a, b)) FILTER (WHERE id <> 3) c, count(*) FROM t GROUP BY g ORDER BY g", "1|2|3;2|2|3"),
            ("SELECT count(DISTINCT (a, b)) FILTER (WHERE a IS NOT NULL) FROM t", "3"),
            ("SELECT count(DISTINCT ROW(a)), count(DISTINCT ROW(a, b)), count(DISTINCT (a, (b, g))) FROM t", "3|4|5"),
            ("SELECT count((a, b)), count(ROW(a)), count(a) FROM t", "6|6|4"),
            ("SELECT count(DISTINCT (a, b)), g FROM t GROUP BY g HAVING count(DISTINCT (a, b)) > 1 ORDER BY 2", "2|1;3|2"),
            ("SELECT count(DISTINCT (a, b)) FROM t WHERE false", "0"),
        ] {
            let sql = sql.replace("FROM t", &format!("FROM {table}"));
            assert_eq!(said(&db, &mut s, &sql).await, answer, "{sql}");
        }
    }
    // A comma or a quote in a field's text does not make it two fields.
    let sql = "SELECT count(DISTINCT (a, b)) FROM (VALUES ('x,y', 'z'), ('x', 'y,z'), ('null', NULL), (NULL, 'null')) v(a, b)";
    assert_eq!(said(&db, &mut s, sql).await, "4");
    // A query in parentheses is one value, whatever its commas.
    let sql = "SELECT count(DISTINCT (SELECT max(x.id) FROM heap x, parted y)), count((SELECT max(x.id) FROM heap x, parted y)) FROM heap";
    assert_eq!(said(&db, &mut s, sql).await, "1|6");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_inside_a_subquery_over_the_outer_row() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE parted (id int, v int) PARTITION BY RANGE (id)").await;
    ok(&db, &mut s, "CREATE TABLE parted1 PARTITION OF parted FOR VALUES FROM (0) TO (3)").await;
    ok(&db, &mut s, "CREATE TABLE parted2 PARTITION OF parted FOR VALUES FROM (3) TO (100)").await;
    ok(&db, &mut s, "CREATE TABLE i (id int PRIMARY KEY, v int)").await;
    ok(&db, &mut s, "INSERT INTO i VALUES (1, 1), (2, 2), (3, 4)").await;
    let mut tables = vec!["parted".to_string()];
    for (n, stored) in STORED.iter().enumerate() {
        ok(&db, &mut s, &format!("CREATE TABLE o{n} (id int PRIMARY KEY, v int){stored}")).await;
        tables.push(format!("o{n}"));
    }
    let a = "WITH a AS (SELECT i.v * 10 AS x FROM i WHERE i.id = o.id)";
    for table in &tables {
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (1, 10), (2, 20), (3, 30), (4, NULL)")).await;
        for (sql, answer) in [
            ("WHERE v IN ({a} SELECT x FROM a UNION SELECT 30)", "1;2;3"),
            ("WHERE v NOT IN ({a} SELECT x FROM a UNION ALL SELECT 11)", "3"),
            ("WHERE v NOT IN (SELECT i.v * 10 FROM i WHERE i.id = o.id)", "3;4"),
            ("WHERE v IN ({a} SELECT * FROM a)", "1;2"),
            ("WHERE v = ANY ({a} SELECT x FROM a EXCEPT SELECT 10)", "2"),
            ("WHERE v IN (SELECT max(i.v) * 10 FROM i WHERE i.id <= o.id)", "1;2"),
            ("WHERE v IN (SELECT i.v * 10 FROM i WHERE i.id <= o.id ORDER BY i.id DESC LIMIT 1)", "1;2"),
            ("WHERE v IN (SELECT o.id * 10 EXCEPT SELECT 20)", "1;3"),
            ("WHERE (id, v) IN (WITH a AS (SELECT i.id, i.v * 10 AS x FROM i WHERE i.id = o.id) SELECT id, x FROM a UNION SELECT 3, 30)", "1;2;3"),
            ("WHERE v > ALL (WITH a AS (SELECT i.v * 5 AS x FROM i WHERE i.id = o.id) SELECT x FROM a UNION SELECT 10)", "2;3"),
            ("WHERE v < ANY ({a} SELECT x FROM a UNION SELECT 11)", "1;3"),
            ("WHERE EXISTS ({a} SELECT x FROM a WHERE x > 10)", "2;3"),
            ("WHERE EXISTS ({a} SELECT x FROM a WHERE x > 10 UNION ALL SELECT 5 WHERE o.id = 1)", "1;2;3"),
            ("WHERE ({a} SELECT max(x) FROM a) > 10", "2;3"),
        ] {
            let sql = format!("SELECT id FROM {table} o {} ORDER BY id", sql.replace("{a}", a));
            assert_eq!(said(&db, &mut s, &sql).await, answer, "{sql}");
        }
        for (item, answer) in [
            ("v IN ({a} SELECT x FROM a UNION SELECT 11)", "1|t;2|t;3|f;4|NULL"),
            ("v >= ALL ({a} SELECT x FROM a UNION SELECT 11)", "1|f;2|t;3|f;4|NULL"),
            ("({a}, b AS (SELECT sum(x) AS y FROM a) SELECT y FROM b)", "1|10;2|20;3|40;4|NULL"),
            ("EXISTS ({a} SELECT x FROM a)", "1|t;2|t;3|t;4|f"),
        ] {
            let sql = format!("SELECT id, {} FROM {table} o ORDER BY id", item.replace("{a}", a));
            assert_eq!(said(&db, &mut s, &sql).await, answer, "{sql}");
        }
        if table != "parted" {
            let sql = format!("UPDATE {table} o SET v = v + 1 WHERE v IN ({a} SELECT x FROM a UNION SELECT 30) RETURNING id");
            let mut wrote: Vec<String> = said(&db, &mut s, &sql).await.split(';').map(str::to_string).collect();
            wrote.sort();
            assert_eq!(wrote, ["1", "2", "3"], "{sql}");
            ok(&db, &mut s, &format!("DELETE FROM {table} o WHERE v NOT IN (SELECT i.v * 10 + 1 FROM i WHERE i.id = o.id UNION SELECT 5)")).await;
            assert_eq!(said(&db, &mut s, &format!("SELECT id, v FROM {table} ORDER BY id")).await, "1|11;2|21;4|NULL", "{table}");
        }
    }
    let (_, columns) = described(&db, &mut s, "SELECT id, v IN (SELECT i.v FROM i WHERE i.id = o0.id) FROM o0").await.unwrap();
    assert_eq!(columns.unwrap()[1].0, "?column?");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_after_a_with_and_into_a_table_without_a_key() {
    use super::untyped_param_tests::bound;
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE parted (id int, v int, g text) PARTITION BY RANGE (id)").await;
    ok(&db, &mut s, "CREATE TABLE parted1 PARTITION OF parted FOR VALUES FROM (0) TO (2)").await;
    ok(&db, &mut s, "CREATE TABLE parted2 PARTITION OF parted FOR VALUES FROM (2) TO (100)").await;
    ok(&db, &mut s, "CREATE TEMP TABLE passing (id int, v int, g text)").await;
    ok(&db, &mut s, "CREATE TABLE s (id int, v int)").await;
    ok(&db, &mut s, "INSERT INTO s VALUES (2, 200), (3, 300)").await;
    let mut tables = vec!["parted".to_string(), "passing".to_string()];
    for (n, stored) in STORED.iter().enumerate() {
        ok(&db, &mut s, &format!("CREATE TABLE m{n} (id int, v int, g text){stored}")).await;
        tables.push(format!("m{n}"));
    }
    // Each statement, its rows, and the table after it. Two rows of the
    // target are equal in every value.
    let cases = [
        (
            "WITH q AS (SELECT id, v + 1 AS v FROM s) MERGE INTO {t} t USING q ON t.id = q.id WHEN MATCHED THEN UPDATE SET v = q.v \
             WHEN NOT MATCHED THEN INSERT VALUES (q.id, q.v, 'n') RETURNING merge_action(), t.id, t.v, q.v AS w",
            "UPDATE|2|201|201;UPDATE|2|201|201;INSERT|3|301|301",
            "1|10|a;2|201|b;2|201|b;3|301|n;4|40|NULL",
        ),
        (
            "WITH q AS (SELECT id, v FROM s), m AS (SELECT max(v) AS top FROM s) MERGE INTO {t} t USING q ON t.id = q.id \
             WHEN MATCHED AND EXISTS (SELECT 1 FROM m WHERE m.top = 300) THEN UPDATE SET v = (SELECT top FROM m) \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (q.id, (SELECT top FROM m))",
            "",
            "1|10|a;2|300|b;2|300|b;3|300|NULL;4|40|NULL",
        ),
        (
            "WITH d AS (DELETE FROM s WHERE id = 3 RETURNING *) MERGE INTO {t} t USING d ON t.id = d.id \
             WHEN NOT MATCHED THEN INSERT VALUES (d.id, d.v, 'moved') RETURNING *",
            "3|300|3|300|moved",
            "1|10|a;2|20|b;2|20|b;3|300|moved;4|40|NULL",
        ),
        (
            "WITH m AS (MERGE INTO {t} t USING s ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id, 1, 'm') \
             RETURNING merge_action() AS a, t.id) SELECT a, count(*), sum(id) FROM m GROUP BY a ORDER BY a",
            "DELETE|2|4;INSERT|1|3",
            "1|10|a;3|1|m;4|40|NULL",
        ),
        (
            "MERGE INTO {t} t USING (VALUES (2), (2)) AS x(id) ON t.id = x.id WHEN MATCHED THEN UPDATE SET v = 1",
            "21000 MERGE command cannot affect row a second time",
            "1|10|a;2|20|b;2|20|b;4|40|NULL",
        ),
        (
            "MERGE INTO {t} t USING s ON t.id < s.id WHEN MATCHED THEN DELETE",
            "21000 MERGE command cannot affect row a second time",
            "1|10|a;2|20|b;2|20|b;4|40|NULL",
        ),
        ("MERGE INTO {t} t USING s ON t.id < s.id WHEN MATCHED AND s.id = 3 THEN DELETE RETURNING t.id", "1;2;2", "4|40|NULL"),
        (
            // Rows that take each other's values.
            "WITH m AS (MERGE INTO {t} t USING s ON t.v < s.v AND s.id = 2 WHEN MATCHED THEN UPDATE SET \
             id = CASE t.id WHEN 1 THEN 2 WHEN 2 THEN 1 ELSE t.id END, v = 30 - t.v, g = CASE t.g WHEN 'a' THEN 'b' ELSE 'a' END \
             RETURNING old.id AS a, new.id AS b, t.v, t.g) SELECT * FROM m ORDER BY 1, 2",
            "1|2|20|b;2|1|10|a;2|1|10|a;4|4|-10|a",
            "1|10|a;1|10|a;2|20|b;4|-10|a",
        ),
        (
            "MERGE INTO {t} t USING s ON t.id = s.id WHEN NOT MATCHED BY SOURCE AND t.id = 1 THEN DELETE \
             WHEN NOT MATCHED BY SOURCE THEN UPDATE SET id = 2, v = 20, g = 'b' WHEN MATCHED THEN UPDATE SET v = t.v + 1 \
             WHEN NOT MATCHED THEN INSERT VALUES (1, 10, 'a')",
            "",
            "1|10|a;2|20|b;2|21|b;2|21|b",
        ),
        (
            "MERGE INTO {t} t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET (v, g) = (s.v, DEFAULT) RETURNING *",
            "2|200|2|200|NULL;2|200|2|200|NULL",
            "1|10|a;2|200|NULL;2|200|NULL;4|40|NULL",
        ),
    ];
    for table in &tables {
        let mut fill = Vec::new();
        for part in ["DELETE FROM {t}", "INSERT INTO {t} VALUES (1, 10, 'a'), (2, 20, 'b'), (2, 20, 'b'), (4, 40, NULL)"] {
            fill.push(part.replace("{t}", table));
        }
        let left = format!("SELECT id, v, g FROM {table} ORDER BY id, v");
        for (sql, answer, after) in &cases {
            for part in &fill {
                ok(&db, &mut s, part).await;
            }
            let sql = sql.replace("{t}", table);
            assert_eq!(said(&db, &mut s, &sql).await, *answer, "{sql}");
            assert_eq!(said(&db, &mut s, &left).await, *after, "{sql}");
            if sql.contains("DELETE FROM s ") {
                assert_eq!(said(&db, &mut s, "SELECT id FROM s").await, "2");
                ok(&db, &mut s, "INSERT INTO s VALUES (3, 300)").await;
            }
        }
        for part in &fill {
            ok(&db, &mut s, part).await;
        }
        let sql = format!(
            "WITH q AS (SELECT * FROM s WHERE id > $1) MERGE INTO {table} t USING q ON t.id = q.id WHEN MATCHED THEN UPDATE SET v = q.v + $2 \
             RETURNING t.v, merge_action()"
        );
        let (_, columns) = described(&db, &mut s, &sql).await.unwrap();
        let names: Vec<String> = columns.unwrap().into_iter().map(|c| c.0).collect();
        assert_eq!(names, ["v", "merge_action"], "{sql}");
        assert_eq!(text_of(&bound(&db, &mut s, &sql, &["1", "5"]).await.unwrap()), "205|UPDATE;205|UPDATE", "{sql}");
    }
    for (sql, answer) in [
        ("WITH t2 AS (SELECT 1 AS id) MERGE INTO t2 USING s ON t2.id = s.id WHEN MATCHED THEN DELETE", "42P01 relation \"t2\" does not exist"),
        ("MERGE INTO m0 USING m0 ON m0.id = m0.id WHEN MATCHED THEN DELETE", "42712 name \"m0\" specified more than once"),
        (
            "WITH RECURSIVE q AS (SELECT 1 AS id) MERGE INTO m0 USING q ON m0.id = q.id WHEN MATCHED THEN DELETE",
            "42601 WITH RECURSIVE is not supported for MERGE statement",
        ),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
}

/// The queries among the values of an `INSERT` into a partitioned table, and
/// in its `RETURNING`, read the `WITH` before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_before_values_for_a_partitioned_table() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE parted (id int, v int, g text DEFAULT 'dd') PARTITION BY RANGE (id)",
        "CREATE TABLE parted1 PARTITION OF parted FOR VALUES FROM (0) TO (2)",
        "CREATE TABLE parted2 PARTITION OF parted FOR VALUES FROM (2) TO (100)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("WITH m AS (SELECT 300 AS top) INSERT INTO parted (id, v) VALUES (3, (SELECT top FROM m)) RETURNING *", "3|300|dd"),
        (
            "WITH m AS (SELECT 300 AS top), k AS (SELECT top + 1 AS n FROM m) INSERT INTO parted (id, v, g) \
             VALUES (4, (SELECT n FROM k), DEFAULT), (1, '9', (WITH m AS (SELECT 'own' AS w) SELECT w FROM m)) RETURNING *",
            "4|301|dd;1|9|own",
        ),
        ("WITH m AS (SELECT 5 AS top) INSERT INTO parted (id) VALUES (6) RETURNING id, (SELECT top FROM m)", "6|5"),
        ("WITH m AS (SELECT 8 AS top) INSERT INTO parted (id, v) SELECT top, top FROM m RETURNING id, (SELECT top + 1 FROM m)", "8|9"),
        ("WITH m AS (SELECT 5 AS top) INSERT INTO parted (id, v) VALUES ((SELECT top FROM m), (SELECT top + 1 FROM m)) RETURNING id, v", "5|6"),
        ("SELECT * FROM parted ORDER BY id", "1|9|own;3|300|dd;4|301|dd;5|6|dd;6|NULL|dd;8|8|dd"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    // Each query would have its own.
    let sql = "WITH m AS (SELECT random() AS r) INSERT INTO parted VALUES (1, (SELECT r FROM m), (SELECT r FROM m))";
    assert!(said(&db, &mut s, sql).await.starts_with("0A000 "), "{sql}");
}

/// Rows a trigger's function keeps as they are, and what is refused before
/// anything is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_without_a_key_beside_triggers_and_collations() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE a (id int, v int)",
        "CREATE TABLE b (id int)",
        "INSERT INTO a VALUES (1, 10), (2, 20), (2, 20)",
        "INSERT INTO b VALUES (1), (2)",
        "CREATE FUNCTION keeps() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.v = 20 THEN RETURN NULL; END IF; RETURN NEW; END $$",
        "CREATE TRIGGER keeps BEFORE UPDATE ON a FOR EACH ROW EXECUTE FUNCTION keeps()",
        "CREATE TABLE ci (id int, n text COLLATE rdb_ci)",
        "INSERT INTO ci VALUES (1, 'x'), (1, 'X'), (2, 'y')",
        "CREATE TABLE ex (id int, v int)",
        "INSERT INTO ex VALUES (1, 1), (2, 2)",
        "CREATE TABLE sw (id int, n int)",
        "INSERT INTO sw VALUES (1, 2), (2, 1)",
        "CREATE FUNCTION keep2() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.id = 2 THEN RETURN NULL; END IF; RETURN NEW; END $$",
        "CREATE TRIGGER k BEFORE UPDATE ON ex FOR EACH ROW EXECUTE FUNCTION keep2()",
        "CREATE VIEW va AS SELECT id, v FROM a",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let sql = "MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN UPDATE SET v = a.v + 1 RETURNING a.id, a.v";
    assert_eq!(said(&db, &mut s, sql).await, "1|11");
    assert_eq!(said(&db, &mut s, "SELECT id, v FROM a ORDER BY id").await, "1|11;2|20;2|20");

    // Two rows that take each other's values, and one is kept as it is.
    let sql = "MERGE INTO ex USING sw ON ex.id = sw.id WHEN MATCHED THEN UPDATE SET id = sw.n, v = sw.n RETURNING ex.id, ex.v";
    assert_eq!(said(&db, &mut s, sql).await, "2|2");
    assert_eq!(said(&db, &mut s, "SELECT id, v FROM ex ORDER BY id").await, "2|2;2|2");

    // `x` and `X` are equal in the column, and two rows.
    for (sql, answer) in [
        ("MERGE INTO ci USING b ON ci.id = b.id WHEN MATCHED AND ascii(ci.n) = 88 THEN UPDATE SET id = 9 RETURNING ci.id, ci.n", "9|X"),
        ("SELECT id, n FROM ci ORDER BY id", "1|x;2|y;9|X"),
        ("MERGE INTO ci USING (VALUES ('X')) s(n) ON ci.n = s.n WHEN MATCHED THEN DELETE RETURNING merge_action()", "DELETE;DELETE"),
        ("SELECT id, n FROM ci", "2|y"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }

    let merge = "MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN DELETE";
    let into_view = "MERGE INTO va USING b ON va.id = b.id WHEN MATCHED AND va.v < 0 THEN DELETE";
    assert!(ok(&db, &mut s, into_view).await.is_empty());
    // Not run.
    ok(&db, &mut s, "CREATE TABLE stays (id int)").await;
    let _ = said(&db, &mut s, &format!("WITH m AS ({merge}) DROP TABLE stays")).await;
    assert_eq!(said(&db, &mut s, "SELECT count(*) FROM stays").await, "0");
    assert_eq!(said(&db, &mut s, "SELECT count(*) FROM a").await, "3");
}

/// A `WITH` query of the target's name, and the table a `MERGE` in a `WITH`
/// fills.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_beside_a_with_query_of_its_targets_name_and_one_that_fills_a_table() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE a1 (id int, v int)",
        "INSERT INTO a1 VALUES (1, 10), (2, 20)",
        "CREATE TABLE sw (id int, n int)",
        "INSERT INTO sw VALUES (1, 2), (2, 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        (
            "WITH a1 AS (SELECT 1 AS id, 50 AS v) MERGE INTO a1 AS t USING a1 ON a1.id = t.id \
             WHEN MATCHED THEN UPDATE SET v = a1.v + (SELECT max(v) FROM a1) RETURNING t.*",
            "1|100",
        ),
        (
            "WITH a1 AS (SELECT * FROM a1 WHERE id = 1), b AS (SELECT a1.id, a1.v FROM a1) MERGE INTO a1 AS t USING b \
             ON b.id = t.id AND EXISTS (SELECT 1 FROM a1 WHERE a1.id = t.id) \
             WHEN MATCHED THEN UPDATE SET v = (SELECT count(*) FROM a1) RETURNING t.id, t.v",
            "1|1",
        ),
        ("SELECT id, v FROM a1 ORDER BY id", "1|1;2|20"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    // A row of a query: NULLs when it gives none, and one row at most.
    for (sql, answer) in [
        ("MERGE INTO a1 USING sw ON a1.id = sw.id WHEN MATCHED THEN UPDATE SET (id, v) = (SELECT s.id + 10, s.n FROM sw s WHERE s.id = a1.id) RETURNING a1.*", "11|2;12|1"),
        ("MERGE INTO a1 USING sw ON a1.id = sw.id + 10 AND sw.id = 2 WHEN MATCHED THEN UPDATE SET (id, v) = (SELECT 5, 2 WHERE sw.n > 1) RETURNING a1.*", "NULL|NULL"),
        ("MERGE INTO a1 USING sw ON a1.id = 11 AND sw.id = 1 WHEN MATCHED THEN UPDATE SET (v, id) = (SELECT max(s.n), sw.id FROM sw s) RETURNING a1.*", "1|2"),
        ("MERGE INTO a1 USING sw ON a1.v IS NULL AND sw.id = 2 WHEN MATCHED THEN UPDATE SET (id, v) = (SELECT 2, 20) RETURNING a1.*", "2|20"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    let two = "MERGE INTO a1 USING sw ON a1.id = sw.id WHEN MATCHED THEN UPDATE SET (id, v) = (SELECT s.id, s.n FROM sw s)";
    assert!(said(&db, &mut s, two).await.starts_with("21000 "));
    assert_eq!(said(&db, &mut s, "SELECT id, v FROM a1 ORDER BY id").await, "1|2;2|20");
    let sql = "MERGE INTO a1 t USING sw s ON s.id = t.id AND t.id = 1 WHEN MATCHED THEN UPDATE SET v = 1 \
               RETURNING (t.v), ((s.n)), (t.v)::text, t.v AS \"cast\", (t.v) + 1";
    let (_, columns) = described(&db, &mut s, sql).await.unwrap();
    assert_eq!(columns.unwrap().into_iter().map(|c| c.0).collect::<Vec<_>>(), ["v", "n", "v", "cast", "?column?"]);
    assert_eq!(said(&db, &mut s, sql).await, "1|2|1|1|2");

    let merge = |then: &str| format!("WITH m AS (MERGE INTO a1 USING sw ON a1.id = sw.id WHEN MATCHED THEN {then} RETURNING a1.id, a1.v)");
    ok(&db, &mut s, &format!("{} SELECT id, v INTO made FROM m", merge("UPDATE SET v = 7"))).await;
    assert_eq!(said(&db, &mut s, "SELECT id, v FROM made ORDER BY id").await, "1|7;2|7");
    // The MERGE is not run for a table without its rows.
    ok(&db, &mut s, &format!("CREATE TABLE made2 AS {} SELECT v FROM m WITH NO DATA", merge("UPDATE SET v = 8"))).await;
    assert_eq!(said(&db, &mut s, "SELECT count(v) FROM made2").await, "0");
    assert_eq!(said(&db, &mut s, "SELECT id, v FROM a1 ORDER BY id").await, "1|7;2|7");
    ok(&db, &mut s, &format!("CREATE TEMP TABLE made4 AS {} SELECT v FROM m", merge("UPDATE SET v = 9"))).await;
    assert_eq!(said(&db, &mut s, "SELECT v FROM made4").await, "9;9");
    // A block takes back the table as it does the rows.
    for sql in [
        format!("{} SELECT id INTO made3 FROM m", merge("DELETE")),
        format!("CREATE TABLE made3 AS {} SELECT id FROM m", merge("DELETE")),
        "WITH q AS (SELECT id FROM a1) SELECT id INTO made3 FROM q".to_string(),
        "SELECT id INTO made3 FROM a1".to_string(),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &sql).await;
        assert_eq!(said(&db, &mut s, "SELECT count(*) FROM made3").await, "2", "{sql}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert!(said(&db, &mut s, "SELECT * FROM made3").await.starts_with("42P01 "), "{sql}");
        assert_eq!(said(&db, &mut s, "SELECT count(*) FROM a1").await, "2", "{sql}");
    }
}

/// A query among a MERGE's values reads the tables as they were before it,
/// and its own relations before the target's row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merges_values_read_the_tables_as_they_were() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE ak (id int PRIMARY KEY, v int)",
        "CREATE TABLE sw (id int, n int)",
        "INSERT INTO sw VALUES (1, 2), (2, 1), (3, 3), (4, 4), (5, 5)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (then, answer, left) in [
        ("MATCHED THEN UPDATE SET v = (SELECT max(v) FROM ak) + 1", "", "1|21;2|21;3|21"),
        ("NOT MATCHED THEN INSERT VALUES (sw.id, (SELECT max(v) FROM ak) + 1)", "", "1|2;2|20;3|5;4|21;5|21"),
        ("MATCHED THEN UPDATE SET v = (SELECT count(*) FROM ak WHERE ak.id = t.id)", "", "1|1;2|1;3|1"),
        ("MATCHED THEN UPDATE SET v = (SELECT count(*) FROM sw WHERE sw.n = t.v)", "", "1|1;2|0;3|1"),
        ("MATCHED THEN UPDATE SET v = (SELECT count(*) FROM sw WHERE sw.id > 1)", "", "1|4;2|4;3|4"),
        ("MATCHED THEN UPDATE SET v = (SELECT count(*) FROM (SELECT v FROM ak t) z WHERE z.v <= t.v)", "", "1|1;2|3;3|2"),
        ("MATCHED THEN UPDATE SET v = (SELECT max(q.id) + sw.n FROM (SELECT * FROM sw) q)", "", "1|7;2|6;3|8"),
        ("MATCHED THEN UPDATE SET v = 100 RETURNING t.id, (SELECT max(v) FROM ak)", "1|20;2|20;3|20", "1|100;2|100;3|100"),
    ] {
        ok(&db, &mut s, "DELETE FROM ak WHERE id > 0").await;
        ok(&db, &mut s, "INSERT INTO ak VALUES (1, 2), (2, 20), (3, 5)").await;
        assert_eq!(said(&db, &mut s, &format!("MERGE INTO ak AS t USING sw ON sw.id = t.id WHEN {then}")).await, answer, "{then}");
        assert_eq!(said(&db, &mut s, "SELECT id, v FROM ak ORDER BY id").await, left, "{then}");
    }
}

/// A name with a space or a mark in it is itself in what a write returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_returns_columns_whose_names_have_marks() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        r#"CREATE TABLE n1 (id int, "N x" int, "Up" int)"#,
        "INSERT INTO n1 VALUES (1, 10, 100), (2, 20, 200)",
        r#"CREATE TABLE n2 (id int, "N x" int, "Up" int)"#,
        "INSERT INTO n2 VALUES (1, 11, 101)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        (
            r#"MERGE INTO n1 USING n2 ON n1.id = n2.id WHEN MATCHED THEN UPDATE SET "N x" = n2."N x" RETURNING n1."N x", n2."N x", n2."Up""#,
            "11|11|101",
        ),
        (
            r#"WITH m AS (MERGE INTO n1 USING n2 ON n1.id = n2.id WHEN MATCHED THEN UPDATE SET "N x" = n2."Up" RETURNING n1."N x", n1."Up" AS "a.b", n1."Up") SELECT "N x", "a.b", "Up" FROM m"#,
            "101|100|100",
        ),
        (
            r#"WITH q AS (SELECT id, "N x" AS "Q q" FROM n2) MERGE INTO n1 USING q ON n1.id = q.id AND q."Q q" IN (SELECT "Q q" FROM q) WHEN MATCHED THEN UPDATE SET "N x" = q."Q q" + (SELECT max("Q q") FROM q) RETURNING n1."N x", q.*"#,
            "22|1|11",
        ),
        (
            r#"WITH m AS (UPDATE n1 SET "N x" = 5 WHERE id = 1 RETURNING "N x", "Up" AS "a.b"), k AS (SELECT "N x" FROM n1 WHERE id = 1) SELECT m."N x", "a.b", k."N x" FROM m, k"#,
            "5|100|22",
        ),
        (
            r#"MERGE INTO n1 USING (SELECT id, "N x" AS "a.b (c)" FROM n2) q ON n1.id = q.id WHEN MATCHED THEN UPDATE SET "N x" = q."a.b (c)" RETURNING n1.*, q.*"#,
            "1|11|100|1|11",
        ),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
}

/// A table whose rows have no key takes every action, a row it holds twice
/// by all its values.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_into_a_column_only_table_changes_its_rows() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE s (id int, v int)").await;
    ok(&db, &mut s, "INSERT INTO s VALUES (2, 200), (3, 300)").await;
    ok(&db, &mut s, "CREATE TABLE t (id int, v int, g text) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (2, 20, 'b'), (4, 40, NULL)").await;
    let sql = "WITH q AS (SELECT * FROM s) MERGE INTO t USING q ON t.id = q.id WHEN MATCHED THEN DELETE \
               WHEN NOT MATCHED THEN INSERT VALUES (q.id, q.v, 'n') RETURNING merge_action(), t.id";
    assert_eq!(said(&db, &mut s, sql).await, "DELETE|2;DELETE|2;INSERT|3");
    assert_eq!(said(&db, &mut s, "SELECT id, v, g FROM t ORDER BY id").await, "1|10|a;3|300|n;4|40|NULL");
    ok(&db, &mut s, "INSERT INTO s VALUES (1, NULL), (4, 5)").await;
    let sql = "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND s.v IS NULL THEN DELETE \
               WHEN MATCHED THEN UPDATE SET v = t.v + s.v, g = 'm' WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v, 'n') \
               RETURNING merge_action(), t.id, t.v";
    let mut done: Vec<String> = said(&db, &mut s, sql).await.split(';').map(str::to_string).collect();
    done.sort();
    assert_eq!(done, ["DELETE|1|10", "INSERT|2|200", "UPDATE|3|600", "UPDATE|4|45"]);
    assert_eq!(said(&db, &mut s, "SELECT id, v, g FROM t ORDER BY id").await, "2|200|n;3|600|m;4|45|m");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_lock_over_a_view_is_on_the_rows_of_its_tables() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE bk (id int PRIMARY KEY, v int, n text)",
        "INSERT INTO bk VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')",
        "CREATE TABLE bc (a int, b int, v int, PRIMARY KEY (a, b))",
        "INSERT INTO bc VALUES (1, 1, 10), (1, 2, 20)",
        "CREATE TABLE bp (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)",
        "CREATE TABLE bp1 PARTITION OF bp FOR VALUES FROM (0) TO (2)",
        "CREATE TABLE bp2 PARTITION OF bp FOR VALUES FROM (2) TO (100)",
        "INSERT INTO bp VALUES (1, 10), (2, 20)",
        "CREATE VIEW v1 AS SELECT id, v * 2 AS w, n FROM bk WHERE v >= 20",
        "CREATE VIEW v2 AS SELECT * FROM v1",
        "CREATE VIEW vj AS SELECT b.id, b.v, c.v AS cv FROM bk b JOIN bc c ON c.a = b.id",
        "CREATE VIEW vl AS SELECT b.id, c.v AS cv FROM bk b LEFT JOIN bc c ON c.a = b.id",
        "CREATE VIEW vg AS SELECT v, count(*) AS c FROM bk GROUP BY v",
        "CREATE VIEW vu AS SELECT id FROM bk UNION ALL SELECT id FROM bp",
        "CREATE VIEW vt AS SELECT id, v FROM bk ORDER BY v DESC LIMIT 2",
        "CREATE VIEW vp AS SELECT id, v FROM bp",
        "CREATE VIEW vc AS WITH q AS (SELECT id FROM bk) SELECT q.id, p.v FROM q JOIN bp p ON p.id = q.id",
        "CREATE VIEW vf AS SELECT g, b.id FROM generate_series(1, 2) g, bk b",
        "CREATE VIEW vs (p, q) AS SELECT id, n FROM bk WHERE EXISTS (SELECT 1 FROM bp WHERE bp.id = bk.id)",
        "CREATE VIEW vq AS SELECT id, v AS pay FROM bk WHERE v < 100",
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM bk",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("SELECT * FROM v1 ORDER BY id FOR UPDATE", "2|40|b;3|60|c"),
        ("SELECT * FROM v2 ORDER BY w DESC LIMIT 1 FOR UPDATE", "3|60|c"),
        ("SELECT id, cv FROM vj ORDER BY cv FOR SHARE", "1|10;1|20"),
        ("SELECT * FROM vu ORDER BY id FOR UPDATE", "1;1;2;2;3"),
        ("SELECT * FROM vt ORDER BY id FOR UPDATE", "2|20;3|30"),
        ("SELECT * FROM vp ORDER BY id FOR UPDATE", "1|10;2|20"),
        ("SELECT * FROM vc ORDER BY 1 FOR UPDATE", "1|10;2|20"),
        ("SELECT * FROM vf ORDER BY 1, 2 LIMIT 4 FOR UPDATE", "1|1;1|2;1|3;2|1"),
        ("SELECT * FROM vs ORDER BY p FOR NO KEY UPDATE", "1|a;2|b"),
        ("SELECT x.p, b.v FROM vs x JOIN bk b ON b.id = x.p ORDER BY 1 FOR UPDATE OF x NOWAIT", "1|10;2|20"),
        ("SELECT * FROM (SELECT id FROM bk WHERE v > 10) d ORDER BY 1 FOR UPDATE", "2;3"),
        ("SELECT * FROM v1 WHERE w > 40 FOR UPDATE SKIP LOCKED", "3|60|c"),
        ("SELECT v1.*, 1 AS one FROM v1 ORDER BY id FOR KEY SHARE", "2|40|b|1;3|60|c|1"),
        ("SELECT upper(n) FROM v1 ORDER BY id DESC FOR UPDATE", "C;B"),
        ("SELECT id FROM vq ORDER BY id DESC LIMIT 1 OFFSET 1 FOR UPDATE SKIP LOCKED", "2"),
        ("SELECT bk.id, z.o FROM bk, (SELECT 1 AS o) z WHERE id = 1 FOR UPDATE OF z", "1|1"),
        ("SELECT * FROM v1 WHERE id = 1 FOR UPDATE", ""),
        ("SELECT * FROM vl FOR UPDATE", "0A000 FOR UPDATE cannot be applied to the nullable side of an outer join"),
        ("SELECT * FROM vg FOR UPDATE", "0A000 FOR UPDATE is not allowed with GROUP BY clause"),
        ("SELECT * FROM (SELECT max(v) FROM bk) d FOR SHARE", "0A000 FOR SHARE is not allowed with aggregate functions"),
        ("SELECT count(*) FROM v1 FOR UPDATE", "0A000 FOR UPDATE is not allowed with aggregate functions"),
        ("SELECT * FROM mv FOR UPDATE", "42809 cannot lock rows in materialized view \"mv\""),
        ("SELECT * FROM v1 FOR UPDATE OF zz", "42P01 relation \"zz\" in FOR UPDATE clause not found in FROM clause"),
        ("SELECT * FROM bk b FOR SHARE OF bk", "42P01 relation \"bk\" in FOR SHARE clause not found in FROM clause"),
        ("SELECT * FROM bk FOR UPDATE OF public.bk", "42601 FOR UPDATE must specify unqualified relation names"),
        ("SELECT * FROM bk, generate_series(1, 1) g FOR UPDATE OF g", "0A000 FOR UPDATE cannot be applied to a function"),
        ("WITH q AS (SELECT 1 AS id) SELECT * FROM bk, q FOR UPDATE OF q", "0A000 FOR UPDATE cannot be applied to a WITH query"),
        ("SELECT id FROM bk WHERE id = 1 FOR UPDATE OF BK", "1"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    let (_, columns) = described(&db, &mut s, "SELECT * FROM v1 WHERE id = $1 FOR UPDATE").await.unwrap();
    assert_eq!(columns.unwrap().into_iter().map(|c| c.0).collect::<Vec<_>>(), ["id", "w", "n"]);

    // What another session meets.
    let mut other = session(&db);
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(said(&db, &mut s, "SELECT id FROM vq ORDER BY id LIMIT 1 FOR UPDATE").await, "1");
    for sql in ["SELECT id FROM bk WHERE id = 1 FOR SHARE NOWAIT", "SELECT id FROM vq ORDER BY id FOR UPDATE NOWAIT"] {
        assert!(said(&db, &mut other, sql).await.starts_with("55P03 "), "{sql}");
    }
    for (sql, answer) in [
        ("SELECT id FROM bk WHERE id = 2 FOR UPDATE NOWAIT", "2"),
        ("SELECT id FROM vq ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED", "2"),
        ("SELECT id FROM vq ORDER BY id FOR UPDATE SKIP LOCKED", "2;3"),
    ] {
        assert_eq!(said(&db, &mut other, sql).await, answer, "{sql}");
    }
    // The row it waits for no longer belongs, and the next is taken.
    ok(&db, &mut s, "UPDATE bk SET v = 200 WHERE id = 1").await;
    let waits = said(&db, &mut other, "SELECT id, pay FROM vq ORDER BY id LIMIT 1 FOR UPDATE");
    let commits = async {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        ok(&db, &mut s, "COMMIT").await;
    };
    let (took, ()) = tokio::join!(waits, commits);
    assert_eq!(took, "2|20");
}

/// Tables of the two tests below: `qp` in two partitions, and `qk`.
async fn partitioned(db: &Arc<Database>, s: &mut Session) {
    for sql in [
        "CREATE TABLE qp (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)",
        "CREATE TABLE qp1 PARTITION OF qp FOR VALUES FROM (0) TO (3)",
        "CREATE TABLE qp2 PARTITION OF qp FOR VALUES FROM (3) TO (10000)",
        "INSERT INTO qp VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
        "CREATE TABLE qk (id int PRIMARY KEY, n text)",
        "INSERT INTO qk VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    ] {
        ok(db, s, sql).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_lock_on_a_partitioned_table_is_on_all_its_partitions() {
    let db = db().await;
    let mut s = session(&db);
    partitioned(&db, &mut s).await;
    for sql in [
        "CREATE VIEW qu AS SELECT id FROM qk UNION SELECT id FROM qp",
        "CREATE VIEW qus AS SELECT * FROM qk JOIN qp USING (id)",
        "CREATE VIEW qna AS SELECT * FROM qk NATURAL JOIN qp",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("SELECT * FROM qp ORDER BY id FOR UPDATE", "1|10;2|20;3|30;4|40"),
        ("SELECT id FROM qp WHERE v > 10 ORDER BY v DESC LIMIT 2 FOR UPDATE", "4;3"),
        ("SELECT id FROM qp ORDER BY id LIMIT 2 OFFSET 1 FOR SHARE", "2;3"),
        ("SELECT v FROM qp ORDER BY id FOR UPDATE NOWAIT", "10;20;30;40"),
        ("SELECT q.v FROM qp q ORDER BY q.id FOR UPDATE OF q SKIP LOCKED", "10;20;30;40"),
        ("SELECT id, n, v FROM qk JOIN qp USING (id) ORDER BY 1 FOR UPDATE", "1|a|10;2|b|20;3|c|30"),
        ("SELECT id, n, v FROM qk JOIN qp USING (id) ORDER BY 1 FOR UPDATE OF qp", "1|a|10;2|b|20;3|c|30"),
        ("SELECT * FROM qus ORDER BY id FOR UPDATE", "1|a|10;2|b|20;3|c|30"),
        ("SELECT * FROM qna ORDER BY id DESC FOR UPDATE", "3|c|30;2|b|20;1|a|10"),
        ("SELECT * FROM qu ORDER BY id FOR UPDATE", "1;2;3;4"),
        ("SELECT count(*) FROM qp FOR UPDATE", "0A000 FOR UPDATE is not allowed with aggregate functions"),
        (
            "SELECT * FROM (SELECT id FROM qk UNION SELECT id FROM qp) d FOR UPDATE",
            "0A000 FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT",
        ),
        // Inside another statement.
        ("SELECT id FROM qk WHERE id IN (SELECT id FROM qp WHERE v > 10 FOR UPDATE) ORDER BY id", "2;3"),
        ("WITH q AS (SELECT id FROM qp ORDER BY id DESC LIMIT 1 FOR UPDATE SKIP LOCKED) SELECT * FROM q", "4"),
        (
            "UPDATE qp SET v = v + 1 WHERE id = (SELECT id FROM qp WHERE v > 10 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) \
             RETURNING id, v",
            "2|21",
        ),
        ("UPDATE qp SET v = v + 1 WHERE id IN (SELECT id FROM qk WHERE n > 'a' ORDER BY id FOR UPDATE) RETURNING id, v", "2|22;3|31"),
        (
            "WITH q AS (SELECT id FROM qp WHERE v > 30 ORDER BY id LIMIT 1 FOR UPDATE) \
             UPDATE qp SET v = 0 FROM q WHERE qp.id = q.id RETURNING qp.id, qp.v",
            "3|0",
        ),
        ("SELECT * FROM qp ORDER BY id", "1|10;2|22;3|0;4|40"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    let sql = "UPDATE qp SET v = $1 WHERE id = (SELECT id FROM qp ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id, v";
    let (_, columns) = described(&db, &mut s, sql).await.unwrap();
    assert_eq!(columns.unwrap().into_iter().map(|c| c.0).collect::<Vec<_>>(), ["id", "v"]);

    // What another session meets, in either partition.
    let mut other = session(&db);
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(said(&db, &mut s, "SELECT id FROM qp WHERE id IN (2, 3) ORDER BY id FOR UPDATE").await, "2;3");
    for (sql, answer) in [
        ("SELECT id FROM qp ORDER BY id FOR UPDATE SKIP LOCKED", "1;4"),
        ("SELECT id FROM qp ORDER BY id DESC LIMIT 2 FOR UPDATE SKIP LOCKED", "4;1"),
        ("SELECT id FROM qp WHERE id > 1 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED", "4"),
        ("DELETE FROM qp WHERE id IN (SELECT id FROM qp WHERE id > 1 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id", "4"),
    ] {
        assert_eq!(said(&db, &mut other, sql).await, answer, "{sql}");
    }
    for sql in ["SELECT id FROM qp ORDER BY id FOR UPDATE NOWAIT", "SELECT id FROM qp2 WHERE id = 3 FOR UPDATE NOWAIT"] {
        assert!(said(&db, &mut other, sql).await.starts_with("55P03 "), "{sql}");
    }
    ok(&db, &mut s, "COMMIT").await;

    // More rows than are named one by one in the text that reads them again.
    ok(&db, &mut s, "INSERT INTO qp SELECT g, g FROM generate_series(11, 1210) g").await;
    let all = q(&db, &mut s, "SELECT id FROM qp WHERE id > 10 ORDER BY id FOR UPDATE").await.unwrap();
    assert_eq!((all.len(), all[0][0].as_deref(), all[1199][0].as_deref()), (1200, Some("11"), Some("1210")));
    let some = q(&db, &mut s, "SELECT v, id FROM qp WHERE id > 10 ORDER BY id LIMIT 1100 OFFSET 50 FOR UPDATE").await.unwrap();
    assert_eq!((some.len(), some[0].len(), some[0][1].as_deref(), some[1099][0].as_deref()), (1100, 2, Some("61"), Some("1160")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_writes_a_partitioned_table_in_any_of_its_parts() {
    let db = db().await;
    let mut s = session(&db);
    partitioned(&db, &mut s).await;
    ok(&db, &mut s, "UPDATE qp SET v = 0 WHERE id = 3").await;
    ok(&db, &mut s, "UPDATE qp SET v = 22 WHERE id = 2").await;
    for (sql, answer) in [
        ("WITH u AS (UPDATE qp SET v = v + 1 WHERE id > 1 RETURNING id, v) SELECT * FROM u ORDER BY id", "2|23;3|1;4|41"),
        // The rows as they were, beside what was written.
        (
            "WITH u AS (UPDATE qp SET v = v + 1 RETURNING id, v) SELECT q.id, q.v, u.v FROM qp q JOIN u ON u.id = q.id ORDER BY 1",
            "1|10|11;2|23|24;3|1|2;4|41|42",
        ),
        (
            "WITH d AS (DELETE FROM qk WHERE id = 1 RETURNING id) UPDATE qp SET v = 100 FROM d WHERE qp.id = d.id RETURNING qp.*",
            "1|100",
        ),
        (
            "WITH u AS (UPDATE qp SET v = 7 WHERE id = 4 RETURNING id) INSERT INTO qp SELECT 4, 1 WHERE NOT EXISTS (SELECT 1 FROM u)",
            "",
        ),
        (
            "WITH u AS (UPDATE qp SET v = 7 WHERE id = 5 RETURNING id) INSERT INTO qp SELECT 5, 1 WHERE NOT EXISTS (SELECT 1 FROM u)",
            "",
        ),
        ("WITH d AS (DELETE FROM qp WHERE id < 3 RETURNING *) INSERT INTO qp SELECT id + 100, v FROM d", ""),
        (
            "WITH i AS (INSERT INTO qk VALUES (8, 'h') RETURNING id) DELETE FROM qp USING i WHERE qp.id = 5 RETURNING qp.id, i.id",
            "5|8",
        ),
        ("SELECT * FROM qp ORDER BY id", "3|2;4|7;101|100;102|24"),
        ("WITH m AS (UPDATE qp SET id = id + 200 WHERE id = 3 RETURNING id, v) SELECT * FROM m", "203|2"),
        ("WITH a AS (SELECT 4 AS id), b AS (UPDATE qp SET v = v + 1 FROM a WHERE qp.id = a.id RETURNING qp.*) SELECT * FROM b", "4|8"),
        ("WITH b(x, y) AS (INSERT INTO qp VALUES (5, 50) RETURNING *) SELECT y, x FROM b", "50|5"),
        ("WITH b(x, y) AS (DELETE FROM qp WHERE id = 5 RETURNING *) SELECT x, y FROM b", "5|50"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    // A row two parts would change.
    let twice = "WITH u AS (UPDATE qp SET v = 1 RETURNING id) UPDATE qp SET v = 2";
    assert!(said(&db, &mut s, twice).await.starts_with("0A000 "));
    assert_eq!(said(&db, &mut s, "SELECT min(v), max(v) FROM qp").await, "2|100");

    // What answers anew each time it is asked is asked once for both.
    ok(&db, &mut s, "CREATE SEQUENCE qs").await;
    ok(&db, &mut s, "INSERT INTO qp SELECT g, g FROM generate_series(1001, 1600) g").await;
    ok(&db, &mut s, "INSERT INTO qp VALUES (1, 1), (2, 2)").await;
    let numbered = "WITH r AS (SELECT id, nextval('qs') AS n FROM qp) UPDATE qp SET v = 0 FROM r WHERE r.id = qp.id";
    ok(&db, &mut s, numbered).await;
    assert_eq!(said(&db, &mut s, "SELECT sum(v), count(*) FROM qp").await, "0|606");
    assert_eq!(said(&db, &mut s, "SELECT nextval('qs')").await, "607");
    let one = "WITH r AS (SELECT id FROM qp ORDER BY random() LIMIT 1) DELETE FROM qp WHERE id IN (SELECT id FROM r)";
    ok(&db, &mut s, one).await;
    assert_eq!(said(&db, &mut s, "SELECT count(*) FROM qp").await, "605");
    let many = "DELETE FROM qp WHERE id IN (SELECT id FROM qp WHERE random() < 2)";
    ok(&db, &mut s, many).await;
    assert_eq!(said(&db, &mut s, "SELECT count(*) FROM qp").await, "0");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rows_tableoid_is_its_tables_oid() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE v (id int, b text)").await;
    ok(&db, &mut s, "INSERT INTO v VALUES (1, 'x'), (9, 'y')").await;
    #[cfg(feature = "columnar")]
    let stored = ["", " USING columnar", " USING column_only"];
    #[cfg(not(feature = "columnar"))]
    let stored = [""];
    for stored in stored {
        let key = if stored.ends_with("only") { "NOT NULL" } else { "PRIMARY KEY" };
        ok(&db, &mut s, &format!("CREATE TABLE u (id int {key}, a int){stored}")).await;
        ok(&db, &mut s, "INSERT INTO u VALUES (1, 1), (2, 1), (3, 2)").await;
        for (sql, answer) in [
            ("SELECT tableoid::regclass, id FROM u ORDER BY id", "u|1;u|2;u|3"),
            ("SELECT id FROM u WHERE tableoid = (SELECT oid FROM pg_class WHERE relname = 'u') ORDER BY id", "1;2;3"),
            ("SELECT id FROM u WHERE tableoid = 'u'::regclass AND a = 1 ORDER BY id", "1;2"),
            ("SELECT id FROM u WHERE tableoid <> 'u'::regclass", ""),
            ("SELECT id FROM u WHERE tableoid::regclass::text IN ('u', 'w') AND id = 2", "2"),
            ("SELECT tableoid::regclass::oid = tableoid, CAST(tableoid AS regclass) FROM u WHERE id = 1", "t|u"),
            ("SELECT tableoid::regclass, a, count(*) FROM u GROUP BY tableoid, a ORDER BY a", "u|1|2;u|2|1"),
            ("SELECT DISTINCT tableoid::regclass FROM u ORDER BY tableoid", "u"),
            ("SELECT x.tableoid::regclass, v.tableoid::regclass FROM u x JOIN v ON v.id = x.id", "u|v"),
            ("SELECT u.id, v.tableoid::regclass FROM u LEFT JOIN v ON v.id = u.id ORDER BY u.id", "1|v;2|NULL;3|NULL"),
            ("SELECT v.id, u.tableoid::regclass FROM v LEFT JOIN u ON v.id = u.id ORDER BY v.id", "1|u;9|NULL"),
            ("SELECT (SELECT count(*) FROM v WHERE v.tableoid <> u.tableoid) FROM u WHERE id = 1", "2"),
            ("SELECT n, count(*) FROM (SELECT tableoid::regclass AS n FROM u) q GROUP BY n", "u|3"),
            ("INSERT INTO u VALUES (7, 7) RETURNING tableoid::regclass, id", "u|7"),
            ("DELETE FROM u WHERE id = 7 AND tableoid = 'u'::regclass RETURNING u.tableoid::regclass, id", "u|7"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}{stored}");
        }
        let sql = "UPDATE u SET a = 5 WHERE id = 1 AND tableoid = 'u'::regclass RETURNING tableoid::regclass, *";
        assert_eq!(said(&db, &mut s, sql).await, "u|1|5", "{stored}");
        let (_, columns) = described(&db, &mut s, "SELECT tableoid, tableoid::regclass, tableoid::text AS t FROM u WHERE id = $1").await.unwrap();
        assert_eq!(columns.unwrap().into_iter().map(|c| c.0).collect::<Vec<_>>(), ["tableoid", "tableoid", "t"]);
        ok(&db, &mut s, "DROP TABLE u").await;
    }

    // One with no column that is never NULL, and names that are not read.
    ok(&db, &mut s, "CREATE TABLE u (id int PRIMARY KEY, a int)").await;
    ok(&db, &mut s, "INSERT INTO u VALUES (1, 1), (2, 1)").await;
    ok(&db, &mut s, "CREATE VIEW vw AS SELECT id, tableoid::regclass AS r FROM v").await;
    for (sql, answer) in [
        ("SELECT v.tableoid::regclass, * FROM u LEFT JOIN v ON v.id = u.id ORDER BY u.id", "v|1|1|1|x;NULL|2|1|NULL|NULL"),
        ("SELECT * FROM vw ORDER BY id", "1|v;9|v"),
        ("SELECT count(*) FROM (SELECT tableoid, id FROM u) q WHERE q.tableoid = 'u'::regclass::oid", "2"),
        ("SELECT id AS tableoid FROM u ORDER BY tableoid DESC", "2;1"),
        ("SELECT tableoid FROM u, v", "42702 column reference \"tableoid\" is ambiguous"),
        (
            "MERGE INTO u USING v ON u.id = v.id WHEN MATCHED THEN UPDATE SET a = 7 RETURNING u.tableoid::regclass, v.tableoid::regclass",
            "u|v",
        ),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    for sql in ["SELECT tableoid FROM vw", "SELECT tableoid FROM (SELECT id FROM u) q", "SELECT x.tableoid FROM u"] {
        let said = said(&db, &mut s, sql).await;
        assert!(said.starts_with("42703 ") || said.starts_with("42P01 "), "{sql}: {said}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partitioned_tables_tableoid_is_the_partitions() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE pt (id int, k int) PARTITION BY RANGE (k)",
        "CREATE TABLE p1 PARTITION OF pt FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE p2 PARTITION OF pt FOR VALUES FROM (10) TO (20)",
        "INSERT INTO pt VALUES (1, 1), (2, 2), (3, 15)",
        "CREATE TABLE u (id int PRIMARY KEY, a int)",
        "INSERT INTO u VALUES (1, 1), (4, 4)",
        "CREATE VIEW vw AS SELECT tableoid::regclass AS r, * FROM pt",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("SELECT tableoid::regclass, * FROM pt ORDER BY id", "p1|1|1;p1|2|2;p2|3|15"),
        ("SELECT tableoid::regclass, * FROM pt WHERE k = 15", "p2|3|15"),
        ("SELECT tableoid::regclass, * FROM pt WHERE k = 99", ""),
        ("SELECT p.id FROM pt p WHERE p.tableoid = 'p1'::regclass ORDER BY p.id", "1;2"),
        ("SELECT id FROM pt WHERE tableoid = (SELECT oid FROM pg_class WHERE relname = 'p2')", "3"),
        ("SELECT tableoid::regclass, count(*) FROM pt GROUP BY tableoid ORDER BY 2", "p2|1;p1|2"),
        ("SELECT tableoid::regclass AS t, sum(k) FROM pt GROUP BY 1 ORDER BY 1", "p1|3;p2|15"),
        ("SELECT DISTINCT tableoid::regclass FROM pt ORDER BY 1", "p1;p2"),
        ("SELECT max(tableoid::regclass::text) FROM pt", "p2"),
        ("SELECT u.id, pt.tableoid::regclass, pt.* FROM u LEFT JOIN pt ON pt.id = u.id ORDER BY u.id", "1|p1|1|1;4|NULL|NULL|NULL"),
        ("SELECT pt.tableoid::regclass, * FROM pt JOIN u ON u.id = pt.id", "p1|1|1|1|1"),
        ("SELECT count(*) FROM pt JOIN pg_class c ON c.oid = pt.tableoid WHERE c.relname = 'p1'", "2"),
        ("WITH c AS (SELECT tableoid::regclass AS n FROM pt) SELECT n, count(*) FROM c GROUP BY n ORDER BY n", "p1|2;p2|1"),
        ("SELECT tableoid::regclass, id, row_number() OVER (PARTITION BY tableoid ORDER BY id) FROM pt ORDER BY id", "p1|1|1;p1|2|2;p2|3|1"),
        ("SELECT * FROM vw ORDER BY id", "p1|1|1;p1|2|2;p2|3|15"),
        ("INSERT INTO pt VALUES (7, 7), (8, 18) RETURNING tableoid::regclass, id", "p1|7;p2|8"),
        ("INSERT INTO pt VALUES (9, 9) RETURNING tableoid::regclass, *", "p1|9|9"),
        ("UPDATE pt SET id = id + 100 WHERE id = 7 RETURNING tableoid::regclass, *", "p1|107|7"),
        ("DELETE FROM pt WHERE tableoid = 'p2'::regclass AND id = 8 RETURNING tableoid::regclass, id", "p2|8"),
        ("DELETE FROM pt WHERE id > 8 RETURNING pt.tableoid::regclass, id", "p1|107;p1|9"),
    ] {
        let mut found = said(&db, &mut s, sql).await;
        if sql.starts_with("DELETE") {
            let mut rows: Vec<&str> = found.split(';').collect();
            rows.sort_unstable();
            found = rows.join(";");
        }
        assert_eq!(found, answer, "{sql}");
    }
    assert_eq!(said(&db, &mut s, "SELECT count(*) FROM pt").await, "3");
    for sql in [
        "CREATE TABLE pk (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)",
        "CREATE TABLE pk1 PARTITION OF pk FOR VALUES FROM (0) TO (2)",
        "CREATE TABLE pk2 PARTITION OF pk FOR VALUES FROM (2) TO (20)",
        "INSERT INTO pk VALUES (1, 5), (2, 6)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        // Grouped, in rows where it is NULL too.
        ("SELECT tableoid::regclass, count(*) FROM pt GROUP BY ROLLUP (tableoid) ORDER BY 2", "p2|1;p1|2;NULL|3"),
        (
            "SELECT tableoid::regclass, id, count(*) FROM pt GROUP BY CUBE (tableoid, id) ORDER BY 1, 2",
            "p1|1|1;p1|2|1;p1|NULL|2;p2|3|1;p2|NULL|1;NULL|1|1;NULL|2|1;NULL|3|1;NULL|NULL|3",
        ),
        (
            "SELECT tableoid::regclass, a, count(*), GROUPING(tableoid) FROM u GROUP BY GROUPING SETS ((tableoid, a), (tableoid), ()) ORDER BY 1, 2",
            "u|1|1|0;u|4|1|0;u|NULL|2|0;NULL|NULL|2|1",
        ),
        ("SELECT p.tableoid::regclass, sum(u.a) FROM pt p JOIN u USING (id) GROUP BY ROLLUP (p.tableoid) ORDER BY 1", "p1|1;NULL|1"),
        ("SELECT tableoid::regclass, count(*) FROM u WHERE tableoid = 'u'::regclass GROUP BY ROLLUP (1) ORDER BY 1", "u|2;NULL|2"),
        ("SELECT id, tableoid::regclass FROM u GROUP BY id ORDER BY id", "1|u;4|u"),
        ("SELECT id, tableoid::regclass, count(*) FROM pk GROUP BY id ORDER BY id", "1|pk1|1;2|pk2|1"),
        ("SELECT count(*) FILTER (WHERE tableoid = 'p1'::regclass), max(tableoid::regclass::text) FROM pt", "2|p2"),
        ("SELECT count(*) OVER (), tableoid::regclass FROM u", "2|u;2|u"),
        ("SELECT max(id) AS tableoid FROM u ORDER BY tableoid", "4"),
        ("SELECT tableoid, count(*) FROM pt", "42803 column \"pt.tableoid\" MUST"),
        ("SELECT x.tableoid::regclass, count(*) FROM u x", "42803 column \"x.tableoid\" MUST"),
        ("SELECT count(*) FROM u HAVING tableoid = 1", "42803 column \"u.tableoid\" MUST"),
        ("SELECT a, u.tableoid FROM pt JOIN u USING (id) GROUP BY a", "42803 column \"u.tableoid\" MUST"),
        // Beside a `*` over a join that merges columns.
        ("SELECT pt.tableoid::regclass, * FROM pt JOIN u USING (id)", "p1|1|1|1"),
        ("SELECT pt.tableoid::regclass, * FROM u NATURAL JOIN pt", "p1|1|1|1"),
        ("SELECT pt.tableoid::regclass, * FROM u FULL JOIN pt USING (id) ORDER BY id", "p1|1|1|1;p1|2|NULL|2;p2|3|NULL|15;NULL|4|4|NULL"),
        (
            "SELECT x.tableoid::regclass, y.tableoid::regclass, * FROM pt x NATURAL JOIN pt y ORDER BY id",
            "p1|p1|1|1;p1|p1|2|2;p2|p2|3|15",
        ),
        ("SELECT x.id FROM pt x NATURAL JOIN pt AS y WHERE x.tableoid = y.tableoid ORDER BY 1", "1;2;3"),
        // Of the partition a row is in once it is written.
        ("UPDATE pt SET k = 19 WHERE id = 1 RETURNING tableoid::regclass, *", "p2|1|19"),
        ("UPDATE pt x SET k = k - 9 WHERE id = 1 RETURNING x.tableoid::regclass::text || '!', x.k", "p2!|10"),
        (
            "MERGE INTO u USING pt ON pt.id = u.id WHEN MATCHED THEN UPDATE SET a = 0 RETURNING pt.tableoid::regclass, *",
            "p2|1|10|1|0",
        ),
        (
            "MERGE INTO u USING pt ON pt.id = u.id AND pt.tableoid = 'p2'::regclass WHEN MATCHED THEN DELETE \
             WHEN NOT MATCHED THEN INSERT VALUES (pt.id + 10, pt.tableoid::int * 0) \
             RETURNING pt.tableoid::regclass, u.tableoid::regclass, u.*",
            "p1|u|12|0;p2|u|13|0;p2|u|1|0",
        ),
        (
            "MERGE INTO pt USING u ON u.id = pt.id + 10 WHEN MATCHED AND pt.tableoid = 'p1'::regclass THEN UPDATE SET id = 9 \
             WHEN MATCHED THEN DELETE RETURNING merge_action(), pt.tableoid::regclass, pt.*",
            "DELETE|p2|3|15;UPDATE|p1|9|2",
        ),
        (
            "MERGE INTO pt USING (VALUES (50, 11), (51, 3)) v(i, n) ON pt.id = v.i WHEN NOT MATCHED THEN INSERT VALUES (i, n) \
             RETURNING pt.tableoid::regclass, pt.*",
            "p1|51|3;p2|50|11",
        ),
        (
            "MERGE INTO pt USING (VALUES (50)) v(i) ON pt.id = v.i WHEN MATCHED THEN UPDATE SET k = 5 \
             RETURNING pt.tableoid::regclass, pt.*",
            "p1|50|5",
        ),
        ("SELECT tableoid::regclass, * FROM pt ORDER BY id", "p2|1|10;p1|9|2;p1|50|5;p1|51|3"),
    ] {
        let mut found = said(&db, &mut s, sql).await;
        // A MERGE's rows come in no order of their own.
        if sql.starts_with("MERGE") {
            let mut rows: Vec<&str> = found.split(';').collect();
            rows.sort_unstable();
            found = rows.join(";");
        }
        let answer = answer.replace("MUST", "must appear in the GROUP BY clause or be used in an aggregate function");
        assert_eq!(found, answer, "{sql}");
    }
    let (_, columns) = described(&db, &mut s, "SELECT tableoid::regclass, * FROM pt WHERE k = $1").await.unwrap();
    assert_eq!(columns.unwrap().into_iter().map(|c| c.0).collect::<Vec<_>>(), ["tableoid", "id", "k"]);
}

#[tokio::test]
async fn an_upsert_names_the_expression_of_a_unique_index() {
    let db = db().await;
    let mut s = session(&db);
    #[allow(unused_mut)]
    let mut kinds = vec![""];
    #[cfg(feature = "columnar")]
    kinds.push(" USING columnar");
    for kind in kinds {
        for sql in [
            format!("CREATE TABLE oc (id int PRIMARY KEY, a text, v int){kind}"),
            "CREATE UNIQUE INDEX oc_l ON oc (lower(a))".to_string(),
            "INSERT INTO oc VALUES (1, 'Ab', 1)".to_string(),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        for (sql, answer) in [
            ("INSERT INTO oc VALUES (2, 'aB', 2) ON CONFLICT (lower(a)) DO UPDATE SET v = oc.v + excluded.v RETURNING *", "1|Ab|3"),
            ("INSERT INTO oc VALUES (2, 'aB', 2), (3, 'n', 3), (4, 'N', 4) ON CONFLICT (LOWER( \"a\" )) DO NOTHING RETURNING *", "3|n|3"),
            ("INSERT INTO oc SELECT 9, 'AB', 100 ON CONFLICT (lower(a)) DO UPDATE SET a = 'ab2', v = excluded.v WHERE oc.id = 1 RETURNING id, a, v", "1|ab2|100"),
            (
                "WITH x AS (INSERT INTO oc VALUES (5, 'N', 2), (6, 'r', 1) ON CONFLICT (lower(a)) DO UPDATE SET v = oc.v + 1 \
                 RETURNING *) SELECT * FROM x ORDER BY id",
                "3|n|4;6|r|1",
            ),
            ("SELECT * FROM oc ORDER BY id", "1|ab2|100;3|n|4;6|r|1"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{kind}: {sql}");
        }
        for (sql, code) in [
            // Two rows of one key, one of them written by this statement.
            ("INSERT INTO oc VALUES (7, 'x', 2), (8, 'X', 2) ON CONFLICT (lower(a)) DO UPDATE SET v = 0", "21000"),
            // The row the first made `z`, met by the second.
            ("INSERT INTO oc VALUES (7, 'R', 2), (8, 'Z', 2) ON CONFLICT (lower(a)) DO UPDATE SET a = 'z'", "21000"),
            // A clash on another key is not the clause's.
            ("INSERT INTO oc VALUES (1, 'zz', 2) ON CONFLICT (lower(a)) DO NOTHING", "23505"),
            ("INSERT INTO oc VALUES (9, 'n', 2) ON CONFLICT (upper(a)) DO NOTHING", "42P10"),
            ("INSERT INTO oc VALUES (9, 'n', 2) ON CONFLICT (id, lower(a)) DO NOTHING", "42P10"),
        ] {
            let answer = said(&db, &mut s, sql).await;
            assert!(answer.starts_with(code), "{kind}: {sql}: {answer}");
        }
        assert_eq!(said(&db, &mut s, "SELECT * FROM oc ORDER BY id").await, "1|ab2|100;3|n|4;6|r|1");
        ok(&db, &mut s, "DROP TABLE oc").await;
    }
}

#[tokio::test]
async fn an_upsert_names_a_partial_index_over_an_expression() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE op (id int PRIMARY KEY, a text, v int)",
        "CREATE UNIQUE INDEX op_p ON op (upper(a), v) WHERE v > 5",
        "INSERT INTO op VALUES (1, 'q', 7), (2, 'q', 1)",
        "CREATE TABLE od (id int, a text, v int) PARTITION BY RANGE (id)",
        "CREATE TABLE od1 PARTITION OF od FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE od2 PARTITION OF od FOR VALUES FROM (10) TO (20)",
        "CREATE UNIQUE INDEX od_l ON od (id, lower(a))",
        "INSERT INTO od VALUES (1, 'Q', 1), (11, 'R', 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("INSERT INTO op VALUES (3, 'Q', 7), (4, 'Q', 1) ON CONFLICT (upper(a), v) WHERE v > 5 DO NOTHING RETURNING *", "4|Q|1"),
        ("INSERT INTO op VALUES (5, 'Q', 7) ON CONFLICT (upper(a), v) WHERE v > 5 DO UPDATE SET v = 101, a = 'w' RETURNING *", "1|w|101"),
        (
            "INSERT INTO od VALUES (1, 'q', 2), (11, 'r', 3), (12, 'q', 4) ON CONFLICT (id, lower(a)) DO UPDATE SET v = od.v + excluded.v \
             RETURNING id, a, v",
            "1|Q|3;11|R|4;12|q|4",
        ),
        ("INSERT INTO od VALUES (1, 'q', 2), (13, 'n', 3) ON CONFLICT (id, lower(a)) DO NOTHING RETURNING id, a, v", "13|n|3"),
        ("SELECT id, a, v FROM od ORDER BY id", "1|Q|3;11|R|4;12|q|4;13|n|3"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    for (sql, code) in [
        // Without its predicate the clause names no index.
        ("INSERT INTO op VALUES (6, 'W', 101) ON CONFLICT (upper(a), v) DO NOTHING", "42P10"),
        ("INSERT INTO od VALUES (14, 'q', 2), (14, 'Q', 3) ON CONFLICT (id, lower(a)) DO UPDATE SET v = 0", "21000"),
    ] {
        let answer = said(&db, &mut s, sql).await;
        assert!(answer.starts_with(code), "{sql}: {answer}");
    }
}

#[tokio::test]
async fn an_upsert_by_an_expression_beside_triggers() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE ot (id int PRIMARY KEY, a text, v int)",
        "CREATE UNIQUE INDEX ot_l ON ot (lower(a))",
        "INSERT INTO ot VALUES (1, 'w', 101)",
        "CREATE FUNCTION ot_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v = NEW.v + 1; RETURN NEW; END $$",
        "CREATE TRIGGER ot_t BEFORE INSERT OR UPDATE ON ot FOR EACH ROW EXECUTE FUNCTION ot_f()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("INSERT INTO ot VALUES (20, 'W', 5) ON CONFLICT (lower(a)) DO UPDATE SET v = ot.v + excluded.v RETURNING *", "1|w|108"),
        ("INSERT INTO ot VALUES (20, 'W', 5), (21, 'new', 1) ON CONFLICT (lower(a)) DO NOTHING RETURNING *", "21|new|2"),
        ("SELECT * FROM ot ORDER BY id", "1|w|108;21|new|2"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
}

#[tokio::test]
async fn a_joined_write_beside_triggers_returns_the_other_relations_columns() {
    let db = db().await;
    let mut s = session(&db);
    #[allow(unused_mut)]
    let mut kinds = vec![""];
    #[cfg(feature = "columnar")]
    kinds.push(" USING columnar");
    for sql in [
        "CREATE TABLE rs (id int, tag text, \"N x\" int[])",
        "INSERT INTO rs VALUES (1, 'a', '{1,2}'), (2, NULL, NULL), (9, 'z', '{}')",
        "CREATE FUNCTION rt_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; \
         NEW.v = NEW.v + 1; RETURN NEW; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for kind in kinds {
        for sql in [
            format!("CREATE TABLE rt (id int PRIMARY KEY, v int){kind}"),
            "INSERT INTO rt VALUES (1, 10), (2, 20), (3, 30)".to_string(),
            "CREATE TRIGGER rt_t BEFORE UPDATE OR DELETE ON rt FOR EACH ROW EXECUTE FUNCTION rt_f()".to_string(),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        for (sql, answer) in [
            ("UPDATE rt SET v = 0 FROM rs WHERE rs.id = rt.id AND rt.id = 1 RETURNING *", "1|1|1|a|{1,2}"),
            (
                "UPDATE rt AS t SET v = s.id * 100 FROM rs AS s WHERE s.id = t.id AND t.id = 1 \
                 RETURNING t.id, upper(s.tag) AS u, old.v, t.v + s.id, s.*, tag",
                "1|A|1|102|1|a|{1,2}|a",
            ),
            (
                "UPDATE rt SET v = 5 FROM rs s JOIN (SELECT 1 AS k) x ON x.k = s.id WHERE s.id = rt.id \
                 RETURNING rt.v, x.k, (SELECT count(*) FROM rs WHERE rs.id < s.id + 1), *",
                "6|1|1|1|6|1|a|{1,2}|1",
            ),
            (
                "UPDATE rt SET v = 7 FROM (VALUES (3, 'three'), (4, 'four')) AS d(id, w) WHERE d.id = rt.id RETURNING w, d.id, rt.*",
                "three|3|3|8",
            ),
            ("WITH q AS (SELECT 2 AS id, 'q' AS w) UPDATE rt SET v = 8 FROM q WHERE q.id = rt.id RETURNING q.w, rt.v", "q|9"),
            ("UPDATE rt SET v = 7 FROM rs WHERE rs.id = rt.id AND rs.id > 10 RETURNING rs.tag", ""),
            ("DELETE FROM rt USING rs WHERE rs.id = rt.id AND rt.id = 1 RETURNING rt.id, rs.tag, rs.\"N x\"", "1|a|{1,2}"),
            ("SELECT * FROM rt ORDER BY id", "2|9;3|8"),
        ] {
            assert_eq!(said(&db, &mut s, sql).await, answer, "{kind}: {sql}");
        }
        for (sql, code) in [
            ("UPDATE rt SET v = 7 FROM rs WHERE rs.id = rt.id RETURNING id, rs.tag", "42702"),
            ("UPDATE rt SET v = 7 FROM rs WHERE rs.id = rt.id RETURNING rs.nosuch", "42703"),
        ] {
            let answer = said(&db, &mut s, sql).await;
            assert!(answer.starts_with(code), "{kind}: {sql}: {answer}");
        }
        ok(&db, &mut s, "DROP TABLE rt").await;
    }
}

/// Keys that change places are refused for the unique key, as in PostgreSQL:
/// no action has two of them to exchange.
#[tokio::test]
async fn keys_that_change_places_are_refused_before_their_actions() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE xp (k text COLLATE rdb_ci PRIMARY KEY, n int)",
        "CREATE TABLE xc (id int PRIMARY KEY, k text COLLATE rdb_ci REFERENCES xp ON UPDATE CASCADE, v int)",
        "INSERT INTO xp VALUES ('a', 1), ('B', 2)",
        "INSERT INTO xc VALUES (1, 'A', 0), (2, 'b', 0)",
        "CREATE FUNCTION xc_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v = NEW.v + 1; RETURN NEW; END $$",
        "CREATE TRIGGER xc_t BEFORE UPDATE ON xc FOR EACH ROW EXECUTE FUNCTION xc_f()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let answer = said(&db, &mut s, "UPDATE xp SET k = CASE n WHEN 1 THEN 'B' ELSE 'A' END").await;
    assert!(answer.starts_with("23505"), "{answer}");
    assert_eq!(said(&db, &mut s, "SELECT * FROM xc ORDER BY id").await, "1|A|0;2|b|0");
    ok(&db, &mut s, "UPDATE xp SET k = CASE n WHEN 1 THEN 'x' ELSE 'A' END").await;
    assert_eq!(said(&db, &mut s, "SELECT * FROM xc ORDER BY id").await, "1|x|1;2|A|1");
}

/// A signal to another session is sent for the rows the statement reaches,
/// and for no other: which sessions each statement ended.
#[tokio::test]
async fn a_signal_is_sent_for_the_rows_that_are_reached() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sone (n INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO sone VALUES (2)").await;
    ok(&db, &mut s, "CREATE TABLE snone (n INT PRIMARY KEY)").await;
    let mut kinds = vec![""];
    if cfg!(feature = "columnar") {
        kinds.extend([" USING columnar", " USING column_only"]);
    }
    kinds.push(" PARTITION BY RANGE (n)");
    const F: &str = "pg_terminate_backend";
    for kind in kinds {
        ok(&db, &mut s, &format!("CREATE TABLE sg (n INT, pid INT){kind}")).await;
        let parts = kind.contains("PARTITION");
        if parts {
            ok(&db, &mut s, "CREATE TABLE sg_1 PARTITION OF sg FOR VALUES FROM (1) TO (2)").await;
            ok(&db, &mut s, "CREATE TABLE sg_2 PARTITION OF sg FOR VALUES FROM (2) TO (9)").await;
        }
        let mut cases: Vec<(String, &str, &[i32])> = vec![
            (format!("SELECT n, CASE WHEN n = 2 THEN {F}(pid) END FROM sg ORDER BY n"), "1|NULL;2|t;3|NULL", &[2][..]),
            (format!("SELECT n, coalesce(n = 3, {F}(pid)) FROM sg ORDER BY n"), "1|f;2|f;3|t", &[][..]),
            (format!("SELECT count(*) FILTER (WHERE n > 1 AND {F}(pid)) FROM sg"), "2", &[2, 3][..]),
            (format!("SELECT n FROM sg WHERE n = 1 OR {F}(pid) ORDER BY n"), "1;2;3", &[2, 3][..]),
            (format!("SELECT n FROM sg WHERE n <> 2 ORDER BY {F}(pid), n"), "1;3", &[1, 3][..]),
            (format!("SELECT t.n FROM sg t JOIN sone o ON o.n = t.n AND {F}(t.pid)"), "2", &[2][..]),
            (format!("SELECT t.n, x.ok FROM sg t, LATERAL (SELECT {F}(t.pid) AS ok) x WHERE t.n = 3"), "3|t", &[3][..]),
            (format!("SELECT t.n, ok FROM sg t, {F}(t.pid) AS ok ORDER BY n"), "1|t;2|t;3|t", &[1, 2, 3][..]),
            (format!("SELECT n, (SELECT {F}(t.pid) WHERE t.n = 1) FROM sg t ORDER BY n"), "1|t;2|NULL;3|NULL", &[1][..]),
            (format!("SELECT * FROM (SELECT n, {F}(pid) AS ok FROM sg) x WHERE n = 2"), "2|t", &[2][..]),
            (format!("SELECT n, count(*) FROM sg GROUP BY n, pid HAVING n > 1 AND {F}(pid) ORDER BY n"), "2|1;3|1", &[2, 3][..]),
            (format!("SELECT (SELECT count({F}(pid)) FROM sg WHERE n < 3)"), "2", &[1, 2][..]),
            (format!("SELECT EXISTS (SELECT {F}(pid) FROM sg)"), "t", &[][..]),
            (format!("WITH v AS (SELECT {F}(pid) FROM sg) SELECT 1"), "1", &[][..]),
            // A subquery of the row, for the rows that ask for it.
            (
                format!("SELECT t.n, CASE WHEN t.n = 2 THEN (SELECT count({F}(s.pid)) FROM sg s WHERE s.n = t.n) END FROM sg t ORDER BY n"),
                "1|NULL;2|1;3|NULL",
                &[2][..],
            ),
            (
                format!("SELECT t.n, (SELECT {F}(s.pid) FROM sg s WHERE s.n = t.n) AS ok FROM sg t WHERE t.n > 1 ORDER BY n"),
                "2|t;3|t",
                &[2, 3][..],
            ),
            (
                format!(
                    "SELECT t.n, CASE WHEN t.n = 3 OR t.n IS NULL THEN (SELECT {F}(s.pid) FROM sg s WHERE s.n = t.n) ELSE false END \
                     FROM sg t WHERE t.n <> 1 ORDER BY n"
                ),
                "2|f;3|t",
                &[3][..],
            ),
        ];
        if !parts {
            cases.push((format!("SELECT n FROM sg WHERE n < 3 AND {F}(pid) LIMIT 1"), "1", &[1][..]));
        }
        // The pids are constants of the statement: they are judged for a row
        // too, and a relation without one judges none.
        for (sql, answer, ended) in [
            ("SELECT 1 FROM snone WHERE false OR pg_terminate_backend(PID1)", "", &[][..]),
            ("SELECT CASE WHEN true THEN pg_terminate_backend(PID1) END FROM snone", "", &[][..]),
            ("SELECT CASE WHEN 1 = 2 THEN pg_terminate_backend(PID1) ELSE pg_terminate_backend(PID2) END AS x", "t", &[2][..]),
            ("SELECT CASE WHEN true THEN pg_terminate_backend(-5) END AS x", "f", &[][..]),
        ] {
            if kind.is_empty() {
                cases.push((sql.to_string(), answer, ended));
            }
        }
        for (sql, answer, ended) in cases {
            let others: Vec<_> = (1..=3u8).map(|n| crate::core::cancel::register_session([9, 9, 9, n])).collect();
            for other in &others {
                other.session.activity.lock().unwrap().database = db.name.clone();
            }
            let pid = |n: usize| others[n - 1].session.pid();
            ok(&db, &mut s, "DELETE FROM sg WHERE n > 0").await;
            ok(&db, &mut s, &format!("INSERT INTO sg VALUES (1, {}), (2, {}), (3, {})", pid(1), pid(2), pid(3))).await;
            let sql = sql.replace("PID1", &pid(1).to_string()).replace("PID2", &pid(2).to_string());
            assert_eq!(said(&db, &mut s, &sql).await, answer, "{kind}: {sql}");
            let gone: Vec<i32> = (1..=3).filter(|n| others[*n as usize - 1].session.is_terminated()).collect();
            assert_eq!(gone, ended, "{kind}: {sql}");
        }
        // Where the engine reads further than PostgreSQL, nobody is signalled.
        let other = crate::core::cancel::register_session([9, 9, 9, 9]);
        other.session.activity.lock().unwrap().database = db.name.clone();
        ok(&db, &mut s, "DELETE FROM sg WHERE n > 0").await;
        ok(&db, &mut s, &format!("INSERT INTO sg VALUES (1, {0}), (2, {0})", other.session.pid())).await;
        let mut refused = vec![
            "SELECT t.n FROM sg t JOIN sone o ON true WHERE pg_terminate_backend(t.pid) LIMIT 1",
            "SELECT n, CASE WHEN n > 5 THEN (SELECT count(pg_terminate_backend(pid)) FROM sg) END FROM sg",
            "SELECT t.n, CASE WHEN t.n > 5 THEN 1 ELSE (SELECT count(pg_terminate_backend(s.pid)) FROM sg s WHERE s.n = t.n) END FROM sg t",
            "SELECT t.n, (SELECT count(pg_terminate_backend(s.pid)) FROM sg s WHERE s.n = t.n) FROM sg t WHERE n > 5",
            "SELECT t.n, (SELECT count(*) FROM sg s WHERE s.n = t.n AND pg_terminate_backend(s.pid)) FROM sg t WHERE t.n > 5",
            "SELECT n, pg_terminate_backend(max(pid)) FROM sg GROUP BY n",
            "SELECT CASE WHEN n > 5 THEN pg_terminate_backend(pid, 100) END FROM sg",
        ];
        if parts {
            refused.push("SELECT n FROM sg WHERE pg_terminate_backend(pid) LIMIT 1");
        }
        for sql in refused {
            let answer = said(&db, &mut s, sql).await;
            assert!(answer.starts_with("0A000"), "{kind}: {sql}: {answer}");
            assert!(!other.session.is_terminated(), "{kind}: {sql}");
        }
        ok(&db, &mut s, "DROP TABLE sg").await;
    }
    // Nobody signals by the engine's own function.
    let answer = said(&db, &mut s, "SELECT rdb_signal_backend('0', 0, 1)").await;
    assert!(answer.starts_with("42501"), "{answer}");
}

/// A list of indexes lost its first alone, a column named twice kept one of
/// its values, and a view was made whose condition names no column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lists_are_read_to_their_end() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE li (id int PRIMARY KEY, a int, b int, c text)",
        "CREATE INDEX li_a ON li (a)",
        "CREATE INDEX li_b ON li (b)",
        "CREATE UNIQUE INDEX li_ab ON li (a, b)",
        "CREATE INDEX li_e ON li ((a + 1))",
        "CREATE INDEX li_c ON li (c)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let left = "SELECT indexname FROM pg_indexes WHERE tablename = 'li' ORDER BY 1";
    // All of them or none.
    assert!(said(&db, &mut s, "DROP INDEX li_a, li_b, li_pkey").await.starts_with("2BP01"));
    assert_eq!(said(&db, &mut s, left).await, "li_a;li_ab;li_b;li_c;li_e;li_pkey");
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DROP INDEX li_a, public.\"li_b\"").await;
    assert_eq!(said(&db, &mut s, left).await, "li_ab;li_c;li_e;li_pkey");
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut s, "DROP INDEX IF EXISTS li_a, nosuch, li_b, li_ab, li_e CASCADE").await;
    assert_eq!(said(&db, &mut s, left).await, "li_c;li_pkey");
    for (sql, answer) in [
        ("INSERT INTO li (id, a, id) VALUES (1, 2, 3)", "42701 column \"id\" specified more than once"),
        ("INSERT INTO li (id, a, A) SELECT 1, 2, 3", "42701 column \"a\" specified more than once"),
        ("CREATE VIEW lv AS SELECT id FROM li WHERE zz = 1", "42703 column \"zz\" does not exist"),
        ("CREATE VIEW lv AS SELECT id + zz AS q FROM li", "42703 column \"zz\" does not exist"),
        ("CREATE TABLE lt AS SELECT id + zz AS q FROM li", "42703 column \"zz\" does not exist"),
        ("SELECT count(*) FROM li", "0"),
    ] {
        assert_eq!(said(&db, &mut s, sql).await, answer, "{sql}");
    }
    // What is no unknown name: an alias after a keyword, a word of a clause.
    for (at, query) in [
        "SELECT current_user u, id FROM li",
        "SELECT a FROM li GROUP BY GROUPING SETS ((a), ())",
        "SELECT (ROW(1, 2)).f1 one",
    ]
    .iter()
    .enumerate()
    {
        ok(&db, &mut s, &format!("CREATE VIEW ln{at} AS {query}")).await;
    }
}
