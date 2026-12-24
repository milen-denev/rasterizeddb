//! Foreign keys that reference a column-only table: each script is given to
//! a row table too, and both answer as PostgreSQL 18 does. The referenced
//! rows lie in row groups, wait in the row files, or both.

use super::columnar_marks_tests::{SWITCH, line, move_now};
use super::columnar_tests::{one, tag};
use super::owner_tests::{Session, ok, session};
use super::*;
use std::time::Duration;

/// The tag of `sql`, or its error's code and message.
async fn said(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match tag(db, s, sql).await {
        Ok(tag) => tag,
        Err(text) => {
            let field = |f: char| text.split('\0').find_map(|p| p.strip_prefix(f)).unwrap_or_default().to_string();
            format!("{} {}", field('C'), field('M'))
        }
    }
}

/// How the referenced table keeps its rows.
const LIES: [&str; 4] = ["heap", "waiting", "groups", "both"];

fn using(lies: &str) -> &'static str {
    if lies == "heap" { "" } else { " USING column_only" }
}

/// Every action of a foreign key, on a DELETE, an UPDATE of the key, an
/// upsert, a MERGE and a TRUNCATE.
#[tokio::test(flavor = "multi_thread")]
async fn every_action_reaches_the_rows_that_reference() {
    let _on = SWITCH.read().await;
    for lies in LIES {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE rp (id INT PRIMARY KEY, code TEXT UNIQUE, v INT){}", using(lies))).await;
        ok(&db, &mut s, "INSERT INTO rp SELECT i, 'c' || i, 0 FROM generate_series(0, 20) i").await;
        if lies == "both" || lies == "groups" {
            move_now(&db, "rp").await;
        }
        ok(&db, &mut s, "INSERT INTO rp SELECT i, 'c' || i, 0 FROM generate_series(21, 40) i").await;
        if lies == "groups" {
            move_now(&db, "rp").await;
        }
        for sql in [
            "CREATE TABLE rc1 (id INT, p INT REFERENCES rp)",
            "CREATE TABLE rc2 (id INT, p INT)",
            "ALTER TABLE rc2 ADD FOREIGN KEY (p) REFERENCES rp ON DELETE CASCADE ON UPDATE CASCADE",
            "CREATE TABLE rc3 (id INT, p TEXT REFERENCES rp (code) ON DELETE SET NULL ON UPDATE SET NULL)",
            "CREATE TABLE rc4 (id INT, p INT DEFAULT 0 REFERENCES rp ON DELETE SET DEFAULT ON UPDATE SET DEFAULT)",
            "CREATE TABLE rc5 (id INT, p INT REFERENCES rp ON DELETE RESTRICT ON UPDATE RESTRICT)",
            "INSERT INTO rc1 VALUES (1, 1), (2, 35)",
            "INSERT INTO rc2 VALUES (1, 2), (2, 32), (3, 32), (4, 3)",
            "INSERT INTO rc3 VALUES (1, 'c4'), (2, 'c34'), (3, 'c5')",
            "INSERT INTO rc4 VALUES (1, 6), (2, 36), (3, 7)",
            "INSERT INTO rc5 VALUES (1, 8), (2, 38)",
        ] {
            ok(&db, &mut s, sql).await;
        }
        for (sql, want) in [
            ("INSERT INTO rc1 VALUES (3, 99)", "23503 insert or update on table \"rc1\" violates foreign key constraint \"rc1_p_fkey\""),
            ("INSERT INTO rc3 VALUES (4, 'none')", "23503 insert or update on table \"rc3\""),
            ("UPDATE rc1 SET p = 41 WHERE id = 1", "23503 insert or update on table \"rc1\""),
            ("DELETE FROM rp WHERE id = 35", "23503 update or delete on table \"rp\" violates foreign key constraint \"rc1_p_fkey\" on table \"rc1\""),
            ("DELETE FROM rp WHERE id IN (2, 32)", "DELETE 2"),
            ("DELETE FROM rp WHERE code IN ('c4', 'c34')", "DELETE 2"),
            ("DELETE FROM rp WHERE id IN (6, 36)", "DELETE 2"),
            ("DELETE FROM rp WHERE id IN (8, 9)", "23001 update or delete on table \"rp\" violates RESTRICT setting"),
            ("UPDATE rp SET id = id + 100 WHERE id = 1", "23503 update or delete on table \"rp\""),
            ("UPDATE rp SET v = 1 WHERE id = 1", "UPDATE 1"),
            ("UPDATE rp SET id = id + 100 WHERE id IN (3, 7)", "UPDATE 2"),
            ("UPDATE rp SET code = 'new' WHERE id = 5", "UPDATE 1"),
            ("UPDATE rp SET id = 138 WHERE id = 38", "23001 update or delete on table \"rp\" violates RESTRICT setting"),
            ("TRUNCATE rp", "0A000 cannot truncate a table referenced in a foreign key constraint"),
            ("DROP TABLE rp", "2BP01 cannot drop table rp because other objects depend on it"),
            ("INSERT INTO rp VALUES (1, 'z', 1) ON CONFLICT (id) DO UPDATE SET id = 201", "23503 update or delete on table \"rp\""),
            ("MERGE INTO rp USING (VALUES (35)) s(k) ON rp.id = s.k WHEN MATCHED THEN DELETE", "23503 update or delete on table \"rp\""),
        ] {
            let got = said(&db, &mut s, sql).await;
            assert!(got.starts_with(want), "{lies}: {sql}: {got}");
        }
        assert_eq!(line(&db, &mut s, "SELECT count(*), sum(id), sum(v) FROM rp").await, "35|906|1", "{lies}");
        for (t, want) in [("rc2", "4=103"), ("rc3", "1=-,2=-,3=-"), ("rc4", "1=0,2=0,3=0"), ("rc1", "1=1,2=35")] {
            let rows = format!("SELECT string_agg(id || '=' || coalesce(p::text, '-'), ',' ORDER BY id) FROM {t}");
            assert_eq!(one(&db, &mut s, &rows).await, want, "{lies}: {t}");
        }
        ok(&db, &mut s, "TRUNCATE rp CASCADE").await;
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM rc5").await, "0", "{lies}");

        // A table that references itself.
        ok(&db, &mut s, &format!("CREATE TABLE tree (id INT PRIMARY KEY, up INT REFERENCES tree ON DELETE CASCADE){}", using(lies))).await;
        ok(&db, &mut s, "INSERT INTO tree VALUES (1, 1), (2, 3), (3, 2), (4, 1), (5, 4), (6, NULL)").await;
        if lies == "groups" {
            move_now(&db, "tree").await;
        }
        assert!(said(&db, &mut s, "INSERT INTO tree VALUES (7, 8)").await.starts_with("23503"), "{lies}");
        assert_eq!(said(&db, &mut s, "DELETE FROM tree WHERE id = 4").await, "DELETE 1", "{lies}");
        let rows = "SELECT string_agg(id || '=' || coalesce(up::text, '-'), ',' ORDER BY id) FROM tree";
        assert_eq!(one(&db, &mut s, rows).await, "1=1,2=3,3=2,6=-", "{lies}");
        assert_eq!(said(&db, &mut s, "DELETE FROM tree WHERE id = 1").await, "DELETE 1", "{lies}");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM tree").await, "3", "{lies}");
    }
}

/// Two sessions, one that takes the referenced row and one that comes to
/// reference it: the second waits for how the first ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_referenced_row_is_held_against_another_session() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for lies in LIES {
        let (p, c) = (format!("p_{lies}"), format!("c_{lies}"));
        ok(&db, &mut a, &format!("CREATE TABLE {p} (id INT PRIMARY KEY, v INT){}", using(lies))).await;
        ok(&db, &mut a, &format!("INSERT INTO {p} SELECT i, 0 FROM generate_series(1, 20) i")).await;
        if lies != "heap" && lies != "waiting" {
            move_now(&db, &p).await;
        }
        ok(&db, &mut a, &format!("CREATE TABLE {c} (p INT REFERENCES {p} (id))")).await;
        let mut key = 0;
        for (first, second) in [
            ("INSERT INTO {c} VALUES ({k})", "DELETE FROM {p} WHERE id = {k}"),
            ("INSERT INTO {c} VALUES ({k})", "UPDATE {p} SET id = id + 1000 WHERE id = {k}"),
            ("DELETE FROM {p} WHERE id = {k}", "INSERT INTO {c} VALUES ({k})"),
            ("UPDATE {p} SET id = id + 2000 WHERE id = {k}", "INSERT INTO {c} VALUES ({k})"),
        ] {
            for end in ["COMMIT", "ROLLBACK"] {
                key += 1;
                let write = |sql: &str| sql.replace("{p}", &p).replace("{c}", &c).replace("{k}", &key.to_string());
                let (first, second) = (write(first), write(second));
                let case = format!("{lies}: {first}; {end}; {second}");
                ok(&db, &mut a, "BEGIN").await;
                ok(&db, &mut a, &first).await;
                let begun = std::time::Instant::now();
                let (got, ()) = tokio::join!(said(&db, &mut b, &second), async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    ok(&db, &mut a, end).await;
                });
                assert!(begun.elapsed() >= Duration::from_millis(200), "{case}: did not wait: {got}");
                assert_eq!(got.starts_with("23503"), end == "COMMIT", "{case}: {got}");
                let orphans = format!("SELECT count(*) FROM {c} WHERE p NOT IN (SELECT id FROM {p})");
                assert_eq!(one(&db, &mut b, &orphans).await, "0", "{case}");
            }
        }
        // A change of another column is no matter of the foreign key's.
        ok(&db, &mut a, "BEGIN").await;
        ok(&db, &mut a, &format!("INSERT INTO {c} VALUES (15)")).await;
        assert_eq!(said(&db, &mut b, &format!("UPDATE {p} SET v = 1 WHERE id = 15")).await, "UPDATE 1", "{lies}");
        ok(&db, &mut a, "COMMIT").await;
    }
}

/// Sessions that add references and sessions that take the rows away, beside
/// the mover: no reference is left to a row that is gone.
#[tokio::test(flavor = "multi_thread")]
async fn no_reference_is_left_to_a_row_that_is_gone() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE mp (id UUID PRIMARY KEY, n INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO mp SELECT md5(i::text)::uuid, i FROM generate_series(1, 400) i").await;
    move_now(&db, "mp").await;
    ok(&db, &mut s, "CREATE TABLE mc (p UUID REFERENCES mp)").await;
    let mut work = Vec::new();
    for w in 0..4 {
        let db = db.clone();
        work.push(tokio::spawn(async move {
            let mut s = session(&db);
            let mut done = 0;
            for i in 0..60 {
                let n = 1 + (i * 7 + w * 13) % 400;
                let sql = match w % 2 {
                    0 => format!("INSERT INTO mc VALUES (md5('{n}')::uuid)"),
                    _ => format!("DELETE FROM mp WHERE n = {n}"),
                };
                match said(&db, &mut s, &sql).await {
                    e if e.starts_with("23503") || e.starts_with("40") => {}
                    tag => {
                        assert!(tag.starts_with("INSERT") || tag.starts_with("DELETE"), "{sql}: {tag}");
                        done += 1;
                    }
                }
            }
            done
        }));
    }
    for _ in 0..10 {
        move_now(&db, "mp").await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for w in work {
        assert!(w.await.unwrap() > 0);
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM mc WHERE NOT EXISTS (SELECT 1 FROM mp WHERE mp.id = mc.p)").await, "0");
}

/// Partitions that are column-only, made so, attached so or become so, and
/// the rows that go with a drain or with a partition.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_and_a_partition_look_at_what_references_them() {
    let _on = SWITCH.read().await;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE pp (id INT, d INT, v INT, PRIMARY KEY (id, d)) PARTITION BY RANGE (d)",
        "CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (100)",
        "CREATE TABLE pc (id INT, p INT, d INT, FOREIGN KEY (p, d) REFERENCES pp ON DELETE CASCADE)",
        "CREATE TABLE pp2 (id INT NOT NULL, d INT NOT NULL, v INT, PRIMARY KEY (id, d)) USING column_only",
        "ALTER TABLE pp ATTACH PARTITION pp2 FOR VALUES FROM (100) TO (200)",
        "ALTER TABLE pp1 SET ACCESS METHOD column_only",
        "INSERT INTO pp SELECT i, i, 0 FROM generate_series(0, 199) i",
        "INSERT INTO pc VALUES (1, 5, 5), (2, 150, 150)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    move_now(&db, "pp1").await;
    assert!(said(&db, &mut s, "INSERT INTO pc VALUES (3, 5, 6)").await.starts_with("23503"));
    assert_eq!(said(&db, &mut s, "DELETE FROM pp WHERE id = 5").await, "DELETE 1");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pc").await, "1");
    assert!(said(&db, &mut s, "DROP TABLE pp2").await.starts_with("2BP01"));
    assert!(said(&db, &mut s, "ALTER TABLE pp DETACH PARTITION pp2").await.starts_with("23503"));
    assert_eq!(said(&db, &mut s, "DELETE FROM pp WHERE d = 150").await, "DELETE 1");
    ok(&db, &mut s, "ALTER TABLE pp DETACH PARTITION pp2").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pp").await, "99");

    // A drain is a DELETE of the rows it wrote.
    for (t, action, gone) in [("dn", "", false), ("dc", " ON DELETE CASCADE", true)] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT) USING column_only")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT i, i FROM generate_series(1, 50) i")).await;
        move_now(&db, t).await;
        ok(&db, &mut s, &format!("CREATE TABLE {t}_of (id INT REFERENCES {t}{action})")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t}_of VALUES (7)")).await;
        let got = said(&db, &mut s, &format!("EXPORT CRDB FROM {t} INTO {t}_file DRAIN")).await;
        assert_eq!(got.starts_with("23503"), !gone, "{t}: {got}");
        let left = if gone { "0|0" } else { "50|1" };
        assert_eq!(line(&db, &mut s, &format!("SELECT (SELECT count(*) FROM {t}), (SELECT count(*) FROM {t}_of)")).await, left);
    }
    ok(&db, &mut s, "DELETE FROM dn_of").await;
    assert_eq!(said(&db, &mut s, "EXPORT CRDB FROM dn INTO dn_file DRAIN").await, "EXPORT 50");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM dn").await, "0");

    // A foreign key that comes while the drain waits for the table is obeyed:
    // the drain is refused, or run again as the DELETE it then is.
    ok(&db, &mut s, "CREATE TABLE dl (id INT PRIMARY KEY, v INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO dl SELECT i, i FROM generate_series(1, 50) i").await;
    move_now(&db, "dl").await;
    ok(&db, &mut s, "CREATE TABLE dl_of (id INT)").await;
    ok(&db, &mut s, "INSERT INTO dl_of VALUES (7)").await;
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "ALTER TABLE dl_of ADD FOREIGN KEY (id) REFERENCES dl").await;
    let mut other = session(&db);
    let (got, ()) = tokio::join!(said(&db, &mut other, "EXPORT CRDB FROM dl INTO dl_file DRAIN"), async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        ok(&db, &mut s, "COMMIT").await;
    });
    assert!(got.starts_with("23503") || got.starts_with("40001"), "{got}");
    assert_eq!(line(&db, &mut s, "SELECT (SELECT count(*) FROM dl), (SELECT count(*) FROM dl_of)").await, "50|1");

    // An analytics table that is referenced may get column-only partitions.
    for sql in [
        "CREATE ANALYTICS TABLE ev (ts TIMESTAMPTZ NOT NULL, n INT NOT NULL, PRIMARY KEY (n, ts)) WITH (partition_interval = '1 month')",
        "INSERT INTO ev VALUES ('2026-01-05 00:00+00', 1), ('2026-02-05 00:00+00', 2)",
        "CREATE TABLE ec (n INT, ts TIMESTAMPTZ, FOREIGN KEY (n, ts) REFERENCES ev)",
        "INSERT INTO ec VALUES (1, '2026-01-05 00:00+00')",
        "ALTER TABLE ev SET (column_only_after = '0')",
        "INSERT INTO ev VALUES ('2026-03-05 00:00+00', 3)",
        "INSERT INTO ec VALUES (3, '2026-03-05 00:00+00')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (n, want) in [(1, "23503"), (3, "23503"), (2, "DELETE 1")] {
        let got = said(&db, &mut s, &format!("DELETE FROM ev WHERE n = {n}")).await;
        assert!(got.starts_with(want), "{n}: {got}");
    }
}
