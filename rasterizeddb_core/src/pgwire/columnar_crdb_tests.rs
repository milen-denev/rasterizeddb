//! `.crdb` files taken and written where something else has a say: another
//! node, another session, a constraint, a trigger, a partition's bounds, a
//! transaction that is prepared, a node that stops. And the partitions two
//! nodes make, or drop, each by itself.

use super::columnar_settle_tests::{failed, one, paused, tag, two_nodes, until};
use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, session};
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// What `sql` is answered with: each `CopyData` as it came, and the tag or
/// the error.
pub(super) async fn copied(db: &Arc<Database>, s: &mut Session, sql: &str) -> (Vec<u8>, Result<String, String>) {
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut data = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'd' => data.extend_from_slice(&body),
            b'C' => return (data, Ok(String::from_utf8_lossy(&body).trim_end_matches('\0').to_string())),
            b'E' => return (data, Err(String::from_utf8_lossy(&body).to_string())),
            _ => {}
        }
    }
}

/// `COPY table FROM STDIN (FORMAT crdb)` of `file`.
pub(super) async fn copy_in(db: &Arc<Database>, s: &mut Session, table: &str, file: &[u8]) -> Result<String, String> {
    // (What the client sends waits in the pipe until it is read.)
    s.client.write_u8(b'd').await.unwrap();
    s.client.write_i32(file.len() as i32 + 4).await.unwrap();
    s.client.write_all(file).await.unwrap();
    s.client.write_u8(b'c').await.unwrap();
    s.client.write_i32(4).await.unwrap();
    copied(db, s, &format!("COPY {table} FROM STDIN (FORMAT crdb)")).await.1
}

/// The two nodes have heard all the other sent: each writes a row and waits
/// for the other's. (A table to each: a write to one both write may be
/// dropped by the policy that keeps the later.)
async fn in_step(first: &Arc<Database>, second: &Arc<Database>, mark: i64) {
    let mut s = session(first);
    let mut t = session(second);
    ok(first, &mut s, &format!("INSERT INTO mark_one VALUES ({mark})")).await;
    until(second, &mut t, &format!("SELECT count(*) FROM mark_one WHERE n = {mark}"), "1").await;
    ok(second, &mut t, &format!("INSERT INTO mark_two VALUES ({mark})")).await;
    until(first, &mut s, &format!("SELECT count(*) FROM mark_two WHERE n = {mark}"), "1").await;
}

/// Two nodes that took the same file before either had heard of the other
/// had its rows twice, or stopped their streams for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_taken_on_two_nodes_at_once_is_there_once() {
    use crate::replication::config::ConflictPolicy;
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    let columns = "id BIGINT NOT NULL, v TEXT";
    ok(&first, &mut s, "CREATE TABLE mark_one (n BIGINT)").await;
    ok(&first, &mut s, "CREATE TABLE mark_two (n BIGINT)").await;
    ok(&first, &mut s, &format!("CREATE TABLE src ({columns}) USING column_only")).await;
    ok(&first, &mut s, "INSERT INTO src SELECT i, 'it''s ' || i FROM generate_series(1, 5) i").await;
    ok(&first, &mut s, "EXPORT CRDB FROM src INTO pieces").await;
    let mut mark = 0;
    for policy in [ConflictPolicy::Abort, ConflictPolicy::Skip, ConflictPolicy::LastWriterWins] {
        for db in [&first, &second] {
            db.replication
                .update_config(|c| {
                    c.conflict = policy;
                    Ok(())
                })
                .expect("a valid configuration");
        }
        for (kind, using) in [("rows", ""), ("cols", " USING column_only")] {
            mark += 1;
            let (both, mixed) = (format!("both_{kind}_{mark}"), format!("mixed_{kind}_{mark}"));
            for name in [&both, &mixed] {
                ok(&first, &mut s, &format!("CREATE TABLE {name} ({columns}){using}")).await;
            }
            in_step(&first, &second, mark).await;
            paused(&first, &second, true).await;
            // With `ONCE` on both: one copy.
            assert_eq!(tag(&first, &mut s, &format!("IMPORT CRDB INTO {both} FROM pieces ONCE")).await, "IMPORT 5");
            assert_eq!(tag(&second, &mut t, &format!("IMPORT CRDB INTO {both} FROM pieces ONCE")).await, "IMPORT 5");
            // On one of them alone: two copies, on both.
            if policy != ConflictPolicy::LastWriterWins {
                assert_eq!(tag(&first, &mut s, &format!("IMPORT CRDB INTO {mixed} FROM pieces")).await, "IMPORT 5");
                assert_eq!(tag(&second, &mut t, &format!("IMPORT CRDB INTO {mixed} FROM pieces ONCE")).await, "IMPORT 5");
            }
            paused(&first, &second, false).await;
            in_step(&first, &second, 100 + mark).await;
            for (db, s) in [(&first, &mut s), (&second, &mut t)] {
                assert_eq!(one(db, s, &format!("SELECT count(*) FROM {both}")).await, "5", "{policy}: {both}");
                if policy != ConflictPolicy::LastWriterWins {
                    assert_eq!(one(db, s, &format!("SELECT count(*) FROM {mixed}")).await, "10", "{policy}: {mixed}");
                }
                // And no more of it later.
                assert_eq!(tag(db, s, &format!("IMPORT CRDB INTO {both} FROM pieces ONCE")).await, "IMPORT 0");
            }
        }
    }
}

/// Waits until each of the streams of `peers` has stopped.
async fn stopped(peers: &[std::sync::Arc<crate::replication::peer::PeerHandle>]) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while peers.iter().any(|p| p.state() != crate::replication::peer::PeerState::Stalled) {
        assert!(std::time::Instant::now() < deadline, "a stream went on past a conflict");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// Two files of one id that hold different rows are no repeat of each
/// other: the streams stop there, where someone sees it.
#[tokio::test(flavor = "multi_thread")]
async fn two_files_of_one_id_stop_the_stream() {
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    for sql in [
        "CREATE TABLE mark_one (n BIGINT)",
        "CREATE TABLE mark_two (n BIGINT)",
        "CREATE TABLE a (id BIGINT NOT NULL) USING column_only",
        "CREATE TABLE b (id BIGINT NOT NULL) USING column_only",
        "CREATE TABLE got (id BIGINT NOT NULL) USING column_only",
        "INSERT INTO a SELECT i FROM generate_series(1, 5) i",
        "INSERT INTO b SELECT i FROM generate_series(11, 13) i",
        "EXPORT CRDB FROM a INTO pa FILE ID '000102030405060708090a0b0c0d0e0f'",
        "EXPORT CRDB FROM b INTO pb FILE ID '000102030405060708090a0b0c0d0e0f'",
    ] {
        ok(&first, &mut s, sql).await;
    }
    in_step(&first, &second, 1).await;
    paused(&first, &second, true).await;
    ok(&first, &mut s, "IMPORT CRDB INTO got FROM pa ONCE").await;
    ok(&second, &mut t, "IMPORT CRDB INTO got FROM pb ONCE").await;
    paused(&first, &second, false).await;
    let peers = [first.replication.peer("two").expect("a peer"), second.replication.peer("one").expect("a peer")];
    stopped(&peers).await;
    assert_eq!(one(&first, &mut s, "SELECT count(*) FROM got").await, "5");
    assert_eq!(one(&second, &mut t, "SELECT count(*) FROM got").await, "3");
}

/// Two sessions take one file `ONCE` at the same time: the second waits for
/// the first. It ended in an error, for a row the client never wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_session_waits_for_the_first_ones_import() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id BIGINT NOT NULL) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO src SELECT i FROM generate_series(1, 5) i").await;
    ok(&db, &mut s, "EXPORT CRDB FROM src INTO pieces").await;
    for (t, using) in [("r", ""), ("c", " USING columnar"), ("o", " USING column_only")] {
        for (end, second) in [("COMMIT", "IMPORT 0"), ("ROLLBACK", "IMPORT 5")] {
            let t = format!("{t}_{}", end.to_ascii_lowercase());
            ok(&db, &mut s, &format!("CREATE TABLE {t} (id BIGINT NOT NULL){using}")).await;
            let import = format!("IMPORT CRDB INTO {t} FROM pieces ONCE");
            ok(&db, &mut s, "BEGIN").await;
            assert_eq!(tag(&db, &mut s, &import).await, "IMPORT 5");
            let waiter = tokio::spawn({
                let (db, import) = (db.clone(), import.clone());
                async move {
                    let mut other = session(&db);
                    tag(&db, &mut other, &import).await
                }
            });
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert!(!waiter.is_finished(), "{t}: the second import did not wait");
            ok(&db, &mut s, end).await;
            let got = tokio::time::timeout(std::time::Duration::from_secs(60), waiter).await.expect("the second import hangs").unwrap();
            assert_eq!(got, second, "{t}");
            assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "5", "{t}");
        }
    }
}

/// A file taken without `ONCE` was not on the list: a client that asked
/// with it the next time had the rows twice.
#[tokio::test(flavor = "multi_thread")]
async fn once_knows_a_file_that_was_taken_without_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE src (id BIGINT NOT NULL) USING column_only",
        "INSERT INTO src SELECT i FROM generate_series(1, 5) i",
        "EXPORT CRDB FROM src INTO pieces",
        "CREATE TABLE t (id BIGINT NOT NULL)",
        "CREATE TABLE other (id BIGINT NOT NULL)",
        // One that was undone was not taken.
        "BEGIN",
        "IMPORT CRDB INTO t FROM pieces",
        "ROLLBACK",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let import = "IMPORT CRDB INTO t FROM pieces";
    // Two without it are two copies, as they were.
    for _ in 0..2 {
        assert_eq!(tag(&db, &mut s, import).await, "IMPORT 5");
    }
    assert_eq!(tag(&db, &mut s, &format!("{import} ONCE")).await, "IMPORT 0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM t").await, "10");
    // Its memory is the table's, and goes where its name does.
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO other FROM pieces ONCE").await, "IMPORT 5");
    ok(&db, &mut s, "ALTER TABLE t RENAME TO renamed").await;
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO renamed FROM pieces ONCE").await, "IMPORT 0");
    ok(&db, &mut s, "DROP TABLE renamed").await;
    ok(&db, &mut s, "CREATE TABLE renamed (id BIGINT NOT NULL)").await;
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO renamed FROM pieces ONCE").await, "IMPORT 5");
    // An `ONCE` whose file is refused takes nothing, and is not remembered.
    ok(&db, &mut s, "CREATE TABLE narrow (id BIGINT NOT NULL, need INT NOT NULL)").await;
    assert!(failed(&db, &mut s, "IMPORT CRDB INTO narrow FROM pieces ONCE").await.contains("23502"));
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO narrow FROM pieces ONCE SET (need = 1)").await, "IMPORT 5");
}

/// Rows went into a column-only table past its constraints and triggers,
/// and into a partition past its bound: `INSERT` and `COPY` of the same
/// rows are refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_files_rows_are_checked_as_an_inserts_are() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE DOMAIN pos AS INT CHECK (VALUE > 5)",
        "CREATE DOMAIN any_int AS INT",
        "CREATE TABLE low (a INT, b TEXT) USING column_only",
        "INSERT INTO low SELECT i, 'x' FROM generate_series(4, 6) i",
        "EXPORT CRDB FROM low INTO low_pieces",
        "CREATE TABLE high (a INT, b TEXT) USING column_only",
        "INSERT INTO high SELECT i, 'x' FROM generate_series(6, 8) i",
        "EXPORT CRDB FROM high INTO high_pieces",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let (low, _) = copied(&db, &mut s, "COPY low TO STDOUT (FORMAT crdb)").await;
    let (high, _) = copied(&db, &mut s, "COPY high TO STDOUT (FORMAT crdb)").await;
    for (at, (column, refused)) in [("INT CHECK (a > 5)", true), ("pos", true), ("any_int", false)].into_iter().enumerate() {
        let t = format!("ct{at}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (a {column}, b TEXT) USING column_only")).await;
        // Into an empty table, one with rows in its row files, and one with
        // rows in row groups too.
        for before in ["", "INSERT", "groups"] {
            match before {
                "INSERT" => _ = ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (9, 'y')")).await,
                "groups" => _ = super::declared_partition_statements::analytics::move_waiting(&db, &t).await.unwrap(),
                _ => {}
            }
            let count = format!("SELECT count(*) FROM {t}");
            let had: u64 = one(&db, &mut s, &count).await.parse().unwrap();
            if refused {
                assert!(failed(&db, &mut s, &format!("IMPORT CRDB INTO {t} FROM low_pieces")).await.contains("23514"), "{t}");
                assert!(copy_in(&db, &mut s, &t, &low).await.expect_err("a bad row").contains("23514"), "{t}");
                assert_eq!(one(&db, &mut s, &count).await, had.to_string(), "{t}: rows of a refused file");
            }
            assert_eq!(tag(&db, &mut s, &format!("IMPORT CRDB INTO {t} FROM high_pieces")).await, "IMPORT 3");
            assert_eq!(copy_in(&db, &mut s, &t, &high).await.as_deref(), Ok("COPY 3"), "{t}");
            assert_eq!(one(&db, &mut s, &count).await, (had + 6).to_string(), "{t}");
        }
    }
    // A trigger sees each row, of a drain too where it is one of a statement.
    for sql in [
        "CREATE TABLE seen (what TEXT)",
        "CREATE FUNCTION see() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen (what) VALUES (TG_OP); RETURN NEW; END $$",
        "CREATE FUNCTION saw() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen (what) VALUES (TG_OP); RETURN NULL; END $$",
        "CREATE TABLE tt (a INT, b TEXT) USING column_only",
        "CREATE TRIGGER each_row AFTER INSERT ON tt FOR EACH ROW EXECUTE FUNCTION see()",
        "CREATE TRIGGER each_statement AFTER DELETE ON tt FOR EACH STATEMENT EXECUTE FUNCTION saw()",
        "IMPORT CRDB INTO tt FROM low_pieces",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM seen WHERE what = 'INSERT'").await, "3");
    assert_eq!(tag(&db, &mut s, "EXPORT CRDB FROM tt INTO tt_pieces DRAIN").await, "EXPORT 3");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM seen WHERE what = 'DELETE'").await, "1");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM tt").await, "0");
}

/// A file whose rows are another partition's.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_stays_within_the_partition_it_goes_into() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE src (ts DATE, k INT) USING column_only",
        "INSERT INTO src VALUES ('2026-01-05', 1), ('2026-03-01', 2)",
        "EXPORT CRDB FROM src INTO pieces",
        "CREATE TABLE one_day (k INT) USING column_only",
        "INSERT INTO one_day VALUES (7)",
        "EXPORT CRDB FROM one_day INTO day_pieces",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for column_only in [false, true] {
        for sql in [
            "DROP TABLE IF EXISTS pb",
            "CREATE TABLE pb (ts DATE, k INT) PARTITION BY RANGE (ts)",
            "CREATE TABLE pb_1 PARTITION OF pb FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
            "CREATE TABLE pb_3 PARTITION OF pb FOR VALUES FROM ('2026-03-01') TO ('2026-04-01')",
        ] {
            ok(&db, &mut s, sql).await;
        }
        for part in ["pb_1", "pb_3"] {
            if column_only {
                ok(&db, &mut s, &format!("ALTER TABLE {part} SET ACCESS METHOD column_only")).await;
            }
            let e = failed(&db, &mut s, &format!("IMPORT CRDB INTO {part} FROM pieces")).await;
            assert!(e.contains("23514") && e.contains("violates partition constraint"), "{part}, {column_only}: {e}");
        }
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pb").await, "0");
        // The column the partition is by, given to every row or to none.
        assert!(failed(&db, &mut s, "IMPORT CRDB INTO pb_1 FROM day_pieces SET (ts = '2026-02-01')").await.contains("23514"));
        assert!(failed(&db, &mut s, "IMPORT CRDB INTO pb_1 FROM day_pieces").await.contains("23514"));
        assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO pb_1 FROM day_pieces SET (ts = '2026-01-31')").await, "IMPORT 1");
        assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO pb FROM pieces").await, "IMPORT 2");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pb_1").await, "2");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pb WHERE ts >= DATE '2026-03-01'").await, "1");
    }
}

/// A drain sent its peers a `DELETE` of all there is: they lost the rows
/// they had been given meanwhile, which are in no file. It names the rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_takes_the_rows_of_the_file_from_a_peer_and_no_other() {
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    for sql in [
        "CREATE TABLE mark_one (n BIGINT)",
        "CREATE TABLE mark_two (n BIGINT)",
        "CREATE TABLE by_id (id BIGINT PRIMARY KEY, d DATE)",
        "CREATE TABLE by_id_too (id BIGINT PRIMARY KEY, d DATE) USING columnar",
        "CREATE TABLE by_two (id BIGINT, d DATE, name TEXT DEFAULT 'it''s', PRIMARY KEY (name, id))",
        "CREATE TABLE parted (id BIGINT, d DATE, PRIMARY KEY (d, id)) PARTITION BY RANGE (d)",
        "CREATE TABLE parted_1 PARTITION OF parted FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE parted_2 PARTITION OF parted FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
        "CREATE TABLE loose (id BIGINT, d DATE)",
        "CREATE TABLE loose_cols (id BIGINT, d DATE) USING column_only",
        "CREATE TABLE watched (id BIGINT PRIMARY KEY, d DATE)",
        "CREATE FUNCTION went() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END $$",
        "CREATE TRIGGER went BEFORE DELETE ON watched FOR EACH ROW EXECUTE FUNCTION went()",
    ] {
        ok(&first, &mut s, sql).await;
    }
    let (named, refused) = (["by_id", "by_id_too", "by_two", "parted"], ["loose", "loose_cols", "watched"]);
    for name in named.iter().chain(&refused) {
        // (More than one statement names.)
        ok(&first, &mut s, &format!("INSERT INTO {name} (id, d) SELECT i, DATE '2026-01-20' + (i % 20)::int FROM generate_series(1, 600) i")).await;
    }
    in_step(&first, &second, 1).await;
    paused(&first, &second, true).await;
    for name in named {
        ok(&second, &mut t, &format!("INSERT INTO {name} (id, d) VALUES (5000, '2026-01-31')")).await;
        assert_eq!(tag(&first, &mut s, &format!("EXPORT CRDB FROM {name} INTO {name}_file DRAIN")).await, "EXPORT 600");
        assert_eq!(one(&first, &mut s, &format!("SELECT count(*) FROM {name}")).await, "0");
    }
    for name in refused {
        assert!(failed(&first, &mut s, &format!("EXPORT CRDB FROM {name} INTO {name}_file DRAIN")).await.contains("0A000"), "{name}");
    }
    paused(&first, &second, false).await;
    in_step(&first, &second, 2).await;
    for (db, s) in [(&first, &mut s), (&second, &mut t)] {
        for name in named {
            assert_eq!(one(db, s, &format!("SELECT sum(id) FROM {name}")).await, "5000", "{name}");
        }
        for name in refused {
            assert_eq!(one(db, s, &format!("SELECT count(*) FROM {name}")).await, "600", "{name}");
        }
    }
}

/// Two nodes that write to one analytics table each make the partition of a
/// new interval, and each drop one past its age: the other's record of it
/// stopped both streams.
#[tokio::test(flavor = "multi_thread")]
async fn two_nodes_make_and_drop_the_same_partition() {
    use crate::core::rql::declared_partitions::partition_names;
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    for sql in [
        "CREATE TABLE mark_one (n BIGINT)",
        "CREATE TABLE mark_two (n BIGINT)",
        "CREATE ANALYTICS TABLE ev (ts TIMESTAMPTZ NOT NULL, n INTEGER)",
        "CREATE ANALYTICS TABLE ek (ts TIMESTAMPTZ NOT NULL, n INTEGER) WITH (partition_interval = '1 day')",
        "CREATE INDEX ek_n ON ek (n)",
    ] {
        ok(&first, &mut s, sql).await;
    }
    in_step(&first, &second, 1).await;
    paused(&first, &second, true).await;
    for name in ["ev", "ek"] {
        // One partition of each interval is made by both, one by the first alone.
        ok(&first, &mut s, &format!("INSERT INTO {name} (ts, n) VALUES ('2020-05-05', 1), ('2020-08-05', 3)")).await;
        ok(&second, &mut t, &format!("INSERT INTO {name} (ts, n) VALUES ('2020-05-05', 2)")).await;
    }
    paused(&first, &second, false).await;
    in_step(&first, &second, 2).await;
    for (db, s) in [(&first, &mut s), (&second, &mut t)] {
        for name in ["ev", "ek"] {
            assert_eq!(one(db, s, &format!("SELECT sum(n) FROM {name}")).await, "6", "{name}");
            assert_eq!(partition_names(db, name, None).await.unwrap().len(), 2, "{name}");
        }
    }
    paused(&first, &second, true).await;
    for (db, s) in [(&first, &mut s), (&second, &mut t)] {
        for name in ["ev", "ek"] {
            ok(db, s, &format!("ALTER TABLE {name} DROP PARTITIONS OLDER THAN '30 days'")).await;
        }
    }
    paused(&first, &second, false).await;
    in_step(&first, &second, 3).await;
    for (db, s) in [(&first, &mut s), (&second, &mut t)] {
        for name in ["ev", "ek"] {
            assert_eq!(one(db, s, &format!("SELECT count(*) FROM {name}")).await, "0", "{name}");
            assert!(partition_names(db, name, None).await.unwrap().is_empty(), "{name}");
        }
    }
    // One of an interval that was dropped is made again.
    ok(&first, &mut s, "INSERT INTO ev VALUES ('2020-05-05', 4)").await;
    until(&second, &mut t, "SELECT count(*) FROM ev", "1").await;
}

/// The names statements are checked for were read every two seconds, also
/// those a peer had sent: a row given to a partitioned table that had just
/// arrived was stored in the parent itself, and no query found it once the
/// name was known, on either node. A trigger did not fire, and a view and a
/// function were not there.
///
/// Mutation: `replication::server` without its `applied_names::add`.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_peer_made_is_known_at_once() {
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    ok(&first, &mut s, "CREATE TABLE mark_one (n BIGINT)").await;
    ok(&first, &mut s, "CREATE TABLE mark_two (n BIGINT)").await;
    // (In the first round each catalogue is read for the first time.)
    for round in 0..4 {
        for sql in [
            format!("CREATE TABLE pn{round} (ts DATE NOT NULL, n INT) PARTITION BY RANGE (ts)"),
            format!("CREATE TABLE pn{round}_1 PARTITION OF pn{round} FOR VALUES FROM ('2020-05-01') TO ('2020-06-01')"),
            format!("CREATE ANALYTICS TABLE an{round} (ts TIMESTAMPTZ NOT NULL, n INTEGER)"),
            format!("CREATE TABLE tg{round} (n INT)"),
            format!("CREATE VIEW vw{round} AS SELECT n + 1 AS m FROM tg{round}"),
            format!("CREATE FUNCTION seven{round}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.n := 7; RETURN NEW; END $$"),
            format!("CREATE FUNCTION twice{round}(x INT) RETURNS INT LANGUAGE sql AS $$ SELECT x * 2 $$"),
            format!("CREATE TRIGGER on_row BEFORE INSERT ON tg{round} FOR EACH ROW EXECUTE FUNCTION seven{round}()"),
        ] {
            ok(&first, &mut s, &sql).await;
        }
        in_step(&first, &second, 2 * round).await;
        ok(&second, &mut t, &format!("INSERT INTO pn{round} VALUES ('2020-05-05', 2)")).await;
        ok(&second, &mut t, &format!("INSERT INTO an{round} VALUES ('2020-05-05', 2)")).await;
        ok(&second, &mut t, &format!("INSERT INTO tg{round} VALUES (1)")).await;
        assert_eq!(one(&second, &mut t, &format!("SELECT m FROM vw{round}")).await, "8", "the trigger and the view, round {round}");
        assert_eq!(one(&second, &mut t, &format!("SELECT twice{round}(n) FROM tg{round}")).await, "14", "round {round}");
        in_step(&first, &second, 2 * round + 1).await;
        for (db, s) in [(&first, &mut s), (&second, &mut t)] {
            for from in [format!("pn{round}"), format!("pn{round}_1"), format!("an{round}")] {
                assert_eq!(one(db, s, &format!("SELECT count(*) FROM {from} WHERE n = 2")).await, "1", "{from}");
            }
        }
    }
}

/// The same name with another bound is two partitions, and a table that is
/// no partition and is not there is missing: the streams stop, and no row
/// is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_with_another_bound_and_a_missing_table_stop_the_stream() {
    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    for sql in [
        "CREATE TABLE mark_one (n BIGINT)",
        "CREATE TABLE mark_two (n BIGINT)",
        "CREATE ANALYTICS TABLE ev (ts TIMESTAMPTZ NOT NULL, n INTEGER) WITH (partition_interval = '7 days')",
    ] {
        ok(&first, &mut s, sql).await;
    }
    in_step(&first, &second, 1).await;
    paused(&first, &second, true).await;
    ok(&second, &mut t, "ALTER TABLE ev SET (partition_interval = '1 day')").await;
    // (A Monday, where both begin.)
    ok(&first, &mut s, "INSERT INTO ev VALUES ('2026-05-04', 1)").await;
    ok(&second, &mut t, "INSERT INTO ev VALUES ('2026-05-04', 2)").await;
    paused(&first, &second, false).await;
    let to_second = first.replication.peer("two").expect("a peer");
    stopped(std::slice::from_ref(&to_second)).await;
    let why = to_second.snapshot(0).last_error.unwrap_or_default();
    assert!(why.contains("partition_interval"), "{why}");
    assert_eq!(one(&second, &mut t, "SELECT n FROM ev").await, "2");
    assert_eq!(one(&first, &mut s, "SELECT n FROM ev WHERE n = 1").await, "1");

    let (first, second) = two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    for sql in ["CREATE TABLE mark_one (n BIGINT)", "CREATE TABLE mark_two (n BIGINT)", "CREATE TABLE a (n INT)", "CREATE TABLE b (n INT)"] {
        ok(&first, &mut s, sql).await;
    }
    in_step(&first, &second, 1).await;
    paused(&first, &second, true).await;
    ok(&second, &mut t, "DROP TABLE b").await;
    ok(&first, &mut s, "DROP TABLE a, b").await;
    paused(&first, &second, false).await;
    stopped(&[first.replication.peer("two").expect("a peer")]).await;
}

/// Groups are moved into the room dropped ones left, under new ids, some
/// time after a drop: a drain that had read the old ones ended in an error,
/// though its session was alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drain_beside_the_groups_being_moved_together() {
    use super::declared_partition_statements::analytics::move_waiting;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE t (id INT NOT NULL, note TEXT) USING column_only").await;
    // Text that does not pack: enough of it that its room is worth taking.
    let mut x = 88_172_645_463_325_252u64;
    let long: String = (0..4_600_000)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            match char::from(b'0' + (x % 75) as u8) {
                '\\' => '~',
                c => c,
            }
        })
        .collect();
    ok(&db, &mut s, "CREATE TABLE long (note TEXT)").await;
    ok(&db, &mut s, &format!("INSERT INTO long VALUES ('{long}')")).await;
    for pass in 0..6u64 {
        ok(&db, &mut s, "INSERT INTO t SELECT 0, note FROM long").await;
        move_waiting(&db, "t").await.unwrap();
        for id in 1..=3 {
            ok(&db, &mut s, &format!("INSERT INTO t VALUES ({id}, 'kept')")).await;
            move_waiting(&db, "t").await.unwrap();
        }
        ok(&db, &mut s, "DELETE FROM t WHERE id = 0").await;
        // About when the room is taken, before it and after.
        tokio::time::sleep(std::time::Duration::from_millis(175 + 10 * pass)).await;
        assert_eq!(tag(&db, &mut s, &format!("EXPORT CRDB FROM t INTO file_{pass} DRAIN")).await, "EXPORT 3");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM t").await, "0");
    }
}

/// Outside a block the notice of a repeat went with the `COMMIT` the
/// statement ran for itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_says_so_outside_a_block_too() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE src (id INT) USING column_only",
        "INSERT INTO src VALUES (1)",
        "EXPORT CRDB FROM src INTO pieces",
        "CREATE TABLE t (id INT)",
        "IMPORT CRDB INTO t FROM pieces ONCE",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for block in [false, true] {
        if block {
            ok(&db, &mut s, "BEGIN").await;
        }
        let sql = "IMPORT CRDB INTO t FROM pieces ONCE";
        Box::pin(execute_recorded(&db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap();
        let mut said = 0;
        loop {
            let kind = s.client.read_u8().await.unwrap();
            let len = s.client.read_i32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            s.client.read_exact(&mut body).await.unwrap();
            let body = String::from_utf8_lossy(&body);
            match kind {
                b'N' => said += body.contains("was imported into \"t\" before") as u32,
                b'C' => break assert!(body.starts_with("IMPORT 0"), "{body}"),
                b'E' => panic!("{body}"),
                _ => {}
            }
        }
        assert_eq!(said, 1, "in a block: {block}");
    }
}

#[cfg(feature = "broker")]
async fn on_disk(dir: &std::path::Path, name: &str) -> Arc<Database> {
    crate::replication::test_support::init_globals();
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

/// A table, a file to import into it, and a topic to say so to.
#[cfg(feature = "broker")]
async fn with_topic(db: &Arc<Database>, s: &mut Session) {
    for sql in [
        "CREATE TABLE src (id INT) USING column_only",
        "INSERT INTO src VALUES (1), (2)",
        "EXPORT CRDB FROM src INTO pieces",
        "CREATE TABLE t (id INT) USING column_only",
        "BROKER CREATE TOPIC imports",
    ] {
        ok(db, s, sql).await;
    }
}

#[cfg(feature = "broker")]
const MESSAGES: &str = "SELECT count(*) FROM broker_read('imports')";

/// A server that stops between an import's commit and its message sends it
/// when it starts, once.
#[cfg(feature = "broker")]
#[tokio::test(flavor = "multi_thread")]
async fn an_imports_message_survives_a_stop() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "crdb_outbox").await;
    let mut s = session(&db);
    with_topic(&db, &mut s).await;
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO t FROM pieces ONCE PUBLISH TO imports").await, "IMPORT 2");
    // The session does not come to send it.
    drop(std::mem::take(&mut s.state.transaction.as_mut().expect("a block").outbox));
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(one(&db, &mut s, MESSAGES).await, "0");
    drop(s);
    db.broker.shutdown();
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());

    let db = on_disk(dir.path(), "crdb_outbox").await;
    let mut s = session(&db);
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM t").await, "2");
    for _ in 0..2 {
        broker_outbox::drain_at_start(&db).await;
        assert_eq!(one(&db, &mut s, MESSAGES).await, "1");
    }
    // A repeat has nothing to say.
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO t FROM pieces ONCE PUBLISH TO imports").await, "IMPORT 0");
    assert_eq!(one(&db, &mut s, MESSAGES).await, "1");
    drop(s);
    db.broker.shutdown();
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// An import that is prepared is announced by its outcome.
#[cfg(all(feature = "broker", feature = "sharding_2pc"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_import_is_announced_when_it_commits() {
    let dir = tempfile::tempdir().unwrap();
    let db = on_disk(dir.path(), "crdb_prepared").await;
    let mut s = session(&db);
    with_topic(&db, &mut s).await;
    for (outcome, rows) in [("ROLLBACK", "0"), ("COMMIT", "2")] {
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO t FROM pieces ONCE PUBLISH TO imports").await, "IMPORT 2", "{outcome}");
        ok(&db, &mut s, "PREPARE TRANSACTION 'i'").await;
        assert_eq!(one(&db, &mut s, MESSAGES).await, "0", "{outcome}");
        ok(&db, &mut s, &format!("{outcome} PREPARED 'i'")).await;
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM t").await, rows, "{outcome}");
        assert_eq!(one(&db, &mut s, MESSAGES).await, if outcome == "COMMIT" { "1" } else { "0" }, "{outcome}");
    }
    drop(s);
    db.broker.shutdown();
    drop(db);
    crate::core::wal::remove_for(&dir.path().to_string_lossy());
}

/// A role that may not write to the topic is told that, and not that there
/// is none.
#[cfg(feature = "broker")]
#[tokio::test(flavor = "multi_thread")]
async fn a_topic_the_role_may_not_write_to_is_refused_as_that() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    with_topic(&db, &mut s).await;
    for sql in ["CREATE ROLE loader LOGIN", "GRANT SELECT ON pieces TO loader", "GRANT INSERT ON t TO loader", "SET ROLE loader"] {
        ok(&db, &mut s, sql).await;
    }
    let e = failed(&db, &mut s, "IMPORT CRDB INTO t FROM pieces PUBLISH TO imports").await;
    assert!(e.contains("42501"), "{e}");
    ok(&db, &mut s, "RESET ROLE").await;
    let e = failed(&db, &mut s, "IMPORT CRDB INTO t FROM pieces PUBLISH TO nowhere").await;
    assert!(e.contains("42704"), "{e}");
    ok(&db, &mut s, "GRANT PRODUCE ON TOPIC imports TO loader").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM t").await, "0");
}

/// A document goes from a `JSONB` column into a `JSON` and a `TEXT` one as its
/// text, whatever keeps either table's rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_document_goes_into_a_json_and_a_text_column() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (from, using) in [("fr", ""), ("fc", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {from} (id INT NOT NULL, d JSONB){using}")).await;
        ok(&db, &mut s, &format!(r#"INSERT INTO {from} VALUES (1, '{{"b":[1,2.50],"a":"é"}}'), (2, NULL), (3, 'null'), (4, '"x"')"#)).await;
        let (file, done) = copied(&db, &mut s, &format!("COPY {from} TO STDOUT (FORMAT crdb)")).await;
        done.unwrap();
        for ty in ["JSON", "TEXT", "JSONB"] {
            for (kind, using) in [("r", ""), ("c", " USING column_only")] {
                let to = format!("{from}_{}_{kind}", ty.to_ascii_lowercase());
                ok(&db, &mut s, &format!("CREATE TABLE {to} (id INT NOT NULL, d {ty}){using}")).await;
                assert_eq!(copy_in(&db, &mut s, &to, &file).await, Ok("COPY 4".to_string()), "{to}");
                let rows = pg_rows(&db, &mut s, &format!("SELECT d FROM {to} ORDER BY id")).await;
                let rows: Vec<Option<&str>> = rows.iter().map(|r| r[0].as_deref()).collect();
                assert_eq!(rows, [Some(r#"{"a": "é", "b": [1, 2.50]}"#), None, Some("null"), Some(r#""x""#)], "{to}");
                assert_eq!(one(&db, &mut s, &format!("SELECT d::jsonb->>'a' FROM {to} WHERE id = 1")).await, "é", "{to}");
            }
        }
    }
}

/// A file whose checksums are right and whose chunk is not what it says is
/// refused, and nothing of it stored: a column-only table took it, and no
/// query could read it then.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_with_a_forged_chunk_is_refused() {
    use crate::core::columnar::crdb;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id INT NOT NULL, v TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO src SELECT i, nullif('v' || i, 'v7') FROM generate_series(1, 50) i").await;
    let (file, done) = copied(&db, &mut s, "COPY src TO STDOUT (FORMAT crdb)").await;
    done.unwrap();
    let written = |change: &dyn Fn(&mut crdb::FileGroup)| {
        let (header, mut groups) = crdb::read(&file).unwrap();
        change(&mut groups[0]);
        let mut w = crdb::Writer::new(&header).unwrap();
        groups.iter().for_each(|g| w.group(g).unwrap());
        w.finish().unwrap()
    };
    let same = written(&|_| {});
    // One NULL more than there is, under a checksum of what is written.
    let nulls = written(&|g| {
        let bytes = &mut g.chunks[1].bytes;
        bytes[12] ^= 2;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&bytes[..20]);
        crc.update(&bytes[crate::core::columnar::chunk::HEADER_LEN..]);
        bytes[20..24].copy_from_slice(&crc.finalize().to_le_bytes());
    });
    // A range its values are not in, by which queries pass over the group.
    let range = written(&|g| g.chunks[0].stats.int_range = Some((1, 2)));
    for (t, using) in [("r", ""), ("c", " USING columnar"), ("o", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT NOT NULL, v TEXT){using}")).await;
        for file in [&nulls, &range] {
            let e = copy_in(&db, &mut s, t, file).await.expect_err(t);
            assert!(e.contains("22P04"), "{t}: {e}");
            assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "0", "{t}");
        }
        assert_eq!(copy_in(&db, &mut s, t, &same).await, Ok("COPY 50".to_string()), "{t}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(v) FROM {t} WHERE id > 2")).await, "47", "{t}");
    }
}

/// A file for the client is a read: a read-only transaction has it, and stays
/// read-only.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_transaction_copies_a_table_out() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (t, using) in [("ro_c", " USING column_only"), ("ro_r", "")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, a TEXT){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 'x'), (2, 'y')")).await;
        ok(&db, &mut s, "BEGIN READ ONLY").await;
        let (file, done) = copied(&db, &mut s, &format!("COPY {t} TO STDOUT (FORMAT crdb)")).await;
        done.unwrap_or_else(|e| panic!("{t}: {e}"));
        assert!(failed(&db, &mut s, &format!("INSERT INTO {t} VALUES (3, 'z')")).await.contains("25006"), "{t}");
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut s, &format!("CREATE TABLE {t}_in (id INT, a TEXT) USING column_only")).await;
        copy_in(&db, &mut s, &format!("{t}_in"), &file).await.unwrap();
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}_in")).await, "2");
        ok(&db, &mut s, "BEGIN READ ONLY").await;
        let (_, drained) = copied(&db, &mut s, &format!("COPY {t} TO STDOUT (FORMAT crdb, DRAIN)")).await;
        assert!(drained.unwrap_err().contains("25006"), "{t}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
}
