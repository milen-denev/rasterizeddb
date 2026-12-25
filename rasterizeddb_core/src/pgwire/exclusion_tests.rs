//! Exclusion constraints as a client meets them. Every answer is PostgreSQL
//! 18.7's, but for the refusals of `what_is_not_kept_is_refused`.

use super::feature_round_tests::{db, q};
use super::owner_tests::{Session, ok, session};
use super::*;

/// The rows, or `!code message` with its DETAIL behind.
async fn read(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match q(db, s, sql).await {
        Ok(rows) => {
            let row = |r: &Vec<Option<String>>| r.iter().map(|v| v.as_deref().unwrap_or("NULL")).collect::<Vec<_>>().join("|");
            rows.iter().map(row).collect::<Vec<_>>().join(" / ")
        }
        Err(e) => {
            let field = |k: char| e.split('\0').find_map(|f| f.strip_prefix(k)).unwrap_or("").to_string();
            let detail = field('D');
            let detail = if detail.is_empty() { detail } else { format!(" -- {detail}") };
            format!("!{} {}{detail}", field('C'), field('M'))
        }
    }
}

/// Runs `steps` one after another in one database; all that differ are
/// reported.
async fn in_order(steps: &[(&str, &str)]) {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (sql, expected) in steps {
        let got = read(&db, &mut s, sql).await;
        if got != *expected {
            wrong.push(format!("{sql}\n  expected {expected}\n  got      {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Breaks when the clause is dropped again, or a NULL conflicts.
#[tokio::test(flavor = "multi_thread")]
async fn equal_keys_conflict() {
    in_order(&[
        ("CREATE TABLE a1 (a int, EXCLUDE (a WITH =))", ""),
        ("INSERT INTO a1 VALUES (1), (NULL), (NULL)", ""),
        ("INSERT INTO a1 VALUES (1)", "!23P01 conflicting key value violates exclusion constraint \"a1_a_excl\" -- Key (a)=(1) conflicts with existing key (a)=(1)."),
        ("INSERT INTO a1 VALUES (7), (7)", "!23P01 conflicting key value violates exclusion constraint \"a1_a_excl\" -- Key (a)=(7) conflicts with existing key (a)=(7)."),
        ("INSERT INTO a1 VALUES (8)", ""),
        ("UPDATE a1 SET a = 1 WHERE a = 8", "!23P01 conflicting key value violates exclusion constraint \"a1_a_excl\" -- Key (a)=(1) conflicts with existing key (a)=(1)."),
        ("UPDATE a1 SET a = 8 WHERE a = 8", ""),
        ("DELETE FROM a1 WHERE a = 1", ""),
        ("INSERT INTO a1 VALUES (1)", ""),
        ("SELECT a FROM a1 ORDER BY a", "1 / 8 / NULL / NULL"),
        ("CREATE TABLE a2 (a int, b text, EXCLUDE USING hash (b WITH =))", ""),
        ("INSERT INTO a2 VALUES (1, 'x'), (2, 'y')", ""),
        ("INSERT INTO a2 VALUES (3, 'x')", "!23P01 conflicting key value violates exclusion constraint \"a2_b_excl\" -- Key (b)=(x) conflicts with existing key (b)=(x)."),
        // In a block: undone with it, and to a savepoint.
        ("BEGIN", ""),
        ("DELETE FROM a2 WHERE a = 1", ""),
        ("INSERT INTO a2 VALUES (3, 'x')", ""),
        ("SAVEPOINT p", ""),
        ("INSERT INTO a2 VALUES (4, 'x')", "!23P01 conflicting key value violates exclusion constraint \"a2_b_excl\" -- Key (b)=(x) conflicts with existing key (b)=(x)."),
        ("ROLLBACK TO p", ""),
        ("INSERT INTO a2 VALUES (4, 'z')", ""),
        ("ROLLBACK", ""),
        ("SELECT a, b FROM a2 ORDER BY a", "1|x / 2|y"),
        ("INSERT INTO a2 VALUES (4, 'z')", ""),
    ])
    .await;
}

/// The booking table: `=` beside `&&`, a predicate, `<>` and an expression.
/// Breaks when an operator other than `=` is not asked, or when what a
/// statement wrote before is not compared with its next row.
#[tokio::test(flavor = "multi_thread")]
async fn operators_predicates_and_expressions_are_judged() {
    in_order(&[
        ("CREATE TABLE bk (room int, during int4range, off bool DEFAULT false, EXCLUDE USING gist (room WITH =, during WITH &&) WHERE (NOT off))", ""),
        ("INSERT INTO bk VALUES (1, '[1,5)'), (1, '[5,9)'), (2, '[1,9)'), (1, 'empty'), (1, NULL)", ""),
        ("INSERT INTO bk VALUES (1, '[4,6)')", "!23P01 conflicting key value violates exclusion constraint \"bk_room_during_excl\" -- Key (room, during)=(1, [4,6)) conflicts with existing key (room, during)=(1, [1,5))."),
        ("INSERT INTO bk VALUES (3, '[1,5)'), (3, '[4,6)')", "!23P01 conflicting key value violates exclusion constraint \"bk_room_during_excl\" -- Key (room, during)=(3, [4,6)) conflicts with existing key (room, during)=(3, [1,5))."),
        ("INSERT INTO bk VALUES (1, '[4,6)', true)", ""),
        ("UPDATE bk SET off = false WHERE off", "!23P01 conflicting key value violates exclusion constraint \"bk_room_during_excl\" -- Key (room, during)=(1, [4,6)) conflicts with existing key (room, during)=(1, [1,5))."),
        ("UPDATE bk SET during = '[9,12)', off = false WHERE off", ""),
        ("SELECT count(*) FROM bk", "6"),
        // One table, no two ranges of which may overlap at all.
        ("CREATE TABLE al (r int4range, EXCLUDE USING gist (r WITH &&), EXCLUDE USING gist (r WITH -|-))", ""),
        ("INSERT INTO al VALUES ('[1,5)')", ""),
        ("INSERT INTO al VALUES ('[2,3)')", "!23P01 conflicting key value violates exclusion constraint \"al_r_excl\" -- Key (r)=([2,3)) conflicts with existing key (r)=([1,5))."),
        ("INSERT INTO al VALUES ('[5,7)')", "!23P01 conflicting key value violates exclusion constraint \"al_r_excl1\" -- Key (r)=([5,7)) conflicts with existing key (r)=([1,5))."),
        ("INSERT INTO al VALUES ('[6,7)')", ""),
        // An expression, one text in two spellings.
        ("CREATE TABLE ex (a int, b text, CONSTRAINT zz EXCLUDE (lower(b) WITH =, (a + 1) WITH =))", ""),
        ("INSERT INTO ex VALUES (1, 'Ab'), (2, 'Ab')", ""),
        ("INSERT INTO ex VALUES (1, 'aB')", "!23P01 conflicting key value violates exclusion constraint \"zz\" -- Key (lower(b), (a + 1))=(ab, 2) conflicts with existing key (lower(b), (a + 1))=(ab, 2)."),
        ("SELECT * FROM ex ORDER BY a", "1|Ab / 2|Ab"),
    ])
    .await;
}

/// `<>`: every row of an `a` has one `b`. (PostgreSQL's answers with
/// `btree_gist`, which is not to be created here.)
#[tokio::test(flavor = "multi_thread")]
async fn unequal_values_conflict() {
    in_order(&[
        ("CREATE TABLE ne (a int, b text, EXCLUDE USING gist (a WITH =, b WITH <>) WHERE (a > 0))", ""),
        ("INSERT INTO ne VALUES (1, 'x'), (1, 'x'), (0, 'q'), (0, 'z')", ""),
        ("INSERT INTO ne VALUES (1, 'y')", "!23P01 conflicting key value violates exclusion constraint \"ne_a_b_excl\" -- Key (a, b)=(1, y) conflicts with existing key (a, b)=(1, x)."),
    ])
    .await;
}

/// Breaks when an exclusion constraint is taken for a unique key, or is not
/// found by its name.
#[tokio::test(flavor = "multi_thread")]
async fn on_conflict_meets_an_exclusion_by_its_name() {
    in_order(&[
        ("CREATE TABLE oc (a int, b int, EXCLUDE (a WITH =))", ""),
        ("INSERT INTO oc VALUES (1, 1)", ""),
        ("INSERT INTO oc VALUES (1, 2), (2, 2) ON CONFLICT DO NOTHING", ""),
        ("INSERT INTO oc VALUES (1, 3), (3, 3) ON CONFLICT ON CONSTRAINT oc_a_excl DO NOTHING", ""),
        ("INSERT INTO oc VALUES (1, 4) ON CONFLICT (a) DO NOTHING", "!42P10 there is no unique or exclusion constraint matching the ON CONFLICT specification: no unique key of \"oc\" is exactly (a)"),
        ("INSERT INTO oc VALUES (1, 4) ON CONFLICT ON CONSTRAINT oc_a_excl DO UPDATE SET b = 9", "!42809 ON CONFLICT DO UPDATE not supported with exclusion constraints"),
        ("SELECT * FROM oc ORDER BY a", "1|1 / 2|2 / 3|3"),
        ("CREATE TABLE ref (a int REFERENCES oc (a))", "!42830 there is no unique constraint matching given keys for referenced table \"oc\""),
    ])
    .await;
}

/// `ALTER TABLE … ADD` over rows that are there, the names, and what goes.
#[tokio::test(flavor = "multi_thread")]
async fn added_renamed_and_dropped() {
    in_order(&[
        ("CREATE TABLE e1 (a int, b text)", ""),
        ("INSERT INTO e1 VALUES (1, 'x'), (1, 'y')", ""),
        ("ALTER TABLE e1 ADD EXCLUDE (a WITH =)", "!23P01 could not create exclusion constraint \"e1_a_excl\" -- Key (a)=(1) conflicts with key (a)=(1)."),
        ("ALTER TABLE e1 ADD CONSTRAINT cc EXCLUDE (a WITH =, b WITH =)", ""),
        ("ALTER TABLE e1 ADD CONSTRAINT cc EXCLUDE (a WITH =, b WITH =)", "!42P07 relation \"cc\" already exists"),
        ("ALTER TABLE e1 ADD EXCLUDE (upper(b) WITH =)", ""),
        ("INSERT INTO e1 VALUES (2, 'X')", "!23P01 conflicting key value violates exclusion constraint \"e1_upper_excl\" -- Key (upper(b))=(X) conflicts with existing key (upper(b))=(X)."),
        ("ALTER TABLE e1 DROP CONSTRAINT e1_upper_excl", ""),
        ("INSERT INTO e1 VALUES (2, 'X')", ""),
        ("ALTER TABLE e1 RENAME CONSTRAINT cc TO dd", ""),
        ("INSERT INTO e1 VALUES (1, 'x')", "!23P01 conflicting key value violates exclusion constraint \"dd\" -- Key (a, b)=(1, x) conflicts with existing key (a, b)=(1, x)."),
        // It goes with a column of it.
        ("ALTER TABLE e1 DROP COLUMN b", ""),
        ("SELECT count(*) FROM pg_constraint WHERE contype = 'x'", "0"),
        ("INSERT INTO e1 VALUES (1)", ""),
        ("ALTER TABLE e1 ADD CONSTRAINT nv EXCLUDE (a WITH =) NOT VALID", "!0A000 EXCLUDE constraints cannot be marked NOT VALID"),
    ])
    .await;
}

/// Breaks when an action of several is read before the one ahead of it has run:
/// its column is not there yet, and two unnamed ones get one name.
#[tokio::test(flavor = "multi_thread")]
async fn added_beside_other_changes() {
    in_order(&[
        ("CREATE TABLE m1 (a int, b text)", ""),
        ("INSERT INTO m1 VALUES (1, 'x'), (2, 'y')", ""),
        ("ALTER TABLE m1 ADD COLUMN z text, ADD EXCLUDE (lower(z) WITH =), ADD EXCLUDE (lower(z) WITH =)", ""),
        ("SELECT conname FROM pg_constraint WHERE contype = 'x' ORDER BY 1", "m1_lower_excl / m1_lower_excl1"),
        ("UPDATE m1 SET z = 'A' WHERE a = 1", ""),
        ("UPDATE m1 SET z = 'a' WHERE a = 2", "!23P01 conflicting key value violates exclusion constraint \"m1_lower_excl\" -- Key (lower(z))=(a) conflicts with existing key (lower(z))=(a)."),
        // The first change goes with the second that failed.
        ("ALTER TABLE m1 ADD COLUMN w int DEFAULT 1, ADD EXCLUDE ((w + 1) WITH =)", "!23P01 could not create exclusion constraint \"m1_expr_excl\" -- Key ((w + 1))=(2) conflicts with key ((w + 1))=(2)."),
        ("SELECT * FROM m1 ORDER BY a", "1|x|A / 2|y|NULL"),
        // Included columns are in the name, and have to be there.
        ("ALTER TABLE m1 ADD EXCLUDE (a WITH =) INCLUDE (b)", ""),
        ("ALTER TABLE m1 ADD EXCLUDE (a WITH =) INCLUDE (b)", ""),
        ("INSERT INTO m1 VALUES (1, 'q')", "!23P01 conflicting key value violates exclusion constraint \"m1_a_b_excl\" -- Key (a)=(1) conflicts with existing key (a)=(1)."),
        ("SELECT count(*) FROM pg_constraint WHERE conname = 'm1_a_b_excl1'", "1"),
        ("ALTER TABLE m1 ADD EXCLUDE (a WITH =) INCLUDE (nope)", "!42703 column \"nope\" named in key does not exist"),
        ("CREATE TABLE m2 (a int, EXCLUDE (a WITH =) INCLUDE (nope))", "!42703 column \"nope\" named in key does not exist"),
        ("ALTER TABLE m1 ADD EXCLUDE USING hash (a WITH =) INCLUDE (b)", "!0A000 access method \"hash\" does not support included columns"),
        ("ALTER TABLE m1 ADD EXCLUDE (a WITH =) NOT ENFORCED", "!0A000 EXCLUDE constraints cannot be marked NOT ENFORCED"),
        ("ALTER TABLE m1 ADD CONSTRAINT u UNIQUE (a) NOT ENFORCED", "!0A000 UNIQUE constraints cannot be marked NOT ENFORCED"),
        ("ALTER TABLE m1 ADD PRIMARY KEY (a) NOT VALID", "!0A000 PRIMARY KEY constraints cannot be marked NOT VALID"),
        ("ALTER TABLE m1 ADD COLUMN zz int UNIQUE NOT ENFORCED", "!42601 misplaced NOT ENFORCED clause"),
        // (Of a foreign key, which PostgreSQL takes and the engine does not.)
        ("ALTER TABLE m1 ALTER CONSTRAINT nope NOT ENFORCED", "!42704 constraint \"nope\" of relation \"m1\" does not exist"),
        ("CREATE TABLE ne AS SELECT q.enforced FROM (SELECT false AS enforced) q WHERE NOT enforced", ""),
        ("SELECT count(*) FROM ne", "1"),
        ("CREATE TABLE m2 (a int, EXCLUDE (a WITH =) NO INHERIT)", "!0A000 EXCLUDE constraints cannot be marked NO INHERIT"),
    ])
    .await;
}

/// Breaks when the catalogues, and with them `\d` and `pg_dump`, tell another
/// constraint than was declared.
#[tokio::test(flavor = "multi_thread")]
async fn the_catalogues_show_it() {
    const SHOWN: &str = "SELECT conname, contype, conkey, pg_get_constraintdef(oid) FROM pg_constraint WHERE contype = 'x' ORDER BY 1";
    const LIST: &str = "a5_lower_expr_excl|x|{0,0}|EXCLUDE USING btree (lower(b) WITH =, ((a + 1)) WITH =) / \
                        a6_a_r_excl|x|{1,2}|EXCLUDE USING gist (a WITH =, r WITH &&) WHERE ((a > 0))";
    in_order(&[
        ("CREATE TABLE a5 (a int, b text, EXCLUDE (lower(b) WITH =, (a + 1) WITH =))", ""),
        ("CREATE TABLE a6 (a int, r int4range, EXCLUDE USING gist (a WITH =, r WITH &&) WHERE (a > 0))", ""),
        (SHOWN, LIST),
        (
            "SELECT c.relname, i.indisunique, i.indisexclusion FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
             WHERE c.relname LIKE 'a%_excl' ORDER BY 1",
            "a5_lower_expr_excl|f|t / a6_a_r_excl|f|t",
        ),
        ("SELECT indexdef FROM pg_indexes WHERE indexname = 'a6_a_r_excl'", "CREATE INDEX a6_a_r_excl ON public.a6 USING gist (a, r) WHERE (a > 0)"),
        ("SELECT indexdef FROM pg_indexes WHERE indexname = 'a5_lower_expr_excl'", "CREATE INDEX a5_lower_expr_excl ON public.a5 USING btree (lower(b), ((a + 1)))"),
        ("SELECT count(*) FROM information_schema.table_constraints WHERE constraint_name LIKE 'a%_excl'", "0"),
        ("SELECT column_name FROM information_schema.columns WHERE table_name = 'a5' ORDER BY ordinal_position", "a / b"),
        // Copied by LIKE, under the new table's name.
        ("CREATE TABLE lk (LIKE a6 INCLUDING ALL)", ""),
        ("INSERT INTO lk VALUES (1, '[1,5)')", ""),
        ("INSERT INTO lk VALUES (1, '[2,3)')", "!23P01 conflicting key value violates exclusion constraint \"lk_a_r_excl\" -- Key (a, r)=(1, [2,3)) conflicts with existing key (a, r)=(1, [1,5))."),
    ])
    .await;
}

/// Breaks when a row another transaction has not finished is not waited for:
/// both would then be stored, or the second refused for one undone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_waits_for_the_row_it_may_conflict_with() {
    let db = db().await;
    let (mut a, mut b) = (session(&db), session(&db));
    for (table, declared) in [
        ("w1", "EXCLUDE USING gist (room WITH =, during WITH &&)"),
        // With no `=` the writers of the table take turns.
        ("w2", "EXCLUDE USING gist (during WITH &&)"),
    ] {
        ok(&db, &mut a, &format!("CREATE TABLE {table} (room int, during int4range, {declared})")).await;
        for (end, stands) in [("ROLLBACK", true), ("COMMIT", false)] {
            ok(&db, &mut a, "BEGIN").await;
            ok(&db, &mut a, &format!("INSERT INTO {table} VALUES (1, '[1,5)')")).await;
            let second = format!("INSERT INTO {table} VALUES (1, '[4,9)')");
            let ending = async {
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                ok(&db, &mut a, end).await;
            };
            let (said, ()) = tokio::join!(read(&db, &mut b, &second), ending);
            assert_eq!(said.is_empty(), stands, "{table}, {end}: {said}");
            assert!(stands || said.starts_with("!23P01 "), "{table}, {end}: {said}");
            ok(&db, &mut b, &format!("DELETE FROM {table}")).await;
        }
    }
}

/// A partition compares its own rows, so its key has to be among the columns
/// WITH `=`.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_table_has_its_key_among_the_equal_columns() {
    const LACKS: &str = "!0A000 unique constraint on partitioned table must include all partitioning columns -- \
                         EXCLUDE constraint on table \"p2\" lacks column \"a\" which is part of the partition key.";
    in_order(&[
        ("CREATE TABLE p1 (a int, r int4range, EXCLUDE USING gist (a WITH =, r WITH &&)) PARTITION BY LIST (a)", ""),
        ("CREATE TABLE p1a PARTITION OF p1 FOR VALUES IN (1)", ""),
        ("INSERT INTO p1 VALUES (1, '[1,5)')", ""),
        ("INSERT INTO p1 VALUES (1, '[4,9)')", "!23P01 conflicting key value violates exclusion constraint \"p1a_a_r_excl\" -- Key (a, r)=(1, [4,9)) conflicts with existing key (a, r)=(1, [1,5))."),
        ("CREATE TABLE p2 (a int, r int4range, EXCLUDE USING gist (r WITH &&)) PARTITION BY LIST (a)", LACKS),
    ])
    .await;
}

/// Breaks when a constraint over a case-insensitive column is named by the
/// hidden column it compares, or stays when the column goes.
#[tokio::test(flavor = "multi_thread")]
async fn over_a_case_insensitive_column() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE COLLATION ci1 (provider = icu, locale = 'und-u-ks-level2', deterministic = false)").await;
    ok(&db, &mut s, "CREATE TABLE cc (a int, b text COLLATE ci1)").await;
    ok(&db, &mut s, "ALTER TABLE cc ADD EXCLUDE (b WITH =)").await;
    ok(&db, &mut s, "INSERT INTO cc VALUES (1, 'x')").await;
    let said = read(&db, &mut s, "INSERT INTO cc VALUES (2, 'X')").await;
    assert!(said.starts_with("!23P01 conflicting key value violates exclusion constraint \"cc_b_excl\""), "{said}");
    ok(&db, &mut s, "ALTER TABLE cc DROP COLUMN b").await;
    assert_eq!(read(&db, &mut s, "SELECT count(*) FROM pg_constraint WHERE contype = 'x'").await, "0");
}

/// What this engine has no check for, and what PostgreSQL refuses too: never
/// accepted and left unkept.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_not_kept_is_refused() {
    let db = db().await;
    let mut s = session(&db);
    let mut wrong = Vec::new();
    for (table, code) in [
        ("(a int, EXCLUDE (a WITH <))", "42809"),
        ("(a int, EXCLUDE (a WITH <>))", "42809"),
        ("(r int4range, EXCLUDE (r WITH &&))", "42809"),
        ("(r int4range, EXCLUDE USING foo (r WITH &&))", "42704"),
        ("(r int4range, EXCLUDE USING gist (q WITH &&))", "42703"),
        ("(a int, EXCLUDE USING gist (a WITH &&))", "42883"),
        ("(a int, EXCLUDE USING gin (a WITH =))", "0A000"),
        ("(a int, b int, EXCLUDE USING hash (a WITH =, b WITH =))", "0A000"),
        ("(a json, EXCLUDE (a WITH =))", "42704"),
        ("(a int, EXCLUDE (a))", "42601"),
        ("(a int, EXCLUDE (a WITH =) WHERE a > 0)", "42601"),
        ("(a int, EXCLUDE (a WITH =) WHERE (a > random()))", "42P17"),
        ("(a int, CONSTRAINT x FOO (a))", "42601"),
        // PostgreSQL takes these.
        ("(r int4range, EXCLUDE USING spgist (r WITH &&))", "0A000"),
        ("(c circle, EXCLUDE USING gist (c WITH &&))", "0A000"),
    ] {
        let said = read(&db, &mut s, &format!("CREATE TABLE no {table}")).await;
        if !said.starts_with(&format!("!{code} ")) {
            wrong.push(format!("{table}: expected {code}, got {said}"));
            let _ = q(&db, &mut s, "DROP TABLE IF EXISTS no").await;
        }
    }
    ok(&db, &mut s, "CREATE TABLE t (a int)").await;
    let said = read(&db, &mut s, "ALTER TABLE t ADD CONSTRAINT x foo (a)").await;
    if !said.starts_with("!42601 ") {
        wrong.push(format!("ADD CONSTRAINT x foo: {said}"));
    }
    if cfg!(feature = "columnar") {
        let said = read(&db, &mut s, "CREATE TABLE co (a int, EXCLUDE (a WITH =)) USING column_only").await;
        if !said.starts_with("!0A000 ") {
            wrong.push(format!("a column-only table: {said}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `NOT NULL` as a constraint of the table, which was accepted and kept
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_tables_not_null_is_its_columns() {
    const NULL_A: &str = "!23502 null value in column \"a\" of relation \"nn\" violates not-null constraint -- Failing row contains (null, 1).";
    in_order(&[
        ("CREATE TABLE nn (a int, b int, CONSTRAINT xx NOT NULL a)", ""),
        ("INSERT INTO nn VALUES (NULL, 1)", NULL_A),
        ("ALTER TABLE nn ADD CONSTRAINT yy NOT NULL b", ""),
        ("SELECT attname, attnotnull FROM pg_attribute WHERE attrelid = 'nn'::regclass AND attnum > 0 ORDER BY attnum", "a|t / b|t"),
        ("CREATE TABLE no (a int, NOT NULL q)", "!42703 column \"q\" of relation \"no\" does not exist"),
    ])
    .await;
}

/// `COPY table FROM STDIN` of `data`: the tag, or the error.
async fn copy_in(db: &Arc<Database>, s: &mut Session, table: &str, data: &str) -> Result<String, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut frames = vec![b'd'];
    frames.extend_from_slice(&((data.len() + 4) as i32).to_be_bytes());
    frames.extend_from_slice(data.as_bytes());
    frames.push(b'c');
    frames.extend_from_slice(&4i32.to_be_bytes());
    s.client.write_all(&frames).await.unwrap();
    let sql = format!("COPY {table} FROM STDIN");
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, &sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return Ok(String::from_utf8_lossy(&body).trim_end_matches('\0').to_string()),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

/// Breaks when the rows of one `COPY` are not compared with each other, or
/// with the table's.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_is_held_to_it() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cp (room int, during int4range, EXCLUDE USING gist (room WITH =, during WITH &&))").await;
    assert_eq!(copy_in(&db, &mut s, "cp", "1\t[1,5)\n1\t[5,9)\n1\t\\N\n").await.as_deref(), Ok("COPY 3"));
    for rows in ["2\t[1,5)\n1\t[8,9)\n", "2\t[1,5)\n2\t[4,6)\n"] {
        let said = copy_in(&db, &mut s, "cp", rows).await.expect_err(rows);
        assert!(said.contains("C23P01\0") && said.contains("conflicts with existing key (room, during)="), "{said}");
    }
    assert_eq!(read(&db, &mut s, "SELECT count(*) FROM cp").await, "3");
}

/// A server that opens the directory again keeps the constraint, and marks it
/// for the versions that would not.
#[tokio::test(flavor = "multi_thread")]
async fn it_is_there_after_a_restart() {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    for pass in ["made", "opened again"] {
        let db = Arc::new(Database::new_named(&path, false, "excluding").await);
        let mut s = session(&db);
        if pass == "made" {
            ok(&db, &mut s, "CREATE TABLE bk (room int, during int4range, EXCLUDE USING gist (room WITH =, during WITH &&))").await;
            ok(&db, &mut s, "INSERT INTO bk VALUES (1, '[1,5)')").await;
        }
        let said = read(&db, &mut s, "INSERT INTO bk VALUES (1, '[4,9)')").await;
        assert!(said.starts_with("!23P01 "), "{pass}: {said}");
        ok(&db, &mut s, if pass == "made" { "INSERT INTO bk VALUES (1, '[5,6)')" } else { "INSERT INTO bk VALUES (1, '[6,7)')" }).await;
        let flags = crate::core::database::incompat::flags(dir.path()).unwrap();
        assert!(flags.iter().any(|f| f == crate::core::database::incompat::EXCLUSION_V1), "{pass}: {flags:?}");
        drop(s);
        drop(db);
        crate::core::wal::remove_for(&path);
    }
}
