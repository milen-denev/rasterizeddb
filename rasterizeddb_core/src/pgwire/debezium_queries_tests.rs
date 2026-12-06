//! Debezium's PostgreSQL connector against this server: the catalogue
//! queries it sends on its way to streaming (captured verbatim from
//! Debezium Server 3.0.7 against PostgreSQL 17, pgjdbc 42.7), each of
//! which must answer as PostgreSQL does.

use super::feature_round_tests::{db, ok};
use super::owner_tests::session;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn debeziums_catalogue_queries_answer() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE orders (id INT PRIMARY KEY, item TEXT, qty INT, price NUMERIC(10,2))").await;

    // Its roles check: the roles the user is a member of.
    let roles = ok(&db, &mut s, ROLES).await;
    assert!(!roles.is_empty(), "the user reaches at least one role: {roles:?}");

    // pgjdbc's type cache, over the schema search path.
    let types = ok(&db, &mut s, TYPE_CACHE).await;
    assert!(types.iter().any(|r| r[0].as_deref() == Some("int4")), "{types:?}");
    let one = ok(&db, &mut s, TYPE_ONE).await;
    assert!(!one.is_empty());

    // pgjdbc's getPrimaryKeys: the key of `orders`.
    let keys = ok(&db, &mut s, PRIMARY_KEYS).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(keys[0][3].as_deref(), Some("id"));
    assert_eq!(keys[0][4].as_deref(), Some("1"));

    // Where the stream stands, and the transaction.
    let lsn = ok(&db, &mut s, WAL_LSN).await;
    let text = lsn[0][0].clone().expect("a position");
    assert!(text.contains('/'), "{text}");
    let tx = ok(&db, &mut s, TXID).await;
    assert!(tx[0][0].as_deref().is_some_and(|t| t.parse::<u64>().is_ok()), "{tx:?}");

    // It refuses to stream below `logical`.
    #[cfg(feature = "logical_replication")]
    assert_eq!(ok(&db, &mut s, "SHOW wal_level").await[0][0].as_deref(), Some("logical"));
    // Its table copy, in the snapshot its slot exported.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").await;
    ok(&db, &mut s, "SET TRANSACTION SNAPSHOT '00000003-00000002-1'").await;
    ok(&db, &mut s, "SELECT \"id\", \"item\" FROM \"public\".\"orders\"").await;
    ok(&db, &mut s, "ROLLBACK").await;
    // A slot's positions as `pg_lsn` text, which it parses.
    #[cfg(feature = "logical_replication")]
    {
        ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('dbz_queries_slot', 'pgoutput')").await;
        let slots = ok(&db, &mut s, "select * from pg_replication_slots where slot_name = 'dbz_queries_slot'").await;
        assert_eq!(slots.len(), 1);
        let text = ok(&db, &mut s, "SELECT confirmed_flush_lsn, restart_lsn FROM pg_replication_slots WHERE slot_name = 'dbz_queries_slot'").await;
        let lsns: Vec<u64> = text[0].iter().map(|c| c.as_deref().and_then(crate::core::cdc::parse_lsn).expect("an lsn")).collect();
        // Debezium's offset check: restart_lsn <= the last commit it stored
        // <= confirmed_flush_lsn.
        assert!(lsns[1] < lsns[0], "restart_lsn trails confirmed_flush_lsn: {text:?}");
        ok(&db, &mut s, "SELECT pg_drop_replication_slot('dbz_queries_slot')").await;
    }
}

const ROLES: &str = r#"SELECT oid, rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolreplication FROM pg_roles WHERE pg_has_role('rasterized', oid, 'member')"#;
const TYPE_CACHE: &str = r#"SELECT DISTINCT ON (typname) typname, typinput='array_in'::regproc, typtype, sp.r, pg_type.oid   FROM pg_catalog.pg_type   LEFT   JOIN (select ns.oid as nspoid, ns.nspname, r.r           from pg_namespace as ns           join ( select s.r, (current_schemas(false))[s.r] as nspname                    from generate_series(1, array_upper(current_schemas(false), 1)) as s(r) ) as r          using ( nspname )        ) as sp     ON sp.nspoid = typnamespace  ORDER BY typname, sp.r, pg_type.oid"#;
const TYPE_ONE: &str = r#"SELECT typinput='pg_catalog.array_in'::regproc as is_array, typtype, typname, pg_type.oid   FROM pg_catalog.pg_type   LEFT JOIN (select ns.oid as nspoid, ns.nspname, r.r           from pg_namespace as ns           join ( select s.r, (current_schemas(false))[s.r] as nspname                    from generate_series(1, array_upper(current_schemas(false), 1)) as s(r) ) as r          using ( nspname )        ) as sp     ON sp.nspoid = typnamespace  WHERE pg_type.oid = 1007  ORDER BY sp.r, pg_type.oid DESC"#;
const PRIMARY_KEYS: &str = r#"SELECT        result.TABLE_CAT,        result.TABLE_SCHEM,        result.TABLE_NAME,        result.COLUMN_NAME,        result.KEY_SEQ,        result.PK_NAME FROM      (SELECT NULL AS TABLE_CAT, n.nspname AS TABLE_SCHEM,   ct.relname AS TABLE_NAME, a.attname AS COLUMN_NAME,   (information_schema._pg_expandarray(i.indkey)).n AS KEY_SEQ, ci.relname AS PK_NAME,   information_schema._pg_expandarray(i.indkey) AS KEYS, a.attnum AS A_ATTNUM FROM pg_catalog.pg_class ct   JOIN pg_catalog.pg_attribute a ON (ct.oid = a.attrelid)   JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid)   JOIN pg_catalog.pg_index i ON ( a.attrelid = i.indrelid)   JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) WHERE true  AND n.nspname = 'public' AND ct.relname = 'orders' AND i.indisprimary  ) result where  result.A_ATTNUM = (result.KEYS).x  ORDER BY result.table_name, result.pk_name, result.key_seq"#;
const WAL_LSN: &str = r#"select (case pg_is_in_recovery() when 't' then pg_last_wal_receive_lsn() else pg_current_wal_lsn() end) AS pg_current_wal_lsn"#;
const TXID: &str = r#"select (case pg_is_in_recovery() when 't' then 0 else txid_current() end) AS pg_current_txid"#;
