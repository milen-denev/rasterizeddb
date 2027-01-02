//! A correlated scalar subquery in a select list is run as a `LATERAL` item
//! (`rql::correlated`), once per distinct outer value (`lateral::materialize`).
//! It ran for every row of the outer relation, whatever the statement's
//! `WHERE` kept: one customer of a thousand cost a thousand runs, each an
//! index probe. It now runs for the rows the statement's own conjuncts over
//! the outer item keep (`outer_only_filter`), and only where leaving the rest
//! to the statement cannot change the answer. Every query here runs over
//! both protocols, pgwire and native.

use std::collections::HashMap;

use tokio::io::AsyncReadExt;

use super::owner_tests::{Session, ok, session};
use super::*;
use crate::core::rql::lateral::test_hooks::take_runs;

const CUSTOMERS: i64 = 300;
/// The outer item's alias in each test, distinct from every other test's,
/// so the runs each counts are its own (`take_runs`): the tests run at once.
const ALIAS: &str = "ocq";
const ALIAS_LEFT: &str = "ocl";
const ORDERS: i64 = 3000;

async fn db() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// A database on disk, under `dir`: an in-memory one has no partitioned
/// tables.
async fn disk_db(dir: &std::path::Path, name: &str) -> Arc<Database> {
    Arc::new(Database::new_named(&dir.to_string_lossy(), false, name).await)
}

/// A statement's rows over pgwire, each cell as text.
pub(super) async fn pg_rows(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<Vec<Option<String>>> {
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut out = Vec::new();
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    let l = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if l < 0 {
                        row.push(None);
                    } else {
                        row.push(Some(String::from_utf8_lossy(&body[at..at + l as usize]).into_owned()));
                        at += l as usize;
                    }
                }
                out.push(row);
            }
            b'C' => return out,
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

/// A statement's rows over native, each cell as text.
pub(super) async fn native_rows(db: &Arc<Database>, sql: &str) -> Vec<Vec<Option<String>>> {
    let out = crate::core::database::run_native_query_for_tests(sql, db.clone()).await;
    assert_eq!(out.first(), Some(&2u8), "{sql}: {}", String::from_utf8_lossy(&out));
    crate::core::row::row::vec_into_rows(&out[1..])
        .unwrap()
        .iter()
        .map(|r| {
            r.columns
                .iter()
                .map(|c| {
                    (c.column_type != crate::core::db_type::DbType::NULL)
                        .then(|| crate::core::rql::subquery::value_to_literal(&c.column_type, c.data.into_slice()))
                        .flatten()
                        .map(|t| t.trim_matches('\'').to_string())
                })
                .collect()
        })
        .collect()
}

/// The customer an order belongs to: never one of the last ten, which have
/// no orders (a count of 0, a sum of NULL).
fn owner(order: i64) -> i64 {
    order * 7 % (CUSTOMERS - 10) + 1
}

fn amount(order: i64) -> i64 {
    order % 50
}

async fn fill(db: &Arc<Database>, s: &mut Session, customers: &str, orders: &str, partitioned: bool) {
    let (c_tail, o_tail) = if partitioned {
        (" PARTITION BY HASH (id)", ", PRIMARY KEY (id, customer_id)) PARTITION BY HASH (customer_id)")
    } else {
        ("", ", PRIMARY KEY (id))")
    };
    ok(db, s, &format!("CREATE TABLE {customers} (id INT NOT NULL PRIMARY KEY, name TEXT){c_tail}")).await;
    ok(db, s, &format!("CREATE TABLE {orders} (id INT NOT NULL, customer_id INT NOT NULL, amount INT{o_tail}")).await;
    ok(db, s, &format!("CREATE INDEX {orders}_customer ON {orders} (customer_id)")).await;
    let values: Vec<String> = (1..=CUSTOMERS).map(|c| format!("({c}, 'c{c}')")).collect();
    ok(db, s, &format!("INSERT INTO {customers} (id, name) VALUES {}", values.join(", "))).await;
    let values: Vec<String> = (1..=ORDERS).map(|o| format!("({o}, {}, {})", owner(o), amount(o))).collect();
    ok(db, s, &format!("INSERT INTO {orders} (id, customer_id, amount) VALUES {}", values.join(", "))).await;
}

type Answer = (i64, i64, Option<i64>);

/// Each customer's order count and amount sum, as the data was written.
fn expected() -> HashMap<i64, (i64, Option<i64>)> {
    let mut out: HashMap<i64, (i64, Option<i64>)> = (1..=CUSTOMERS).map(|c| (c, (0, None))).collect();
    for o in 1..=ORDERS {
        let entry = out.get_mut(&owner(o)).unwrap();
        entry.0 += 1;
        entry.1 = Some(entry.1.unwrap_or(0) + amount(o));
    }
    out
}

fn want(ids: impl Iterator<Item = i64>) -> Vec<Answer> {
    let all = expected();
    let mut out: Vec<Answer> = ids.map(|c| (c, all[&c].0, all[&c].1)).collect();
    out.sort();
    out
}

fn parsed(rows: Vec<Vec<Option<String>>>) -> Vec<Answer> {
    let int = |c: &Option<String>| c.as_deref().map(|t| t.parse::<i64>().unwrap_or_else(|_| panic!("not an integer: {t}")));
    let mut out: Vec<Answer> = rows.iter().map(|r| (int(&r[0]).unwrap(), int(&r[1]).unwrap_or(0), int(&r[2]))).collect();
    out.sort();
    out
}

/// The statement's answers over both protocols, which must agree, and the
/// runs its `LATERAL` items took over the two.
async fn answers(db: &Arc<Database>, s: &mut Session, sql: &str, outer: &str, alias: &str) -> (Vec<Answer>, usize) {
    take_runs(outer, alias);
    let pg = parsed(pg_rows(db, s, sql).await);
    let pg_runs = take_runs(outer, alias);
    let native = parsed(native_rows(db, sql).await);
    let native_runs = take_runs(outer, alias);
    assert_eq!(pg, native, "pgwire and native disagree: {sql}");
    assert_eq!(pg_runs, native_runs, "pgwire ran its items {pg_runs} times, native {native_runs}: {sql}");
    (pg, pg_runs)
}

fn query(customers: &str, orders: &str, rest: &str) -> String {
    format!(
        "SELECT ocq.id, (SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = ocq.id), \
         (SELECT SUM(amount) FROM {orders} o WHERE o.customer_id = ocq.id) FROM {customers} ocq {rest}"
    )
}

/// The answers, and the runs the two items took: one per kept customer each,
/// per protocol, on plain and partitioned tables alike; and, where the
/// statement's filter is not one that may be applied first, every customer,
/// still answered right.
#[tokio::test(flavor = "multi_thread")]
async fn a_select_list_subquery_runs_for_the_rows_kept() {
    for partitioned in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = if partitioned { disk_db(dir.path(), "correlated_select_list").await } else { db().await };
        let mut s = session(&db);
        let (customers, orders) =
            if partitioned { ("csq_customers_p", "csq_orders_p") } else { ("csq_customers", "csq_orders") };
        fill(&db, &mut s, customers, orders, partitioned).await;

        let kept: [(&str, Vec<i64>); 6] = [
            ("WHERE ocq.id BETWEEN 20 AND 21 OR ocq.id = 299", vec![20, 21, 299]),
            ("WHERE ocq.id < 6", (1..6).collect()),
            ("WHERE ocq.id < 3 OR ocq.id > 297", vec![1, 2, 298, 299, 300]),
            ("WHERE ocq.id IN (7, 295, 9) AND ocq.name LIKE 'c%'", vec![7, 9, 295]),
            ("WHERE ocq.id BETWEEN 10 AND 12 ORDER BY ocq.id LIMIT 5", vec![10, 11, 12]),
            ("WHERE ocq.id = 290 AND ocq.name IS NOT NULL", vec![290]),
        ];
        for (rest, ids) in kept {
            let sql = query(customers, orders, rest);
            let (got, runs) = answers(&db, &mut s, &sql, customers, ALIAS).await;
            assert_eq!(got, want(ids.iter().copied()), "partitioned {partitioned}: {sql}");
            // Two items, each run once per kept customer.
            assert_eq!(runs, 2 * ids.len(), "partitioned {partitioned}: {sql}");
        }

        // Applied first too: a call of a function that answers the same
        // every time (lateral::is_immutable_function), so only the kept
        // customers run.
        let sql = query(customers, orders, "WHERE abs(ocq.id) < 4");
        let (got, runs) = answers(&db, &mut s, &sql, customers, ALIAS).await;
        assert_eq!(got, want(1..4), "partitioned {partitioned}");
        assert_eq!(runs, 2 * 3, "partitioned {partitioned}: {sql}");
        // Not applied first: a volatile call. Still right, every customer run.
        let sql = query(customers, orders, "WHERE ocq.id < 4 + 0 * random()");
        let (got, runs) = answers(&db, &mut s, &sql, customers, ALIAS).await;
        assert_eq!(got, want(1..4), "partitioned {partitioned}");
        assert_eq!(runs, 2 * CUSTOMERS as usize, "partitioned {partitioned}: {sql}");
        // No WHERE: every customer.
        let sql = query(customers, orders, "");
        let (got, runs) = answers(&db, &mut s, &sql, customers, ALIAS).await;
        assert_eq!(got, want(1..=CUSTOMERS), "partitioned {partitioned}");
        assert_eq!(runs, 2 * CUSTOMERS as usize);
        drop(s);
        drop(db);
        crate::core::wal::remove_for(&dir.path().to_string_lossy());
    }
}

/// A conjunct over another item is left to the statement, and so is every
/// conjunct when the outer item is not the first one: the answers are the
/// ones written.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_that_is_not_the_outer_item_s_own_is_left_to_the_statement() {
    let db = db().await;
    let mut s = session(&db);
    fill(&db, &mut s, "csl_customers", "csl_orders", false).await;
    ok(&db, &mut s, "CREATE TABLE csl_pick (cid INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO csl_pick (cid) VALUES (3), (295), (400)").await;

    // Joined to another item, filtered by it and by the outer item. The count
    // runs for the customers the join keeps (`lateral::values_of_the_join`);
    // the sum is one grouped query over those the outer item's own conjunct
    // keeps, which asks nothing of the join.
    let sql = "SELECT ocl.id, (SELECT COUNT(*) FROM csl_orders o WHERE o.customer_id = ocl.id), \
               (SELECT SUM(amount) FROM csl_orders o WHERE o.customer_id = ocl.id) \
               FROM csl_customers ocl JOIN csl_pick p ON p.cid = ocl.id WHERE p.cid > 1 AND ocl.id < 299";
    let (got, runs) = answers(&db, &mut s, sql, "csl_customers", ALIAS_LEFT).await;
    assert_eq!(got, want([3, 295].into_iter()));
    assert_eq!(runs, 2 + 298);

    // The outer item second in the FROM list: its conjunct is not applied
    // first. The join is still asked for the count.
    let sql = "SELECT ocl.id, (SELECT COUNT(*) FROM csl_orders o WHERE o.customer_id = ocl.id), \
               (SELECT SUM(amount) FROM csl_orders o WHERE o.customer_id = ocl.id) \
               FROM csl_pick p JOIN csl_customers ocl ON p.cid = ocl.id WHERE ocl.id < 10";
    let (got, runs) = answers(&db, &mut s, sql, "csl_customers", ALIAS_LEFT).await;
    assert_eq!(got, want([3].into_iter()));
    assert_eq!(runs, 1 + CUSTOMERS as usize);
}

#[test]
fn only_the_outer_item_s_own_conjuncts_are_applied_first() {
    use crate::core::rql::lateral::reads_only_for_tests as reads_only;
    for yes in [
        "c.id < 6",
        "c.id IN (1, 2)",
        "c.name LIKE 'c%'",
        "c.id BETWEEN 1 AND 2",
        "c.n IS NOT NULL",
        "c.a = 1 OR c.b = 'x'",
        "c.d::text = '1'",
        "NOT c.flag",
        "c.a IS DISTINCT FROM 3",
        "abs(c.id) < 6",
        "c.id = $1",
    ] {
        assert!(reads_only(yes, "c"), "{yes}");
    }
    for no in [
        "c.id < p.id",
        "id < 6",
        "c.id = (SELECT 1)",
        "\"c\".id = 1",
        "c.id < random()",
        "1 = 1",
        // A type name of two words reads as a bare word: left to the
        // statement, which is only slower.
        "c.v::double precision > 1",
        "__cs0.__v = 0",
    ] {
        assert!(!reads_only(no, "c"), "{no}");
    }
}

/// A tag-like EXISTS over the outer item narrows its runs, as EF Core's
/// related-items query filters products by a tag: two select-list scalars
/// ran for every product (all of one company), 14.5 s, where the EXISTS kept
/// a handful. Also through a join inside the EXISTS, with an IN list, and
/// however an earlier pass rewrites the EXISTS (`exists_to_in`).
#[tokio::test(flavor = "multi_thread")]
async fn an_exists_over_the_outer_item_narrows_its_runs() {
    const ALIAS_EXISTS: &str = "oex";
    let db = db().await;
    let mut s = session(&db);
    let (customers, orders) = ("cex_customers", "cex_orders");
    fill(&db, &mut s, customers, orders, false).await;
    ok(&db, &mut s, "CREATE TABLE cex_tags (id INT PRIMARY KEY, content TEXT)").await;
    ok(&db, &mut s, "INSERT INTO cex_tags VALUES (1, 'x'), (2, 'y')").await;
    // The customers with an order of amount 7 (and, joined, tag 'x').
    let tagged: Vec<i64> = {
        let mut ids: Vec<i64> = (1..=ORDERS).filter(|o| amount(*o) == 7).map(owner).collect();
        ids.sort();
        ids.dedup();
        ids
    };
    let q = |filter: &str| {
        format!(
            "SELECT {ALIAS_EXISTS}.id, (SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = {ALIAS_EXISTS}.id), \
             (SELECT SUM(amount) FROM {orders} o WHERE o.customer_id = {ALIAS_EXISTS}.id) FROM {customers} {ALIAS_EXISTS} \
             WHERE {ALIAS_EXISTS}.name LIKE 'c%' AND {filter}"
        )
    };
    for filter in [
        format!("EXISTS (SELECT 1 FROM {orders} t WHERE {ALIAS_EXISTS}.id = t.customer_id AND t.amount = 7)"),
        format!(
            "EXISTS (SELECT 1 FROM {orders} t INNER JOIN cex_tags g ON g.id = 1 WHERE {ALIAS_EXISTS}.id = t.customer_id \
             AND g.content IN ('x', 'z') AND t.amount = 7)"
        ),
        // As the SQL Server front end writes EF Core's `SELECT 1`.
        format!("EXISTS (SELECT CAST(1 AS integer) FROM {orders} AS t WHERE {ALIAS_EXISTS}.id = t.customer_id AND t.amount = 7)"),
        // An ORM's quoted names and aliases.
        format!(
            "EXISTS (SELECT 1 FROM \"{orders}\" AS \"t\" INNER JOIN \"cex_tags\" AS \"g\" ON \"g\".\"id\" = 1 \
             WHERE \"{ALIAS_EXISTS}\".\"id\" = \"t\".\"customer_id\" AND \"t\".\"amount\" = 7)"
        ),
    ] {
        let sql = q(&filter);
        let (got, runs) = answers(&db, &mut s, &sql, customers, ALIAS_EXISTS).await;
        assert_eq!(got, want(tagged.iter().copied()), "{sql}");
        assert_eq!(runs, 2 * tagged.len(), "{sql}");
    }
    // The outer item's alias quoted too (`FROM t AS "oex"`).
    let sql = format!(
        "SELECT \"{ALIAS_EXISTS}\".\"id\", (SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = \"{ALIAS_EXISTS}\".\"id\"), \
         (SELECT SUM(amount) FROM {orders} o WHERE o.customer_id = \"{ALIAS_EXISTS}\".\"id\") FROM \"{customers}\" AS \"{ALIAS_EXISTS}\" \
         WHERE EXISTS (SELECT 1 FROM \"{orders}\" AS \"t\" WHERE \"{ALIAS_EXISTS}\".\"id\" = \"t\".\"customer_id\" AND \"t\".\"amount\" = 7)"
    );
    let (got, runs) = answers(&db, &mut s, &sql, customers, ALIAS_EXISTS).await;
    assert_eq!(got, want(tagged.iter().copied()), "{sql}");
    assert_eq!(runs, 2 * tagged.len(), "{sql}");
}


/// EF Core's related-items statement as the SQL Server front end sends it
/// (the pilot's ERP #13): uniqueidentifier keys in SQL Server's order, a
/// case-insensitive tag, dotted quoted names, two select-list subqueries
/// (one over a join), a tag EXISTS, ORDER BY and a limit. Its subqueries
/// run for the products the EXISTS keeps, not for every product.
#[tokio::test(flavor = "multi_thread")]
async fn the_related_items_statement_runs_its_subqueries_for_the_tagged() {
    const ALIAS_RI: &str = "dri";
    let db = db().await;
    let mut s = session(&db);
    let (p, pr, pt, t) = ("\"ri\u{2024}erp\u{2024}products\"", "\"ri\u{2024}erp\u{2024}prices\"", "\"ri\u{2024}erp\u{2024}producttags\"", "\"ri\u{2024}erp\u{2024}tags\"");
    ok(&db, &mut s, &format!("CREATE TABLE {p} (id uuid COLLATE rdb_guid_order NOT NULL PRIMARY KEY, companyid uuid COLLATE rdb_guid_order NOT NULL, state integer NOT NULL, status integer NOT NULL, processed boolean NULL, name text COLLATE rdb_ci NULL, n integer NOT NULL)")).await;
    ok(&db, &mut s, &format!("CREATE TABLE {pr} (id integer NOT NULL PRIMARY KEY, productid uuid COLLATE rdb_guid_order NOT NULL, pricetype integer NOT NULL, countryid text COLLATE rdb_ci NULL, price numeric(19,6) NOT NULL)")).await;
    ok(&db, &mut s, &format!("CREATE TABLE {pt} (id integer NOT NULL PRIMARY KEY, productsid uuid COLLATE rdb_guid_order NOT NULL, tagsid uuid COLLATE rdb_guid_order NOT NULL)")).await;
    ok(&db, &mut s, &format!("CREATE TABLE {t} (id uuid COLLATE rdb_guid_order NOT NULL PRIMARY KEY, content text COLLATE rdb_ci NOT NULL)")).await;
    let company = "4f914341-68b3-40a3-3ad8-08da6c2740bf";
    let pid = |k: i64| format!("00000000-0000-0000-0000-{k:012}");
    const PRODUCTS: i64 = 200;
    let rows: Vec<String> = (1..=PRODUCTS).map(|k| format!("('{}', '{company}', 100, 1, true, 'P{k}', {k})", pid(k))).collect();
    ok(&db, &mut s, &format!("INSERT INTO {p} (id, companyid, state, status, processed, name, n) VALUES {}", rows.join(", "))).await;
    let rows: Vec<String> = (1..=PRODUCTS).map(|k| format!("({k}, '{}', 100, NULL, {k}.5)", pid(k))).collect();
    ok(&db, &mut s, &format!("INSERT INTO {pr} (id, productid, pricetype, countryid, price) VALUES {}", rows.join(", "))).await;
    ok(&db, &mut s, &format!("INSERT INTO {t} (id, content) VALUES ('11111111-0000-0000-0000-000000000001', 'Realme C53'), ('11111111-0000-0000-0000-000000000002', 'Other')")).await;
    // Products 3, 77 and 150 carry the tag; every product carries 'Other'.
    let mut rows: Vec<String> = (1..=PRODUCTS).map(|k| format!("({k}, '{}', '11111111-0000-0000-0000-000000000002')", pid(k))).collect();
    for (n, k) in [3i64, 77, 150].iter().enumerate() {
        rows.push(format!("({}, '{}', '11111111-0000-0000-0000-000000000001')", 1000 + n, pid(*k)));
    }
    ok(&db, &mut s, &format!("INSERT INTO {pt} (id, productsid, tagsid) VALUES {}", rows.join(", "))).await;
    let sql = format!(
        "SELECT {ALIAS_RI}.n AS \"N\", (SELECT d2.price FROM {pr} AS d2 WHERE {ALIAS_RI}.id = d2.productid AND d2.pricetype = 100 \
         ORDER BY CASE WHEN d2.countryid IS NULL THEN CAST(1 AS boolean) ELSE CAST(0 AS boolean) END DESC NULLS LAST LIMIT 1) AS \"Price\", \
         (SELECT d4.content FROM {pt} AS d3 INNER JOIN {t} AS d4 ON d3.tagsid = d4.id WHERE {ALIAS_RI}.id = d3.productsid \
         ORDER BY d4.id LIMIT 1) AS \"Tag\" \
         FROM {p} AS {ALIAS_RI} WHERE {ALIAS_RI}.companyid = '{company}' AND {ALIAS_RI}.state NOT IN (140, 160) AND {ALIAS_RI}.status = 1 \
         AND COALESCE({ALIAS_RI}.processed, CAST(0 AS boolean)) = CAST(1 AS boolean) AND {ALIAS_RI}.id <> '{}' \
         AND EXISTS (SELECT CAST(1 AS integer) FROM {pt} AS d0 INNER JOIN {t} AS d1 ON d0.tagsid = d1.id \
         WHERE {ALIAS_RI}.id = d0.productsid AND d1.content IN ('realme c53', 'nothing')) ORDER BY {ALIAS_RI}.id LIMIT 10",
        pid(77)
    );
    use crate::core::rql::lateral::test_hooks::{take_limited, take_narrowed_copies};
    take_runs("ri\u{2024}erp\u{2024}products", ALIAS_RI);
    take_narrowed_copies(ALIAS_RI);
    take_limited(ALIAS_RI);
    let rows = pg_rows(&db, &mut s, &sql).await;
    let runs = take_runs("ri\u{2024}erp\u{2024}products", ALIAS_RI);
    let ns: Vec<String> = rows.iter().map(|r| r[0].clone().unwrap_or_default()).collect();
    assert_eq!(ns, ["3", "150"], "{rows:?}");
    assert_eq!(rows[0][1].as_deref(), Some("3.500000"));
    assert!(rows.iter().all(|r| r[2].is_some()), "{rows:?}");
    // Two items, each for the two products kept (not for all 200).
    assert_eq!(runs, 2 * 2, "the subqueries ran {runs} times");
    // The filter holds a subquery (the EXISTS): the outer rows it keeps are
    // copied once, before anything is probed, and nothing after runs it
    // again: no copy needs narrowing.
    assert_eq!(take_limited(ALIAS_RI), 1);
    assert_eq!(take_narrowed_copies(ALIAS_RI), 0);
    // Native answers the same, the same way.
    let native = native_rows(&db, &sql).await;
    assert_eq!(native.iter().map(|r| r[0].clone().unwrap_or_default()).collect::<Vec<_>>(), ["3", "150"]);
    assert_eq!(take_limited(ALIAS_RI), 1);
    assert_eq!(take_narrowed_copies(ALIAS_RI), 0);
    assert_eq!(take_runs("ri\u{2024}erp\u{2024}products", ALIAS_RI), 2 * 2);
    // Without the LIMIT the same cut is made: the EXISTS is still run once.
    let unlimited = sql.strip_suffix(" LIMIT 10").expect("the limit").to_string();
    let rows = pg_rows(&db, &mut s, &unlimited).await;
    assert_eq!(rows.iter().map(|r| r[0].clone().unwrap_or_default()).collect::<Vec<_>>(), ["3", "150"]);
    assert_eq!(take_limited(ALIAS_RI), 1);
    assert_eq!(take_runs("ri\u{2024}erp\u{2024}products", ALIAS_RI), 2 * 2);

    // A filter of the outer item's own columns, no subquery and no LIMIT:
    // probed, and each item's copy of the outer rows (made to carry its
    // join key) holds the kept products only: both copies took the filter.
    let plain = format!(
        "SELECT {ALIAS_RI}.n, (SELECT d2.price FROM {pr} AS d2 WHERE {ALIAS_RI}.id = d2.productid LIMIT 1), \
         (SELECT COUNT(*) FROM {pt} AS d3 WHERE {ALIAS_RI}.id = d3.productsid) FROM {p} AS {ALIAS_RI} \
         WHERE {ALIAS_RI}.companyid = '{company}' AND {ALIAS_RI}.n IN (3, 150) ORDER BY {ALIAS_RI}.id"
    );
    let rows = pg_rows(&db, &mut s, &plain).await;
    assert_eq!(
        rows,
        vec![
            vec![Some("3".to_string()), Some("3.500000".to_string()), Some("2".to_string())],
            vec![Some("150".to_string()), Some("150.500000".to_string()), Some("2".to_string())]
        ]
    );
    assert_eq!(take_limited(ALIAS_RI), 0);
    assert_eq!(take_narrowed_copies(ALIAS_RI), 2);
    assert_eq!(take_runs("ri\u{2024}erp\u{2024}products", ALIAS_RI), 2 * 2);

    // A filter over an immutable call narrows the item's copy as a plain
    // column filter does; the answer is the same as without the subqueries.
    let all = format!(
        "SELECT {ALIAS_RI}.n, (SELECT d2.price FROM {pr} AS d2 WHERE {ALIAS_RI}.id = d2.productid LIMIT 1) FROM {p} AS {ALIAS_RI} \
         WHERE abs({ALIAS_RI}.n) < 4 ORDER BY {ALIAS_RI}.n"
    );
    let rows = pg_rows(&db, &mut s, &all).await;
    assert_eq!(rows.iter().map(|r| r[0].clone().unwrap_or_default()).collect::<Vec<_>>(), ["1", "2", "3"]);
    assert_eq!(rows[2][1].as_deref(), Some("3.500000"));
    assert_eq!(take_narrowed_copies(ALIAS_RI), 1);
}

/// One distinct tuple of outer values (a point lookup, or several outer
/// rows sharing the value the item reads): the item is a constant, built
/// once and joined as an item that reads nothing outside is, with no keyed
/// relation and no copy of the outer item. A product page's base query paid
/// 4 ms an item for those. The answers are the general path's.
#[tokio::test(flavor = "multi_thread")]
async fn one_outer_tuple_is_a_constant_item() {
    use crate::core::rql::lateral::test_hooks::take_constants;
    const ALIAS_ONE: &str = "oone";
    let db = db().await;
    let mut s = session(&db);
    let (customers, orders) = ("con_customers", "con_orders");
    fill(&db, &mut s, customers, orders, false).await;
    let q = |rest: &str| {
        format!(
            "SELECT {ALIAS_ONE}.id, (SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = {ALIAS_ONE}.id), \
             (SELECT SUM(amount) FROM {orders} o WHERE o.customer_id = {ALIAS_ONE}.id) FROM {customers} {ALIAS_ONE} {rest}"
        )
    };
    // A customer with orders, and one with none (a count of 0, a NULL sum:
    // the row is kept).
    for id in [5i64, 299] {
        let sql = q(&format!("WHERE {ALIAS_ONE}.id = {id}"));
        take_constants(ALIAS_ONE);
        let pg = parsed(pg_rows(&db, &mut s, &sql).await);
        assert_eq!(take_constants(ALIAS_ONE), 2, "{sql}");
        let native = parsed(native_rows(&db, &sql).await);
        assert_eq!(take_constants(ALIAS_ONE), 2, "{sql}");
        assert_eq!(pg, want(std::iter::once(id)), "{sql}");
        assert_eq!(native, pg, "{sql}");
    }
    // Two tuples: the general path, as before.
    let sql = q(&format!("WHERE {ALIAS_ONE}.id IN (5, 6)"));
    take_constants(ALIAS_ONE);
    assert_eq!(parsed(pg_rows(&db, &mut s, &sql).await), want([5i64, 6].into_iter()));
    assert_eq!(take_constants(ALIAS_ONE), 0);

    // Several outer rows, one value read: each row gets the item's row; a
    // LIMIT 1 item without one (NULL), and with a select list of its own.
    let orders_of_5: Vec<i64> = (1..=ORDERS).filter(|o| owner(*o) == 5).collect();
    let sql = format!(
        "SELECT {ALIAS_ONE}.id, (SELECT c.name FROM {customers} c WHERE c.id = {ALIAS_ONE}.customer_id LIMIT 1), \
         (SELECT c.name FROM {customers} c WHERE c.id = {ALIAS_ONE}.customer_id AND c.id > 1000 LIMIT 1) \
         FROM {orders} {ALIAS_ONE} WHERE {ALIAS_ONE}.customer_id = 5 ORDER BY {ALIAS_ONE}.id"
    );
    take_constants(ALIAS_ONE);
    let rows = pg_rows(&db, &mut s, &sql).await;
    assert_eq!(take_constants(ALIAS_ONE), 2);
    assert_eq!(rows.len(), orders_of_5.len());
    for (row, id) in rows.iter().zip(&orders_of_5) {
        assert_eq!(row, &vec![Some(id.to_string()), Some("c5".to_string()), None], "{sql}");
    }

    // A scalar subquery of more than one row is still PostgreSQL's 21000.
    let sql = format!(
        "SELECT {ALIAS_ONE}.id, (SELECT o.amount FROM {orders} o WHERE o.customer_id = {ALIAS_ONE}.id) FROM {customers} {ALIAS_ONE} \
         WHERE {ALIAS_ONE}.id = 5"
    );
    let e = super::owner_tests::send(&db, &mut s, &sql).await.expect_err("more than one row");
    assert!(e.contains("more than one row returned by a subquery used as an expression"), "{e}");
}

/// A LIMIT is taken before the select list's subqueries when they would run
/// for more outer values than it keeps rows: they are a value per row, so
/// the rows the limit keeps are the relation's, its WHERE's and its ORDER
/// BY's to decide (`lateral::limited_outer`). EF Core's related-items query
/// with a tag most products carry ran its two subqueries for every product
/// the tag kept, then kept ten. The answers are the ones written, where the
/// limit goes first, where it must not, and where there is nothing to cut.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_is_taken_before_the_select_list_subqueries() {
    use crate::core::rql::lateral::test_hooks::take_limited;
    const ALIAS_LIM: &str = "olim";
    let db = db().await;
    let mut s = session(&db);
    let (customers, orders) = ("lim_customers", "lim_orders");
    fill(&db, &mut s, customers, orders, false).await;
    let q = |list_tail: &str, rest: &str| {
        format!(
            "SELECT {ALIAS_LIM}.id, (SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = {ALIAS_LIM}.id) AS n, \
             (SELECT SUM(amount) FROM {orders} o WHERE o.customer_id = {ALIAS_LIM}.id) AS total{list_tail} FROM {customers} {ALIAS_LIM} {rest}"
        )
    };
    let all = expected();
    let answer = |id: i64| (id, all[&id].0, all[&id].1);
    let in_order = |rows: Vec<Vec<Option<String>>>| -> Vec<Answer> {
        let int = |c: &Option<String>| c.as_deref().map(|t| t.parse::<i64>().unwrap());
        rows.iter().map(|r| (int(&r[0]).unwrap(), int(&r[1]).unwrap_or(0), int(&r[2]))).collect()
    };
    // Each: the rows wanted, in order; every customer past 20 passes the
    // WHERE (280 of them), ten are kept.
    let cases: Vec<(String, Vec<i64>)> = vec![
        (format!("WHERE {ALIAS_LIM}.id > 20 ORDER BY {ALIAS_LIM}.id LIMIT 10"), (21..=30).collect()),
        (format!("WHERE {ALIAS_LIM}.id > 20 ORDER BY {ALIAS_LIM}.id DESC LIMIT 10"), (291..=300).rev().collect()),
        (format!("WHERE {ALIAS_LIM}.id > 20 ORDER BY {ALIAS_LIM}.id LIMIT 10 OFFSET 5"), (26..=35).collect()),
        (format!("WHERE {ALIAS_LIM}.name LIKE 'c29%' ORDER BY {ALIAS_LIM}.name DESC NULLS LAST, {ALIAS_LIM}.id LIMIT 3"), vec![299, 298, 297]),
        (format!("ORDER BY {ALIAS_LIM}.id LIMIT 4"), vec![1, 2, 3, 4]),
    ];
    for (rest, ids) in &cases {
        let sql = q("", rest);
        take_runs(customers, ALIAS_LIM);
        take_limited(ALIAS_LIM);
        let got = in_order(pg_rows(&db, &mut s, &sql).await);
        assert_eq!(take_limited(ALIAS_LIM), 1, "{sql}");
        assert_eq!(got, ids.iter().map(|id| answer(*id)).collect::<Vec<_>>(), "{sql}");
        // Two items, each run for the rows kept.
        assert_eq!(take_runs(customers, ALIAS_LIM), 2 * ids.len(), "{sql}");
        // Native answers the same, the same way.
        assert_eq!(in_order(native_rows(&db, &sql).await), got, "{sql}");
        assert_eq!(take_limited(ALIAS_LIM), 1, "{sql}");
        assert_eq!(take_runs(customers, ALIAS_LIM), 2 * ids.len(), "{sql}");
    }
    // No ORDER BY: any ten of the rows the WHERE keeps, each with its own
    // values.
    let sql = q("", &format!("WHERE {ALIAS_LIM}.id > 20 LIMIT 10"));
    take_runs(customers, ALIAS_LIM);
    let got = in_order(pg_rows(&db, &mut s, &sql).await);
    assert_eq!(got.len(), 10);
    assert!(got.iter().all(|row| row.0 > 20 && *row == answer(row.0)), "{got:?}");
    assert_eq!(take_runs(customers, ALIAS_LIM), 2 * 10, "{sql}");
    assert_eq!(take_limited(ALIAS_LIM), 1, "{sql}");

    // Nothing to cut: no more outer values than the limit keeps (a lookup
    // of one row, which is a constant item; three rows of ten). No copy.
    for (rest, ids) in [
        (format!("WHERE {ALIAS_LIM}.id = 5 ORDER BY {ALIAS_LIM}.id LIMIT 1"), vec![5i64]),
        (format!("WHERE {ALIAS_LIM}.id BETWEEN 7 AND 9 ORDER BY {ALIAS_LIM}.id LIMIT 10"), vec![7, 8, 9]),
    ] {
        let sql = q("", &rest);
        take_runs(customers, ALIAS_LIM);
        let got = in_order(pg_rows(&db, &mut s, &sql).await);
        assert_eq!(got, ids.iter().map(|id| answer(*id)).collect::<Vec<_>>(), "{sql}");
        assert_eq!(take_limited(ALIAS_LIM), 0, "{sql}");
        assert_eq!(take_runs(customers, ALIAS_LIM), 2 * ids.len(), "{sql}");
    }

    // Where the limit does not go first: the rows are ordered by a
    // subquery's value (an output name, an ordinal), or are not the
    // relation's (DISTINCT). Every row the WHERE keeps is run, as before.
    let by_count: Vec<i64> = {
        let mut ids: Vec<i64> = (281..=300).collect();
        ids.sort_by_key(|id| (std::cmp::Reverse(all[id].0), *id));
        ids.truncate(3);
        ids
    };
    for order in ["n DESC", "2 DESC"] {
        let sql = q("", &format!("WHERE {ALIAS_LIM}.id > 280 ORDER BY {order}, {ALIAS_LIM}.id LIMIT 3"));
        take_runs(customers, ALIAS_LIM);
        let got = in_order(pg_rows(&db, &mut s, &sql).await);
        assert_eq!(got, by_count.iter().map(|id| answer(*id)).collect::<Vec<_>>(), "{sql}");
        assert_eq!(take_runs(customers, ALIAS_LIM), 2 * 20, "{sql}");
        assert_eq!(take_limited(ALIAS_LIM), 0, "{sql}");
    }
    // The last ten customers have no orders: one distinct (count, sum).
    let sql = format!(
        "SELECT DISTINCT (SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = {ALIAS_LIM}.id) AS n FROM {customers} {ALIAS_LIM} \
         WHERE {ALIAS_LIM}.id > 290 LIMIT 5"
    );
    assert_eq!(pg_rows(&db, &mut s, &sql).await, vec![vec![Some("0".to_string())]], "{sql}");
    assert_eq!(take_limited(ALIAS_LIM), 0, "{sql}");
}

/// [`a_limit_is_taken_before_the_select_list_subqueries`], the statement
/// and its cut as text: what moves into the copy, what stays, and what is
/// left as written.
#[test]
fn the_rows_a_limit_keeps_are_the_outer_item_s_to_decide() {
    use crate::core::rql::lateral::limited_outer_for_tests as cut;
    let item = "LEFT JOIN LATERAL (SELECT count(*) AS __v FROM u WHERE u.k = a.id) __cs0 ON true";
    let two = format!("{item} LEFT JOIN LATERAL (SELECT max(v) AS __v FROM u WHERE u.k = a.id) __cs1 ON true");
    let sql = format!("SELECT a.x, __cs0.__v AS \"n\" FROM t a {two} WHERE a.g = 1 AND a.h IN (2, 3) ORDER BY a.x DESC NULLS LAST, a.id LIMIT 10 OFFSET 5");
    assert_eq!(
        cut(&sql, "a", "t", 16),
        Some((
            "SELECT a.* FROM t a WHERE a.g = 1 AND a.h IN (2, 3) ORDER BY a.x DESC NULLS LAST, a.id LIMIT 10 OFFSET 5".to_string(),
            format!("SELECT a.x, __cs0.__v AS \"n\" FROM <copy> a {two} ORDER BY a.x DESC NULLS LAST, a.id"),
        ))
    );
    // No more outer values than rows kept: as written.
    assert_eq!(cut(&sql, "a", "t", 15), None);
    // Unless the WHERE holds a subquery: cut whatever the count, with a
    // LIMIT or without.
    let exists = "WHERE a.g = 1 AND EXISTS (SELECT 1 FROM w WHERE w.k = a.id)";
    assert_eq!(
        cut(&format!("SELECT a.x, __cs0.__v FROM t a {item} {exists} ORDER BY a.x LIMIT 10"), "a", "t", 1),
        Some((format!("SELECT a.* FROM t a {exists} ORDER BY a.x LIMIT 10"), format!("SELECT a.x, __cs0.__v FROM <copy> a {item} ORDER BY a.x")))
    );
    assert_eq!(
        cut(&format!("SELECT a.x, __cs0.__v FROM t a {item} {exists}"), "a", "t", 1),
        Some((format!("SELECT a.* FROM t a {exists}"), format!("SELECT a.x, __cs0.__v FROM <copy> a {item}")))
    );
    // No WHERE, no ORDER BY, `AS`.
    assert_eq!(
        cut(&format!("SELECT a.x, __cs0.__v FROM t AS a {item} LIMIT 3"), "a", "t", 4),
        Some(("SELECT a.* FROM t AS a LIMIT 3".to_string(), format!("SELECT a.x, __cs0.__v FROM <copy> a {item}")))
    );
    for left in [
        // Ordered by an item's value: an output name, an ordinal, the item.
        format!("SELECT a.x, __cs0.__v AS n FROM t a {item} ORDER BY n LIMIT 3"),
        format!("SELECT a.x, __cs0.__v AS n FROM t a {item} ORDER BY 2 LIMIT 3"),
        format!("SELECT a.x, __cs0.__v AS n FROM t a {item} ORDER BY __cs0.__v LIMIT 3"),
        format!("SELECT a.x, __cs0.__v AS n FROM t a {item} ORDER BY a.x + 1 LIMIT 3"),
        // Rows that are not the outer item's.
        format!("SELECT DISTINCT a.x, __cs0.__v FROM t a {item} LIMIT 3"),
        format!("SELECT count(*), max(__cs0.__v) FROM t a {item} LIMIT 3"),
        format!("SELECT a.x, row_number() OVER (ORDER BY a.x), __cs0.__v FROM t a {item} LIMIT 3"),
        format!("SELECT a.x, __cs0.__v FROM t a {item} GROUP BY a.x, __cs0.__v LIMIT 3"),
        format!("SELECT a.x, __cs0.__v FROM t a LEFT JOIN LATERAL (SELECT v FROM u WHERE u.k = a.id) r ON true {item} LIMIT 3"),
        // A WHERE that reads an item, a parameter, a limit that is not a number.
        format!("SELECT a.x, __cs0.__v FROM t a {two} WHERE __cs1.__v > 0 LIMIT 3"),
        format!("SELECT a.x, __cs0.__v FROM t a {item} WHERE a.g = $1 LIMIT 3"),
        format!("SELECT a.x, __cs0.__v FROM t a {item} LIMIT ALL"),
        format!("SELECT a.x, __cs0.__v FROM t a {item} WHERE a.g = 1"),
        format!("SELECT a.x, __cs0.__v FROM t a {item} ORDER BY a.x LIMIT 3 FOR UPDATE"),
    ] {
        assert_eq!(cut(&left, "a", "t", 1000), None, "{left}");
    }
}

/// [`pg_rows`], with the names of the columns.
pub(super) async fn pg_named(db: &Arc<Database>, s: &mut Session, sql: &str) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let (mut names, mut out) = (Vec::new(), Vec::new());
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'T' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                for _ in 0..n {
                    let end = at + body[at..].iter().position(|b| *b == 0).unwrap();
                    names.push(String::from_utf8_lossy(&body[at..end]).into_owned());
                    at = end + 1 + 18;
                }
            }
            b'D' => {
                let n = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut at = 2;
                let mut row = Vec::with_capacity(n);
                for _ in 0..n {
                    let l = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                    at += 4;
                    if l < 0 {
                        row.push(None);
                    } else {
                        row.push(Some(String::from_utf8_lossy(&body[at..at + l as usize]).into_owned()));
                        at += l as usize;
                    }
                }
                out.push(row);
            }
            b'C' => return (names, out),
            b'E' => panic!("{sql}: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }
}

/// A LIMIT is taken before the select list's subqueries through a join to
/// other tables too (`lateral::joined_cut`): the join and the WHERE decide
/// the rows, the copy is of the rows the limit keeps with the columns read
/// of each table, and the subqueries run for those. EF Core's category
/// page, products joined to their category with a first-image subquery in
/// the list and `TOP 9`, ran the subquery for every product of the
/// category. The answers and the column names are the ones written:
/// inner and left joins, a filter and an order on the joined table (its
/// collation with it), a row with no partner, two joins, a filter holding
/// a subquery; and the statements this leaves as they were.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_is_taken_before_the_subqueries_through_a_join() {
    use crate::core::rql::lateral::test_hooks::take_limited;
    const A: &str = "ojl";
    let db = db().await;
    let mut s = session(&db);
    let (products, categories, groups, images) = ("jl_products", "jl_categories", "jl_groups", "jl_images");
    ok(&db, &mut s, &format!("CREATE TABLE {products} (id INT NOT NULL PRIMARY KEY, name TEXT, category_id INT NOT NULL, rank INT NOT NULL, note TEXT)")).await;
    ok(&db, &mut s, &format!("CREATE TABLE {categories} (id INT NOT NULL PRIMARY KEY, slug TEXT COLLATE rdb_ci, pos INT NOT NULL, grp INT NOT NULL)")).await;
    ok(&db, &mut s, &format!("CREATE TABLE {groups} (id INT NOT NULL PRIMARY KEY, title TEXT)")).await;
    ok(&db, &mut s, &format!("CREATE TABLE {images} (id INT NOT NULL PRIMARY KEY, product_id INT NOT NULL, url TEXT, listing INT NOT NULL)")).await;
    ok(&db, &mut s, &format!("CREATE INDEX {images}_product ON {images} (product_id)")).await;
    // A product's category is `id % 6`: none for 0. Its rank repeats.
    let category = |p: i64| p % 6;
    let rank = |p: i64| (p * 7) % 50;
    const SLUGS: [&str; 5] = ["b", "A", "c", "D", "e"];
    let slug = |c: i64| SLUGS[(c - 1) as usize];
    let pos = |c: i64| 10 - c;
    let group = |c: i64| c % 2 + 1;
    // Three images for three products of four; the first by listing, then id.
    let first_url = |p: i64| -> Option<String> {
        (p % 4 != 0).then(|| {
            let k = (0..3i64).min_by_key(|k| ((p + k * 2) % 3, p * 3 + k)).unwrap();
            format!("u{p}_{k}")
        })
    };
    let values: Vec<String> = (1..=300i64).map(|p| format!("({p}, 'p{p}', {}, {}, 'n{p}')", category(p), rank(p))).collect();
    ok(&db, &mut s, &format!("INSERT INTO {products} (id, name, category_id, rank, note) VALUES {}", values.join(", "))).await;
    let values: Vec<String> = (1..=5i64).map(|c| format!("({c}, '{}', {}, {})", slug(c), pos(c), group(c))).collect();
    ok(&db, &mut s, &format!("INSERT INTO {categories} (id, slug, pos, grp) VALUES {}", values.join(", "))).await;
    ok(&db, &mut s, &format!("INSERT INTO {groups} (id, title) VALUES (1, 'g1'), (2, 'g2')")).await;
    let values: Vec<String> = (1..=300i64)
        .filter(|p| p % 4 != 0)
        .flat_map(|p| (0..3i64).map(move |k| format!("({}, {p}, 'u{p}_{k}', {})", p * 3 + k, (p + k * 2) % 3)))
        .collect();
    ok(&db, &mut s, &format!("INSERT INTO {images} (id, product_id, url, listing) VALUES {}", values.join(", "))).await;

    let q = |list: &str, join: &str, rest: &str| {
        format!(
            "SELECT {A}.name, (SELECT i.url FROM {images} i WHERE i.product_id = {A}.id ORDER BY i.listing, i.id LIMIT 1) AS url, {A}.id{list} \
             FROM {products} {A} {join} {rest}"
        )
    };
    let cell = |v: i64| Some(v.to_string());
    let text = |v: &str| Some(v.to_string());
    let head = |p: i64| vec![text(&format!("p{p}")), first_url(p), cell(p)];
    let left = format!("LEFT JOIN {categories} c ON {A}.category_id = c.id");
    let inner = format!("JOIN {categories} c ON c.id = {A}.category_id");
    struct Case {
        sql: String,
        names: Vec<&'static str>,
        want: Vec<Vec<Option<String>>>,
    }
    let mut cases: Vec<Case> = Vec::new();
    // The reported shape: a left join, the filter on the joined table's
    // case-insensitive column, the order over both, the joined table's
    // columns as they are.
    {
        let mut ids: Vec<i64> = (1..=300).filter(|p| category(*p) == 4 && rank(*p) < 40).collect();
        ids.sort_by_key(|p| (std::cmp::Reverse(rank(*p)), *p));
        ids.truncate(9);
        cases.push(Case {
            sql: q(", c.id, c.slug", &left, &format!("WHERE {A}.rank < 40 AND c.slug = 'd' ORDER BY {A}.rank DESC, {A}.id, c.id LIMIT 9")),
            names: vec!["name", "url", "id", "id", "slug"],
            want: ids.iter().map(|p| [head(*p), vec![cell(4), text("D")]].concat()).collect(),
        });
    }
    // An inner join ordered by the joined table's column, in its collation
    // ('A' < 'b' < 'c' < 'D'; by bytes 'D' follows 'A'), with an offset.
    {
        let by_slug = [2i64, 1, 3, 4, 5];
        let mut ids: Vec<i64> = Vec::new();
        for c in by_slug {
            let mut of: Vec<i64> = (1..=120).filter(|p| category(*p) == c).collect();
            of.reverse();
            ids.extend(of);
        }
        let ids: Vec<i64> = ids.into_iter().skip(17).take(7).collect();
        assert_eq!(ids.iter().map(|p| category(*p)).collect::<Vec<_>>(), [2, 2, 2, 1, 1, 1, 1]);
        cases.push(Case {
            sql: q(", c.slug AS s", &inner, &format!("WHERE {A}.id <= 120 ORDER BY c.slug, {A}.id DESC LIMIT 7 OFFSET 17")),
            names: vec!["name", "url", "id", "s"],
            want: ids.iter().map(|p| [head(*p), vec![text(slug(category(*p)))]].concat()).collect(),
        });
    }
    // A left join's row with no partner: NULLs of the joined table.
    cases.push(Case {
        sql: q(", c.slug AS s, c.pos", &left, &format!("WHERE {A}.id > 100 ORDER BY {A}.id LIMIT 12")),
        names: vec!["name", "url", "id", "s", "pos"],
        want: (101..=112i64)
            .map(|p| match category(p) {
                0 => [head(p), vec![None, None]].concat(),
                c => [head(p), vec![text(slug(c)), cell(pos(c))]].concat(),
            })
            .collect(),
    });
    // Two joins, a value computed of both under a name.
    {
        let mut ids: Vec<i64> = (1..=300).filter(|p| category(*p) != 0 && group(category(*p)) == 2 && rank(*p) > 10).collect();
        ids.sort_by_key(|p| (pos(category(*p)), std::cmp::Reverse(*p)));
        ids.truncate(5);
        cases.push(Case {
            sql: q(
                ", g.title AS t, c.pos + g.id AS x",
                &format!("{inner} LEFT JOIN {groups} g ON g.id = c.grp"),
                &format!("WHERE g.title = 'g2' AND {A}.rank > 10 ORDER BY g.id, c.pos, {A}.id DESC LIMIT 5"),
            ),
            names: vec!["name", "url", "id", "t", "x"],
            want: ids.iter().map(|p| [head(*p), vec![text("g2"), cell(pos(category(*p)) + 2)]].concat()).collect(),
        });
    }
    for case in &cases {
        let Case { sql, names, want } = case;
        take_runs(products, A);
        take_limited(A);
        let (got_names, got) = pg_named(&db, &mut s, sql).await;
        assert_eq!(take_limited(A), 1, "{sql}");
        assert_eq!(&got, want, "{sql}");
        assert_eq!(&got_names, names, "{sql}");
        // One item, run for the rows kept.
        assert_eq!(take_runs(products, A), want.len(), "{sql}");
        assert_eq!(&native_rows(&db, sql).await, want, "{sql}");
        assert_eq!(take_limited(A), 1, "{sql}");
        assert_eq!(take_runs(products, A), want.len(), "{sql}");
    }
    // A filter holding a subquery, no LIMIT: the rows it keeps are copied
    // once, before anything is probed.
    {
        let ids: Vec<i64> = (1..30).filter(|p| category(*p) > 2 && p % 4 != 0).collect();
        let sql = q(
            ", c.pos",
            &inner,
            &format!("WHERE c.pos < 8 AND EXISTS (SELECT 1 FROM {images} x WHERE x.product_id = {A}.id) AND {A}.id < 30 ORDER BY {A}.id"),
        );
        take_runs(products, A);
        let got = pg_rows(&db, &mut s, &sql).await;
        let want: Vec<Vec<Option<String>>> = ids.iter().map(|p| [head(*p), vec![cell(pos(category(*p)))]].concat()).collect();
        assert_eq!(got, want, "{sql}");
        assert_eq!(take_limited(A), 1, "{sql}");
        assert_eq!(take_runs(products, A), ids.len(), "{sql}");
    }
    // Left as written, and answered the same: a value computed of the
    // joined table with no name of its own, and a column of it named bare.
    let ids: Vec<i64> = (101..=112).collect();
    for (list, value) in [(", c.pos + 1", 1i64), (", pos", 0)] {
        let sql = q(list, &inner, &format!("WHERE {A}.id > 100 ORDER BY {A}.id LIMIT 10"));
        take_runs(products, A);
        let got = pg_rows(&db, &mut s, &sql).await;
        let want: Vec<Vec<Option<String>>> =
            ids.iter().filter(|p| category(**p) != 0).take(10).map(|p| [head(*p), vec![cell(pos(category(*p)) + value)]].concat()).collect();
        assert_eq!(got, want, "{sql}");
        assert_eq!(take_limited(A), 0, "{sql}");
    }
}

/// [`a_limit_is_taken_before_the_subqueries_through_a_join`], the statement
/// and its cut as text: the copy's columns and the names they have in it,
/// the statement reading them of the copy, and what is left as written.
#[test]
fn the_rows_a_limit_keeps_are_the_join_s_to_decide() {
    use crate::core::rql::lateral::joined_cut_for_tests as cut;
    let tables: &[(&str, &[&str])] = &[("t", &["id", "x", "r", "wide"]), ("w", &["id", "y", "g", "z", "at", "__t7_at"])];
    let item = |g: &str| format!("LEFT JOIN LATERAL (SELECT max(u.v) AS __v FROM u WHERE u.k = a.id AND u.g = {g}) __cs0 ON true");
    let sql = format!(
        "SELECT a.x, b.y, b.z AS \"Z\", __rdb_t7_text(b.at, b.__t7_at) AS at, __cs0.__v AS n FROM t a JOIN w b ON b.id = a.r {} \
         WHERE b.z = 1 ORDER BY a.x DESC, b.id LIMIT 10",
        item("b.g")
    );
    assert_eq!(
        cut(&sql, "a", "t", 11, tables),
        Ok(Some((
            "SELECT \"a\".\"id\", \"a\".\"x\", \"b\".\"y\" AS \"rdbj0_y\", \"b\".\"z\" AS \"rdbj0_z\", \"b\".\"at\" AS \"rdbj0_at\", \
             CAST(\"b\".\"__t7_at\" AS smallint) AS \"rdbj0___t7_at\", \"b\".\"g\" AS \"rdbj0_g\", \"b\".\"id\" AS \"rdbj0_id\" \
             FROM t a JOIN w b ON b.id = a.r WHERE b.z = 1 ORDER BY a.x DESC, b.id LIMIT 10"
                .to_string(),
            format!(
                "SELECT a.x, a.rdbj0_y AS \"y\", a.rdbj0_z AS \"Z\", __rdb_t7_text(a.rdbj0_at, a.rdbj0___t7_at) AS at, __cs0.__v AS n FROM <copy> a {} \
                 ORDER BY a.x DESC, a.rdbj0_id",
                item("a.rdbj0_g")
            ),
        )))
    );
    // No more outer values than rows kept: as written.
    assert_eq!(cut(&sql, "a", "t", 10, tables), Ok(None));
    // Two joins, a left one; the second table unaliased.
    let sql = format!("SELECT a.x, b.y AS y, w2.id AS k, __cs0.__v FROM t AS a LEFT JOIN w AS b ON b.id = a.r INNER JOIN w2 ON w2.id = b.g {} LIMIT 3", item("1"));
    assert_eq!(
        cut(&sql, "a", "t", 4, &[tables[0], tables[1], ("w2", &["id"])]),
        Ok(Some((
            "SELECT \"a\".\"id\", \"a\".\"x\", \"b\".\"y\" AS \"rdbj0_y\", \"w2\".\"id\" AS \"rdbj1_id\" FROM t AS a LEFT JOIN w AS b ON b.id = a.r INNER JOIN w2 ON w2.id = b.g LIMIT 3"
                .to_string(),
            format!("SELECT a.x, a.rdbj0_y AS y, a.rdbj1_id AS k, __cs0.__v FROM <copy> a {}", item("1")),
        )))
    );
    // A read of the joined table that cannot move: the statement is left.
    for list in [
        // A value with no name of its own (its name may be its text).
        "a.x, b.y + 1",
        // A column of it named bare, a whole row, a star.
        "a.x, y",
        "a.x, to_json(b) AS j",
        "a.x, b.*",
        // A column that needs its quotes.
        "a.x, b.\"Mixed\" AS m",
        // A column it does not have.
        "a.x, b.missing AS m",
    ] {
        let sql = format!("SELECT {list}, __cs0.__v AS n FROM t a JOIN w b ON b.id = a.r {} ORDER BY a.x LIMIT 3", item("1"));
        assert_eq!(cut(&sql, "a", "t", 1000, tables), Err(()), "{sql}");
    }
    // Not cut at all: a join that is not an inner or left join to a table
    // on a plain condition, and an order that is not by qualified columns.
    for (join, order) in [
        ("RIGHT JOIN w b ON b.id = a.r", "a.x"),
        ("FULL JOIN w b ON b.id = a.r", "a.x"),
        ("CROSS JOIN w b", "a.x"),
        ("NATURAL JOIN w b", "a.x"),
        ("JOIN w b USING (id)", "a.x"),
        (", w b", "a.x"),
        ("JOIN (SELECT id, y FROM w) b ON b.id = a.r", "a.x"),
        ("JOIN w b ON b.id = (SELECT max(id) FROM w)", "a.x"),
        ("JOIN t a2 ON a2.id = a.r JOIN w a2 ON a2.id = a.r", "a.x"),
        ("JOIN w b ON b.id = a.r", "y"),
        ("JOIN w b ON b.id = a.r", "c.y"),
        ("JOIN w b ON b.id = a.r", "b.y + 1"),
    ] {
        let sql = format!("SELECT a.x, __cs0.__v AS n FROM t a {join} {} ORDER BY {order} LIMIT 3", item("1"));
        assert_eq!(cut(&sql, "a", "t", 1000, tables), Ok(None), "{sql}");
    }
}

/// A select-list subquery that is the first row of its rows for the outer
/// row (`… ORDER BY … LIMIT 1`, EF Core's `TOP(1)`) is asked once for every
/// outer row the statement keeps, not once a row (`lateral::batched_body`):
/// EF Core's related-items statement, ten products with a first price and a
/// first tag each, ran twenty statements for its two subqueries, half of
/// them joins. The answers are the ones each run gives: the first row by
/// the subquery's own order, NULL where it has no row; over a join in the
/// subquery; and a subquery this is not for, or whose rows are too many,
/// run a row at a time as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_row_subquery_is_asked_once_for_every_outer_row() {
    use crate::core::rql::lateral::test_hooks::take_batched;
    const A: &str = "obat";
    let db = db().await;
    let mut s = session(&db);
    let (customers, orders, kinds) = ("bat_customers", "bat_orders", "bat_kinds");
    fill(&db, &mut s, customers, orders, false).await;
    ok(&db, &mut s, &format!("CREATE TABLE {kinds} (id INT NOT NULL PRIMARY KEY, label TEXT)")).await;
    let values: Vec<String> = (0..50).map(|k| format!("({k}, 'k{k}')")).collect();
    ok(&db, &mut s, &format!("INSERT INTO {kinds} (id, label) VALUES {}", values.join(", "))).await;
    // A customer's orders, and the first by amount (largest first, then id).
    let of = |c: i64| -> Vec<i64> { (1..=ORDERS).filter(|o| owner(*o) == c).collect() };
    let first = |c: i64| -> Option<i64> { of(c).into_iter().min_by_key(|o| (std::cmp::Reverse(amount(*o)), *o)) };
    let cell = |v: i64| Some(v.to_string());
    let top = format!("(SELECT o.amount FROM {orders} o WHERE o.customer_id = {A}.id ORDER BY o.amount DESC, o.id LIMIT 1)");
    let top_id = format!("(SELECT o.id FROM {orders} o WHERE {A}.id = o.customer_id AND o.amount >= 0 ORDER BY o.amount DESC, o.id LIMIT 1)");
    // Over a join: the label of the kind (its amount) of its first order.
    let joined = format!(
        "(SELECT k.label FROM {orders} o INNER JOIN {kinds} k ON k.id = o.amount WHERE o.customer_id = {A}.id ORDER BY o.amount DESC, o.id LIMIT 1)"
    );
    // Customers 285..=295: the last five of them have no orders.
    let ids: Vec<i64> = (285..=295).collect();
    let rest = format!("FROM {customers} {A} WHERE {A}.id BETWEEN 285 AND 295 ORDER BY {A}.id");
    let sql = format!("SELECT {A}.id, {top} AS a, {top_id} AS o FROM {customers} {A} WHERE {A}.id BETWEEN 285 AND 295 ORDER BY {A}.id");
    take_batched(A);
    take_runs(customers, A);
    let got = pg_rows(&db, &mut s, &sql).await;
    let want: Vec<Vec<Option<String>>> = ids.iter().map(|c| vec![cell(*c), first(*c).map(|o| amount(o).to_string()), first(*c).map(|o| o.to_string())]).collect();
    assert!(want.iter().any(|row| row[1].is_none()) && want.iter().any(|row| row[1].is_some()));
    assert_eq!(got, want, "{sql}");
    assert_eq!(take_batched(A), 2, "{sql}");
    assert_eq!(native_rows(&db, &sql).await, want, "{sql}");
    assert_eq!(take_batched(A), 2, "{sql}");
    let sql = format!("SELECT {A}.id, {joined} AS l {rest}");
    let got = pg_rows(&db, &mut s, &sql).await;
    let want: Vec<Vec<Option<String>>> = ids.iter().map(|c| vec![cell(*c), first(*c).map(|o| format!("k{}", amount(o)))]).collect();
    assert_eq!(got, want, "{sql}");
    assert_eq!(take_batched(A), 1, "{sql}");
    // With a LIMIT on the statement: the rows it keeps are cut first, and
    // the subquery asked once for those.
    let sql = format!("SELECT {A}.id, {top} AS a FROM {customers} {A} WHERE {A}.id > 100 ORDER BY {A}.id LIMIT 7");
    let got = pg_rows(&db, &mut s, &sql).await;
    let want: Vec<Vec<Option<String>>> = (101..=107).map(|c| vec![cell(c), first(c).map(|o| amount(o).to_string())]).collect();
    assert_eq!(got, want, "{sql}");
    assert_eq!(take_batched(A), 1, "{sql}");

    // Not for it, and answered the same: an aggregate (one grouped query
    // instead, `lateral::grouped_body`); no LIMIT 1, the outer row read
    // twice, a comparison that is not equality (a row at a time).
    let all = expected();
    for (item, value, batched) in [
        (format!("(SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = {A}.id)"), Box::new(|c: i64| Some(all[&c].0.to_string())) as Box<dyn Fn(i64) -> Option<String>>, 1),
        (
            format!("(SELECT o.amount FROM {orders} o WHERE o.customer_id = {A}.id AND o.id > {A}.id ORDER BY o.amount DESC, o.id LIMIT 1)"),
            Box::new(|c: i64| of(c).into_iter().filter(|o| *o > c).min_by_key(|o| (std::cmp::Reverse(amount(*o)), *o)).map(|o| amount(o).to_string())),
            0,
        ),
    ] {
        let sql = format!("SELECT {A}.id, {item} AS v {rest}");
        let got = pg_rows(&db, &mut s, &sql).await;
        let want: Vec<Vec<Option<String>>> = ids.iter().map(|c| vec![cell(*c), value(*c)]).collect();
        assert_eq!(got, want, "{sql}");
        assert_eq!(take_batched(A), batched, "{sql}");
    }
    // More rows than the batch may return: two customers of a table with
    // 1,300 rows each. Run a row at a time, the same answer.
    let many = "bat_many";
    ok(&db, &mut s, &format!("CREATE TABLE {many} (id INT NOT NULL PRIMARY KEY, customer_id INT NOT NULL, amount INT NOT NULL)")).await;
    let values: Vec<String> = (1..=2600i64).map(|n| format!("({n}, {}, {})", 285 + n % 2, (n * 37) % 1000)).collect();
    ok(&db, &mut s, &format!("INSERT INTO {many} (id, customer_id, amount) VALUES {}", values.join(", "))).await;
    let sql = format!(
        "SELECT {A}.id, (SELECT m.amount FROM {many} m WHERE m.customer_id = {A}.id ORDER BY m.amount DESC, m.id LIMIT 1) AS a \
         FROM {customers} {A} WHERE {A}.id IN (285, 286) ORDER BY {A}.id"
    );
    let best = |c: i64| (1..=2600i64).filter(|n| 285 + n % 2 == c).map(|n| (n * 37) % 1000).max().unwrap();
    assert_eq!(pg_rows(&db, &mut s, &sql).await, vec![vec![cell(285), cell(best(285))], vec![cell(286), cell(best(286))]], "{sql}");
    assert_eq!(take_batched(A), 0, "{sql}");
}

/// [`a_first_row_subquery_is_asked_once_for_every_outer_row`], the item and
/// its one query as text, and the items left as they are.
#[test]
fn a_first_row_item_is_one_query_for_every_outer_value() {
    use crate::core::rql::lateral::batched_body_for_tests as batched;
    let values = vec!["'a'".to_string(), "'b'".to_string()];
    assert_eq!(
        batched("SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id AND p.kind = 1 AND (p.c = 'x' OR p.c IS NULL) ORDER BY CASE WHEN p.c IS NULL THEN 1 ELSE 0 END DESC LIMIT 1", "d", "id", &values, 1024).as_deref(),
        Some(
            "SELECT p.price AS __v, p.product_id::text AS __lat_bk FROM prices p WHERE p.product_id IN ('a', 'b') AND p.kind = 1 AND (p.c = 'x' OR p.c IS NULL) \
             ORDER BY CASE WHEN p.c IS NULL THEN 1 ELSE 0 END DESC LIMIT 1025"
        )
    );
    // Over a join, the equality the other way round, no ORDER BY.
    assert_eq!(
        batched("SELECT t.content AS __v FROM pt AS x INNER JOIN tags t ON x.tag_id = t.id WHERE x.product_id = d.id LIMIT 1", "d", "id", &values, 9).as_deref(),
        Some("SELECT t.content AS __v, x.product_id::text AS __lat_bk FROM pt AS x INNER JOIN tags t ON x.tag_id = t.id WHERE x.product_id IN ('a', 'b') LIMIT 10")
    );
    for left in [
        // Not the first row of its rows.
        "SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id ORDER BY p.rank",
        "SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id ORDER BY p.rank LIMIT 2",
        "SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id ORDER BY p.rank LIMIT 1 OFFSET 1",
        "SELECT max(p.price) AS __v FROM prices p WHERE d.id = p.product_id LIMIT 1",
        "SELECT count(*) AS __v FROM prices p WHERE d.id = p.product_id",
        "SELECT DISTINCT p.price AS __v FROM prices p WHERE d.id = p.product_id LIMIT 1",
        "SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id GROUP BY p.price LIMIT 1",
        // The outer row read twice, in an OR, by another comparison, by
        // another column, against a value that is not a column, in the list.
        "SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id AND p.rank > d.id LIMIT 1",
        "SELECT p.price AS __v FROM prices p WHERE (d.id = p.product_id OR p.all = 1) LIMIT 1",
        "SELECT p.price AS __v FROM prices p WHERE d.id <= p.product_id LIMIT 1",
        "SELECT p.price AS __v FROM prices p WHERE d.other = p.product_id LIMIT 1",
        "SELECT p.price AS __v FROM prices p WHERE d.id = p.product_id + 1 LIMIT 1",
        "SELECT p.price + d.id AS __v FROM prices p WHERE p.kind = 1 LIMIT 1",
        // The item's side a derived table's column, or no table's.
        "SELECT p.price AS __v FROM (SELECT * FROM prices) p WHERE d.id = p.product_id LIMIT 1",
        "SELECT p.price AS __v FROM prices p WHERE d.id = q.product_id LIMIT 1",
    ] {
        assert_eq!(batched(left, "d", "id", &values, 1024), None, "{left}");
    }
}

/// The copy of the outer item made to carry an item's join key holds the
/// columns the statement names, not every column: EF Core's related-items
/// query read four columns of a table of 59, and typing and filling a copy
/// of all of them, once an item, was a third of its time. The answers are
/// the same, pruned or not.
#[tokio::test(flavor = "multi_thread")]
async fn the_outer_copy_holds_the_columns_the_statement_names() {
    use crate::core::rql::lateral::test_hooks::take_pruned_copies;
    const ALIAS_PRN: &str = "oprn";
    let db = db().await;
    let mut s = session(&db);
    let (wide, orders) = ("prn_wide", "prn_orders");
    ok(&db, &mut s, &format!("CREATE TABLE {wide} (id INT NOT NULL PRIMARY KEY, name TEXT COLLATE rdb_ci, qty INT, note TEXT, price NUMERIC(10,2), seen TIMESTAMP, flag BOOLEAN)"))
        .await;
    ok(&db, &mut s, &format!("CREATE TABLE {orders} (id INT NOT NULL PRIMARY KEY, customer_id INT NOT NULL, amount INT)")).await;
    let values: Vec<String> = (1..=40).map(|c| format!("({c}, 'Name{c}', {}, 'b{c}', {c}.25, '2026-01-01 00:00:00', {})", c * 2, c % 2 == 0)).collect();
    ok(&db, &mut s, &format!("INSERT INTO {wide} (id, name, qty, note, price, seen, flag) VALUES {}", values.join(", "))).await;
    let values: Vec<String> = (1..=120).map(|o| format!("({o}, {}, {})", o % 30 + 1, o % 7)).collect();
    ok(&db, &mut s, &format!("INSERT INTO {orders} (id, customer_id, amount) VALUES {}", values.join(", "))).await;
    let count = |c: i64| (1..=120).filter(|o| o % 30 + 1 == c).count() as i64;
    let sum = |c: i64| -> Option<i64> {
        let amounts: Vec<i64> = (1..=120).filter(|o| o % 30 + 1 == c).map(|o| o % 7).collect();
        (!amounts.is_empty()).then(|| amounts.iter().sum())
    };
    let items = format!(
        "(SELECT COUNT(*) FROM {orders} o WHERE o.customer_id = {ALIAS_PRN}.id) AS n, \
         (SELECT SUM(o.amount) FROM {orders} o WHERE o.customer_id = {ALIAS_PRN}.id) AS total"
    );
    let cell = |v: i64| Some(v.to_string());
    // Two columns named of seven: the first item's copy is made of those
    // (and its key), and the second item's is a copy of that one, with
    // nothing more to leave out.
    let sql = format!("SELECT {ALIAS_PRN}.id, {ALIAS_PRN}.price, {items} FROM {wide} {ALIAS_PRN} WHERE {ALIAS_PRN}.id IN (5, 29, 35) ORDER BY {ALIAS_PRN}.id");
    take_pruned_copies(ALIAS_PRN);
    let got = pg_rows(&db, &mut s, &sql).await;
    assert_eq!(take_pruned_copies(ALIAS_PRN), 1, "{sql}");
    let want: Vec<Vec<Option<String>>> =
        [5i64, 29, 35].iter().map(|c| vec![cell(*c), Some(format!("{c}.25")), cell(count(*c)), sum(*c).map(|v| v.to_string())]).collect();
    assert_eq!(got, want, "{sql}");
    assert_eq!(native_rows(&db, &sql).await, want, "{sql}");
    take_pruned_copies(ALIAS_PRN);
    // A column read only by the WHERE and the ORDER BY is kept for them,
    // with its collation: 'NAME5' finds 'Name5', and the names sort.
    let sql = format!(
        "SELECT {ALIAS_PRN}.id, {items} FROM {wide} {ALIAS_PRN} WHERE {ALIAS_PRN}.name IN ('NAME5', 'name29', 'Name36') ORDER BY {ALIAS_PRN}.name DESC"
    );
    let got = pg_rows(&db, &mut s, &sql).await;
    assert_eq!(take_pruned_copies(ALIAS_PRN), 1, "{sql}");
    let want: Vec<Vec<Option<String>>> = [5i64, 36, 29].iter().map(|c| vec![cell(*c), cell(count(*c)), sum(*c).map(|v| v.to_string())]).collect();
    assert_eq!(got, want, "{sql}");
    // Every column named: nothing to leave out.
    let sql = format!(
        "SELECT {ALIAS_PRN}.id, {ALIAS_PRN}.name, {ALIAS_PRN}.qty, {ALIAS_PRN}.note, {ALIAS_PRN}.price, {ALIAS_PRN}.seen, {ALIAS_PRN}.flag, {items} FROM {wide} {ALIAS_PRN} \
         WHERE {ALIAS_PRN}.id IN (5, 29) ORDER BY {ALIAS_PRN}.id"
    );
    let got = pg_rows(&db, &mut s, &sql).await;
    assert_eq!(take_pruned_copies(ALIAS_PRN), 0, "{sql}");
    assert_eq!(got.len(), 2);
    assert_eq!(got[1][..5], [cell(29), Some("Name29".to_string()), cell(58), Some("b29".to_string()), Some("29.25".to_string())], "{sql}");
    assert_eq!(got[1][7..], [cell(count(29)), sum(29).map(|v| v.to_string())], "{sql}");
}

/// [`the_outer_copy_holds_the_columns_the_statement_names`], as text: what
/// a copy keeps, and the statements whose copy is left whole because they
/// could read a column without naming it.
#[test]
fn a_copy_is_pruned_to_the_columns_named() {
    use crate::core::rql::lateral::pruned_copy_for_tests as pruned;
    let copy = "SELECT \"id\", \"name\", \"note\", \"at\", CAST(d.\"__t7_at\" AS smallint) AS \"__t7_at\", d.id::text AS __j0 FROM t d";
    let after = " LEFT JOIN k __cs0 ON __cs0.__lat_k1 = d.__j0 LEFT JOIN LATERAL (SELECT count(*) AS __v FROM u WHERE u.k = d.id) __cs1 ON true WHERE d.id > 3";
    // The key stays whatever names it; `note` and the time column go.
    assert_eq!(
        pruned(copy, "d", "SELECT d.id, d.Name * 2, __cs0.__v FROM ", after).as_deref(),
        Some("SELECT \"id\", \"name\", d.id::text AS __j0 FROM t d")
    );
    // A time column named keeps its hidden digit only when that is named.
    assert_eq!(
        pruned(copy, "d", "SELECT \"d\".\"at\", __rdb_t7_text(d.at, d.__t7_at) FROM ", after).as_deref(),
        Some("SELECT \"id\", \"at\", CAST(d.\"__t7_at\" AS smallint) AS \"__t7_at\", d.id::text AS __j0 FROM t d")
    );
    // Every column named: as it is.
    assert_eq!(pruned(copy, "d", "SELECT d.id, d.name, d.note, d.at, d.__t7_at FROM ", after), None);
    for before in [
        // A star that could be the item's, the item whole, a NATURAL join.
        "SELECT d.*, __cs0.__v FROM ",
        "SELECT *, __cs0.__v FROM ",
        "SELECT DISTINCT * FROM ",
        "SELECT d.id, to_json(d) FROM ",
        "SELECT d.id, (SELECT x.* FROM x NATURAL JOIN y) FROM ",
        "SELECT d.id, (SELECT 1 FROM x d WHERE true) FROM ",
    ] {
        assert_eq!(pruned(copy, "d", before, after), None, "{before}");
    }
    // Another item's star, a string's and a multiplication are not the
    // item's.
    assert!(pruned(copy, "d", "SELECT d.id, x.*, 'a * b', d.id * 2 FROM ", after).is_some());
}


/// A correlated scalar subquery over a derived table is a `LATERAL` item
/// whose outer relation is that derived table. Described, the statement was
/// NoData (the plain resolver knows no derived table) and its rows were sent
/// anyway: psql over the extended protocol failed with "server sent data
/// without prior row description". Inside a LATERAL body, the same gap typed
/// an empty item's column text ("operator does not exist: integer >= text",
/// protocheck's nested generator).
#[tokio::test]
async fn a_correlated_subquery_over_a_derived_table_is_described() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE pdt1 (id INT NOT NULL PRIMARY KEY, a INT)").await;
    ok(&db, &mut s, "CREATE TABLE pdt2 (id INT NOT NULL PRIMARY KEY, t1id INT, v INT)").await;
    ok(&db, &mut s, "INSERT INTO pdt1 VALUES (1, 1), (2, 2)").await;
    ok(&db, &mut s, "INSERT INTO pdt2 VALUES (1, 1, 5), (2, 2, 6)").await;
    let derived = "(SELECT r4.k AS k, (SELECT COUNT(*) FROM pdt2 AS z5 WHERE z5.t1id = r4.k) AS v \
                   FROM (SELECT x6.id AS k FROM pdt1 AS x6 WHERE x6.id > 100) AS r4) AS p2";
    for (sql, want) in [
        (
            "SELECT r.k, (SELECT COUNT(*) FROM pdt2 z WHERE z.t1id = r.k) AS c FROM (SELECT x.id AS k FROM pdt1 x) r".to_string(),
            vec![("k", DbType::I32), ("c", DbType::I64)],
        ),
        (
            "SELECT d.c FROM (SELECT r.k, (SELECT COUNT(*) FROM pdt2 z WHERE z.t1id = r.k) AS c \
             FROM (SELECT x.id AS k FROM pdt1 x) r) d"
                .to_string(),
            vec![("c", DbType::I64)],
        ),
        (format!("SELECT MAX(p2.v) AS m FROM {derived} WHERE p2.k = CAST(NULL AS INTEGER)"), vec![("m", DbType::I64)]),
        // A set operation whose first branch groups over a derived table
        // and whose second holds a correlated subquery over one.
        (
            "SELECT r12.k AS k, COUNT(DISTINCT r12.a) AS v FROM (SELECT x13.id AS k, x13.a AS a FROM pdt1 AS x13) AS r12 \
             GROUP BY r12.k INTERSECT SELECT r14.k AS k, (SELECT MAX(z15.v) FROM pdt2 AS z15 WHERE z15.t1id = r14.k) AS v \
             FROM (SELECT x16.id AS k FROM pdt1 AS x16) AS r14"
                .to_string(),
            vec![("k", DbType::I32), ("v", DbType::I64)],
        ),
        (
            "SELECT u.v FROM (SELECT r12.k AS k, COUNT(DISTINCT r12.a) AS v FROM (SELECT x13.id AS k, x13.a AS a FROM pdt1 AS x13) \
             AS r12 GROUP BY r12.k UNION SELECT r14.k AS k, (SELECT MAX(z15.v) FROM pdt2 AS z15 WHERE z15.t1id = r14.k) AS v \
             FROM (SELECT x16.id AS k FROM pdt1 AS x16) AS r14) AS u"
                .to_string(),
            vec![("v", DbType::I64)],
        ),
    ] {
        let described = describe_query(&db, &sql).await.unwrap();
        let fields = described.unwrap_or_else(|| panic!("{sql}: described as NoData")).0;
        let got: Vec<(&str, DbType)> = fields.iter().map(|(n, t)| (n.as_str(), t.clone())).collect();
        assert_eq!(got, want, "{sql}");
    }
    // Run: the empty derived table's correlated MAX compares as a number.
    let sql = format!("SELECT x.id FROM pdt1 AS x WHERE x.id >= (SELECT MAX(p2.v) FROM {derived} WHERE p2.k = x.id)");
    assert_eq!(pg_rows(&db, &mut s, &sql).await, Vec::<Vec<Option<String>>>::new());
}

/// A number in a window is a constant, not a column: `MAX(5) OVER (…)` was
/// "Column '5' not found in schema" (SQLSTATE XX000) on every front end, and
/// `PARTITION BY 1` the same, where PostgreSQL answers 5 for each row and one
/// partition.
#[tokio::test(flavor = "multi_thread")]
async fn a_number_in_a_window_is_a_constant() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wc1 (id INT NOT NULL PRIMARY KEY, g INT)").await;
    ok(&db, &mut s, "INSERT INTO wc1 VALUES (1, 10), (2, 10), (3, 20)").await;
    let got = pg_rows(&db, &mut s, "SELECT x.id, MAX(5) OVER (PARTITION BY x.g) AS m FROM wc1 AS x ORDER BY x.id").await;
    let want: Vec<Vec<Option<String>>> =
        (1..=3).map(|id| vec![Some(id.to_string()), Some("5".to_string())]).collect();
    assert_eq!(got, want);
    let got = pg_rows(&db, &mut s, "SELECT id, rank() OVER (PARTITION BY 1 ORDER BY id DESC) AS r FROM wc1 ORDER BY id").await;
    let want: Vec<Vec<Option<String>>> =
        [(1, 3), (2, 2), (3, 1)].iter().map(|(id, r)| vec![Some(id.to_string()), Some(r.to_string())]).collect();
    assert_eq!(got, want);
}

/// A UNION in a derived table, one branch with a correlated subquery and
/// another with a number on the left of its comparison: the folded `WHERE`
/// ran on into the next branch, and turned round it put `> 9` at the end of
/// the statement ("syntax error at or near \">\"", protocheck).
#[tokio::test(flavor = "multi_thread")]
async fn a_where_ends_where_the_next_branch_begins() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ul1 (id INT NOT NULL PRIMARY KEY, a INT, b INT)").await;
    ok(&db, &mut s, "CREATE TABLE ul2 (id INT NOT NULL PRIMARY KEY, t1id INT, v INT)").await;
    ok(&db, &mut s, "INSERT INTO ul1 VALUES (1, 10, 1), (2, 3, 2)").await;
    ok(&db, &mut s, "INSERT INTO ul2 VALUES (1, 1, 5)").await;
    let sub = "(SELECT SUM(y8.v) FROM ul2 AS y8 WHERE y8.t1id = x7.id)";
    for (cmp, want) in [("9 < x6.a", vec![("1", "10"), ("1", "5"), ("2", "")]), ("9 = x6.a", vec![("1", "5"), ("2", "")])] {
        let sql = format!(
            "SELECT u.k, u.v FROM (SELECT x6.id AS k, x6.a AS v FROM ul1 AS x6 WHERE {cmp} \
             UNION ALL SELECT x7.id AS k, {sub} AS v FROM ul1 AS x7 WHERE 2 * x7.b > 0) AS u ORDER BY u.k, u.v DESC"
        );
        let got = pg_rows(&db, &mut s, &sql).await;
        let want: Vec<Vec<Option<String>>> = want
            .iter()
            .map(|(k, v)| vec![Some(k.to_string()), (!v.is_empty()).then(|| v.to_string())])
            .collect();
        assert_eq!(got, want, "{sql}");
    }
}

/// A CTE whose body holds a correlated scalar subquery is described with its
/// columns: it was NoData, a prepared statement then sent rows a client
/// could not read ("DataRow field count does not match"), and the MySQL
/// front end, which takes its column header from this description, sent
/// rows with no header and desynchronised the connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_cte_with_a_correlated_subquery_is_described() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE cd1 (id INT NOT NULL PRIMARY KEY, s TEXT)").await;
    ok(&db, &mut s, "CREATE TABLE cd2 (id INT NOT NULL PRIMARY KEY, t1id INT, v INT)").await;
    ok(&db, &mut s, "INSERT INTO cd1 VALUES (1, 'apple'), (2, 'kiwi')").await;
    ok(&db, &mut s, "INSERT INTO cd2 VALUES (1, 1, 5), (2, 1, -3)").await;
    let sql = "WITH d AS (SELECT (SELECT MIN(y1.v) FROM cd2 AS y1 WHERE y1.t1id = x.id AND y1.v <> 2) AS c0, \
               COALESCE(SUBSTRING(x.s, 3, 4), 'zz') AS c1, x.id AS c2 FROM cd1 AS x) \
               SELECT d.c0, d.c1, COUNT(*) AS n FROM d WHERE d.c0 < 9 GROUP BY d.c0, d.c1";
    let described = describe_query(&db, sql).await.unwrap();
    let fields = described.unwrap_or_else(|| panic!("{sql}: described as NoData")).0;
    let got: Vec<(&str, DbType)> = fields.iter().map(|(n, t)| (n.as_str(), t.clone())).collect();
    assert_eq!(got, vec![("c0", DbType::I32), ("c1", DbType::STRING), ("n", DbType::I64)]);
    let rows = pg_rows(&db, &mut s, sql).await;
    assert_eq!(rows, vec![vec![Some("-3".to_string()), Some("ple".to_string()), Some("1".to_string())]]);
}

/// A correlated scalar aggregate keyed on outer columns is one grouped query
/// (`lateral::grouped_body`), and the items it leaves as they are.
#[test]
fn an_aggregate_item_is_one_grouped_query() {
    use crate::core::rql::lateral::grouped_body_for_tests as grouped;
    let cols = |c: &[&str]| c.iter().map(|c| c.to_string()).collect::<Vec<_>>();
    assert_eq!(
        grouped("SELECT 0.2 * avg(l.q) AS __v FROM li l WHERE l.pk = p.pk AND l.d >= '1994-01-01'", "p", &cols(&["pk"])).as_deref(),
        Some("SELECT 0.2 * avg(l.q) AS __v, l.pk::text AS __lat_g1 FROM li l WHERE l.d >= '1994-01-01' GROUP BY l.pk")
    );
    // Bare names over one table, as TPC-H writes them.
    assert_eq!(
        grouped("SELECT 0.2 * avg(l_quantity) AS __v FROM lineitem WHERE l_partkey = part.p_partkey", "part", &cols(&["p_partkey"])).as_deref(),
        Some("SELECT 0.2 * avg(l_quantity) AS __v, lineitem.l_partkey::text AS __lat_g1 FROM lineitem GROUP BY lineitem.l_partkey")
    );
    // Two outer columns, either way round.
    assert_eq!(
        grouped("SELECT sum(l.q) AS __v FROM li l WHERE ps.pk = l.pk AND l.sk = ps.sk", "ps", &cols(&["pk", "sk"])).as_deref(),
        Some("SELECT sum(l.q) AS __v, l.pk::text AS __lat_g1, l.sk::text AS __lat_g2 FROM li l GROUP BY l.pk, l.sk")
    );
    for left in [
        // Not an aggregate, or not only one.
        "SELECT l.q AS __v FROM li l WHERE l.pk = p.pk",
        "SELECT max(l.q) AS __v FROM li l WHERE l.pk = p.pk GROUP BY l.d",
        "SELECT max(l.q) AS __v FROM li l WHERE l.pk = p.pk ORDER BY 1 LIMIT 1",
        "SELECT count(DISTINCT l.q) OVER () AS __v FROM li l WHERE l.pk = p.pk",
        // The outer item read elsewhere, by another comparison, in an OR,
        // in a nested query, or a column not asked for.
        "SELECT max(l.q) + p.pk AS __v FROM li l WHERE l.pk = p.pk",
        "SELECT max(l.q) AS __v FROM li l WHERE l.pk = p.pk AND l.q > p.pk",
        "SELECT max(l.q) AS __v FROM li l WHERE l.pk < p.pk",
        "SELECT max(l.q) AS __v FROM li l WHERE (l.pk = p.pk OR l.q = 1)",
        "SELECT max(l.q) AS __v FROM li l WHERE l.pk = p.other",
        "SELECT max(l.q) AS __v FROM li l WHERE l.pk = p.pk AND l.q IN (SELECT 1)",
        // A derived table's column.
        "SELECT max(l.q) AS __v FROM (SELECT * FROM li) l WHERE l.pk = p.pk",
    ] {
        assert_eq!(grouped(left, "p", &cols(&["pk"])), None, "{left}");
    }
}

/// The grouped query answers as a run a value gives: an outer value with no
/// rows (and a NULL one) gets the item over none, `count`'s 0 and `sum`'s
/// NULL, in a WHERE and in a select list (TPC-H Q17's shape).
#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_subquery_answers_every_outer_value_from_one_query() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE gq_o (id BIGINT PRIMARY KEY, k BIGINT)").await;
    ok(&db, &mut s, "CREATE TABLE gq_i (id BIGINT PRIMARY KEY, k BIGINT, q BIGINT)").await;
    ok(&db, &mut s, "INSERT INTO gq_o VALUES (1, 10), (2, 20), (3, 30), (4, NULL), (5, 10)").await;
    ok(&db, &mut s, "INSERT INTO gq_i VALUES (1, 10, 5), (2, 10, 7), (3, 20, 1), (4, NULL, 9)").await;
    let sql = "SELECT o.id, (SELECT count(*) FROM gq_i i WHERE i.k = o.k) AS c, (SELECT sum(i.q) FROM gq_i i WHERE i.k = o.k) AS s \
               FROM gq_o o ORDER BY o.id";
    let c = |v: &str| Some(v.to_string());
    assert_eq!(
        pg_rows(&db, &mut s, sql).await,
        vec![
            vec![c("1"), c("2"), c("12")],
            vec![c("2"), c("1"), c("1")],
            vec![c("3"), c("0"), None],
            vec![c("4"), c("0"), None],
            vec![c("5"), c("2"), c("12")],
        ]
    );
    let sql = "SELECT o.id FROM gq_o o WHERE 2 > (SELECT count(*) FROM gq_i i WHERE i.k = o.k) ORDER BY o.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("2")], vec![c("3")], vec![c("4")]]);
    let sql = "SELECT o.id FROM gq_o o WHERE 6 < (SELECT 0.5 * sum(i.q) FROM gq_i i WHERE i.k = o.k) ORDER BY o.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, Vec::<Vec<Option<String>>>::new());
    let sql = "SELECT o.id FROM gq_o o WHERE 5 < (SELECT 0.5 * sum(i.q) FROM gq_i i WHERE i.k = o.k) ORDER BY o.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("1")], vec![c("5")]]);
}

/// TPC-H Q21's `EXISTS` keyed by `=` with one `<>`, as the least and
/// greatest of the column per key (`executor::exists_other_than`).
#[test]
fn an_exists_for_a_differing_row_is_its_least_and_greatest() {
    use crate::core::rql::executor::exists_other_than_for_tests as other;
    let outer = vec!["l1".to_string()];
    assert_eq!(
        other("SELECT * FROM li l2 WHERE l2.k = l1.k AND l2.s <> l1.s", &outer, false).as_deref(),
        Some(
            "(((SELECT min(l2.s) FROM li l2 WHERE l2.k = l1.k) <> l1.s OR (SELECT max(l2.s) FROM li l2 WHERE l2.k = l1.k) <> l1.s) \
             AND (SELECT min(l2.s) FROM li l2 WHERE l2.k = l1.k) IS NOT NULL AND l1.s IS NOT NULL)"
        )
    );
    let min = "(SELECT min(l3.s) FROM li l3 WHERE l3.k = l1.k AND l3.a > l3.b)";
    let max = "(SELECT max(l3.s) FROM li l3 WHERE l3.k = l1.k AND l3.a > l3.b)";
    assert_eq!(
        other("SELECT * FROM li l3 WHERE l3.k = l1.k AND l1.s != l3.s AND l3.a > l3.b", &outer, true),
        Some(format!("(({min} = l1.s AND {max} = l1.s) OR {min} IS NULL OR l1.s IS NULL)"))
    );
    for left in [
        // No key, two differences, another comparison with the outer row, an
        // OR, a nested query, a difference between two inner columns.
        "SELECT * FROM li l2 WHERE l2.s <> l1.s",
        "SELECT * FROM li l2 WHERE l2.k = l1.k AND l2.s <> l1.s AND l2.t <> l1.t",
        "SELECT * FROM li l2 WHERE l2.k = l1.k AND l2.s <> l1.s AND l2.t > l1.t",
        "SELECT * FROM li l2 WHERE l2.k = l1.k AND (l2.s <> l1.s OR l2.t = 1)",
        "SELECT * FROM li l2 WHERE l2.k = l1.k AND l2.s <> l1.s AND l2.t IN (SELECT 1)",
        "SELECT * FROM li l2 WHERE l2.k = l1.k AND l2.s <> l2.t",
        "SELECT * FROM li l2 WHERE l2.k = l1.k AND l2.s <> l1.s ORDER BY l2.s",
    ] {
        assert_eq!(other(left, &outer, false), None, "{left}");
    }
}

/// The least-and-greatest form answers as the `EXISTS` did, NULLs too.
#[tokio::test(flavor = "multi_thread")]
async fn an_exists_for_a_differing_row_answers_as_written() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE xo_l (id BIGINT PRIMARY KEY, k BIGINT, s BIGINT, late BIGINT)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO xo_l VALUES (1, 1, 10, 1), (2, 1, 20, 0), (3, 2, 30, 1), (4, 2, 30, 1), (5, 3, NULL, 1), (6, 3, 40, 1), \
         (7, 4, 50, 1), (8, NULL, 60, 1), (9, 5, 70, 1), (10, 5, 71, 0)",
    )
    .await;
    let c = |v: &str| Some(v.to_string());
    // A row of the same order from another supplier, any.
    let sql = "SELECT a.id FROM xo_l a WHERE EXISTS (SELECT * FROM xo_l b WHERE b.k = a.k AND b.s <> a.s) ORDER BY a.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("1")], vec![c("2")], vec![c("9")], vec![c("10")]]);
    // None from another supplier that is late.
    let sql = "SELECT a.id FROM xo_l a WHERE NOT EXISTS (SELECT * FROM xo_l b WHERE b.k = a.k AND b.s <> a.s AND b.late = 1) ORDER BY a.id";
    assert_eq!(
        pg_rows(&db, &mut s, sql).await,
        vec![vec![c("1")], vec![c("3")], vec![c("4")], vec![c("5")], vec![c("6")], vec![c("7")], vec![c("8")], vec![c("9")]]
    );
    // Under a NOT of its own: two-valued, so the complement.
    let sql = "SELECT a.id FROM xo_l a WHERE NOT (EXISTS (SELECT * FROM xo_l b WHERE b.k = a.k AND b.s <> a.s)) ORDER BY a.id";
    assert_eq!(
        pg_rows(&db, &mut s, sql).await,
        vec![vec![c("3")], vec![c("4")], vec![c("5")], vec![c("6")], vec![c("7")], vec![c("8")]]
    );
}

/// TPC-H Q21's shape: an `EXISTS` for another supplier and a `NOT EXISTS`
/// for another late one, read in one pass (`correlated::narrower`), answer
/// as the two did; a line whose lateness is NULL is not late for either.
#[tokio::test(flavor = "multi_thread")]
async fn an_exists_and_a_narrower_not_exists_answer_as_written() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE xo_m (id BIGINT PRIMARY KEY, k BIGINT, s BIGINT, late BIGINT)").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO xo_m VALUES (1, 1, 10, 1), (2, 1, 20, 0), (3, 2, 30, 1), (4, 2, 30, 1), (5, 3, NULL, 1), (6, 3, 40, 1), \
         (7, 4, 50, 1), (8, NULL, 60, 1), (9, 5, 70, 1), (10, 5, 71, 0), (11, 6, 80, 1), (12, 6, 81, NULL)",
    )
    .await;
    let c = |v: &str| Some(v.to_string());
    let sql = "SELECT l1.id FROM xo_m l1 WHERE EXISTS (SELECT * FROM xo_m l2 WHERE l2.k = l1.k AND l2.s <> l1.s) \
               AND NOT EXISTS (SELECT * FROM xo_m l3 WHERE l3.k = l1.k AND l3.s <> l1.s AND l3.late = 1) ORDER BY l1.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("1")], vec![c("9")], vec![c("11")]]);
    // Counted per key with the further condition.
    let sql = "SELECT l1.id, (SELECT count(*) FROM xo_m l2 WHERE l2.k = l1.k), \
               (SELECT count(*) FROM xo_m l3 WHERE l3.k = l1.k AND l3.late = 1) FROM xo_m l1 WHERE l1.k = 6 ORDER BY l1.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("11"), c("2"), c("1")], vec![c("12"), c("2"), c("1")]]);
}

/// Past 4,096 outer values a correlated aggregate that is NULL over no rows
/// (`lateral::nulls_over_no_rows`) asks only that many and is joined as its
/// grouped query (`lateral::grouped_join`): a value with no group still
/// reads NULL, through the LEFT join. `count`, 0 over no rows, still asks
/// every value and gives each its 0.
#[tokio::test(flavor = "multi_thread")]
async fn many_outer_values_with_no_group_read_null_or_zero() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE xg_a (id BIGINT PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TABLE xg_b (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT)").await;
    ok(&db, &mut s, "INSERT INTO xg_a SELECT g FROM generate_series(1, 5000) g").await;
    ok(&db, &mut s, "INSERT INTO xg_b SELECT g, g, g * 10 FROM generate_series(2, 5000, 2) g").await;
    let c = |v: &str| Some(v.to_string());
    use crate::core::rql::lateral::test_hooks::take_grouped_joins;
    take_runs("xg_a", "a");
    take_grouped_joins("a");
    let rows = pg_rows(&db, &mut s, "SELECT a.id, (SELECT max(b.v) FROM xg_b b WHERE b.k = a.id) FROM xg_a a ORDER BY a.id").await;
    assert_eq!(rows.len(), 5000);
    assert_eq!(rows[0], vec![c("1"), None]);
    assert_eq!(rows[1], vec![c("2"), c("20")]);
    assert_eq!(rows[4999], vec![c("5000"), c("50000")]);
    assert_eq!(take_runs("xg_a", "a"), 4097, "asked only past the list");
    assert_eq!(take_grouped_joins("a"), 1);
    let rows = pg_rows(&db, &mut s, "SELECT a.id, (SELECT count(*) FROM xg_b b WHERE b.k = a.id) FROM xg_a a ORDER BY a.id").await;
    assert_eq!(rows.len(), 5000);
    assert_eq!(rows[0], vec![c("1"), c("0")]);
    assert_eq!(rows[1], vec![c("2"), c("1")]);
    assert_eq!(take_runs("xg_a", "a"), 5000, "count asks every value");
    assert_eq!(take_grouped_joins("a"), 0);
    let sql = "SELECT count(*) FROM xg_a a WHERE (SELECT max(b.v) FROM xg_b b WHERE b.k = a.id) IS NULL \
               AND (SELECT min(b.v) FROM xg_b b WHERE b.k = a.id AND b.v > 100) IS NULL";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("2500")]]);
    // A NULL outer value matches no group: NULL, as over no rows.
    ok(&db, &mut s, "CREATE TABLE xg_c (id BIGINT PRIMARY KEY, k BIGINT)").await;
    ok(&db, &mut s, "INSERT INTO xg_c SELECT g, CASE WHEN g = 8 THEN NULL ELSE g END FROM generate_series(1, 5000) g").await;
    let sql = "SELECT c.id, (SELECT max(b.v) FROM xg_b b WHERE b.k = c.k) FROM xg_c c WHERE c.id IN (6, 7, 8) ORDER BY c.id";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("6"), c("60")], vec![c("7"), None], vec![c("8"), None]]);
    let sql = "SELECT count(*), count(m) FROM (SELECT c.id, (SELECT max(b.v) FROM xg_b b WHERE b.k = c.k) AS m FROM xg_c c) x";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![c("5000"), c("2499")]]);
}

/// TPC-H Q4's shape: an `EXISTS` (and the `IN` it becomes) over a large
/// table is read only for the keys of the outer rows the rest of the
/// `WHERE` keeps (`executor::outer_first_rows`), and answers as written. A
/// `NOT IN`, where an inner NULL decides, is read whole.
#[tokio::test(flavor = "multi_thread")]
async fn an_in_over_a_large_table_reads_only_the_outer_keys() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE xf_o (ok BIGINT PRIMARY KEY, d BIGINT)").await;
    ok(&db, &mut s, "CREATE TABLE xf_i (id BIGINT PRIMARY KEY, ok BIGINT, late BIGINT)").await;
    ok(&db, &mut s, "INSERT INTO xf_o SELECT g, g % 50 FROM generate_series(1, 3000) g").await;
    ok(
        &db,
        &mut s,
        "INSERT INTO xf_i SELECT g, CASE WHEN g % 97 = 0 THEN NULL ELSE g / 4 END, (g * 7) % 3 FROM generate_series(1, 12000) g",
    )
    .await;
    let items: Vec<(Option<i64>, i64)> =
        (1..=12000i64).map(|g| (if g % 97 == 0 { None } else { Some(g / 4) }, (g * 7) % 3)).collect();
    let late: std::collections::HashSet<i64> = items.iter().filter(|(_, l)| *l == 1).filter_map(|(k, _)| *k).collect();
    let mut want: Vec<Vec<Option<String>>> = Vec::new();
    for d in 10..20i64 {
        let n = (1..=3000i64).filter(|o| o % 50 == d && late.contains(o)).count();
        if n > 0 {
            want.push(vec![Some(d.to_string()), Some(n.to_string())]);
        }
    }
    let before = crate::core::rql::executor::semi_joins_first();
    let sql = "SELECT d, count(*) FROM xf_o o WHERE d >= 10 AND d < 20 \
               AND EXISTS (SELECT * FROM xf_i i WHERE i.ok = o.ok AND i.late = 1) GROUP BY d ORDER BY d";
    assert_eq!(pg_rows(&db, &mut s, sql).await, want);
    let sql = "SELECT d, count(*) FROM xf_o o WHERE o.ok IN (SELECT i.ok FROM xf_i i WHERE i.late = 1) \
               AND d >= 10 AND d < 20 GROUP BY d ORDER BY d";
    assert_eq!(pg_rows(&db, &mut s, sql).await, want);
    assert!(crate::core::rql::executor::semi_joins_first() >= before + 2);
    // An inner NULL makes `NOT IN` unknown for every row: none kept.
    let sql = "SELECT count(*) FROM xf_o o WHERE d = 3 AND o.ok NOT IN (SELECT i.ok FROM xf_i i)";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![vec![Some("0".to_string())]]);
}

/// TPC-H Q2's shape: the outer table named without an alias. Its copy (made
/// to carry the join key) holds only the rows the statement's filter keeps
/// (`lateral::copies_only` read `FROM part` as no plain copy, and copied
/// every part).
#[tokio::test(flavor = "multi_thread")]
async fn an_unaliased_outer_table_is_copied_narrowed() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE xq_p (p_key BIGINT PRIMARY KEY, p_size BIGINT, p_name TEXT)").await;
    ok(&db, &mut s, "CREATE TABLE xq_ps (ps_part BIGINT, ps_supp BIGINT, ps_cost BIGINT)").await;
    ok(&db, &mut s, "INSERT INTO xq_p SELECT g, g % 7, 'p' || g FROM generate_series(1, 300) g").await;
    ok(&db, &mut s, "INSERT INTO xq_ps SELECT g / 3, g % 3, (g * 37) % 11 FROM generate_series(3, 902) g").await;
    let ps: Vec<(i64, i64, i64)> = (3..=902i64).map(|g| (g / 3, g % 3, (g * 37) % 11)).collect();
    let mut expected: Vec<(i64, i64)> = Vec::new();
    for p in (1..=300i64).filter(|p| p % 7 == 3) {
        let min = ps.iter().filter(|r| r.0 == p).map(|r| r.2).min();
        for r in ps.iter().filter(|r| r.0 == p && Some(r.2) == min) {
            expected.push((p, r.1));
        }
    }
    expected.sort();
    let want: Vec<Vec<Option<String>>> =
        expected.iter().map(|(p, s)| vec![Some(p.to_string()), Some(s.to_string())]).collect();
    use crate::core::rql::lateral::test_hooks::take_narrowed_copies;
    take_narrowed_copies("xq_p");
    let sql = "SELECT p_key, ps_supp FROM xq_p, xq_ps WHERE p_key = ps_part AND p_size = 3 \
               AND ps_cost = (SELECT min(ps_cost) FROM xq_ps WHERE p_key = ps_part) ORDER BY p_key, ps_supp";
    assert_eq!(pg_rows(&db, &mut s, sql).await, want);
    assert_eq!(take_narrowed_copies("xq_p"), 1);
}

/// TPC-H Q21's shape with the outer table second and bare names: past
/// 4,096 keys the grouped query keeps only the keys of the rows the
/// statement's other conditions keep (`lateral::joined_outer_keys`), and
/// answers as every group did. A conjunct the key query cannot take (a
/// volatile call) is left to the statement.
#[tokio::test(flavor = "multi_thread")]
async fn a_grouped_join_reads_only_the_keys_the_statement_keeps() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE xn_s (sid BIGINT PRIMARY KEY, nat BIGINT)").await;
    ok(&db, &mut s, "CREATE TABLE xn_l (id BIGINT PRIMARY KEY, k BIGINT, sk BIGINT, late BIGINT)").await;
    ok(&db, &mut s, "INSERT INTO xn_s SELECT g, g % 5 FROM generate_series(0, 99) g").await;
    ok(&db, &mut s, "INSERT INTO xn_l SELECT g, g / 3, (g * 7) % 100, g % 2 FROM generate_series(1, 20000) g").await;
    // The answer, counted by hand.
    let rows: Vec<(i64, i64, i64)> = (1..=20000i64).map(|g| (g / 3, (g * 7) % 100, g % 2)).collect();
    let expected = rows
        .iter()
        .filter(|(k, sk, late)| {
            *late == 1
                && sk % 5 == 2
                && rows.iter().any(|(k2, s2, _)| k2 == k && s2 != sk)
                && !rows.iter().any(|(k3, s3, l3)| k3 == k && s3 != sk && *l3 == 1)
        })
        .count();
    assert!(expected > 0);
    use crate::core::rql::lateral::test_hooks::take_narrowed_groups;
    take_narrowed_groups("l1");
    let c = |v: String| vec![Some(v)];
    let sql = "SELECT count(*) FROM xn_s, xn_l l1 WHERE sid = l1.sk AND l1.late = 1 \
               AND EXISTS (SELECT * FROM xn_l l2 WHERE l2.k = l1.k AND l2.sk <> l1.sk) \
               AND NOT EXISTS (SELECT * FROM xn_l l3 WHERE l3.k = l1.k AND l3.sk <> l1.sk AND l3.late = 1) AND nat = 2";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![c(expected.to_string())]);
    assert_eq!(take_narrowed_groups("l1"), 1);
    let sql = "SELECT count(*) FROM xn_s, xn_l l1 WHERE sid = l1.sk AND l1.late = 1 AND random() < 2 \
               AND EXISTS (SELECT * FROM xn_l l2 WHERE l2.k = l1.k AND l2.sk <> l1.sk) \
               AND NOT EXISTS (SELECT * FROM xn_l l3 WHERE l3.k = l1.k AND l3.sk <> l1.sk AND l3.late = 1) AND nat = 2";
    assert_eq!(pg_rows(&db, &mut s, sql).await, vec![c(expected.to_string())]);
    take_narrowed_groups("l1");
}

#[test]
fn which_items_are_null_over_no_rows() {
    use crate::core::rql::lateral::nulls_over_no_rows_for_tests as nulls;
    assert!(nulls("SELECT max(b.v) FROM b WHERE b.k = a.id"));
    assert!(nulls("SELECT min(l2.s) AS __v, max(CASE WHEN l2.r > l2.c THEN l2.s END) AS __v2 FROM l l2 WHERE l2.k = l1.k"));
    assert!(nulls("SELECT sum(b.v) AS s, avg(b.v) FROM b WHERE b.k = a.id"));
    assert!(nulls("SELECT 0.5 * sum(l_quantity) FROM lineitem WHERE l_partkey = ps.ps_partkey"));
    assert!(nulls("SELECT max(b.v) + 1 FROM b WHERE b.k = a.id"));
    assert!(nulls("SELECT (max(b.v) - min(b.v)) / 2 AS spread FROM b WHERE b.k = a.id"));
    for body in [
        "SELECT count(*) FROM b WHERE b.k = a.id",
        "SELECT max(b.v), count(b.v) FROM b WHERE b.k = a.id",
        "SELECT coalesce(max(b.v), 0) FROM b WHERE b.k = a.id",
        "SELECT max(b.v) FILTER (WHERE b.v > 1) FROM b WHERE b.k = a.id",
        "SELECT 1 FROM b WHERE b.k = a.id",
        "SELECT 2 FROM b WHERE b.k = a.id",
        "SELECT max(b.v) + b.w FROM b WHERE b.k = a.id",
        "SELECT max(b.v)::numeric FROM b WHERE b.k = a.id",
        "SELECT max(b.v) OVER () FROM b WHERE b.k = a.id",
        "SELECT max(b.v) || 'x' FROM b WHERE b.k = a.id",
        "SELECT max FROM b WHERE b.k = a.id",
    ] {
        assert!(!nulls(body), "{body}");
    }
}

/// `ne_a`: the compared column is NULL in row 2.
async fn fill_nullable(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE ne_a (id INT PRIMARY KEY, f BOOLEAN, a INT)").await;
    ok(db, s, "INSERT INTO ne_a VALUES (1, true, 1), (2, NULL, NULL), (3, false, 3)").await;
}

/// The first cell of each row, joined by a comma, NULL as `NULL`.
async fn first_cells(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    pg_rows(db, s, sql)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().flatten().unwrap_or_else(|| "NULL".to_string()))
        .collect::<Vec<_>>()
        .join(",")
}

/// `EXISTS` is true or false. Answered as an `IN`, or as equalities, it was
/// NULL where the outer column is NULL, so a `NOT` around it left the row
/// out and a select list showed NULL. Every answer here is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread")]
async fn an_exists_over_a_null_outer_column_is_false() {
    let db = db().await;
    let mut s = session(&db);
    fill_nullable(&db, &mut s).await;
    const ONE: &str = "EXISTS (SELECT 1 FROM ne_a y WHERE y.a = x.a)";
    const TWO: &str = "EXISTS (SELECT 1 FROM ne_a y WHERE y.a = x.a AND y.id = x.id)";
    const NONE: &str = "EXISTS (SELECT 1 FROM ne_a y WHERE y.a = x.a AND y.id > 100)";
    const NONE_OF_TWO: &str = "EXISTS (SELECT 1 FROM ne_a y WHERE y.a = x.a AND y.id = x.id AND y.id > 100)";
    for e in [ONE, TWO] {
        for (condition, want) in [
            (format!("{e}"), "1,3"),
            (format!("NOT {e}"), "2"),
            (format!("NOT ({e})"), "2"),
            (format!("NOT ({e} AND id > 0)"), "2"),
            (format!("NOT (id > 5 OR {e})"), "2"),
            (format!("({e}) IS NOT UNKNOWN"), "1,2,3"),
            (format!("({e}) IS UNKNOWN"), ""),
            (format!("({e}) IS NOT TRUE"), "2"),
            (format!("{e} = false"), "2"),
            (format!("coalesce({e}, true)"), "1,3"),
            (format!("CASE WHEN {e} THEN false ELSE true END"), "2"),
            (format!("id = 2 OR {e}"), "1,2,3"),
        ] {
            let sql = format!("SELECT id FROM ne_a x WHERE {condition} ORDER BY id");
            assert_eq!(first_cells(&db, &mut s, &sql).await, want, "{sql}");
        }
        let sql = format!("SELECT {e} FROM ne_a x ORDER BY id");
        assert_eq!(first_cells(&db, &mut s, &sql).await, "t,f,t", "{sql}");
        let sql = format!("SELECT NOT ({e}) FROM ne_a x ORDER BY id");
        assert_eq!(first_cells(&db, &mut s, &sql).await, "f,t,f", "{sql}");
    }
    for e in [NONE, NONE_OF_TWO] {
        let sql = format!("SELECT {e} FROM ne_a x ORDER BY id");
        assert_eq!(first_cells(&db, &mut s, &sql).await, "f,f,f", "{sql}");
        let sql = format!("SELECT id FROM ne_a x WHERE NOT ({e}) ORDER BY id");
        assert_eq!(first_cells(&db, &mut s, &sql).await, "1,2,3", "{sql}");
        let sql = format!("SELECT id FROM ne_a x WHERE ({e}) = false ORDER BY id");
        assert_eq!(first_cells(&db, &mut s, &sql).await, "1,2,3", "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_under_a_negated_exists_reaches_the_rows_postgresql_does() {
    let db = db().await;
    let mut s = session(&db);
    fill_nullable(&db, &mut s).await;
    for e in ["EXISTS (SELECT 1 FROM ne_a y WHERE y.a = x.a)", "EXISTS (SELECT 1 FROM ne_a y WHERE y.a = x.a AND y.id = x.id)"] {
        let sql = format!("UPDATE ne_a x SET f = {e}");
        ok(&db, &mut s, &sql).await;
        assert_eq!(first_cells(&db, &mut s, "SELECT f FROM ne_a ORDER BY id").await, "t,f,t", "{sql}");
        for (condition, want) in [(format!("NOT ({e})"), "2"), (format!("({e}) IS UNKNOWN"), ""), (format!("NOT ({e} OR id = 2)"), "")] {
            let sql = format!("UPDATE ne_a x SET f = NULL WHERE {condition} RETURNING id");
            assert_eq!(first_cells(&db, &mut s, &sql).await, want, "{sql}");
            ok(&db, &mut s, "BEGIN").await;
            let sql = format!("DELETE FROM ne_a x WHERE {condition} RETURNING id");
            assert_eq!(first_cells(&db, &mut s, &sql).await, want, "{sql}");
            ok(&db, &mut s, "ROLLBACK").await;
        }
    }
}

/// A correlated `IN` is written as an `EXISTS`, and is NULL where the
/// `EXISTS` is false: for a NULL on its left and a subquery with rows. Its
/// NULL has to stay one wherever it is read, or a DELETE takes rows that
/// PostgreSQL keeps.
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_in_over_a_null_stays_null() {
    let db = db().await;
    let mut s = session(&db);
    fill_nullable(&db, &mut s).await;
    let same = "x.a IN (SELECT y.id FROM ne_a y WHERE y.id = x.id)";
    let later = "x.a IN (SELECT y.id FROM ne_a y WHERE y.id >= x.id)";
    for e in [same, later] {
        for (condition, want) in [
            (format!("NOT ({e})"), ""),
            (format!("({e}) IS NOT UNKNOWN"), "1,3"),
            (format!("({e}) IS UNKNOWN"), "2"),
            (format!("({e}) = false"), ""),
        ] {
            let sql = format!("SELECT id FROM ne_a x WHERE {condition} ORDER BY id");
            assert_eq!(first_cells(&db, &mut s, &sql).await, want, "{sql}");
        }
        ok(&db, &mut s, "BEGIN").await;
        let sql = format!("DELETE FROM ne_a x WHERE ({e}) IS NOT UNKNOWN");
        ok(&db, &mut s, &sql).await;
        assert_eq!(first_cells(&db, &mut s, "SELECT id FROM ne_a").await, "2", "{sql}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
}

/// A row that an outer join adds has a count of its own: the subquery's over
/// NULLs. The count was NULL there, so `NOT EXISTS` with a comparison other
/// than `=` lost the row (a customer without orders, from "the latest order
/// of each customer"). Every answer here is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_count_over_a_row_an_outer_join_adds() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE oj_c (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO oj_c VALUES (1), (2)").await;
    ok(&db, &mut s, "CREATE TABLE oj_o (id INT PRIMARY KEY, c INT, d INT)").await;
    let latest = "NOT EXISTS (SELECT 1 FROM oj_o z WHERE z.c = o.c AND z.d > o.d)";
    let count = "(SELECT count(*) FROM oj_o z WHERE z.d > o.d)";
    // No order, one (a single value to run the subquery for), and two.
    for (row, rows) in [
        ("", [vec!["1|N|0", "2|N|0"], vec!["1|N", "2|N"], vec![]]),
        ("(1, 1, 1)", [vec!["1|1|0", "2|N|0"], vec!["1|1", "2|N"], vec!["1|1"]]),
        ("(2, 1, 5)", [vec!["1|1|1", "1|2|0", "2|N|0"], vec!["1|2", "2|N"], vec!["1|2"]]),
    ] {
        if !row.is_empty() {
            ok(&db, &mut s, &format!("INSERT INTO oj_o VALUES {row}")).await;
        }
        let [counts, left, inner] = rows;
        for (sql, want) in [
            (format!("SELECT c.id, o.id, {count} FROM oj_c c LEFT JOIN oj_o o ON o.c = c.id ORDER BY c.id, o.id"), &counts),
            (format!("SELECT c.id, o.id FROM oj_c c LEFT JOIN oj_o o ON o.c = c.id WHERE {latest} ORDER BY c.id, o.id"), &left),
            (format!("SELECT c.id, o.id FROM oj_o o RIGHT JOIN oj_c c ON o.c = c.id WHERE {latest} ORDER BY c.id, o.id"), &left),
            (format!("SELECT c.id, o.id FROM oj_c c FULL JOIN oj_o o ON o.c = c.id WHERE {latest} ORDER BY c.id, o.id"), &left),
            (format!("SELECT c.id, o.id FROM oj_c c JOIN oj_o o ON o.c = c.id WHERE {latest} ORDER BY c.id, o.id"), &inner),
        ] {
            let got: Vec<String> = pg_rows(&db, &mut s, &sql)
                .await
                .into_iter()
                .map(|row| row.into_iter().map(|c| c.unwrap_or_else(|| "N".to_string())).collect::<Vec<_>>().join("|"))
                .collect();
            assert_eq!(&got, want, "{sql}");
        }
    }
    // Over NULLs a count need not be 0.
    let sql = "SELECT (SELECT count(*) FROM oj_o z WHERE z.d IS DISTINCT FROM o.d) FROM oj_c c LEFT JOIN oj_o o ON o.c = c.id ORDER BY c.id, o.id";
    assert_eq!(first_cells(&db, &mut s, sql).await, "1,1,2");
}
