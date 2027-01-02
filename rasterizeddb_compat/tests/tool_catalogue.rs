//! What a database management tool reads of the catalogues: the relations and
//! columns pgAdmin, Adminer, DbGate and DBeaver name, a sample schema's
//! triggers, types, constraints, indexes and functions, `regclass` of every
//! kind of relation, `COMMENT ON` every kind of object, and `SHOW` for names
//! with a space or a dot. The answers are PostgreSQL 16's, run over the same
//! schema.

use rasterizeddb_compat::TestServer;
use tokio_postgres::SimpleQueryMessage;

async fn try_rows(c: &tokio_postgres::Client, sql: &str) -> Result<Vec<String>, tokio_postgres::Error> {
    Ok(c.simple_query(sql)
        .await?
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect())
}

async fn rows(c: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    try_rows(c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"))
}

/// The SQLSTATE `sql` fails with.
async fn code(c: &tokio_postgres::Client, sql: &str) -> String {
    match try_rows(c, sql).await {
        Ok(rows) => panic!("{sql} ran: {rows:?}"),
        Err(e) => e.code().map(|c| c.code().to_string()).unwrap_or_else(|| panic!("{sql}: {e:?}")),
    }
}

async fn connect(server: &TestServer) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

const SAMPLE: &[&str] = &[
    "CREATE TYPE mood AS ENUM ('sad','ok','happy')",
    "CREATE DOMAIN email AS text CHECK (VALUE LIKE '%@%')",
    "CREATE SEQUENCE ticket_no START 100 INCREMENT 5",
    "CREATE TABLE customers (id serial PRIMARY KEY, name varchar(80) NOT NULL, mail email, state mood DEFAULT 'ok', \
     born date, balance numeric(12,2) DEFAULT 0, tags text[], extra jsonb, active boolean NOT NULL DEFAULT true)",
    "CREATE TABLE orders (id bigserial PRIMARY KEY, customer_id int NOT NULL REFERENCES customers(id) ON DELETE CASCADE, \
     no int DEFAULT nextval('ticket_no'), total numeric(10,2) CHECK (total >= 0), at timestamp DEFAULT now(), note text)",
    "CREATE TABLE \"Mixed Case\" (\"Key One\" int, \"Key Two\" int, \"Val\" text, PRIMARY KEY (\"Key One\",\"Key Two\"))",
    "CREATE UNIQUE INDEX customers_mail_u ON customers (mail)",
    "CREATE INDEX orders_cust_at ON orders (customer_id, at)",
    "CREATE VIEW big_orders AS SELECT o.id, c.name, o.total FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.total > 50",
    "CREATE MATERIALIZED VIEW totals AS SELECT customer_id, sum(total) AS s FROM orders GROUP BY customer_id",
    "CREATE FUNCTION add_vat(x numeric) RETURNS numeric LANGUAGE sql IMMUTABLE AS $$ SELECT x * 1.2 $$",
    "CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS \
     $$ BEGIN NEW.note := coalesce(NEW.note, 'new'); RETURN NEW; END $$",
    "CREATE TRIGGER orders_touch BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION touch()",
    "COMMENT ON TABLE customers IS 'People who buy'",
    "COMMENT ON COLUMN customers.name IS 'Full name'",
    "INSERT INTO customers (name, mail, state) VALUES ('Ann', 'ann@example.com', 'happy')",
    "INSERT INTO orders (customer_id, total) VALUES (1, 60)",
];

async fn sample(c: &tokio_postgres::Client) {
    for sql in SAMPLE {
        rows(c, sql).await;
    }
}

/// Catches: a relation or a column taken out of the catalogues, and one whose
/// rows do not fit its columns. Each used to fail one folder or tab of a tool
/// with 42P01 or 42703. The list is what pgAdmin, Adminer and DbGate name.
#[tokio::test(flavor = "multi_thread")]
async fn every_relation_and_column_the_tools_read_describes_and_runs() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    let mut wrong = Vec::new();
    for line in include_str!("tool_catalogue_columns.txt").lines() {
        let (relation, columns) = line.split_once(' ').expect("relation and columns");
        let wanted: Vec<&str> = columns.split(',').collect();
        let sql = format!("SELECT {} FROM {relation}", wanted.join(", "));
        match c.prepare(&sql).await {
            Ok(statement) => {
                let named: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
                if named != wanted {
                    wrong.push(format!("{relation} is described as {named:?}"));
                }
            }
            Err(e) => wrong.push(format!("{relation}: describe: {e:?}")),
        }
        if let Err(e) = try_rows(&c, &sql).await {
            wrong.push(format!("{relation}: run: {e:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Catches: triggers left out of `pg_trigger`, a column's enum or domain type
/// read off its storage, the internal checks listed, a view's column without
/// its modifier, `conbin` wrapped in `CHECK (…)`, and a function without its
/// volatility or definition.
#[tokio::test(flavor = "multi_thread")]
async fn a_sample_schema_reads_as_postgresql_lists_it() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    let trigger = "CREATE TRIGGER orders_touch BEFORE INSERT ON public.orders FOR EACH ROW EXECUTE FUNCTION touch()";
    let function = "CREATE OR REPLACE FUNCTION public.add_vat(x numeric)\n RETURNS numeric\n LANGUAGE sql\n IMMUTABLE\n\
                    AS $function$ SELECT x * 1.2 $function$\n";
    let types = "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attnum > 0 AND attrelid = ";
    for (sql, want) in [
        // Triggers.
        ("SELECT tgname, tgenabled FROM pg_trigger WHERE NOT tgisinternal".to_string(), vec!["orders_touch|O"]),
        ("SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgname = 'orders_touch'".to_string(), vec![trigger]),
        (
            "SELECT trigger_name, event_manipulation, action_timing, action_statement FROM information_schema.triggers".to_string(),
            vec!["orders_touch|INSERT|BEFORE|EXECUTE FUNCTION touch()"],
        ),
        // Types.
        (format!("{types}'customers'::regclass AND attname IN ('mail', 'state') ORDER BY attnum"), vec!["mail|email", "state|mood"]),
        (
            format!("{types}'big_orders'::regclass ORDER BY attnum"),
            vec!["id|bigint", "name|character varying(80)", "total|numeric(10,2)"],
        ),
        (format!("{types}'totals'::regclass ORDER BY attnum"), vec!["customer_id|integer", "s|numeric"]),
        (
            "SELECT column_name, data_type, udt_name, domain_name FROM information_schema.columns \
             WHERE table_name = 'customers' AND column_name IN ('mail', 'state') ORDER BY ordinal_position"
                .to_string(),
            vec!["mail|text|text|email", "state|USER-DEFINED|mood|NULL"],
        ),
        // Constraints.
        ("SELECT conname FROM pg_constraint WHERE conrelid = 'customers'::regclass ORDER BY 1".to_string(), vec!["customers_active_not_null", "customers_id_not_null", "customers_name_not_null", "customers_pkey"]),
        (
            "SELECT conname, contype FROM pg_constraint WHERE conrelid = 'orders'::regclass ORDER BY 1".to_string(),
            vec!["orders_customer_id_fkey|f", "orders_customer_id_not_null|n", "orders_id_not_null|n", "orders_pkey|p", "orders_total_check|c"],
        ),
        (
            "SELECT pg_get_expr(conbin, conrelid) FROM pg_constraint WHERE conname = 'orders_total_check'".to_string(),
            vec!["(total >= (0)::numeric)"],
        ),
        // Indexes.
        (
            "SELECT pg_get_indexdef('orders_cust_at'::regclass)".to_string(),
            vec!["CREATE INDEX orders_cust_at ON public.orders USING btree (customer_id, at)"],
        ),
        // Functions.
        (
            "SELECT provolatile, pronargs, proargnames, pg_get_expr(proargdefaults, 0) FROM pg_proc WHERE proname = 'add_vat'".to_string(),
            vec!["i|1|{x}|NULL"],
        ),
        ("SELECT pg_get_functiondef(oid) FROM pg_proc WHERE proname = 'add_vat'".to_string(), vec![function]),
        ("SELECT pg_stat_get_numscans(5)".to_string(), vec!["0"]),
        // Comments, and the labels their readers look up.
        ("SELECT obj_description('customers'::regclass)".to_string(), vec!["People who buy"]),
        ("SELECT col_description('customers'::regclass, 2)".to_string(), vec!["Full name"]),
    ] {
        assert_eq!(rows(&c, &sql).await, want, "{sql}");
    }
    let row = c.query_one("SELECT obj_description('customers'::regclass)", &[]).await.expect("extended");
    assert_eq!(row.columns()[0].name(), "obj_description");
    let row = c.query_one("SELECT oid::regclass FROM pg_class WHERE relname = 'orders'", &[]).await.expect("extended");
    assert_eq!(row.columns()[0].name(), "oid");
}

/// Catches: the declared method of a key's column shown on the key itself, and
/// an index with no name of its own left out of `pg_indexes`.
#[tokio::test(flavor = "multi_thread")]
async fn a_hash_index_and_an_unnamed_expression_index_are_listed_as_made() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for sql in [
        "CREATE TABLE h4 (a text PRIMARY KEY)",
        "CREATE INDEX h4x ON h4 USING hash (a)",
        "CREATE TABLE ji (id int PRIMARY KEY, doc jsonb)",
        "CREATE INDEX ON ji ((doc->>'n'))",
    ] {
        rows(&c, sql).await;
    }
    assert_eq!(
        rows(&c, "SELECT indexdef FROM pg_indexes WHERE tablename = 'h4' ORDER BY indexname").await,
        ["CREATE UNIQUE INDEX h4_pkey ON public.h4 USING btree (a)", "CREATE INDEX h4x ON public.h4 USING hash (a)"]
    );
    assert_eq!(rows(&c, "SELECT count(*) FROM pg_indexes WHERE indexname = 'ji_expr_idx'").await, ["1"]);
}

/// Catches: an oid made from the bare name, which for an index is not the one
/// `pg_class` lists, and an unknown name taken for a relation.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_cast_to_regclass_is_the_oid_pg_class_lists() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    for name in ["customers", "orders_cust_at", "customers_pkey", "big_orders", "totals", "ticket_no", "\"Mixed Case\""] {
        let bare = name.trim_matches('"');
        assert_eq!(
            rows(&c, &format!("SELECT '{name}'::regclass::oid = (SELECT oid FROM pg_class WHERE relname = '{bare}')")).await,
            ["t"],
            "{name}"
        );
    }
    assert_eq!(code(&c, "SELECT 'nosuch'::regclass::text").await, "42P01");
    assert_eq!(rows(&c, "SELECT to_regclass('nosuch')").await, ["NULL"]);
    assert_eq!(rows(&c, "SELECT 'add_vat'::regproc").await, ["add_vat"]);
    assert_eq!(code(&c, "SELECT 'nosuch'::regproc").await, "42883");
    // A size function takes a qualified and a quoted name.
    assert_eq!(
        rows(&c, "SELECT pg_relation_size('public.customers') > 0, pg_relation_size('\"public\".\"customers\"') > 0").await,
        ["t|t"]
    );
}

/// Catches: a comment accepted and thrown away, and one that outlives its
/// object and turns up on the next of the same name.
#[tokio::test(flavor = "multi_thread")]
async fn a_comment_is_kept_with_its_object_and_goes_with_it() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    let oid = |catalogue: &str, name: &str, of: &str| {
        format!("SELECT obj_description(oid, '{catalogue}') FROM {catalogue} WHERE {name} = '{of}'")
    };
    // (the object, reading its comment, dropping it, making it again)
    let cases = [
        (
            "INDEX orders_cust_at",
            "SELECT obj_description('orders_cust_at'::regclass)".to_string(),
            "DROP INDEX orders_cust_at",
            "CREATE INDEX orders_cust_at ON orders (customer_id, at)",
        ),
        (
            "TRIGGER orders_touch ON orders",
            oid("pg_trigger", "tgname", "orders_touch"),
            "DROP TRIGGER orders_touch ON orders",
            "CREATE TRIGGER orders_touch BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION touch()",
        ),
        (
            "CONSTRAINT orders_total_check ON orders",
            oid("pg_constraint", "conname", "orders_total_check"),
            "ALTER TABLE orders DROP CONSTRAINT orders_total_check",
            "ALTER TABLE orders ADD CONSTRAINT orders_total_check CHECK (total >= 0)",
        ),
        (
            "FUNCTION add_vat(numeric)",
            oid("pg_proc", "proname", "add_vat"),
            "DROP FUNCTION add_vat(numeric)",
            "CREATE FUNCTION add_vat(x numeric) RETURNS numeric LANGUAGE sql AS $$ SELECT x * 1.2 $$",
        ),
        (
            "VIEW big_orders",
            "SELECT obj_description('big_orders'::regclass)".to_string(),
            "DROP VIEW big_orders",
            "CREATE VIEW big_orders AS SELECT id FROM orders",
        ),
        (
            "SEQUENCE spare_no",
            "SELECT obj_description('spare_no'::regclass)".to_string(),
            "DROP SEQUENCE spare_no",
            "CREATE SEQUENCE spare_no",
        ),
        ("TYPE spare", oid("pg_type", "typname", "spare"), "DROP TYPE spare", "CREATE TYPE spare AS ENUM ('a')"),
        ("DOMAIN amount", oid("pg_type", "typname", "amount"), "DROP DOMAIN amount", "CREATE DOMAIN amount AS int"),
    ];
    for sql in ["CREATE SEQUENCE spare_no", "CREATE TYPE spare AS ENUM ('a')", "CREATE DOMAIN amount AS int"] {
        rows(&c, sql).await;
    }
    for (object, read, _, _) in &cases {
        rows(&c, &format!("COMMENT ON {object} IS 'it''s {object}'")).await;
        assert_eq!(rows(&c, read).await, [format!("it's {object}")], "{object}");
    }
    for (object, read, drop, make) in &cases {
        rows(&c, drop).await;
        rows(&c, make).await;
        assert_eq!(rows(&c, read).await, ["NULL"], "{object}: the new one has the old one's comment");
    }
    // A renamed table keeps its comments, and its columns'.
    rows(&c, "ALTER TABLE customers RENAME TO clients").await;
    rows(&c, "ALTER TABLE clients RENAME COLUMN name TO full_name").await;
    assert_eq!(
        rows(&c, "SELECT obj_description('clients'::regclass), col_description('clients'::regclass, 2)").await,
        ["People who buy|Full name"]
    );
    rows(&c, "ALTER TABLE clients RENAME TO customers").await;
    // `IS NULL` takes a comment away.
    rows(&c, "COMMENT ON TABLE customers IS NULL").await;
    assert_eq!(rows(&c, "SELECT obj_description('customers'::regclass)").await, ["NULL"]);
}

/// Catches: a view's or a partitioned table's comment taken for one whose
/// object is gone and deleted by the next `CREATE` that names it: the view
/// because its name is read late after a start, the table because the plain
/// tables do not list it.
#[tokio::test(flavor = "multi_thread")]
async fn the_next_create_leaves_a_live_comment() {
    // A partitioned table needs files.
    let root = std::env::temp_dir().join(format!("rdb_tool_comments_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let server = TestServer::start_file_backed(&root.to_string_lossy()).await.expect("server");
    let c = connect(&server).await;
    for sql in [
        "CREATE TABLE hp (id int PRIMARY KEY, v text) PARTITION BY HASH (id) PARTITIONS 4",
        "CREATE VIEW hv AS SELECT id FROM hp",
        "COMMENT ON TABLE hp IS 'in four'",
        "COMMENT ON COLUMN hp.v IS 'a value'",
        "COMMENT ON VIEW hv IS 'the ids'",
        "CREATE INDEX hp_v ON hp (v)",
        "CREATE VIEW hv2 AS SELECT id FROM hv",
        "ALTER TABLE hp ADD COLUMN w int",
    ] {
        rows(&c, sql).await;
    }
    assert_eq!(
        rows(&c, "SELECT obj_description('hp'::regclass), col_description('hp'::regclass, 2), obj_description('hv'::regclass)").await,
        ["in four|a value|the ids"]
    );
    // A block that is taken back brings the comment back with its object.
    for sql in ["BEGIN", "DROP VIEW hv2", "DROP VIEW hv", "CREATE VIEW hv AS SELECT 1 AS one", "ROLLBACK"] {
        rows(&c, sql).await;
    }
    assert_eq!(rows(&c, "SELECT obj_description('hv'::regclass)").await, ["the ids"]);
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}

/// Catches: a NOT NULL domain's column listed as nullable, for having its NOT
/// NULL from its type.
#[tokio::test(flavor = "multi_thread")]
async fn a_not_null_domains_column_is_not_nullable() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for sql in ["CREATE DOMAIN code AS text NOT NULL", "CREATE DOMAIN nick AS text", "CREATE TABLE dn (id int PRIMARY KEY, a code, b nick, c nick NOT NULL)"] {
        rows(&c, sql).await;
    }
    assert_eq!(
        rows(&c, "SELECT column_name, is_nullable FROM information_schema.columns WHERE table_name = 'dn' ORDER BY ordinal_position").await,
        ["id|NO", "a|NO", "b|YES", "c|NO"]
    );
}

/// Catches: `SHOW` splitting a quoted name at its space or its dot, a name
/// shown as it is stored (`Mixed_0x20_Case`), and a view read as no relation.
#[tokio::test(flavor = "multi_thread")]
async fn show_reads_a_quoted_name_whole_and_a_view() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    sample(&c).await;
    rows(&c, "CREATE TABLE \"a.b\" (id int PRIMARY KEY)").await;
    let holds = |found: &[String], name: &str| found.iter().any(|r| r.split('|').any(|cell| cell == name));
    let found = rows(&c, "SHOW TABLES").await;
    assert!(holds(&found, "Mixed Case") && holds(&found, "a.b"), "{found:?}");
    for (relation, columns) in
        [("\"Mixed Case\"", &["Key One", "Key Two", "Val"][..]), ("\"a.b\"", &["id"][..]), ("big_orders", &["id", "name", "total"][..])]
    {
        let found = rows(&c, &format!("SHOW COLUMNS FROM {relation}")).await;
        assert_eq!(found.len(), columns.len(), "{relation}: {found:?}");
        for column in columns {
            assert!(holds(&found, column), "{relation}: {found:?}");
        }
    }
    for relation in ["\"Mixed Case\"", "\"a.b\""] {
        assert!(!rows(&c, &format!("SHOW TABLE STATS {relation}")).await.is_empty(), "{relation}");
    }
}
