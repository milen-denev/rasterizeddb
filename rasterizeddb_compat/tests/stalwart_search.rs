//! What the Stalwart mail server sends for its full-text search
//! (`crates/store/src/backend/postgres`, search.rs and main.rs): `tsvector`
//! columns under GIN, rows indexed in bulk each in its own language, and
//! searches that ask in two languages at once.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, types::ToSql};

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

async fn ids(c: &Client, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Vec<i32> {
    let mut ids: Vec<i32> = c.query(sql, params).await.unwrap_or_else(|e| panic!("{sql}: {e:?}")).iter().map(|r| r.get(0)).collect();
    ids.sort_unstable();
    ids
}

async fn text(c: &Client, sql: &str) -> String {
    c.query_one(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}")).get(0)
}

const UPSERT: &str = "INSERT INTO s_email (accid,docid,rcvd,subj,body,ffrom,headers) \
    SELECT v0,v1,v2,to_tsvector(c3::regconfig,left(v3,250000)),to_tsvector(c4::regconfig,left(v4,250000)),left(v5,255),v6 \
    FROM unnest($1::int4[],$2::int4[],$3::int8[],$4::text[],$5::text[],$6::text[],$7::text[],$8::text[],$9::jsonb[]) \
    AS u(v0,v1,v2,v3,c3,v4,c4,v5,v6) ON CONFLICT (accid,docid) DO UPDATE SET rcvd = EXCLUDED.rcvd,subj = EXCLUDED.subj,\
    body = EXCLUDED.body,ffrom = EXCLUDED.ffrom,headers = EXCLUDED.headers";

#[tokio::test(flavor = "multi_thread")]
async fn mail_is_indexed_and_found() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    for sql in [
        "CREATE TABLE IF NOT EXISTS s_email (accid int4, docid int4, rcvd bigint, subj TSVECTOR, body TSVECTOR, ffrom text, \
         headers jsonb, PRIMARY KEY (accid, docid))",
        "CREATE INDEX IF NOT EXISTS gin_s_email_subj ON s_email USING GIN(subj)",
        "CREATE INDEX IF NOT EXISTS gin_s_email_body ON s_email USING GIN(body)",
        "CREATE INDEX IF NOT EXISTS gin_s_email_headers ON s_email USING GIN(headers)",
    ] {
        c.execute(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let names: Vec<String> =
        c.query("SELECT cfgname::text FROM pg_ts_config", &[]).await.expect("configurations").iter().map(|r| r.get(0)).collect();
    assert!(names.contains(&"simple".to_string()) && names.contains(&"english".to_string()), "{names:?}");

    let strings = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let headers = vec![Some(serde_json::json!({"k": "Value"})), None, Some(serde_json::json!({"z": "1"}))];
    // Twice: the second run replaces each row.
    for subjects in [strings(&["old", "older", "oldest"]), strings(&["Running invoices", "Hello worlds", "quick brown fox"])] {
        let stored = c
            .execute(
                UPSERT,
                &[
                    &vec![1i32, 1, 1],
                    &vec![1i32, 2, 3],
                    &vec![10i64, 20, 30],
                    &subjects,
                    &strings(&["english", "simple", "english"]),
                    &strings(&["please pay the invoice", "the december reports", "jumped over"]),
                    &strings(&["english", "english", "simple"]),
                    &strings(&["a@x", "b@x", "c@y"]),
                    &headers,
                ],
            )
            .await
            .expect("upsert");
        assert_eq!(stored, 3);
    }
    // Each row in its own language.
    assert_eq!(text(&c, "SELECT subj::text FROM s_email WHERE docid = 1").await, "'invoic':2 'run':1");
    assert_eq!(text(&c, "SELECT subj::text FROM s_email WHERE docid = 2").await, "'hello':1 'worlds':2");

    // Two languages at once, inline and as a subselect.
    let both = "SELECT docid FROM s_email WHERE accid = 1 AND subj @@ (plainto_tsquery('english', $1) || plainto_tsquery('simple', $1))";
    for (asked, found) in [("invoice", vec![1]), ("worlds", vec![2]), ("the fox", vec![3]), ("old", vec![]), ("running invoices", vec![1])] {
        assert_eq!(ids(&c, both, &[&asked]).await, found, "{asked}");
        let sub = "SELECT docid FROM s_email WHERE accid = 1 AND subj @@ \
                   (SELECT (plainto_tsquery('english', $1) || plainto_tsquery('simple', $1)))";
        assert_eq!(ids(&c, sub, &[&asked]).await, found, "subselect: {asked}");
    }
    let phrase = "SELECT docid FROM s_email WHERE subj @@ (phraseto_tsquery('english', $1) || phraseto_tsquery('simple', $1))";
    assert_eq!(ids(&c, phrase, &[&"brown fox"]).await, [3]);
    assert_eq!(ids(&c, phrase, &[&"fox brown"]).await, Vec::<i32>::new());

    // As it is typed.
    let prefix = "SELECT docid FROM s_email WHERE subj @@ to_tsquery('simple', coalesce(nullif(array_to_string(\
                  tsvector_to_array(to_tsvector('simple', $1)), ':* & '), '') || ':*', ''))";
    for (typed, found) in [("qui", vec![3]), ("bro qui", vec![3]), ("wor", vec![2]), ("zz", vec![]), ("", vec![])] {
        assert_eq!(ids(&c, prefix, &[&typed]).await, found, "{typed:?}");
    }

    let either = "SELECT docid FROM s_email WHERE (subj @@ plainto_tsquery('english', $1) OR body @@ plainto_tsquery('english', $2)) \
                  AND docid = ANY($3::int4[])";
    assert_eq!(ids(&c, either, &[&"fox", &"paying", &vec![1i32, 2, 3]]).await, [1, 3]);
    let account_first = "SELECT docid FROM (SELECT docid, subj FROM s_email WHERE accid = $2 AND docid >= $3 AND docid <= $4 OFFSET 0) c \
                         WHERE subj @@ plainto_tsquery('english', $1)";
    assert_eq!(ids(&c, account_first, &[&"invoices", &1i32, &0i32, &10i32]).await, [1]);
    assert_eq!(ids(&c, "SELECT docid FROM s_email WHERE headers ->> $1 ILIKE '%' || $2 || '%'", &[&"k", &"val"]).await, [1]);
    assert_eq!(ids(&c, "SELECT docid FROM s_email WHERE headers ? $1", &[&"z"]).await, [3]);
    assert_eq!(c.execute("DELETE FROM s_email WHERE accid = $1 AND docid = $2", &[&1i32, &3i32]).await.expect("delete"), 1);
    assert_eq!(ids(&c, both, &[&"fox"]).await, Vec::<i32>::new());

    // What it falls back to when one large delete runs out of time.
    c.batch_execute("INSERT INTO s_email (accid, docid) SELECT 7, n FROM generate_series(1, 25) n").await.expect("rows");
    let batch = c.prepare("DELETE FROM s_email WHERE ctid IN (SELECT ctid FROM s_email WHERE accid = $1 LIMIT 10)").await.expect("prepare");
    for gone in [10, 10, 5, 0] {
        assert_eq!(c.execute(&batch, &[&7i32]).await.expect("a batch"), gone);
    }
    assert_eq!(c.query_one("SELECT count(*) FROM s_email", &[]).await.expect("count").get::<_, i64>(0), 2);
}

/// Every expected answer is PostgreSQL's.
#[tokio::test(flavor = "multi_thread")]
async fn vectors_and_queries_join() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    for (sql, want) in [
        ("SELECT (to_tsvector('simple','a b') || to_tsvector('simple','c a'))::text", "'a':1,4 'b':2 'c':3"),
        ("SELECT (to_tsvector('simple','') || to_tsvector('simple','c'))::text", "'c':1"),
        ("SELECT (setweight(to_tsvector('simple','a b'),'A') || setweight(to_tsvector('simple','c'),'B'))::text", "'a':1A 'b':2A 'c':3B"),
        ("SELECT (plainto_tsquery('simple','a b') || plainto_tsquery('simple','c'))::text", "'a' & 'b' | 'c'"),
        ("SELECT (plainto_tsquery('english','the') || plainto_tsquery('simple','the'))::text", "'the'"),
        ("SELECT to_tsvector('english'::regconfig, left('Hello running world', 100))::text", "'hello':1 'run':2 'world':3"),
        ("SELECT array_to_string(tsvector_to_array(to_tsvector('simple','foo bar')), ',')", "bar,foo"),
        ("SELECT pg_typeof(to_tsvector('a') || to_tsvector('b'))::text", "tsvector"),
        ("SELECT pg_typeof(tsvector_to_array(to_tsvector('a b')))::text", "text[]"),
        // Text is still text.
        ("SELECT 'a' || 'b' || to_tsvector('simple','c')::text", "ab'c':1"),
    ] {
        assert_eq!(text(&c, sql).await, want, "{sql}");
    }
    assert_eq!(c.query_one("SELECT cardinality(tsvector_to_array(to_tsvector('simple','')))", &[]).await.expect("empty").get::<_, i32>(0), 0);
    let e = c.query_one("SELECT setweight(to_tsvector('a'), 'Q')", &[]).await.expect_err("no such weight");
    assert!(format!("{e:?}").contains("unrecognized weight"), "{e:?}");
}
