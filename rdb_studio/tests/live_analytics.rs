//! The ANALYTICS page against a server, through the messages its buttons
//! send: tables made, converted, summarised, settled, and moved as `.crdb`
//! files.
//!
//! ```sh
//! RDB_STUDIO_TEST_RDB_NATIVE=rdb://user@127.0.0.1:61170/db?login=trust \
//!   cargo test -p rdb_studio --test live_analytics
//! ```
//!
//! Needs the native protocol, which `.crdb` files travel over, and a server
//! with column storage. It makes and drops tables named `studio_live_…`.

mod common;

use common::{connected, send};
use rdb_studio::analytics::{Method, Msg, OptionKey, Section, SummaryField, convert_sql, drop_settling_sql};
use rdb_studio::app::{Message, NewColumn, Partitioning, Refresh, Status, Studio, TableLayout, create_table_with};
use rdb_studio::model::Flavor;

const EVENTS: &str = "studio_live_events";
const COPY: &str = "studio_live_copy";
const HOURLY: &str = "studio_live_hourly";
const CARTS: &str = "studio_live_carts";

async fn sql(studio: &Studio, sql: &str) -> rdb_studio::model::Grid {
    studio.session.as_ref().unwrap().query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn rows(studio: &Studio, table: &str) -> u64 {
    sql(studio, &format!("SELECT count(*) AS n FROM {table}")).await.number(0, "n").unwrap()
}

async fn page(studio: &mut Studio, msg: Msg) {
    send(studio, Message::Analytics(msg)).await;
    if let Status::Failed(why) = &studio.status {
        panic!("{why}");
    }
}

/// Says yes to the dialog a message opened.
async fn agree(studio: &mut Studio) {
    assert!(studio.modal.is_some(), "it asks first");
    send(studio, Message::ModalSubmit).await;
    if let Status::Failed(why) = &studio.status {
        panic!("{why}");
    }
}

fn column(name: &str, data_type: &str) -> NewColumn {
    let choice = rdb_studio::types::choices(Flavor::Rasterized)
        .into_iter()
        .find(|c| rdb_studio::types::render(*c, "", "", "").eq_ignore_ascii_case(data_type))
        .unwrap_or_else(|| panic!("no type {data_type}"));
    let mut column = NewColumn::new(Flavor::Rasterized);
    column.name = name.into();
    column.choose(choice);
    column
}

async fn clear(studio: &Studio) {
    let session = studio.session.as_ref().unwrap();
    for sql in [
        format!("DROP MATERIALIZED VIEW IF EXISTS {HOURLY}"),
        format!("DROP TABLE IF EXISTS {EVENTS}"),
        format!("DROP TABLE IF EXISTS {COPY}"),
        drop_settling_sql(CARTS),
    ] {
        // The settling table is there only after a run that failed.
        let _ = session.query(&sql).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_page_does_what_its_buttons_say() {
    let Ok(url) = std::env::var("RDB_STUDIO_TEST_RDB_NATIVE") else {
        eprintln!("skipped: RDB_STUDIO_TEST_RDB_NATIVE is not set");
        return;
    };
    let mut studio = connected(&url, Flavor::Rasterized).await;
    clear(&studio).await;
    page(&mut studio, Msg::Reload).await;
    if !studio.analytics.snapshot.as_ref().unwrap().supported {
        eprintln!("skipped: the server keeps no columns");
        return;
    }

    // An analytics table from the dialog's own columns.
    let mut columns = rdb_studio::analytics::starting_columns(Flavor::Rasterized);
    columns.truncate(1);
    columns.push(column("site", "INTEGER"));
    columns.push(column("value", "DOUBLE PRECISION"));
    let made = create_table_with(
        EVENTS,
        &columns,
        &Partitioning { layout: TableLayout::Analytics, ..Partitioning::default() },
    )
    .unwrap();
    sql(&studio, &made).await;
    sql(
        &studio,
        &format!(
            "INSERT INTO {EVENTS} SELECT TIMESTAMPTZ '2026-01-01 00:00:00Z' + n * interval '1 hour', n % 5, n * 0.5 \
             FROM generate_series(1, 3000) AS g(n)"
        ),
    )
    .await;
    page(&mut studio, Msg::Reload).await;
    let snapshot = studio.analytics.snapshot.clone().unwrap();
    let table = snapshot.tables.iter().find(|t| t.name == EVENTS).expect("listed");
    assert_eq!((table.time_column.as_str(), table.in_columns + table.outside), ("ts", 3000));
    assert!(table.partitions >= 4, "{table:?}");

    // Its options, asked about first when rows may go.
    page(&mut studio, Msg::Pick(EVENTS.into())).await;
    page(&mut studio, Msg::Option(OptionKey::Retention, "50 years".into())).await;
    page(&mut studio, Msg::ApplyOptions).await;
    agree(&mut studio).await;
    let relation = studio.analytics.snapshot.as_ref().unwrap().relation(EVENTS).cloned().unwrap();
    assert_eq!(relation.option("retention"), Some("50 years"), "{relation:?}");

    // A summary of it.
    page(&mut studio, Msg::SummarySource(EVENTS.into())).await;
    for (field, value) in [
        (SummaryField::Name, HOURLY),
        (SummaryField::Bucket, "1 day"),
        (SummaryField::GroupBy, "site"),
        (SummaryField::Aggregates, "sum(value), max(value)"),
    ] {
        page(&mut studio, Msg::Summary(field, value.into())).await;
    }
    page(&mut studio, Msg::CreateSummary).await;
    assert!(studio.analytics.snapshot.as_ref().unwrap().summaries.iter().any(|s| s.name == HOURLY));
    page(&mut studio, Msg::RefreshSummary(HOURLY.into())).await;
    let summed = sql(&studio, &format!("SELECT sum(rows) AS n FROM {HOURLY}")).await;
    assert_eq!(summed.number(0, "n"), Some(3000));

    // Out to a file, in to another table, out again with a drain.
    let directory = std::env::temp_dir().join(format!("studio-live-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let file = directory.join("events.crdb");
    page(&mut studio, Msg::ExportTo(EVENTS.into(), false, Some(file.clone()))).await;
    assert_eq!(rows(&studio, EVENTS).await, 3000, "an export leaves the rows");
    let picked = rdb_studio::analytics::read_header(file).await.unwrap();
    assert_eq!((picked.info.rows, picked.info.columns.len()), (3000, 3));
    sql(&studio, &create_table_with(COPY, &columns, &Partitioning::default()).unwrap()).await;
    page(&mut studio, Msg::Reload).await;
    page(&mut studio, Msg::Pick(COPY.into())).await;
    page(&mut studio, Msg::FilePicked(Some(Ok(picked)))).await;
    page(&mut studio, Msg::Import).await;
    assert_eq!(rows(&studio, COPY).await, 3000);
    // Once: the same file again takes nothing.
    page(&mut studio, Msg::Import).await;
    assert_eq!(rows(&studio, COPY).await, 3000);
    // Another table picked while the save dialog is open: the drain is still
    // of the one whose button was pressed, and only once it is agreed to.
    page(&mut studio, Msg::Pick(EVENTS.into())).await;
    page(&mut studio, Msg::ExportTo(COPY.into(), true, Some(directory.join("drained.crdb")))).await;
    assert_eq!(rows(&studio, COPY).await, 3000, "nothing before the question is answered");
    common::send(&mut studio, Message::ModalSubmit).await;
    assert_eq!(rows(&studio, EVENTS).await, 3000, "the table picked meanwhile keeps its rows");
    page(&mut studio, Msg::Pick(COPY.into())).await;
    assert_eq!(rows(&studio, COPY).await, 0, "a drain takes them");
    assert_eq!(studio.analytics.transfer.log.len(), 4);
    assert!(studio.analytics.transfer.running.is_none());

    // Converted, and read as what it is now.
    sql(&studio, &format!("INSERT INTO {COPY} SELECT * FROM {EVENTS}")).await;
    for method in [Method::Columnar, Method::ColumnOnly, Method::Rows] {
        page(&mut studio, Msg::Convert(COPY.into(), method)).await;
        agree(&mut studio).await;
        let now = studio.analytics.snapshot.as_ref().unwrap().relation(COPY).unwrap().method;
        assert_eq!(now, method, "{}", convert_sql(COPY, method));
        assert_eq!(rows(&studio, COPY).await, 3000);
        if method == Method::ColumnOnly {
            let Some((_, Ok(stored))) = &studio.analytics.columns else { panic!("{:?}", studio.analytics.columns) };
            assert_eq!(stored.len(), 3, "{stored:?}");
        }
    }

    // A settling table, its rule tried before it is changed.
    let mut id = NewColumn::key(Flavor::Rasterized);
    id.name = "id".into();
    let carts = create_table_with(
        CARTS,
        &[id, column("paid", "BOOLEAN")],
        &Partitioning { layout: TableLayout::Settling, rule: "paid".into(), ..Partitioning::default() },
    )
    .unwrap();
    sql(&studio, &carts).await;
    sql(&studio, &format!("INSERT INTO {CARTS} SELECT n, n % 4 = 0 FROM generate_series(1, 100) AS g(n)")).await;
    page(&mut studio, Msg::Reload).await;
    assert!(studio.analytics.snapshot.as_ref().unwrap().settling.iter().any(|t| t.name == CARTS));
    page(&mut studio, Msg::Section(Section::Settling)).await;
    page(&mut studio, Msg::Pick(CARTS.into())).await;
    page(&mut studio, Msg::Rule("paid AND id > 50".into())).await;
    page(&mut studio, Msg::PreviewRule).await;
    assert_eq!(studio.analytics.rule_preview, Some(Ok((13, 100))));
    page(&mut studio, Msg::ApplyRule).await;
    agree(&mut studio).await;
    page(&mut studio, Msg::Settle(CARTS.into())).await;
    assert_eq!(rows(&studio, CARTS).await, 87);
    assert_eq!(rows(&studio, &format!("{CARTS}_all")).await, 100);

    // A statement the server refuses is said, not swallowed.
    send(
        &mut studio,
        Message::Confirm {
            title: String::new(),
            body: String::new(),
            statement: convert_sql("studio_live_no_such", Method::Columnar),
            refresh: Refresh::Analytics,
        },
    )
    .await;
    send(&mut studio, Message::ModalSubmit).await;
    assert!(matches!(studio.status, Status::Failed(_)), "{:?}", studio.status);

    clear(&studio).await;
    std::fs::remove_dir_all(&directory).unwrap();
}
