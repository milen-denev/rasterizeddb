//! Every page, laid out without a window.
//!
//! By default from an empty console that is not connected, which is what a
//! laptop without a server can check. With a server the console reads it as it
//! would on a desk, and each page is drawn from the answers:
//!
//! ```sh
//! RDB_STUDIO_TEST_RDB=postgresql://user@host:5432/db \
//! RDB_STUDIO_SCREENS=/tmp/screens \
//!   cargo test -p rdb_studio --test screens -- --nocapture
//! ```
//!
//! `RDB_STUDIO_SCREENS` writes a PNG of each page there, to be looked at.

mod common;

use std::path::PathBuf;

use common::{connected, send};
use iced::Settings;
use iced::widget::text_editor;
use iced_test::Simulator;
use rdb_studio::app::{Message, ModalKind, PartitionEdit, Studio, Tab};
use rdb_studio::model::{Connection, Flavor};
use rdb_studio::{analytics, functions, monitor, palette, theme, workbench};

/// Lays the page out, and writes it down when somebody wants to see it.
fn draw(studio: &Studio, name: &str) {
    draw_at(studio, name, (1440.0, 900.0));
}

fn draw_at(studio: &Studio, name: &str, size: (f32, f32)) {
    draw_element(studio.view(), name, size);
}

/// Held while a page is drawn: the system's Vulkan library ends the process
/// when one thread loads it as another unloads it.
static DRAWS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// One page without the window around it, which needs a connection.
fn draw_element(page: iced::Element<'_, Message>, name: &str, size: (f32, f32)) {
    let _alone = DRAWS.lock().unwrap_or_else(|e| e.into_inner());
    let settings = Settings { default_font: iced::Font::DEFAULT, ..Settings::default() };
    let mut page: Simulator<'_, Message> = Simulator::with_size(settings, size, page);
    let Some(directory) = std::env::var_os("RDB_STUDIO_SCREENS").map(PathBuf::from) else { return };
    std::fs::create_dir_all(&directory).expect("the directory for the pictures");
    // The picture is of now: a file already there would be compared instead.
    let path = directory.join(name);
    for old in std::fs::read_dir(&directory).expect("listing").flatten() {
        if old.file_name().to_string_lossy().starts_with(&format!("{name}-")) {
            let _ = std::fs::remove_file(old.path());
        }
    }
    let picture = page.snapshot(&theme::theme()).expect("the page draws");
    assert!(picture.matches_image(&path).expect("the picture is written"));
}

async fn run(studio: &mut Studio, sql: &str) {
    studio.editor = text_editor::Content::with_text(sql);
    send(studio, Message::RunQuery).await;
}

#[test]
fn the_first_screen_draws() {
    let (mut studio, _) = Studio::new(None);
    assert!(studio.profiles.is_empty(), "nobody's own profiles are read here");
    draw(&studio, "connect-first");
    let invented = [
        ("local", "rdb://admin@127.0.0.1:61170/postgres"),
        ("reporting replica", "rdb://reporting_reader@replica-2.reports.eu-central.example.internal:61170/warehouse"),
        ("old shop", "postgresql://shop@shop-db.example.com:5432/shop"),
    ];
    for (name, url) in invented {
        let flavor = if url.starts_with("rdb://") { Flavor::Rasterized } else { Flavor::Postgres };
        studio.profiles.push(Connection { name: name.into(), ..common::profile(url, flavor) });
    }
    studio.form = studio.profiles[1].clone();
    studio.form.save_password = true;
    studio.deleting_profile = Some(2);
    draw(&studio, "connect");
}

/// States that take a cluster or a licensed server to reach, from invented
/// answers: a database at its limit, a shard's group while it is split, and
/// the marks of a cluster.
#[test]
fn the_rarer_states_draw() {
    use rdb_studio::model::*;
    use rdb_studio::views;
    const PAGE: (f32, f32) = (1180.0, 800.0);
    let (mut studio, _) = Studio::new(None);
    let stat = |metric: &str, value: &str, detail: &str| Stat { metric: metric.into(), value: value.into(), detail: detail.into() };

    studio.db_stats = vec![
        stat("name", "warehouse", ""),
        stat("location", "/var/lib/rdb/warehouse", ""),
        stat("server_version", "1.3.0", ""),
        stat("tables", "14", ""),
        stat("total_bytes", "21474836480", ""),
        stat("data_bytes", "17179869184", ""),
        stat("index_bytes", "3221225472", ""),
        stat("reclaimable_bytes", "2147483648", ""),
    ];
    let quota = |database: &str, used: u64, limit: Option<u64>, state: &str, refused| DatabaseQuota {
        database: database.into(),
        used: used << 20,
        limit: limit.map(|l| l << 20),
        state: state.into(),
        refused,
    };
    studio.quota = Some(vec![
        quota("warehouse", 20480, Some(20480), "full", 37),
        quota("reports", 9500, Some(10240), "ok", 0),
        quota("shop", 700, Some(10240), "ok", 0),
    ]);
    draw_element(views::overview::view(&studio), "state-quota-overview", PAGE);
    studio.storage = Some(StorageSnapshot { stats: vec![stat("policy", "primary", "")], supported: true, ..Default::default() });
    draw_element(views::storage::view(&studio), "state-quota-storage", PAGE);

    let half = ShardsSnapshot::BLOCKS / 2;
    let shard = |id, this| ShardInfo { id, this, address: format!("10.0.0.{id}:7000"), standbys: Vec::new(), ranges: 1, blocks: half };
    let member = |id, role: &str, own, matched| ShardMember {
        id,
        role: role.into(),
        own,
        address: (!own).then(|| format!("10.0.1.{id}:7100")),
        matched,
        last_index: 48_211,
    };
    let mut shards = ShardsSnapshot {
        supported: true,
        shards: vec![shard(1, true), shard(2, false)],
        map_epoch: Some(12),
        cluster_id: "0123456789abcdef0123456789abcdef".into(),
        map_digest: "5f0e6a1c22d94b70".into(),
        members: vec![
            member(1, "leader", true, Some(48_211)),
            member(2, "voter", false, Some(48_211)),
            member(3, "witness", false, Some(48_210)),
            member(4, "learner", false, Some(31_900)),
        ],
        split: vec![ShardSplit {
            side: "source".into(),
            state: "split".into(),
            shard: 3,
            lo: "0x400000000000".into(),
            hi: "0x800000000000".into(),
            id: "split-1-3".into(),
        }],
        clock: Some(ShardClock { stamping: "on".into(), clock_ms: Some(1_798_000_000_000), prepared: 0, open_snapshots: 1 }),
        ..Default::default()
    };
    studio.shards = Some(shards.clone());
    draw_element(views::shards::view(&studio), "state-shard-split", PAGE);
    shards.split.clear();
    for m in &mut shards.members {
        m.role = m.role.replace("leader", "voter");
        m.matched = m.own.then_some(48_211);
    }
    studio.shards = Some(shards);
    draw_element(views::shards::view(&studio), "state-shard-leaderless", PAGE);

    let entry = |id: &str, detail: &str| BackupEntry {
        kind: "snapshot".into(),
        id: id.into(),
        created_at: "2026-12-22T02:00:00Z".into(),
        start_lsn: 900,
        end_lsn: 918,
        uncompressed_bytes: 1 << 32,
        compressed_bytes: 1 << 30,
        detail: detail.into(),
    };
    let mark = |name: &str, archived, restorable| BackupMark {
        name: name.into(),
        taken_at: "2026-12-22T03:00:00Z".into(),
        archived,
        restorable,
        shard: Some(1),
        map_epoch: Some(12),
        map_digest: Some("5f0e6a1c22d94b70".into()),
        prepared: 0,
        points: "postgres=918, warehouse=40211".into(),
    };
    studio.backup = Some(BackupSnapshot {
        status: vec![
            stat("feature_compiled", "true", ""),
            stat("configured", "true", ""),
            stat("bucket", "backups", ""),
            stat("prefix", "shards/1/", ""),
            stat("source_directory", "/var/lib/rdb", ""),
            stat("newest_snapshot", "snap-20261222T020000Z-1", ""),
            stat("encryption", "AES-256-GCM", ""),
            stat("copy_destination", "s3://backups-copy/shards/1", ""),
            stat("copy_is_behind", "true", ""),
            stat("last_copy_outcome", "failed", "503 from the bucket"),
        ],
        status_supported: true,
        catalogue: Ok(vec![
            entry(
                "snap-20261222T020000Z-1",
                "incremental, with objects of 3 earlier snapshot(s); 212 files, zstd level 3, \
                 s3://backups/shards/1/snapshots/snap-20261222T020000Z-1.rdba.zst.k0123456789abcdef",
            ),
            entry("snap-20261215T020000Z-1", "208 files, zstd level 3, s3://backups/shards/1/snapshots/snap-20261215T020000Z-1.rdba.zst"),
        ]),
        marks: Some(vec![mark("before the split", true, true), mark("tonight", false, false)]),
    });
    studio.restore_kind = RestoreKind::Mark;
    studio.restore_mark = "before the split".into();
    studio.restore_dir = "/var/lib/rdb-copy".into();
    draw_element(views::backup::view(&studio), "state-marks-cluster", PAGE);
    draw_element(views::backup::view(&studio), "state-marks-small", (790.0, 520.0));
}

/// A server of each kind, page after page.
#[tokio::test(flavor = "multi_thread")]
async fn every_page_draws() {
    for (variable, flavor, prefix) in [
        ("RDB_STUDIO_TEST_RDB", Flavor::Rasterized, "rdb"),
        ("RDB_STUDIO_TEST_PG", Flavor::Postgres, "pg"),
    ] {
        let Ok(url) = std::env::var(variable) else {
            eprintln!("skipped: {variable} is not set");
            continue;
        };
        let mut studio = connected(&url, flavor).await;
        if let Some(table) = studio
            .tables
            .iter()
            .find(|t| t.name == "events")
            .or_else(|| studio.tables.first())
            .map(|t| t.name.clone())
        {
            send(&mut studio, Message::SelectTable(table)).await;
        }
        // The dashboard before it has a line to draw.
        send(&mut studio, Message::SelectTab(Tab::Dashboard)).await;
        draw(&studio, &format!("{prefix}-first-dashboard"));
        for _ in 0..8 {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            send(&mut studio, Message::SelectTab(Tab::Overview)).await;
            send(&mut studio, Message::Tick).await;
        }
        for tab in Tab::shown(flavor) {
            send(&mut studio, Message::SelectTab(tab)).await;
            draw(&studio, &format!("{prefix}-{}", tab.label().to_lowercase().replace(' ', "-")));
        }
        editor(&mut studio, prefix).await;
        if flavor == Flavor::Rasterized {
            analytics_pages(&mut studio).await;
            opened(&mut studio).await;
        }
        dialogs(&mut studio, prefix, flavor).await;
        moments(&mut studio, prefix).await;
    }
}

/// The pages 1.3.0 adds to, on a full database, a shard and an older server.
#[tokio::test(flavor = "multi_thread")]
async fn the_servers_of_live_points_draw() {
    for (variable, prefix) in [
        ("RDB_STUDIO_TEST_FULL", "full"),
        ("RDB_STUDIO_TEST_SHARD", "shard"),
        ("RDB_STUDIO_TEST_OLD", "old"),
    ] {
        let Ok(url) = std::env::var(variable) else {
            eprintln!("skipped: {variable} is not set");
            continue;
        };
        let mut studio = connected(&url, Flavor::Rasterized).await;
        for tab in [Tab::Overview, Tab::Storage, Tab::Shards, Tab::Backup, Tab::Broker] {
            send(&mut studio, Message::SelectTab(tab)).await;
            draw(&studio, &format!("{prefix}-{}", tab.label().to_lowercase()));
        }
    }
}

/// What the pages look like in the middle of something, or after it failed.
async fn moments(studio: &mut Studio, prefix: &str) {
    if studio.tables.iter().any(|t| t.name == "customers") {
        send(studio, Message::SelectTab(Tab::Data)).await;
        send(studio, Message::SelectTable("customers".into())).await;
        send(studio, Message::DataFilter("no_such_column = 1".into())).await;
        send(studio, Message::ApplyDataFilter).await;
        assert!(studio.data_error.is_some());
        draw(studio, &format!("{prefix}-rows-filter-refused"));
        send(studio, Message::ClearDataFilter).await;
        send(studio, Message::SelectTable("customers".into())).await;

        send(studio, Message::BeginInsert).await;
        send(studio, Message::InsertValue(0, "1".into())).await;
        send(studio, Message::InsertValue(1, "Ada".into())).await;
        let joined = studio.columns.iter().position(|c| c.name == "joined").expect("customers.joined");
        send(studio, Message::InsertValue(joined, "2026-12-01 09:00:00+00".into())).await;
        send(studio, Message::CommitInsert).await;
        assert!(studio.row_error.is_some(), "a second customer 1 is refused: {:?}", studio.status);
        draw(studio, &format!("{prefix}-rows-insert-refused"));
        send(studio, Message::CancelInsert).await;
        assert!(!matches!(studio.status, rdb_studio::app::Status::Failed(_)), "{:?}", studio.status);
        small(studio, &format!("{prefix}-rows-small")).await;

        send(studio, Message::SelectTab(Tab::Tables)).await;
        draw(studio, &format!("{prefix}-tables-customers"));
        small(studio, &format!("{prefix}-tables-small")).await;
    }

    studio.editor =
        text_editor::Content::with_text("SELECT 1;\nDELETE FROM customers;\nALTER TABLE orders DROP COLUMN note");
    send(studio, Message::SelectTab(Tab::Query)).await;
    send(studio, Message::RunQuery).await;
    assert!(studio.modal.is_some(), "it asks first");
    draw(studio, &format!("{prefix}-dialog-run"));
    send(studio, Message::ModalCancel).await;

    send(
        studio,
        Message::Confirm {
            title: "Drop table".into(),
            body: "This permanently removes `no_such_table` and every row in it.".into(),
            statement: "DROP TABLE \"no_such_table\"".into(),
            refresh: rdb_studio::app::Refresh::Tables,
        },
    )
    .await;
    send(studio, Message::ModalSubmit).await;
    assert!(studio.modal_error.is_some());
    draw(studio, &format!("{prefix}-dialog-confirm-refused"));
    send(studio, Message::ModalCancel).await;

    send(studio, Message::SelectTab(Tab::Activity)).await;
    let slowest = studio.activity.as_ref().and_then(|a| {
        let (recent, shapes) = a.shown(false);
        rdb_studio::model::ActivitySnapshot::slowest(&recent, &shapes).map(|(_, s)| s.to_string())
    });
    if let Some(statement) = slowest {
        send(studio, Message::PickStatement(statement)).await;
        draw(studio, &format!("{prefix}-activity-picked"));
    }
}

/// The smallest window anyone would work in.
async fn small(studio: &mut Studio, name: &str) {
    send(studio, Message::Resized(1024.0)).await;
    draw_at(studio, name, (1024.0, 640.0));
    send(studio, Message::Resized(rdb_studio::app::WINDOW_WIDTH)).await;
}

async fn editor(studio: &mut Studio, prefix: &str) {
    let bench = Message::Workbench;
    send(studio, Message::SelectTab(Tab::Query)).await;
    run(
        studio,
        "SELECT n, 'row ' || n AS name, n * 1.5 AS price, CASE WHEN n % 7 = 0 THEN NULL ELSE '{\"id\": 1, \"tags\": [\"a\", \"b\"]}' END AS doc \
         FROM generate_series(1, 2000) AS g(n);\nSELECT 1 AS one;",
    )
    .await;
    assert_eq!(studio.query_error, None);
    assert_eq!(studio.results.len(), 2);
    send(studio, bench(workbench::Msg::QueryCell(0, 1, 3))).await;
    draw(studio, &format!("{prefix}-query-cell"));
    send(studio, bench(workbench::Msg::CloseCell)).await;
    send(studio, bench(workbench::Msg::Find("row 199".into()))).await;
    draw(studio, &format!("{prefix}-query-find"));

    // The mistake is on the second line, and the console says so.
    run(studio, "SELECT 1;\nSELECT no_such_column FROM generate_series(1, 2) AS g(n)").await;
    assert!(studio.query_error.is_some());
    let fault = studio.workbench.fault.clone().expect("a failed run says what it knows");
    assert_eq!(fault.info.sqlstate.as_deref(), Some("42703"), "{:?}", studio.query_error);
    assert_eq!(fault.at, Some((1, 7)), "{fault:?}");
    draw(studio, &format!("{prefix}-query-error"));

    studio.editor = text_editor::Content::with_text("SELECT count(*) FROM generate_series(1, 2000) AS g(n) WHERE n > 5");
    send(studio, bench(workbench::Msg::Explain(true))).await;
    assert_eq!(studio.query_error, None);
    draw(studio, &format!("{prefix}-query-plan"));

    // Typing suggests, and a second tab keeps its own text.
    send(studio, bench(workbench::Msg::New)).await;
    for c in "SELECT * FROM ev".chars() {
        send(studio, Message::EditorAction(text_editor::Action::Edit(text_editor::Edit::Insert(c)))).await;
    }
    send(studio, bench(workbench::Msg::Side(workbench::Side::Snippets))).await;
    draw(studio, &format!("{prefix}-query-suggest"));
    assert_eq!(studio.workbench.docs.len(), 2);
    send(studio, bench(workbench::Msg::Close(1))).await;
    assert!(studio.editor.text().starts_with("SELECT count(*)"));
    send(studio, bench(workbench::Msg::Side(workbench::Side::History))).await;
}

async fn analytics_pages(studio: &mut Studio) {
    use analytics::{Msg, Section, SummaryField};
    send(studio, Message::SelectTab(Tab::Analytics)).await;
    let Some(snapshot) = studio.analytics.snapshot.clone() else { panic!("the page read nothing") };
    if !snapshot.supported {
        return;
    }
    if let Some(table) = snapshot.tables.first() {
        send(studio, Message::Analytics(Msg::Pick(table.name.clone()))).await;
        send(studio, Message::Analytics(Msg::Option(analytics::OptionKey::Retention, "2 years".into()))).await;
    }
    for (field, value) in [
        (SummaryField::Name, "daily"),
        (SummaryField::Bucket, "1 day"),
        (SummaryField::Aggregates, "max(value)"),
    ] {
        send(studio, Message::Analytics(Msg::Summary(field, value.into()))).await;
    }
    for section in Section::ALL {
        if section == Section::Settling
            && let Some(table) = snapshot.settling.first()
        {
            send(studio, Message::Analytics(Msg::Pick(table.name.clone()))).await;
            send(studio, Message::Analytics(Msg::Rule("true".into()))).await;
            send(studio, Message::Analytics(Msg::PreviewRule)).await;
            assert!(matches!(studio.analytics.rule_preview, Some(Ok(_))), "{:?}", studio.analytics.rule_preview);
        }
        send(studio, Message::Analytics(Msg::Section(section))).await;
        draw(studio, &format!("rdb-analytics-{}", section.label().to_lowercase().replace(' ', "-")));
    }
    // Asked, and not agreed to.
    let to = PathBuf::from("/srv/exports/archive_log.crdb");
    send(studio, Message::Analytics(Msg::ExportTo("archive_log".into(), true, Some(to)))).await;
    draw(studio, "rdb-dialog-drain");
    send(studio, Message::ModalCancel).await;
}

/// A topic read, a key open and a role managed, where the server has one.
async fn opened(studio: &mut Studio) {
    send(studio, Message::SelectTab(Tab::Broker)).await;
    let topic = studio.broker.as_ref().and_then(|b| b.topics.iter().find(|t| t.messages > 0)).map(|t| t.name.clone());
    if let Some(topic) = topic {
        send(studio, Message::BrokerRead(topic)).await;
        assert!(studio.broker_browse.is_some(), "{:?}", studio.status);
        draw(studio, "rdb-opened-topic");
    }
    send(studio, Message::SelectTab(Tab::Keys)).await;
    if let Some(key) = studio.kv.keys.iter().find(|k| k.contains(':')).or(studio.kv.keys.first()).cloned() {
        send(studio, Message::KvSelect(key)).await;
        assert!(studio.kv.selected.is_some(), "{:?}", studio.status);
        draw(studio, "rdb-opened-key");
    }
    send(studio, Message::SelectTab(Tab::Roles)).await;
    if let Some(role) = studio.roles.iter().find(|r| !r.superuser).map(|r| r.name.clone()) {
        send(studio, Message::RoleManage(Some(role))).await;
        draw(studio, "rdb-opened-role");
    }
}

async fn dialogs(studio: &mut Studio, prefix: &str, flavor: Flavor) {
    send(studio, Message::SelectTab(Tab::Functions)).await;
    send(studio, Message::Functions(functions::Msg::OpenForm(true))).await;
    draw(studio, &format!("{prefix}-functions-new"));
    send(studio, Message::Functions(functions::Msg::OpenForm(false))).await;

    send(studio, Message::SelectTab(Tab::Sessions)).await;
    let first = studio.monitor.snapshot.as_ref().and_then(|s| s.sessions.first()).map(|c| c.pid.clone());
    if let Some(pid) = first {
        send(studio, Message::Monitor(monitor::Msg::Pick(pid))).await;
        draw(studio, &format!("{prefix}-sessions-picked"));
    }

    let mut kinds = vec![(ModalKind::CreateTable, "new-table"), (ModalKind::Help, "help")];
    if flavor == Flavor::Rasterized {
        kinds.push((ModalKind::CreateAnalyticsTable, "new-analytics-table"));
        kinds.push((ModalKind::CreateSettlingTable, "new-settling-table"));
    }
    for (kind, name) in kinds {
        send(studio, Message::OpenModal(kind)).await;
        send(studio, Message::ModalField(rdb_studio::app::ModalField::Name, "readings".into())).await;
        if name == "new-settling-table" {
            send(studio, Message::PartitionForm(PartitionEdit::Rule("id < 100".into()))).await;
        }
        draw(studio, &format!("{prefix}-dialog-{name}"));
        send(studio, Message::ModalCancel).await;
    }

    send(studio, Message::Palette(palette::Msg::Open)).await;
    send(studio, Message::Palette(palette::Msg::Typed("ta".into()))).await;
    draw(studio, &format!("{prefix}-palette"));
    send(studio, Message::Palette(palette::Msg::Open)).await;

    send(studio, Message::SelectTab(Tab::Query)).await;
    small(studio, &format!("{prefix}-query-small")).await;
}
