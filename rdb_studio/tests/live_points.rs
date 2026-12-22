//! What 1.2.10 answers and the pages show: backup marks, storage limits, a
//! shard's Raft group, topics read with `SELECT` and messages sent at a
//! commit. And an older server, on which none of it may appear.
//!
//! ```sh
//! RDB_STUDIO_TEST_1210=postgresql://user@host:5432/db \
//! RDB_STUDIO_TEST_OLD=postgresql://user@host:5433/db \
//!   cargo test -p rdb_studio --test live_points
//! ```
//!
//! With `RDB_STUDIO_TEST_BACKUP` the first server has a backup destination
//! that may be written to, and `RDB_STUDIO_TEST_RESTORE_DIR` names a new
//! directory beside it. `RDB_STUDIO_TEST_FULL` is a server whose database is
//! at its storage limit, `RDB_STUDIO_TEST_SHARD` a member of a Raft group.

mod common;

use common::{connected, send};
use iced::widget::text_editor;
use rdb_studio::app::{Message, Modal, Status, Studio, Tab};
use rdb_studio::dialect;
use rdb_studio::model::{BackupMark, BrokerReadForm, Flavor, RestoreKind};
use rdb_studio::views::broker::BrokerField;

async fn at(variable: &str) -> Option<Studio> {
    match std::env::var(variable) {
        Ok(url) => Some(connected(&url, Flavor::Rasterized).await),
        Err(_) => {
            eprintln!("skipped: {variable} is not set");
            None
        }
    }
}

async fn sql(studio: &Studio, sql: &str) -> rdb_studio::model::Grid {
    studio.session.as_ref().unwrap().query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn run(studio: &mut Studio, text: &str) {
    studio.editor = text_editor::Content::with_text(text);
    send(studio, Message::RunQuery).await;
}

fn mark(studio: &Studio, name: &str) -> Option<BackupMark> {
    studio.backup.as_ref().and_then(|b| b.mark(name)).cloned()
}

/// What the open dialog says; it must be one that asks.
fn asked(studio: &Studio) -> String {
    match &studio.modal {
        Some(Modal::Confirm { body, .. } | Modal::ConfirmRestore { body, .. }) => body.clone(),
        other => panic!("nothing was asked: {other:?} {:?}", studio.status),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mark_is_taken_restored_to_and_dropped() {
    let Some(mut studio) = at("RDB_STUDIO_TEST_1210").await else { return };
    if std::env::var("RDB_STUDIO_TEST_BACKUP").is_err() {
        return eprintln!("skipped: RDB_STUDIO_TEST_BACKUP is not set");
    }
    let directory = std::env::var("RDB_STUDIO_TEST_RESTORE_DIR").expect("a directory to restore into");
    let name = "studio live's mark";
    if let Ok(statement) = dialect::drop_mark_sql(name) {
        let _ = studio.session.as_ref().unwrap().query(&statement).await;
    }
    sql(&studio, "BACKUP DATABASE").await;
    send(&mut studio, Message::SelectTab(Tab::Backup)).await;
    let backup = studio.backup.as_ref().unwrap();
    assert!(backup.marks.is_some(), "this server has marks");
    assert!(backup.reports_sealing(), "{:?}", backup.status);

    send(&mut studio, Message::MarkName(name.into())).await;
    send(&mut studio, Message::TakeMark).await;
    assert!(asked(&studio).contains(name));
    assert_eq!(mark(&studio, name), None, "nothing is sent before it is agreed to");
    send(&mut studio, Message::ModalSubmit).await;
    assert!(studio.modal.is_none(), "{:?}", studio.modal_error);
    let taken = mark(&studio, name).expect("it is in the list");
    assert!(taken.archived && taken.restorable, "{taken:?}");
    assert_eq!((taken.shard, taken.map_digest), (None, None), "not a cluster");
    assert_eq!(studio.mark_name, "", "the box is for the next one");

    // A second of the same name is refused, and the dialog says why.
    send(&mut studio, Message::MarkName(name.into())).await;
    send(&mut studio, Message::TakeMark).await;
    send(&mut studio, Message::ModalSubmit).await;
    assert!(studio.modal_error.as_deref().is_some_and(|e| e.contains("exists")), "{:?}", studio.modal_error);
    send(&mut studio, Message::ModalCancel).await;

    send(&mut studio, Message::UseMark(name.into())).await;
    assert_eq!(studio.restore_kind, RestoreKind::Mark);
    send(&mut studio, Message::RestoreDir(directory.clone())).await;
    send(&mut studio, Message::RunRestore).await;
    let body = asked(&studio);
    assert!(body.contains(name) && body.contains(&taken.taken_at), "{body}");
    send(&mut studio, Message::ModalSubmit).await;
    let report = studio.restore_report.clone().unwrap_or_else(|| panic!("{:?}", studio.restore_error));
    assert!(report.files_restored > 0, "{report:?}");

    send(&mut studio, Message::DropMark(name.into())).await;
    assert!(mark(&studio, name).is_some());
    send(&mut studio, Message::ModalSubmit).await;
    assert_eq!(mark(&studio, name), None, "{:?}", studio.status);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_database_without_a_limit_is_not_warned_about() {
    let Some(mut studio) = at("RDB_STUDIO_TEST_1210").await else { return };
    send(&mut studio, Message::SelectTab(Tab::Overview)).await;
    let quota = studio.quota.as_ref().and_then(|q| q.first()).expect("SHOW DATABASE QUOTA answers");
    assert_eq!(quota.database, studio.current_database());
    assert!(quota.used > 0);
    assert!(!quota.is_full() && !quota.is_close() && quota.limit.is_none(), "{quota:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_database_says_so_and_counts_what_it_refused() {
    let Some(mut studio) = at("RDB_STUDIO_TEST_FULL").await else { return };
    send(&mut studio, Message::SelectTab(Tab::Overview)).await;
    let before = studio.quota.as_ref().and_then(|q| q.first()).cloned().expect("a quota");
    assert!(before.is_full(), "{before:?}");
    let e = studio.session.as_ref().unwrap().query("CREATE TABLE studio_live_more (id BIGINT PRIMARY KEY)").await;
    assert!(e.is_err_and(|e| e.contains("53100")), "a full database takes no table");
    send(&mut studio, Message::SelectTab(Tab::Storage)).await;
    let after = studio.quota.as_ref().and_then(|q| q.first()).cloned().expect("a quota");
    assert!(after.refused > before.refused, "{before:?} {after:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shards_group_is_read() {
    let Some(mut studio) = at("RDB_STUDIO_TEST_SHARD").await else { return };
    send(&mut studio, Message::SelectTab(Tab::Shards)).await;
    let shards = studio.shards.as_ref().unwrap();
    assert!(!shards.members.is_empty(), "{shards:?}");
    assert!(!shards.is_leaderless(), "{:?}", shards.members);
    assert_eq!(shards.members.iter().filter(|m| m.own).count(), 1);
    assert!(shards.clock.is_some());
}

/// Read with `SELECT`, a topic keeps every message for its subscribers; a
/// message sent in a block is there after the commit, and never without one.
#[tokio::test(flavor = "multi_thread")]
async fn a_topic_is_selected_and_a_message_waits_for_its_commit() {
    let Some(mut studio) = at("RDB_STUDIO_TEST_1210").await else { return };
    let topic = "studio_live_points";
    let _ = studio.session.as_ref().unwrap().query(&dialect::broker_drop_sql("TOPIC", topic)).await;
    sql(&studio, &format!("BROKER CREATE TOPIC '{topic}' PARTITIONS 1")).await;
    sql(&studio, &format!("BROKER CREATE SUBSCRIPTION 'reader' ON '{topic}' FROM EARLIEST")).await;
    sql(&studio, &format!("BROKER PUBLISH '{topic}' 'first'")).await;
    send(&mut studio, Message::SelectTab(Tab::Broker)).await;
    let broker = studio.broker.as_ref().unwrap();
    assert_eq!(broker.selects, Some(true));
    let backlog = |studio: &Studio| {
        let broker = studio.broker.as_ref().unwrap();
        broker.subscriptions.iter().find(|s| s.topic == topic && s.name == "reader").map(|s| (s.backlog, s.inflight, s.acked))
    };
    let waiting = backlog(&studio);
    assert_eq!(waiting, Some((1, 0, 0)));

    studio.broker_read = BrokerReadForm::default();
    send(&mut studio, Message::BrokerSelect(topic.into())).await;
    assert_eq!(studio.tab, Tab::Query);
    assert!(studio.results.is_empty(), "opened, not run");
    send(&mut studio, Message::RunQuery).await;
    assert_eq!(studio.query_error, None);
    assert_eq!(studio.results.len(), 1);

    let count = format!("SELECT count(*) AS n FROM broker_read('{topic}')");
    let messages = |grid: rdb_studio::model::Grid| grid.number(0, "n").unwrap();
    send(&mut studio, Message::BrokerField(BrokerField::PublishTarget, topic.into())).await;
    send(&mut studio, Message::BrokerField(BrokerField::PublishValue, "second".into())).await;
    send(&mut studio, Message::BrokerInTransaction).await;
    let script = studio.editor.text();
    assert_eq!(messages(sql(&studio, &count).await), 1, "opened, not run");
    run(&mut studio, &script.replace("COMMIT;", "ROLLBACK;")).await;
    assert_eq!(studio.query_error, None);
    assert_eq!(messages(sql(&studio, &count).await), 1, "rolled back");
    run(&mut studio, &script).await;
    assert_eq!(studio.query_error, None);
    assert_eq!(messages(sql(&studio, &count).await), 2);

    send(&mut studio, Message::SelectTab(Tab::Broker)).await;
    assert_eq!(backlog(&studio), Some((2, 0, 0)), "the SELECTs took nothing");
    sql(&studio, &dialect::broker_drop_sql("TOPIC", topic)).await;
}

/// 1.2.9 has none of it, and its pages are as they were.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_server_is_offered_none_of_it() {
    let Some(mut studio) = at("RDB_STUDIO_TEST_OLD").await else { return };
    for tab in [Tab::Backup, Tab::Overview, Tab::Storage, Tab::Shards, Tab::Broker] {
        send(&mut studio, Message::SelectTab(tab)).await;
        assert!(!matches!(studio.status, Status::Failed(_)), "{tab:?}: {:?}", studio.status);
    }
    assert_eq!(studio.quota, None);
    let backup = studio.backup.as_ref().unwrap();
    assert_eq!(backup.marks, None);
    assert!(!backup.reports_sealing());
    let shards = studio.shards.as_ref().unwrap();
    assert!(shards.members.is_empty() && shards.split.is_empty() && shards.clock.is_none());
    let broker = studio.broker.as_ref().unwrap();
    if !broker.topics.is_empty() {
        assert_eq!(broker.selects, Some(false));
    }
}
