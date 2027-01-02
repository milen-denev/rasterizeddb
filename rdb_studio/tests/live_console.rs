//! The console driven through its messages against a server, where a slip
//! would write to the wrong place.
//!
//! ```sh
//! RDB_STUDIO_TEST_RDB=postgresql://user@host:5432/db \
//! RDB_STUDIO_TEST_PG=postgresql://user@host:5432/db \
//!   cargo test -p rdb_studio --test live_console
//! ```
//!
//! It makes and drops the database `studio_live_other` and the table
//! `studio_live_shared` in both, and on a native trust login the role
//! `studio_live_role` and the table `studio_live_role_table`.

mod common;

use common::{connected, send};
use iced::widget::text_editor;
use rdb_studio::app::{Message, Modal, Refresh, Status, Studio, Tab};
use rdb_studio::model::Flavor;

const OTHER: &str = "studio_live_other";
const SHARED: &str = "studio_live_shared";

async fn sql(studio: &Studio, sql: &str) -> rdb_studio::model::Grid {
    studio.session.as_ref().unwrap().query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn labels(studio: &Studio) -> Vec<String> {
    let grid = sql(studio, &format!("SELECT label FROM {SHARED} ORDER BY id")).await;
    (0..grid.rows.len()).map(|row| grid.value(row, "label").unwrap_or_default().to_string()).collect()
}

async fn fill(studio: &Studio, word: &str) {
    sql(studio, &format!("DROP TABLE IF EXISTS {SHARED}")).await;
    sql(studio, &format!("CREATE TABLE {SHARED} (id BIGINT PRIMARY KEY, label TEXT)")).await;
    sql(studio, &format!("INSERT INTO {SHARED} VALUES (1, '{word} 1'), (2, '{word} 2'), (3, '{word} 3')")).await;
}

fn servers() -> Vec<(&'static str, String, Flavor)> {
    [("RDB_STUDIO_TEST_RDB", Flavor::Rasterized), ("RDB_STUDIO_TEST_PG", Flavor::Postgres)]
        .into_iter()
        .filter_map(|(variable, flavor)| match std::env::var(variable) {
            Ok(url) => Some((variable, url, flavor)),
            Err(_) => {
                eprintln!("skipped: {variable} is not set");
                None
            }
        })
        .collect()
}

/// A native trust login runs as the profile's user. One that names nobody is
/// refused most pages as soon as the database has a role.
#[tokio::test(flavor = "multi_thread")]
async fn a_native_trust_login_is_the_profiles_user() {
    use rdb_studio::model::NativeLogin;
    let Ok(url) = std::env::var("RDB_STUDIO_TEST_RDB") else { return eprintln!("skipped: no server") };
    let profile = common::profile(&url, Flavor::Rasterized);
    if profile.login != NativeLogin::Trust || profile.user.is_empty() {
        return eprintln!("skipped: not a native trust login");
    }
    let first = connected(&url, Flavor::Rasterized).await;
    let _ = first.session.as_ref().unwrap().query("DROP ROLE studio_live_role").await;
    sql(&first, "CREATE ROLE studio_live_role LOGIN PASSWORD 'not used'").await;
    let table = "studio_live_role_table";
    sql(&first, &format!("DROP TABLE IF EXISTS {table}")).await;
    sql(&first, &format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, label TEXT)")).await;
    sql(&first, &format!("INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")).await;

    let mut studio = connected(&url, Flavor::Rasterized).await;
    let who = sql(&studio, "SELECT current_user AS who").await;
    assert_eq!(who.value(0, "who"), Some(profile.user.as_str()));
    send(&mut studio, Message::SelectTable(table.into())).await;
    assert_eq!(studio.columns_error, None);
    assert_eq!((studio.columns.len(), studio.data.rows.len()), (2, 3), "{:?}", studio.status);
    send(&mut studio, Message::SelectTab(Tab::Sessions)).await;
    let own = studio.monitor.snapshot.as_ref().unwrap().sessions.iter().find(|s| s.own).cloned();
    assert_eq!(own.map(|s| s.role).as_deref(), Some(profile.user.as_str()));

    sql(&studio, &format!("DROP TABLE {table}")).await;
    sql(&studio, "DROP ROLE studio_live_role").await;
}

/// Two databases with a table of the same name: after the switch nothing of
/// the first is on screen, and an edit is written where the rows are from.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_database_leaves_nothing_behind() {
    for (variable, url, flavor) in servers() {
        let mut studio = connected(&url, flavor).await;
        let home = studio.session.as_ref().unwrap().database.clone();
        let made = studio.session.as_ref().unwrap().query(&format!("CREATE DATABASE {OTHER}")).await;
        if let Err(e) = made {
            assert!(e.contains("exists"), "{variable}: {e}");
        }
        fill(&studio, "home").await;
        send(&mut studio, Message::RefreshAll).await;
        send(&mut studio, Message::SelectTab(Tab::Data)).await;
        send(&mut studio, Message::SelectTable(SHARED.into())).await;
        assert_eq!(studio.data.value(1, "label"), Some("home 2"), "{variable}");

        // Asked for, and not yet answered: the page of the first database.
        let late = studio.update(Message::SelectTable(SHARED.into()));
        let open = Message::BeginEdit { row: 1, column: 1 };
        send(&mut studio, open).await;

        studio.form.database = OTHER.into();
        send(&mut studio, Message::Connect).await;
        assert_eq!(studio.session.as_ref().unwrap().database, OTHER, "{variable}: {:?}", studio.status);
        assert!(studio.editing.is_none(), "{variable}");
        assert!(
            studio.selected_table.as_deref() != Some(SHARED) || studio.data.rows.is_empty(),
            "{variable}: the first database's rows are still on screen"
        );
        fill(&studio, "other").await;
        send(&mut studio, Message::RefreshAll).await;
        send(&mut studio, Message::SelectTable(SHARED.into())).await;
        common::settle(&mut studio, late).await;
        assert_eq!(studio.data.value(1, "label"), Some("other 2"), "{variable}: a late answer took over");

        send(&mut studio, Message::BeginEdit { row: 1, column: 1 }).await;
        send(&mut studio, Message::EditValue("edited".into())).await;
        send(&mut studio, Message::CommitEdit).await;
        assert_eq!(labels(&studio).await, ["other 1", "edited", "other 3"], "{variable}");

        // Back, through the sidebar's message.
        send(&mut studio, Message::SelectDatabase(home.clone())).await;
        assert_eq!(studio.session.as_ref().unwrap().database, home, "{variable}: {:?}", studio.status);
        assert_eq!(labels(&studio).await, ["home 1", "home 2", "home 3"], "{variable}");

        // A database that is not there: the session stays, and so does its
        // name in the form.
        send(&mut studio, Message::SelectDatabase("studio_live_nowhere".into())).await;
        assert!(matches!(studio.status, Status::Failed(_)), "{variable}: {:?}", studio.status);
        assert_eq!((studio.form.database.as_str(), studio.session.as_ref().unwrap().database.as_str()), (&*home, &*home));

        sql(&studio, &format!("DROP TABLE {SHARED}")).await;
        let mut dropped = Err(String::new());
        for _ in 0..50 {
            dropped = studio.session.as_ref().unwrap().query(&format!("DROP DATABASE {OTHER}")).await.map(|_| ());
            if dropped.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        dropped.unwrap_or_else(|e| panic!("{variable}: {e}"));
    }
}

/// What drops something or writes a whole table is asked about, and nothing
/// is sent before the answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_whole_table_write_is_asked_about_first() {
    const TABLE: &str = "studio_live_asked";
    for (variable, url, flavor) in servers() {
        let mut studio = connected(&url, flavor).await;
        sql(&studio, &format!("DROP TABLE IF EXISTS {TABLE}")).await;
        sql(&studio, &format!("CREATE TABLE {TABLE} (id BIGINT PRIMARY KEY, label TEXT)")).await;
        sql(&studio, &format!("INSERT INTO {TABLE} VALUES (1, 'a'), (2, 'b')")).await;
        let count = |studio: &Studio| {
            let session = studio.session.clone().unwrap();
            async move { session.query(&format!("SELECT count(*) AS n FROM {TABLE}")).await.unwrap().number(0, "n") }
        };

        studio.editor = text_editor::Content::with_text(&format!("DELETE FROM {TABLE}"));
        send(&mut studio, Message::RunQuery).await;
        assert!(matches!(studio.modal, Some(Modal::ConfirmRun { .. })), "{variable}");
        send(&mut studio, Message::ModalCancel).await;
        assert_eq!(count(&studio).await, Some(2), "{variable}: nothing before the answer");
        send(&mut studio, Message::RunQuery).await;
        send(&mut studio, Message::ModalToggle(rdb_studio::app::ModalField::Forget, true)).await;
        send(&mut studio, Message::ModalSubmit).await;
        assert_eq!((count(&studio).await, studio.query_error.clone()), (Some(0), None), "{variable}");
        // Not asked again on this connection.
        send(&mut studio, Message::RunQuery).await;
        assert!(studio.modal.is_none(), "{variable}");

        // A row the server refuses stays in the form with the reason.
        sql(&studio, &format!("INSERT INTO {TABLE} VALUES (1, 'a')")).await;
        send(&mut studio, Message::RefreshAll).await;
        send(&mut studio, Message::SelectTab(Tab::Data)).await;
        send(&mut studio, Message::SelectTable(TABLE.into())).await;
        send(&mut studio, Message::BeginInsert).await;
        send(&mut studio, Message::InsertValue(0, "1".into())).await;
        send(&mut studio, Message::InsertValue(1, "typed".into())).await;
        send(&mut studio, Message::CommitInsert).await;
        assert!(studio.row_error.is_some(), "{variable}: {:?}", studio.status);
        assert_eq!(studio.inserting.as_ref().unwrap()[1], "typed", "{variable}");
        send(&mut studio, Message::InsertValue(0, "2".into())).await;
        send(&mut studio, Message::CommitInsert).await;
        assert!(studio.inserting.is_none(), "{variable}: {:?}", studio.row_error);
        assert_eq!(count(&studio).await, Some(2), "{variable}");

        // A dialog's statement that is refused: the dialog stays, and says so.
        send(
            &mut studio,
            Message::Confirm {
                title: "Drop table".into(),
                body: String::new(),
                statement: "DROP TABLE studio_live_no_such".into(),
                refresh: Refresh::Tables,
            },
        )
        .await;
        send(&mut studio, Message::ModalSubmit).await;
        assert!(studio.modal.is_some() && studio.modal_error.is_some(), "{variable}: {:?}", studio.status);
        send(&mut studio, Message::ModalCancel).await;
        sql(&studio, &format!("DROP TABLE {TABLE}")).await;
    }
}
