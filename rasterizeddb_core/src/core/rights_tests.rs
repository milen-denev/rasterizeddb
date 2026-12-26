//! The notes of a statement's checks, and what an open asks of them. What a
//! whole statement does is `pgwire::relation_guard_tests`.

use super::*;

fn rights() -> StdArc<Rights> {
    Rights::of("worker", 7)
}

/// Each lock mode, and each verb, against each right.
#[test]
fn an_open_is_met_by_the_rights_it_needs() {
    let read = Need::Open(TableMode::AccessShare);
    let write = Need::Open(TableMode::RowExclusive);
    let share = Need::Open(TableMode::Share);
    let change = Need::Open(TableMode::AccessExclusive);
    for (need, enough, not_enough) in [
        (read, READ | CHANGE, WRITES | LOCK | HELD | FREE),
        (Need::Find, READ | WRITES | LOCK | CHANGE, HELD | FREE),
        (write, WRITES | LOCK | CHANGE, READ | HELD | FREE),
        (share, WRITES | LOCK | CHANGE, READ | HELD | FREE),
        (change, CHANGE, READ | WRITES | LOCK | HELD | FREE),
        (Need::Lock(TableMode::AccessShare), READ | WRITES | LOCK | CHANGE, HELD | FREE),
        (Need::Lock(TableMode::AccessExclusive), WRITES | LOCK | CHANGE, READ | HELD | FREE),
        (Need::Write(INSERT), INSERT | CHANGE, READ | UPDATE | DELETE | LOCK),
        (Need::Write(UPDATE), UPDATE | CHANGE, READ | INSERT | DELETE | LOCK),
        (Need::Write(DELETE), DELETE | CHANGE, READ | INSERT | UPDATE | LOCK),
    ] {
        for bit in (0..8).map(|n| 1u8 << n) {
            if enough & bit != 0 {
                assert!(need.met_by(bit, false), "{need:?} by {bit:#b}");
            }
            if not_enough & bit != 0 {
                assert!(!need.met_by(bit, false), "{need:?} by {bit:#b}");
            }
        }
        assert!(!need.met_by(0, false), "{need:?} by nothing");
        assert_eq!(need.met_by(0, true), matches!(need, Need::Lock(_)), "{need:?} by nothing");
    }
    // What the engine wrote reads what it writes.
    assert!(read.met_by(INSERT, true));
    assert!(!read.met_by(HELD | FREE, true));
    // A write the engine wrote out as another.
    assert!(Need::Write(DELETE).met_by(UPDATE, true));
    assert!(!Need::Write(DELETE).met_by(READ, true));
}

#[test]
fn nothing_is_allowed_until_it_is_noted() {
    let rights = rights();
    let read = Need::Open(TableMode::AccessShare);
    assert!(!rights.allows("t", read, false, false));
    rights.note("t", READ);
    assert!(rights.allows("t", read, false, false));
    assert!(rights.allows("T", read, false, false), "two relations never differ by case alone");
    assert!(!rights.allows("tt", read, false, false));
    assert!(!rights.allows("t", Need::Open(TableMode::RowExclusive), false, false));
    rights.note("T", UPDATE);
    assert!(rights.allows("t", Need::Write(UPDATE), false, false), "added to what was noted");
    assert!(rights.allows("t", read, false, false));
}

/// Rows are read only once it is known that no policy holds the role, or
/// that the statement's text is held to those that do.
#[test]
fn rows_wait_for_the_answer_about_policies() {
    let read = Need::Open(TableMode::AccessShare);
    let one = rights();
    one.note("t", READ);
    one.note("u", READ);
    assert!(!one.allows("t", read, false, true));
    assert!(one.allows("t", read, false, false), "the engine's own text is not held to them");
    one.note_held("t");
    assert!(one.allows("t", read, false, true));
    assert!(!one.allows("u", read, false, true));
    one.note_no_policy();
    assert!(one.allows("u", read, false, true));
    // Held is not allowed.
    let two = rights();
    two.note_held("t");
    assert!(!two.allows("t", read, false, true));
}

#[test]
fn the_switch_refuses_unless_told_otherwise() {
    for said in [None, Some(""), Some("refuse"), Some("no"), Some("0"), Some("of")] {
        assert_eq!(mode_of(said), Mode::Refuse, "{said:?}");
    }
    assert_eq!(mode_of(Some(" LOG ")), Mode::Log);
    assert_eq!(mode_of(Some("off")), Mode::Off);
    assert_eq!(mode_of(Some("shadow")), Mode::Shadow);
}

/// A step's scope ends with it, and one inside another is asked again.
#[tokio::test]
async fn a_step_is_unasked_only_while_it_runs() {
    let database = crate::replication::test_support::in_memory_database().await;
    let opens = Opens::new(rights(), &database, None, false, true, "SELECT 1");
    assert!(!armed());
    held(Runs::Asked(opens.clone()), async {
        assert!(armed());
        engine_step(Step::ForeignKey, async {
            assert!(!armed());
            held(Runs::Asked(opens.clone()), async { assert!(armed()) }).await;
            assert!(!armed());
        })
        .await;
        assert!(armed());
    })
    .await;
    assert!(!armed());
}

/// An open that could not be asked about is refused by the code of what
/// stopped the question, which a client may try again.
#[test]
fn a_question_that_failed_keeps_its_own_code() {
    use crate::pgwire::sqlstate_for;
    for why in [Why::NotAsked, Why::Policies] {
        assert_eq!(sqlstate_for(&refusal(Some("t"), Ok(why))), "42501");
        assert_eq!(sqlstate_for(&refusal(None, Ok(why))), "42501");
    }
    for (said, code) in [
        ("canceling statement due to user request", "57014"),
        ("canceling statement due to lock timeout", "55P03"),
        ("could not serialize access due to concurrent update", "40001"),
    ] {
        assert_eq!(sqlstate_for(&refusal(Some("t"), Err(said.to_string()))), code, "{said}");
    }
}

/// The engine's catalogues are opened by its own steps. A client's text that
/// names one opens it only where a rewrite put it there.
#[tokio::test]
async fn a_catalogue_is_opened_by_the_engine_alone() {
    let db = crate::replication::test_support::in_memory_database().await;
    let acl = privileges::ACL_TABLE;
    let roles = crate::auth::ROLE_TABLE;
    let (read, write) = (TableMode::AccessShare, TableMode::RowExclusive);
    let of_acl = format!("INSERT INTO {acl} SELECT * FROM {acl}");
    let of_roles = format!("SELECT * FROM {roles}");
    let mask = format!("SELECT r.name FROM (SELECT name, can_login, is_superuser FROM {roles}) AS r");
    let beside = format!("{mask}, {roles} x");
    let store = format!("SELECT n FROM {}t_1", crate::core::rql::rollups::STORE);
    let kept = store.rsplit(' ').next().unwrap().to_string();
    for (text, name, mode, engine_text, opened) in [
        (of_acl.as_str(), acl, read, false, false),
        (of_acl.as_str(), acl, write, false, false),
        (of_acl.as_str(), acl, write, true, true),
        ("SELECT * FROM t", acl, read, false, true),
        (of_roles.as_str(), roles, read, false, false),
        (mask.as_str(), roles, read, false, true),
        (mask.as_str(), roles, write, false, false),
        (beside.as_str(), roles, read, false, false),
        ("SELECT * FROM t", roles, read, false, true),
        (store.as_str(), kept.as_str(), read, false, true),
        (store.as_str(), kept.as_str(), write, false, false),
    ] {
        let of = || Opens::new(rights(), &db, None, engine_text, true, text);
        let ask = || async {
            match opens(&db, name, mode) {
                Some(asking) => asking.await,
                None => Ok(()),
            }
        };
        let asked = held(Runs::Asked(of()), ask()).await;
        assert_eq!(asked.is_ok(), opened, "{name} ({mode:?}) in {text}: {asked:?}");
        // (A step is told from where it is called: inside the statement.)
        let by_a_step = held(Runs::Asked(of()), async { engine_step(Step::Catalogue, ask()).await }).await;
        assert!(by_a_step.is_ok(), "{name} by a step: {by_a_step:?}");
        assert!(held(Runs::Asked(of().of_the_catalogues()), ask()).await.is_ok() || mode == write, "{name} by a front end");
    }
}

/// What a text names is never noted for another session's temporary table.
#[test]
fn another_sessions_temporary_table_is_never_noted() {
    let rights = rights();
    let read = Need::Open(TableMode::AccessShare);
    for (name, allowed) in [
        ("__cte_tmp_0000000000000007_t", true),
        ("__cte_tmp_0000000000000008_t", false),
        ("__CTE_TMP_0000000000000008_t", false),
        ("__cte_tmp_0_ab12", true),
    ] {
        rights.note(name, ALL | FREE);
        assert_eq!(rights.allows(name, read, false, true), allowed, "{name}");
    }
}

/// A refused open of a name the engine made does not tell it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_tells_no_name_the_engine_made() {
    let db = crate::replication::test_support::in_memory_database().await;
    let of = |name: &str| Opens::new(rights(), &db, None, false, false, &format!("SELECT * FROM {name}"));
    for name in ["__cte_tmp_0000000000000008_t", privileges::ACL_TABLE] {
        let e = of(name).ask(true, name, Need::Open(TableMode::AccessShare)).await.unwrap_err();
        assert_eq!(e, "permission denied for a relation this statement uses", "{name}");
    }
    let own = "__cte_tmp_0000000000000007_t";
    assert_eq!(of(own).ask(true, own, Need::Open(TableMode::AccessShare)).await, Ok(()));
}
