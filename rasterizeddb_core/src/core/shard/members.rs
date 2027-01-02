//! What the members of this node's Raft group can read.
//!
//! An entry a member cannot read halts it. The rows of a column-only table
//! are named in entries by what they held ([`Op::DeleteRows`]), which
//! 1.2.9 does not know, so nothing of the kind is proposed until every
//! member has said that it does: each asks the others in the background,
//! and until all have answered an UPDATE or a DELETE of such a table is
//! refused as before.
//!
//! What a member said is kept in a file of the group's directory: a member
//! that is down for a while does not take the statement away again. It is
//! asked anew when it is given another address. A witness is not asked: it
//! keeps entries and reads none.
//!
//! [`Op::DeleteRows`]: super::capture::Op

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use rasterizeddb_raft::NodeId;

use super::raft_net::RastcpTransport;

/// The question, where a Raft message is awaited. A build before it takes it
/// for a message it cannot read, and answers nothing.
pub const QUESTION: &[u8] = b"RDBCAPS1";

/// The answer's first byte, a bit for each: rows named by what they held.
const READS_NAMED_ROWS: u8 = 1;

/// What this build answers.
pub fn answer() -> Vec<u8> {
    vec![READS_NAMED_ROWS]
}

/// Whether `answer` is a yes. An older build gives an empty one, a newer one
/// may set more bits and add bytes.
fn is_yes(answer: &[u8]) -> bool {
    answer.first().is_some_and(|bits| bits & READS_NAMED_ROWS != 0)
}

/// The members that have said yes, one id a line.
const FILE: &str = "members_read_named_rows";

struct Known {
    file: PathBuf,
    members: BTreeSet<NodeId>,
}

static KNOWN: std::sync::Mutex<Option<Known>> = std::sync::Mutex::new(None);

fn known() -> std::sync::MutexGuard<'static, Option<Known>> {
    KNOWN.lock().unwrap_or_else(|e| e.into_inner())
}

/// The members of the group that are to say yes: all but this node and the
/// witnesses. `None`: this node is in no group, or does not know its members
/// yet.
fn asked() -> Option<Vec<NodeId>> {
    let (group, node) = super::raft_apply::group()?;
    let s = group.status();
    others(&s.voters, &s.learners, node, group.witnesses())
}

/// [`asked`] of a group of `voters` and `learners`. A group has a voter: with
/// none it has only just started and has not told its members, which is not
/// the same as having nobody to ask.
fn others(voters: &[NodeId], learners: &[NodeId], node: NodeId, witnesses: &[NodeId]) -> Option<Vec<NodeId>> {
    if voters.is_empty() {
        return None;
    }
    Some(voters.iter().chain(learners).copied().filter(|id| *id != node && !witnesses.contains(id)).collect())
}

/// The first of `asked` that is not among `known`.
fn missing(asked: &[NodeId], known: &BTreeSet<NodeId>) -> Option<NodeId> {
    asked.iter().copied().find(|id| !known.contains(id))
}

/// `Err`, with the reason, unless every member of this node's group reads
/// entries that name the rows of column-only tables. Looked up each time: a
/// member that has just joined counts at once.
pub fn all_know() -> Result<(), String> {
    #[cfg(test)]
    if let Some((asked, said)) = tests::group() {
        return all_said(&asked, Some(&said));
    }
    if super::raft_apply::group().is_none() {
        return Ok(());
    }
    let Some(asked) = asked() else {
        return Err("every member of the Raft group must run 1.3.0 or later for it, and this one has just started and does not know \
                    the others yet; retry"
            .to_string());
    };
    all_said(&asked, known().as_ref().map(|k| &k.members))
}

/// `Err` with the first of `asked` that is not among `known`; `None` before
/// what was kept is read.
fn all_said(asked: &[NodeId], known: Option<&BTreeSet<NodeId>>) -> Result<(), String> {
    match known.map_or(asked.first().copied(), |known| missing(asked, known)) {
        None => Ok(()),
        Some(id) => Err(format!(
            "every member of the Raft group must run 1.3.0 or later for it, and member {id} has not said that it does"
        )),
    }
}

/// Whether this node is given statements whose entries other members apply.
fn is_leading() -> bool {
    #[cfg(test)]
    if tests::group().is_some() {
        return true;
    }
    super::capture::active() && !super::ownership::is_replica()
}

/// Whether a column-only table may have a key: 1.2.9 refuses one, and a member
/// of it would halt at the entry that makes it. Asked where the statement
/// is given, never where an entry is applied.
pub fn may_have_keys(table: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: a key on column-only table \"{table}\" is not supported yet: {why}"))
}

/// Whether a key of `table` may be `NULLS NOT DISTINCT`: 1.2.9 refuses one
/// too. Asked where the statement is given.
pub fn may_have_equal_nulls(table: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: UNIQUE NULLS NOT DISTINCT on \"{table}\" is not supported yet: {why}"))
}

/// Whether `table` may have an exclusion constraint: 1.2.9 says it made one and
/// keeps nothing of it. Asked where the statement is given.
pub fn may_exclude(table: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: an EXCLUDE constraint on \"{table}\" is not supported yet: {why}"))
}

/// Whether `table` may have a DEFERRABLE key: the other members find a row by
/// its key as they apply an entry, and two rows may have one for a while.
/// Asked where the statement is given.
pub fn may_defer_keys(table: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    Err(format!("0A000: a DEFERRABLE key is not supported in a Raft group (\"{table}\")"))
}

/// Whether a generated column of `table` may be given another expression:
/// 1.2.9 does nothing about it and says it did. Asked where the statement is
/// given.
pub fn may_set_expression(table: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: ALTER COLUMN … SET EXPRESSION on \"{table}\" is not supported yet: {why}"))
}

/// Whether `table` may have a check or a generated column that asks more than
/// its row (`rql::asked`): 1.2.9 finds a query it cannot read in it. Asked
/// where the statement is given.
pub fn may_ask_for_a_row(table: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    all_know().map_err(|why| {
        format!(
            "0A000: a CHECK or a generated column of \"{table}\" that calls a function reading a table, or names the session, is not \
             supported yet: {why}"
        )
    })
}

/// Whether `text`, of a view, a policy or a table, may be kept with the name
/// of one function of several (`rql::overloads`): 1.2.9 has no function of
/// that name. Asked where the statement is given.
pub fn may_name_a_function(text: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: a call told by the types of its arguments in what is kept is not supported yet ({text}): {why}"))
}

/// Whether a column of `table` may be given another type in a session whose
/// time zone is not UTC: 1.2.9 has no zone to read the times in, and would
/// keep other instants. Asked where the statement is given.
pub fn may_change_type_in_a_zone(table: &str) -> Result<(), String> {
    if !is_leading() {
        return Ok(());
    }
    all_know().map_err(|why| {
        format!("0A000: ALTER COLUMN … TYPE on \"{table}\" in a session whose TimeZone is not UTC is not supported yet: {why}")
    })
}

/// Whether this member may keep the rows of its column-only tables where it
/// likes. Beside a member of an older release they stay in the row files,
/// where that one looks for them.
pub fn rows_may_move() -> bool {
    #[cfg(test)]
    if tests::group().is_some() {
        return all_know().is_ok();
    }
    !super::capture::active() || all_know().is_ok()
}

/// Whether the jobs that change what every member has (a partition that is
/// too old, one that becomes column-only) are this member's: one's, or each
/// would do them again.
pub fn does_upkeep() -> bool {
    super::raft_apply::group().is_none_or(|(group, _)| group.reads().serves())
}

fn keep(k: &Known) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = k.file.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp)?;
    for id in &k.members {
        writeln!(f, "{id}")?;
    }
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, &k.file)?;
    if let Some(dir) = k.file.parent() {
        crate::core::sync_path::sync_dir(dir)?;
    }
    Ok(())
}

/// What [`keep`] wrote; nobody where there is no file, or none to read.
fn kept(file: &std::path::Path) -> BTreeSet<NodeId> {
    std::fs::read_to_string(file).map(|t| t.lines().filter_map(|l| l.trim().parse().ok()).collect()).unwrap_or_default()
}

/// Member `id` is somewhere else now, and is asked again.
pub fn forget(id: NodeId) {
    if let Some(k) = known().as_mut()
        && k.members.remove(&id)
        && let Err(e) = keep(k)
    {
        log::warn!("raft: {}: {e}", k.file.display());
    }
}

/// Asks member `id`: whether it reads such entries, or `Err` when it could
/// not be asked.
async fn ask(transport: &std::sync::Arc<RastcpTransport>, id: NodeId) -> Result<bool, String> {
    Ok(is_yes(&transport.request(id, QUESTION.to_vec()).await?))
}

/// Refuses a member about to join that says it runs an older release: it
/// would halt at the first entry it cannot read. One that is not up yet is
/// let in, and asked when it is.
pub async fn may_join(id: NodeId) -> Result<(), String> {
    let Some(transport) = super::raft_net::transport() else { return Ok(()) };
    match tokio::time::timeout(Duration::from_secs(5), ask(transport, id)).await {
        Ok(Ok(false)) => Err(format!(
            "55000: member {id} runs a release before 1.3.0, which cannot read every entry of this group; upgrade it first"
        )),
        _ => Ok(()),
    }
}

/// How often members that have not said yes are asked: soon after the start
/// and after the members changed, then twice as long each time.
const SOONEST: Duration = Duration::from_millis(250);
const LATEST: Duration = Duration::from_secs(5);
/// How long one answer is awaited.
const ANSWER: Duration = Duration::from_secs(3);

/// Begins to ask the group's members; after `raft_apply::install`. `dir`: the
/// group's own directory.
pub fn start(transport: std::sync::Arc<RastcpTransport>, dir: &std::path::Path) {
    let file = dir.join(FILE);
    let members = kept(&file);
    *known() = Some(Known { file, members });
    tokio::spawn(async move {
        let mut told = BTreeSet::new();
        let mut before = Vec::new();
        let mut wait = SOONEST;
        loop {
            let open: Vec<NodeId> = {
                // (Not under `known`: it takes the group's lock.)
                let asked = asked().unwrap_or_default();
                let known = known();
                let of = known.as_ref().map(|k| &k.members);
                asked.into_iter().filter(|id| of.is_none_or(|k| !k.contains(id))).collect()
            };
            // All at once, and each kept as it comes: one that is down must
            // not keep what another said from being heard, which may itself
            // be down a moment later.
            let mut answers = tokio::task::JoinSet::new();
            for &id in &open {
                let transport = transport.clone();
                answers.spawn(async move { (id, tokio::time::timeout(ANSWER, ask(&transport, id)).await) });
            }
            while let Some(answer) = answers.join_next().await {
                match answer {
                    Ok((id, Ok(Ok(true)))) => {
                        if let Some(k) = known().as_mut()
                            && k.members.insert(id)
                            && let Err(e) = keep(k)
                        {
                            log::warn!("raft: {}: {e}", k.file.display());
                        }
                    }
                    Ok((id, Ok(Ok(false)))) if told.insert(id) => log::warn!(
                        "raft: member {id} runs a release before 1.3.0: UPDATE and DELETE of column-only tables are refused until it is upgraded"
                    ),
                    _ => {}
                }
            }
            wait = if open == before { (wait * 2).min(LATEST) } else { SOONEST };
            before = open;
            tokio::time::sleep(wait).await;
        }
    });
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    thread_local! {
        /// The members asked, and those that said yes, of the group this
        /// thread's test is the leader of.
        static GROUP: std::cell::RefCell<Option<(Vec<NodeId>, BTreeSet<NodeId>)>> = const { std::cell::RefCell::new(None) };
    }

    pub(super) fn group() -> Option<(Vec<NodeId>, BTreeSet<NodeId>)> {
        GROUP.with_borrow(Clone::clone)
    }

    /// Runs `what` as the leader of the members `asked`, of which `said` have
    /// said yes.
    pub(crate) fn as_leader<T>(asked: &[NodeId], said: &[NodeId], what: impl FnOnce() -> T) -> T {
        struct Over;
        impl Drop for Over {
            fn drop(&mut self) {
                GROUP.set(None);
            }
        }
        GROUP.set(Some((asked.to_vec(), said.iter().copied().collect())));
        let _over = Over;
        what()
    }

    /// Breaks when a group with a member of an older release takes a statement
    /// that member cannot apply, or one of this release alone refuses it.
    #[test]
    fn what_an_older_member_cannot_apply_waits_for_it() {
        let gates: [(fn(&str) -> Result<(), String>, &str); 7] = [
            (may_have_keys, "a key on column-only table \"t\""),
            (may_have_equal_nulls, "UNIQUE NULLS NOT DISTINCT on \"t\""),
            (may_exclude, "an EXCLUDE constraint on \"t\""),
            (may_set_expression, "SET EXPRESSION on \"t\""),
            (may_change_type_in_a_zone, "whose TimeZone is not UTC"),
            (may_ask_for_a_row, "a CHECK or a generated column of \"t\""),
            (may_name_a_function, "a call told by the types of its arguments"),
        ];
        for (gate, what) in gates {
            for (said, silent) in [(vec![], 2), (vec![2], 3), (vec![3], 2)] {
                let refused = as_leader(&[2, 3], &said, || gate("t")).unwrap_err();
                assert!(refused.starts_with("0A000: ") && refused.contains(what), "{refused}");
                assert!(refused.contains(&format!("member {silent} has not said")) && refused.contains("1.3.0"), "{refused}");
            }
            assert_eq!(as_leader(&[2, 3], &[2, 3], || gate("t")), Ok(()));
            // One that has left the group may still be known.
            assert_eq!(as_leader(&[2], &[2, 9], || gate("t")), Ok(()));
            // A node of no group.
            assert_eq!(gate("t"), Ok(()));
        }
        assert!(!as_leader(&[2, 3], &[2], rows_may_move));
        assert!(as_leader(&[2, 3], &[2, 3], rows_may_move));
    }

    /// Breaks when a member counts as having said yes before what was kept is
    /// read.
    #[test]
    fn nobody_is_known_before_the_file_is_read() {
        assert!(all_said(&[4, 5], None).unwrap_err().contains("member 4"));
        assert_eq!(all_said(&[], None), Ok(()));
    }

    /// Breaks when a member that is down after a restart takes the statements
    /// away again, or one with another address is not asked anew.
    #[test]
    fn what_a_member_said_is_kept_until_it_moves() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(FILE);
        assert!(kept(&file).is_empty());
        let said = Known { file: file.clone(), members: [2, 3, 11].into() };
        keep(&said).unwrap();
        assert_eq!(kept(&file), said.members);
        // (No other test has it: a node of no group does not look here.)
        *known() = Some(said);
        forget(3);
        forget(7);
        *known() = None;
        assert_eq!(kept(&file), [2, 11].into());
        std::fs::write(&file, "2\nx\n\n 5 \n").unwrap();
        assert_eq!(kept(&file), [2, 5].into());
    }

    /// Breaks when a node that has just started, and does not know its group's
    /// members yet, takes that for a group in which nobody is to be asked.
    #[test]
    fn a_group_that_has_not_told_its_members_has_not_said_yes() {
        assert_eq!(others(&[], &[], 1, &[]), None);
        assert_eq!(others(&[1], &[], 1, &[]), Some(vec![]));
        assert_eq!(others(&[1, 2, 3], &[4], 1, &[3]), Some(vec![2, 4]));
    }

    /// Breaks when one member that has not answered counts as having done so.
    #[test]
    fn every_member_must_have_said_yes() {
        let known: BTreeSet<NodeId> = [2, 3].into();
        assert_eq!(missing(&[2, 3], &known), None);
        assert_eq!(missing(&[], &known), None);
        assert_eq!(missing(&[2, 4, 5], &known), Some(4));
    }

    /// Breaks when the question can be read as a Raft message by a build that
    /// does not know it, or when an empty answer, which is what that build
    /// gives, is a yes.
    #[test]
    fn an_older_build_cannot_mistake_the_question() {
        assert!(rasterizeddb_raft::codec::decode_message(QUESTION).is_err());
        assert!(is_yes(&answer()));
        assert!(!is_yes(&[]) && !is_yes(&[READS_NAMED_ROWS << 1]));
        // One of a later release.
        assert!(is_yes(&[0xff, 1]));
    }
}
