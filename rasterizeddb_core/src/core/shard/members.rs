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
use std::sync::atomic::{AtomicBool, Ordering};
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

/// The members that have said yes, one id a line.
const FILE: &str = "members_read_named_rows";

struct Known {
    file: PathBuf,
    members: BTreeSet<NodeId>,
}

static KNOWN: std::sync::Mutex<Option<Known>> = std::sync::Mutex::new(None);
/// Whether every member that applies entries is known to read them.
static ALL: AtomicBool = AtomicBool::new(false);

fn known() -> std::sync::MutexGuard<'static, Option<Known>> {
    KNOWN.lock().unwrap_or_else(|e| e.into_inner())
}

/// The members of the group that are to say yes: all but this node and the
/// witnesses.
fn asked() -> Option<Vec<NodeId>> {
    let (group, node) = super::raft_apply::group()?;
    let s = group.status();
    let witnesses = group.witnesses();
    Some(s.voters.into_iter().chain(s.learners).filter(|id| *id != node && !witnesses.contains(id)).collect())
}

/// The first of `asked` that is not among `known`.
fn missing(asked: &[NodeId], known: &BTreeSet<NodeId>) -> Option<NodeId> {
    asked.iter().copied().find(|id| !known.contains(id))
}

/// Looks again at whether all have said yes: after an answer, and after the
/// members changed.
pub fn settle() {
    let all = match (asked(), known().as_ref()) {
        (Some(asked), Some(known)) => missing(&asked, &known.members).is_none(),
        _ => false,
    };
    ALL.store(all, Ordering::Release);
}

/// `Err`, with the reason, unless every member of this node's group reads
/// entries that name the rows of column-only tables. Cheap when they do.
pub fn all_know() -> Result<(), String> {
    if ALL.load(Ordering::Acquire) {
        return Ok(());
    }
    let Some(asked) = asked() else { return Ok(()) };
    let member = known().as_ref().map_or(asked.first().copied(), |k| missing(&asked, &k.members));
    match member {
        // (The next look makes it cheap.)
        None => Ok(()),
        Some(id) => Err(format!(
            "every member of the Raft group must run 1.2.10 or later for it, and member {id} has not said that it does"
        )),
    }
}

/// Whether a column-only table may have a key: 1.2.9 refuses one, and a member
/// of it would halt at the entry that makes it. Asked where the statement
/// is given, never where an entry is applied.
pub fn may_have_keys(table: &str) -> Result<(), String> {
    if !super::capture::active() || super::ownership::is_replica() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: a key on column-only table \"{table}\" is not supported yet: {why}"))
}

/// Whether a key of `table` may be `NULLS NOT DISTINCT`: 1.2.9 refuses one
/// too. Asked where the statement is given.
pub fn may_have_equal_nulls(table: &str) -> Result<(), String> {
    if !super::capture::active() || super::ownership::is_replica() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: UNIQUE NULLS NOT DISTINCT on \"{table}\" is not supported yet: {why}"))
}

/// Whether a generated column of `table` may be given another expression:
/// 1.2.9 does nothing about it and says it did. Asked where the statement is
/// given.
pub fn may_set_expression(table: &str) -> Result<(), String> {
    if !super::capture::active() || super::ownership::is_replica() {
        return Ok(());
    }
    all_know().map_err(|why| format!("0A000: ALTER COLUMN … SET EXPRESSION on \"{table}\" is not supported yet: {why}"))
}

/// Whether a column of `table` may be given another type in a session whose
/// time zone is not UTC: 1.2.9 has no zone to read the times in, and would
/// keep other instants. Asked where the statement is given.
pub fn may_change_type_in_a_zone(table: &str) -> Result<(), String> {
    if !super::capture::active() || super::ownership::is_replica() {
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

/// Member `id` is somewhere else now, and is asked again.
pub fn forget(id: NodeId) {
    if let Some(k) = known().as_mut()
        && k.members.remove(&id)
        && let Err(e) = keep(k)
    {
        log::warn!("raft: {}: {e}", k.file.display());
    }
    settle();
}

/// Asks member `id`: whether it reads such entries, or `Err` when it could
/// not be asked.
async fn ask(transport: &std::sync::Arc<RastcpTransport>, id: NodeId) -> Result<bool, String> {
    let answer = transport.request(id, QUESTION.to_vec()).await?;
    Ok(answer.first().is_some_and(|bits| bits & READS_NAMED_ROWS != 0))
}

/// Refuses a member about to join that says it runs an older release: it
/// would halt at the first entry it cannot read. One that is not up yet is
/// let in, and asked when it is.
pub async fn may_join(id: NodeId) -> Result<(), String> {
    let Some(transport) = super::raft_net::transport() else { return Ok(()) };
    match tokio::time::timeout(Duration::from_secs(5), ask(transport, id)).await {
        Ok(Ok(false)) => Err(format!(
            "55000: member {id} runs a release before 1.2.10, which cannot read every entry of this group; upgrade it first"
        )),
        _ => Ok(()),
    }
}

/// How often members that have not said yes are asked.
const EVERY: Duration = Duration::from_secs(5);

/// Begins to ask the group's members; after `raft_apply::install`. `dir`: the
/// group's own directory.
pub fn start(transport: std::sync::Arc<RastcpTransport>, dir: &std::path::Path) {
    let file = dir.join(FILE);
    let members = std::fs::read_to_string(&file).map(|t| t.lines().filter_map(|l| l.trim().parse().ok()).collect()).unwrap_or_default();
    *known() = Some(Known { file, members });
    settle();
    tokio::spawn(async move {
        let mut told = BTreeSet::new();
        loop {
            let open: Vec<NodeId> = {
                let known = known();
                let of = known.as_ref().map(|k| &k.members);
                asked().unwrap_or_default().into_iter().filter(|id| of.is_none_or(|k| !k.contains(id))).collect()
            };
            for id in open {
                match ask(&transport, id).await {
                    Ok(true) => {
                        if let Some(k) = known().as_mut()
                            && k.members.insert(id)
                            && let Err(e) = keep(k)
                        {
                            log::warn!("raft: {}: {e}", k.file.display());
                        }
                    }
                    Ok(false) if told.insert(id) => log::warn!(
                        "raft: member {id} runs a release before 1.2.10: UPDATE and DELETE of column-only tables are refused until it is upgraded"
                    ),
                    _ => {}
                }
            }
            // (Also when nobody was asked: the members may have changed.)
            settle();
            tokio::time::sleep(EVERY).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(answer()[0] & READS_NAMED_ROWS, READS_NAMED_ROWS);
        assert!(!Vec::<u8>::new().first().is_some_and(|bits| bits & READS_NAMED_ROWS != 0));
    }
}
