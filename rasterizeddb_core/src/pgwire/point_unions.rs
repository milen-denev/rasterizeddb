//! `SELECT a FROM t WHERE id = 1 UNION ALL SELECT a FROM t WHERE id = 2`: a
//! `UNION ALL` of point reads of one table, answered as each of them is.
//!
//! Alone, such a read runs from its learned parse on the express lane
//! (`core::rql::express`). Together they went through everything a set
//! operation does to the types, names and scales of its branches, each of
//! which was then planned from its text: ten times the work of the reads.
//! Branches that write the same list over the same table differ in none of
//! that, so their rows one after another are the answer.
//!
//! Each branch reads from the parse learned for its own text, which a
//! statement of that text alone would use; where there is none yet, the
//! branch is run once by itself to teach it. The rows are those of one
//! moment, as a statement's are: when a transaction began or ended between
//! two of the reads, all are read again.

use super::*;
use crate::core::sql_scan::is_identifier_byte;

/// The most branches answered this way, and the longest text looked at.
const MOST_BRANCHES: usize = 16;
const MOST_TEXT: usize = 8 * 1024;

/// How many times a branch is run by itself to learn its parse, before the
/// statement is left to the set operation's path.
const MOST_LESSONS: u8 = 6;

/// One branch: its text, its template and its values as written.
pub(crate) struct Branch<'q> {
    text: &'q str,
    template: StdArc<str>,
    literals: Vec<String>,
    /// The table it reads, and the columns it compares with its values.
    table: &'q str,
    compared: Vec<String>,
}

/// The columns a template's filter compares with its values, when it is
/// `a = $1 [AND b = $2 …]` and nothing else.
fn compared(filter: &str) -> Option<Vec<String>> {
    let mut rest = filter.trim();
    let mut columns = Vec::new();
    loop {
        let name = rest.bytes().take_while(|b| is_identifier_byte(*b)).count();
        if name == 0 {
            return None;
        }
        columns.push(rest[..name].to_string());
        rest = rest[name..].trim_start().strip_prefix('=')?.trim_start().strip_prefix('$')?;
        rest = rest.trim_start_matches(|c: char| c.is_ascii_digit());
        if rest.trim().is_empty() {
            return Some(columns);
        }
        let and = rest.trim_start();
        if and.len() == rest.len() || !and.get(..3)?.eq_ignore_ascii_case("AND") || !and[3..].starts_with(|c: char| c.is_ascii_whitespace()) {
            return None;
        }
        rest = and[3..].trim_start();
    }
}

/// Whether the columns `branch` compares hold a unique key of its table:
/// asked before it is run by itself, so that no scan is ever run twice.
fn by_key(database: &Arc<Database>, branch: &Branch<'_>) -> bool {
    // A column table's reads never take the express lane.
    #[cfg(feature = "columnar")]
    if crate::core::columnar::exec::wants(database, branch.text) {
        return false;
    }
    let keys = match database.relation(branch.table) {
        Some(crate::core::database::Relation::Plain(table)) => table.point_indexes(),
        Some(crate::core::database::Relation::Partitioned(table)) => match table.open_partitions_now().into_iter().next() {
            Some((_, part)) => part.point_indexes(),
            None => return false,
        },
        _ => return false,
    };
    keys.is_ok_and(|keys| {
        keys.iter().any(|key| key.iter().all(|(_, _, name)| branch.compared.iter().any(|c| c.eq_ignore_ascii_case(name))))
    })
}

/// The branches of `sql` when it is a `UNION ALL` of reads that write the
/// same list over the same table and nothing around them; `None` for any
/// other statement.
pub(crate) fn branches(sql: &str) -> Option<Vec<Branch<'_>>> {
    if sql.len() > MOST_TEXT || !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"UNION") {
        return None;
    }
    let text = sql.trim().trim_end_matches(';').trim_end();
    let bytes = text.as_bytes();
    let mut spans: Vec<(usize, usize)> = Vec::new();
    // The branch's start, and where its list and table end.
    let (mut start, mut head_end) = (0, None);
    let mut heads: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' | b'"' => {
                i = crate::core::sql_scan::skip_quoted(bytes, i)?.max(i + 1);
                continue;
            }
            // A subquery, a call, a comment, another statement.
            b'(' | b'$' | b';' => return None,
            b'-' if bytes.get(i + 1) == Some(&b'-') => return None,
            b'/' if bytes.get(i + 1) == Some(&b'*') => return None,
            _ if !is_identifier_byte(b) => {
                i += 1;
                continue;
            }
            _ => {}
        }
        let from = i;
        while i < bytes.len() && is_identifier_byte(bytes[i]) {
            i += 1;
        }
        let word = &text[from..i];
        let is = |w: &str| word.eq_ignore_ascii_case(w);
        if is("WHERE") {
            head_end = head_end.or(Some(from));
        } else if is("UNION") {
            let rest = text[i..].trim_start();
            if !(rest.len() > 3 && rest.as_bytes()[..3].eq_ignore_ascii_case(b"ALL") && rest.as_bytes()[3].is_ascii_whitespace()) {
                return None;
            }
            spans.push((start, from));
            heads.push(head_end.take()?);
            i = text.len() - rest.len() + 3;
            start = i;
        } else if ["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "INTERSECT", "EXCEPT", "INTO", "JOIN", "GROUP"].iter().any(|w| is(w)) {
            // The statement's own clauses, or a branch that is no point read.
            return None;
        }
    }
    spans.push((start, text.len()));
    heads.push(head_end?);
    if !(2..=MOST_BRANCHES).contains(&spans.len()) {
        return None;
    }
    let head = |n: usize| text[spans[n].0..heads[n]].trim();
    if (1..spans.len()).any(|n| head(n) != head(0)) {
        return None;
    }
    // One table by its plain name, after the list.
    let first = text[spans[0].0..heads[0]].trim();
    let table = first.rsplit(|c: char| c.is_ascii_whitespace()).next()?;
    let list = first[..first.len() - table.len()].trim_end();
    if !list.rsplit(|c: char| c.is_ascii_whitespace()).next()?.eq_ignore_ascii_case("FROM")
        || table.is_empty()
        || !table.bytes().all(is_identifier_byte)
    {
        return None;
    }
    spans
        .into_iter()
        .zip(heads.iter().copied())
        .map(|((from, to), filter)| {
            let branch = text[from..to].trim();
            // The template differs from the text in the filter alone.
            let filter = filter - from - (text[from..to].len() - text[from..to].trim_start().len()) + "WHERE".len();
            let (template, literals) = text_template(branch)?;
            let compared = compared(template.get(filter..)?)?;
            Some(Branch { text: branch, template: template.into(), literals, table, compared })
        })
        .collect()
}

/// What the branches' learned parses make of the statement.
pub(crate) enum Asked {
    /// Its answer, and what describes it.
    Rows { answer: Vec<u8>, fields: Option<LearnedFields>, scales: Option<LearnedScales>, text_typed: bool },
    /// This branch has no learned parse yet.
    Unlearned(usize),
    /// Nothing: the statement runs as any other.
    Declined,
}

/// Reads every branch from its learned parse in `shapes`.
pub(super) fn ask(database: &Arc<Database>, shapes: &HashMap<StdArc<str>, TextShape>, branches: &[Branch<'_>]) -> Asked {
    let generation = database.schema_generation.load(std::sync::atomic::Ordering::Acquire);
    let mut plans = Vec::with_capacity(branches.len());
    for (n, branch) in branches.iter().enumerate() {
        let shape = shapes
            .get(&*branch.template)
            .filter(|shape| std::ptr::eq(shape.generations.as_ptr(), StdArc::as_ptr(&database.schema_generation)));
        let Some(shape) = shape else {
            return if by_key(database, branch) { Asked::Unlearned(n) } else { Asked::Declined };
        };
        let teaches = shape.lessons.0 != generation || shape.lessons.1 < MOST_LESSONS;
        let written: smallvec::SmallVec<[&str; 4]> = branch.literals.iter().map(String::as_str).collect();
        match express_plan(&shape.prepared, database, generation, &written) {
            Some((learned, plan)) => plans.push((learned, plan, written)),
            None => {
                let waits = match &shape.prepared {
                    PreparedSelect::Unknown | PreparedSelect::Retry(_) => true,
                    PreparedSelect::Candidate(_) => true,
                    // One made before the table changed.
                    PreparedSelect::Ready(l) if l.generation != generation => true,
                    // Its key is not checked yet.
                    PreparedSelect::Ready(l) if matches!(l.index, LearnedIndex::Pending { .. }) => true,
                    // One whose value was the same every time so far.
                    PreparedSelect::Ready(l) => {
                        l.pinned.iter().zip(branch.literals.iter().zip(&l.literals)).any(|(pin, (now, first))| *pin && now != first)
                    }
                    PreparedSelect::Ineligible => false,
                };
                return if waits && teaches && by_key(database, branch) { Asked::Unlearned(n) } else { Asked::Declined };
            }
        }
    }
    let Some((first, plan, _)) = plans.first() else { return Asked::Declined };
    for _ in 0..4 {
        let moment = database.transactions.lane_moment();
        let mut answer = vec![2u8];
        for (_, plan, written) in &plans {
            match plan.run(database, written) {
                Some(rows) => answer.extend_from_slice(&rows[1..]),
                None => return Asked::Declined,
            }
        }
        if database.transactions.lane_moment() == moment {
            return Asked::Rows { answer, fields: first.fields.clone(), scales: first.scales.clone(), text_typed: plan.text_typed };
        }
    }
    Asked::Declined
}

/// Counts a run of `branch` by itself.
pub(super) fn note_lesson(database: &Arc<Database>, shapes: &mut HashMap<StdArc<str>, TextShape>, branch: &Branch<'_>) {
    let generation = database.schema_generation.load(std::sync::atomic::Ordering::Acquire);
    text_shape_slot(shapes, database, &branch.template);
    if let Some(shape) = shapes.get_mut(&*branch.template) {
        let before = if shape.lessons.0 == generation { shape.lessons.1 } else { 0 };
        shape.lessons = (generation, before.saturating_add(1));
    }
}

impl Branch<'_> {
    pub(crate) fn text(&self) -> &str {
        self.text
    }
}

/// Runs `branch` as a statement of its own whose rows go nowhere.
fn teach<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    branch: &'a str,
) -> std::pin::Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let mut sink = std::io::Cursor::new(Vec::<u8>::new());
        internal_run(Box::pin(execute_text_statement(database, state, &mut sink, branch))).await
    })
}

/// The answer of `query`, a statement of the session outside a transaction,
/// when it is a `UNION ALL` of point reads; `None` leaves it to the
/// statement path, with nothing of it done. The caller has found that it
/// names no temporary table, no catalogue and no encrypted column.
pub(super) async fn answer(
    database: &Arc<Database>,
    state: &mut SessionState,
    query: &str,
) -> io::Result<Option<(Vec<u8>, Option<LearnedFields>, Option<LearnedScales>)>> {
    if state.transaction.is_some()
        || state.view_internal
        || state.partition_internal
        // A native statement in a session made for it alone, which has
        // learned nothing: that path has its own way here.
        || state.native_capture
        || !crate::core::rql::express::enabled()
        || !pgwire_express_on()
        || !text_shapes_on().load(std::sync::atomic::Ordering::Relaxed)
        || crate::core::policy_hooks::installed()
    {
        return Ok(None);
    }
    let Some(branches) = branches(query) else { return Ok(None) };
    if catalogue_guard(state, query).is_some()
        || crate::core::column_crypto::guard(database, query).is_err()
        || privilege_statements::check(database, state, query).await.is_some()
    {
        return Ok(None);
    }
    if !state.principal.may_administer() {
        let actor = crate::core::rql::policies::Actor { role: &state.principal.name, superuser: false };
        if !matches!(crate::core::rql::policies::context(database, query, &actor, None).await, Ok(None)) {
            return Ok(None);
        }
    }
    #[cfg(feature = "query_stats")]
    let clock = crate::core::query_stats::express_begin();
    // A parse is learned from two runs, and from another value.
    for _ in 0..branches.len() + 2 {
        match ask(database, &state.text_shapes, &branches) {
            Asked::Rows { answer, fields, scales, .. } => {
                state.statement_failed = false;
                state.statement_error = None;
                state.statement_sqlstate = None;
                state.error_text.clear();
                state.error_text.push_str(query);
                crate::idle_trim::express_statement();
                PGWIRE_EXPRESS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                #[cfg(feature = "query_stats")]
                if let Some(clock) = clock {
                    let rows = crate::core::row::row::count_serialized_rows(&answer[1..]);
                    let stats = statement_stats(state, &branches);
                    crate::core::query_stats::express_finish(clock, &stats, rows, query, &state.database_name, &state.principal.name);
                }
                return Ok(Some((answer, fields, scales)));
            }
            Asked::Unlearned(n) => {
                note_lesson(database, &mut state.text_shapes, &branches[n]);
                teach(database, state, branches[n].text).await?;
                if state.statement_failed {
                    return Ok(None);
                }
            }
            Asked::Declined => return Ok(None),
        }
    }
    Ok(None)
}

/// What the statement log keeps of the statement's shape: with the first
/// branch's, when every branch has the same template.
#[cfg(feature = "query_stats")]
fn statement_stats(state: &mut SessionState, branches: &[Branch<'_>]) -> StdArc<crate::core::query_stats::ShapeStats> {
    let same = branches.iter().all(|b| b.template == branches[0].template);
    match state.text_shapes.get_mut(&*branches[0].template) {
        Some(shape) if same => {
            if let Some((_, stats)) = shape.unions.iter().find(|(n, _)| *n == branches.len()) {
                return stats.clone();
            }
            let stats = StdArc::new(crate::core::query_stats::ShapeStats::default());
            shape.unions.push((branches.len(), stats.clone()));
            stats
        }
        _ => StdArc::new(crate::core::query_stats::ShapeStats::default()),
    }
}

#[cfg(test)]
mod tests {
    use super::branches;

    #[test]
    fn a_union_of_point_reads_is_told_from_any_other() {
        let read = |sql: &str| branches(sql).map(|b| b.iter().map(|b| (b.template.to_string(), b.literals.clone())).collect::<Vec<_>>());
        let one = "SELECT v FROM t WHERE id = $1".to_string();
        assert_eq!(
            read("SELECT v FROM t WHERE id = 5 UNION ALL SELECT v FROM t WHERE id = 'UNION x';"),
            Some(vec![(one.clone(), vec!["5".to_string()]), (one, vec!["'UNION x'".to_string()])])
        );
        for sql in [
            "SELECT v FROM t WHERE id = 5",
            "SELECT v FROM t WHERE id = 5 UNION SELECT v FROM t WHERE id = 6",
            "SELECT v FROM t WHERE id = 5 UNION ALL SELECT w FROM t WHERE id = 6",
            "SELECT v FROM t WHERE id = 5 UNION ALL SELECT v FROM u WHERE id = 6",
            "SELECT v FROM t WHERE id = 5 UNION ALL SELECT v FROM t WHERE id = 6 ORDER BY 1",
            "SELECT v FROM t WHERE id = 5 UNION ALL SELECT v FROM t WHERE id = 6 LIMIT 1",
            "SELECT v FROM t WHERE id = 5 UNION ALL SELECT v FROM t",
            "SELECT v FROM t WHERE id > 5 UNION ALL SELECT v FROM t WHERE id > 6",
            "SELECT v FROM t WHERE id = 5 OR a = 2 UNION ALL SELECT v FROM t WHERE id = 6 OR a = 2",
            "SELECT v FROM t, u WHERE id = 5 UNION ALL SELECT v FROM t, u WHERE id = 6",
            "SELECT v FROM t WHERE id = 5 UNION ALL (SELECT v FROM t WHERE id = 6)",
            "SELECT v FROM t WHERE id = 5 UNION ALL SELECT v FROM t WHERE id = 6 EXCEPT SELECT v FROM t WHERE id = 7",
        ] {
            assert_eq!(read(sql), None, "{sql}");
        }
    }
}
