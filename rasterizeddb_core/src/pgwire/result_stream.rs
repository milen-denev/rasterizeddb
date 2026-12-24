//! Sends a plain read's rows as its scan makes them
//! (`core::row::row_stream`): the description and the `DataRow`s from the
//! chunks the scan hands over, then what is left in the executor's answer.

use super::*;
use crate::core::row::row_stream::{self, RowStream, Statement};

/// What the rows go out under, known before the read runs.
pub(super) struct Description<'a> {
    pub fields: Option<std::borrow::Cow<'a, [(String, DbType)]>>,
    pub scales: Option<std::borrow::Cow<'a, [u32]>>,
    /// The statement and the shape epoch it was described at: described
    /// again if a table changed while the statement waited for its lock.
    /// `None` where the read itself refuses to run then (a learned parse).
    pub of: Option<(&'a QueryPurpose, u64)>,
}

/// The stream for `purpose`, when its rows may go out as they are scanned.
pub(super) fn stream_for(state: &SessionState, purpose: &QueryPurpose) -> Option<(StdArc<RowStream>, tokio::sync::mpsc::Receiver<Vec<u8>>)> {
    // A native session takes the answer whole; a statement that may be run
    // again must not have sent anything.
    if !row_stream::enabled() || state.native_capture || state.defer_conflict {
        return None;
    }
    let statement = match purpose {
        QueryPurpose::QueryRows(q) if !q.table_name.is_empty() => Statement::Text(q.query.clone()),
        QueryPurpose::PreparedRows(p)
            if p.point.is_none()
                && p.query_row.limit.is_none()
                && p.query_row.written_limit.is_none()
                && p.query_row.order_by.is_none()
                && p.query_row.aggregate.is_none() =>
        {
            Statement::Learned
        }
        _ => return None,
    };
    Some(RowStream::new(statement))
}

/// How a read that may stream ended.
pub(super) enum Ended {
    /// Nothing was sent: its answer is sent as any other.
    Unsent(Vec<u8>),
    /// The client was answered: with the rows, or with an error after some.
    Answered,
}

/// Why the rows stopped going out before the read ended.
enum Stopped {
    /// The client was told other columns than these.
    Shape,
    /// The statement's description could not be made again.
    Undescribed(&'static str, String),
    /// The scan's rows, or a value in one, are damaged.
    Damaged(&'static str, String),
    /// The connection failed.
    Io(io::Error),
}

/// Runs `read` with `rows` in scope and sends the chunks that arrive.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run<S, F>(
    database: &Arc<Database>,
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    (rows, mut chunks): (StdArc<RowStream>, tokio::sync::mpsc::Receiver<Vec<u8>>),
    read: F,
    mut under: Description<'_>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<Ended>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: std::future::Future<Output = Vec<u8>>,
{
    let mut sent: Option<usize> = None;
    let rest = StdArc::new(super::result_rest::Rest::new(database));
    rows.rest_to(Box::new({
        let rest = rest.clone();
        move |chunk: &[u8]| rest.put(chunk)
    }));
    // Whether the rest is the client's. Known before the chunks end: they end
    // when the read has returned. A read that failed has given it the rows
    // before the error, and who takes them in parts is to have them all.
    let wanted = std::sync::atomic::AtomicBool::new(false);
    let read = async {
        let answer = rows.settle(read.await);
        let failed_late = answer.first() == Some(&3) && crate::core::row::late_error::watched();
        wanted.store(answer.first() == Some(&2) || failed_late, std::sync::atomic::Ordering::Relaxed);
        answer
    };
    // Polled together with the read, never in turn: a client slow to take a
    // chunk must not keep the read from ending, nor its scan from noticing.
    let send = async {
        // The chunk of the rest that is next, once the scan is over.
        let mut resting: Option<usize> = None;
        loop {
            let chunk = match resting {
                None => match chunks.recv().await {
                    Some(chunk) => chunk,
                    None if !rest.is_empty() && wanted.load(std::sync::atomic::Ordering::Relaxed) => {
                        resting = Some(0);
                        continue;
                    }
                    None => break,
                },
                Some(i) => {
                    // A client that no longer wants the rest gets no more.
                    if let Some(why) = crate::core::cancel::tripped() {
                        let message = why.eval_error().to_string();
                        return Some(Stopped::Damaged(sqlstate_for(&message), message));
                    }
                    let rest = rest.clone();
                    let read = tokio::task::spawn_blocking(move || rest.chunk(i)).await;
                    match read.unwrap_or_else(|e| Some(Err(e.to_string()))) {
                        Some(Ok(chunk)) => {
                            resting = Some(i + 1);
                            chunk
                        }
                        Some(Err(message)) => return Some(Stopped::Damaged("58030", message)),
                        None => break,
                    }
                }
            };
            let step: Result<usize, Stopped> = async {
                if sent.is_none() {
                    if let Some((purpose, epoch)) = under.of
                        && database.shape_epoch() != epoch
                    {
                        let (fields, scales) = result_description(database, purpose).map_err(|(code, e)| Stopped::Undescribed(code, e))?;
                        under.fields = fields.map(std::borrow::Cow::Owned);
                        under.scales = scales.map(std::borrow::Cow::Owned);
                    }
                    let columns = result_columns(under.fields.take(), &chunk).map_err(damaged)?;
                    let described = reconcile_shape(state, omit_description, &columns, PurposeKind::QueryRows).await.map_err(Stopped::Io)?;
                    match described {
                        ShapeReply::Omit => {}
                        ShapeReply::Describe => send_row_description(stream, &columns, result_formats).await.map_err(Stopped::Io)?,
                        ShapeReply::Refuse => return Err(Stopped::Shape),
                    }
                    under.fields = Some(columns);
                    sent = Some(0);
                }
                send_rows(stream, &under, &chunk, result_formats).await
            }
            .await;
            match step {
                Ok(n) => sent = Some(sent.unwrap_or(0) + n),
                // The scan is told by its next chunk being refused, and ends.
                Err(why) => {
                    chunks.close();
                    while chunks.recv().await.is_some() {}
                    return Some(why);
                }
            }
        }
        None
    };
    let (answer, stopped) = tokio::join!(rows.clone().over(read), send);
    let failure = match stopped {
        Some(Stopped::Io(e)) => return Err(e),
        Some(Stopped::Shape) => Some(("0A000", CACHED_PLAN_CHANGED.to_string())),
        Some(Stopped::Undescribed(code, e)) => Some((code, e)),
        Some(Stopped::Damaged(code, e)) => Some((code, e)),
        None => None,
    };
    if let Some((code, message)) = failure {
        fail_statement(state, stream, code, &message).await?;
        return Ok(Ended::Answered);
    }
    let Some(mut total) = sent else {
        return Ok(Ended::Unsent(answer));
    };
    RESULTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    match answer.first() {
        Some(2) => {}
        // The read failed with rows sent: the error follows them, as
        // PostgreSQL's does.
        Some(3) => {
            let message = String::from_utf8_lossy(&answer[1..]).to_string();
            // Taken in parts, once those rows are read (`late_error`).
            if crate::core::row::late_error::keep(&message) {
                send_command_complete(stream, &format!("SELECT {total}")).await?;
                return Ok(Ended::Answered);
            }
            fail_statement(state, stream, sqlstate_in(&message, stmt), &message).await?;
            return Ok(Ended::Answered);
        }
        _ => {
            fail_statement(state, stream, "XX000", "internal error: a read ended without its rows").await?;
            return Ok(Ended::Answered);
        }
    }
    match send_rows(stream, &under, &answer[1..], result_formats).await {
        Ok(n) => total += n,
        Err(Stopped::Io(e)) => return Err(e),
        Err(Stopped::Damaged(code, message) | Stopped::Undescribed(code, message)) => {
            fail_statement(state, stream, code, &message).await?;
            return Ok(Ended::Answered);
        }
        Err(Stopped::Shape) => unreachable!("only the first chunk is described"),
    }
    send_command_complete(stream, &format!("SELECT {total}")).await?;
    Ok(Ended::Answered)
}

/// Sends an answer of the columnar engine that lies in a file, a chunk at a
/// time. The statement has ended: it holds nothing but the answer.
#[cfg(feature = "columnar")]
pub(super) async fn send_answer<S>(
    state: &mut SessionState,
    stream: &mut S,
    stmt: &str,
    mut answer: crate::core::columnar::exec::answer::Answer,
    mut under: Description<'_>,
    result_formats: &[i16],
    omit_description: bool,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let columns = under.fields.take().unwrap_or_default();
    match reconcile_shape(state, omit_description, &columns, PurposeKind::QueryRows).await? {
        ShapeReply::Omit => {}
        ShapeReply::Describe => send_row_description(stream, &columns, result_formats).await?,
        ShapeReply::Refuse => return fail_statement(state, stream, "0A000", CACHED_PLAN_CHANGED).await,
    }
    under.fields = Some(columns);
    let mut total = 0;
    // Read from its file into the memory of the statement this one is run
    // for. (A cursor counts what it keeps itself.)
    let held = state.reply_held.is_some() && result_formats != cursors::KEEP;
    let mut bytes = 0u64;
    let mut room = crate::core::large_memory::Growth::default();
    while let Some(chunk) = answer.next().await {
        // A client that no longer wants the rest gets no more of it.
        let chunk = match crate::core::cancel::tripped() {
            Some(why) => Err(why.eval_error().to_string()),
            None => chunk,
        };
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(message) => return fail_statement(state, stream, sqlstate_in(&message, stmt), &message).await,
        };
        if held {
            bytes += chunk.len() as u64;
            if let Some((of, charged)) = &mut state.reply_held
                && crate::core::cancel::statement_id() == Some(*of)
            {
                *charged += chunk.len() as u64;
            }
            let charged = crate::core::cancel::charge(chunk.len() as u64).map_err(|e| e.to_string());
            if let Err(message) = charged.and_then(|()| room.reach(bytes)) {
                return fail_statement(state, stream, sqlstate_in(&message, stmt), &message).await;
            }
        }
        match send_rows(stream, &under, &chunk, result_formats).await {
            Ok(n) => total += n,
            Err(Stopped::Io(e)) => return Err(e),
            Err(Stopped::Damaged(code, message) | Stopped::Undescribed(code, message)) => {
                return fail_statement(state, stream, code, &message).await;
            }
            Err(Stopped::Shape) => unreachable!("only the description is compared"),
        }
    }
    RESULTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    send_command_complete(stream, &format!("SELECT {total}")).await
}

fn damaged(e: io::Error) -> Stopped {
    log::error!("the engine returned a damaged result: {}", e);
    Stopped::Damaged("XX000", format!("internal error: damaged result ({e})"))
}

/// Sends the serialized `rows`; how many they are.
async fn send_rows<S>(stream: &mut S, under: &Description<'_>, rows: &[u8], result_formats: &[i16]) -> Result<usize, Stopped>
where
    S: AsyncWrite + Unpin,
{
    let count = validate_serialized_rows(rows).map_err(damaged)?;
    let columns = under.fields.as_deref().unwrap_or(&[]);
    match send_serialized_rows(stream, columns, under.scales.as_deref(), rows, result_formats).await {
        Ok(()) => Ok(count),
        Err(e) => Err(match CellDecodeError::of(&e) {
            Some(bad) => Stopped::Damaged(bad.sqlstate(), bad.to_string()),
            None => match cursors::refused(&e) {
                Some((code, message)) => Stopped::Damaged(code, message),
                None => Stopped::Io(e),
            },
        }),
    }
}

/// Results that went out while they were scanned. For tests.
pub static RESULTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
