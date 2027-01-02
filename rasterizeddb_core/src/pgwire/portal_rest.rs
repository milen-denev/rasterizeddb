//! The rest of a result an `Execute` with a row limit stopped part-way
//! through (JDBC's `setFetchSize`), for the ones after it.
//!
//! The statement runs whole at the first `Execute`, into a [`Capture`]
//! instead of the client's stream. Its messages wait in a [`HeldWire`]: the
//! first of them in memory, the others in a file without a name, which goes
//! with the portal, however that ends.

use tokio::io::ReadBuf;

use super::held_wire::HeldWire;
use super::*;

/// What is left of a portal's result: messages as they will be sent, which
/// are read once, in their order. Encoded, so that it does not matter how the
/// result was made: whatever the statement wrote is what is paged, a fresh
/// `RowDescription` among it.
pub(super) struct SuspendedResult {
    held: HeldWire,
    /// How many rows there are in all, and how many were read.
    pub(super) rows: u64,
    pub(super) read: u64,
    /// The `CommandComplete` that is sent after the messages.
    complete: Option<Vec<u8>>,
    /// The last one the statement wrote, for [`Self::ended`].
    tag: Option<Vec<u8>>,
    /// The error the rows end at, with its code (`row::late_error`), in the
    /// place of a `CommandComplete`: it is the reply of the `Execute` that
    /// asks past them.
    pub(super) failure: Option<(&'static str, String)>,
}

/// What an `Execute` with a row limit left behind.
pub(super) enum Suspended {
    Rest(Box<SuspendedResult>),
    /// All of it was sent. Run again, the portal answers this
    /// `CommandComplete` with no rows, as PostgreSQL does: a client paging
    /// until it gets an empty page relies on that.
    Ended(Vec<u8>),
}

impl SuspendedResult {
    /// The answer of a portal whose rows were all sent: its own
    /// `CommandComplete` with a count of 0.
    pub(super) fn ended(&self) -> Vec<u8> {
        let tag = self.tag.as_deref().and_then(|c| c.get(5..)).unwrap_or(&[]);
        let tag = String::from_utf8_lossy(tag.split(|b| *b == 0).next().unwrap_or(&[])).into_owned();
        command_complete(&match tag.split_whitespace().next().unwrap_or("SELECT") {
            "INSERT" => "INSERT 0 0".to_string(),
            verb => format!("{verb} 0"),
        })
    }

    /// The next row, without what else was said on the way to it.
    pub(super) fn next_row(&mut self) -> Result<Option<&[u8]>, String> {
        while let Some(tag) = self.held.next_tag()? {
            if tag == b'D' {
                self.read += 1;
                return self.held.next();
            }
            self.held.next()?;
        }
        Ok(None)
    }

    /// The messages of a statement that failed that are not rows.
    pub(super) async fn send_said<S: AsyncWrite + Unpin>(&mut self, stream: &mut S) -> io::Result<()> {
        while let Some(message) = self.held.next().map_err(io::Error::other)? {
            if matches!(message[0], b'N' | b'E') {
                stream.write_all(message).await?;
            }
        }
        Ok(())
    }
}

fn command_complete(tag: &str) -> Vec<u8> {
    let mut out = vec![b'C'];
    out.extend_from_slice(&((tag.len() + 5) as i32).to_be_bytes());
    out.extend_from_slice(tag.as_bytes());
    out.push(0);
    out
}

/// The `CommandComplete` of the last page: PostgreSQL counts the rows of this
/// `Execute`, not the `earlier` ones that others before it sent.
fn without_earlier(complete: &[u8], earlier: u64) -> Vec<u8> {
    let tag = complete.get(5..).and_then(|t| t.split(|b| *b == 0).next()).and_then(|t| std::str::from_utf8(t).ok());
    let counted = tag.and_then(|t| t.rsplit_once(' ')).and_then(|(verb, n)| Some((verb, n.parse::<u64>().ok()?)));
    match counted {
        Some((verb, all)) if earlier > 0 => command_complete(&format!("{verb} {}", all.saturating_sub(earlier))),
        _ => complete.to_vec(),
    }
}

/// How the sending of a page ended.
pub(super) enum Page {
    /// `PortalSuspended` was sent: there is more, or an error not met yet.
    Suspended,
    Ended,
    /// The rows could not be read back.
    Failed(String),
}

/// Sends the messages of `result` from where it is, stopping before the
/// `DataRow` that would exceed `max_rows` (0: no limit).
pub(super) async fn send_page<S>(stream: &mut S, result: &mut SuspendedResult, max_rows: i32) -> io::Result<Page>
where
    S: AsyncWrite + Unpin,
{
    let earlier = result.read;
    let mut rows = 0i32;
    let mut out: Vec<u8> = Vec::new();
    let full = |rows: i32| max_rows > 0 && rows == max_rows;
    let page = loop {
        let (row, end) = match result.held.next_tag() {
            Ok(Some(tag)) => (tag == b'D', tag == b'C'),
            Ok(None) => break Page::Ended,
            Err(message) => break Page::Failed(message),
        };
        if row && full(rows) {
            break Page::Suspended;
        }
        match result.held.next() {
            // The error is the end, though something was said after this one.
            Ok(_) if end && result.failure.is_some() => {}
            Ok(message) => out.extend_from_slice(message.unwrap_or(&[])),
            Err(message) => break Page::Failed(message),
        }
        if row {
            rows += 1;
            result.read += 1;
        }
        if out.len() >= ROW_BATCH_BYTES {
            stream.write_all(&out).await?;
            out.clear();
        }
    };
    // As many as were asked for: the error after them is not met yet.
    let page = match page {
        Page::Ended if result.failure.is_some() && full(rows) => Page::Suspended,
        page => page,
    };
    match (&page, &result.complete) {
        (Page::Ended, Some(complete)) => out.extend_from_slice(&without_earlier(complete, earlier)),
        (Page::Suspended, _) => out.extend_from_slice(&[b's', 0, 0, 0, 4]),
        _ => {}
    }
    stream.write_all(&out).await?;
    Ok(page)
}

/// A stream that keeps the messages written to it instead of sending them,
/// and reads from the real stream: an `Execute` runs its statement exactly as
/// it always does, and pages the result afterwards.
pub(super) struct Capture<'a, S> {
    inner: &'a mut S,
    held: HeldWire,
    rows: u64,
    /// The start of a message whose end was not written yet.
    part: Vec<u8>,
    /// The memory `part` takes: a row may be hundreds of megabytes. Not asked
    /// for by a statement that may write.
    room: crate::core::large_memory::Growth,
    writes: bool,
    /// The last message, if it is a `CommandComplete`.
    complete: Option<Vec<u8>>,
    /// The last `CommandComplete`, whatever came after it.
    tag: Option<Vec<u8>>,
    /// Why the messages could not be kept. The statement ends as any other.
    failed: Option<String>,
}

impl<'a, S> Capture<'a, S> {
    /// `writes`: the statement may write, and is not to be told as failed for
    /// the size of its reply.
    pub(super) fn new(database: &Arc<Database>, inner: &'a mut S, writes: bool) -> Self {
        let mut held = HeldWire::new(database);
        if writes {
            held.keep_all();
        }
        Capture { inner, held, rows: 0, part: Vec::new(), room: Default::default(), writes, complete: None, tag: None, failed: None }
    }

    /// What was written, once the statement has ended; `late` is the error
    /// its rows end at.
    pub(super) fn finish(self, late: Option<(&'static str, String)>) -> Result<Box<SuspendedResult>, String> {
        if let Some(message) = self.failed {
            return Err(message);
        }
        // The error takes the place of the `CommandComplete`.
        let complete = self.complete.filter(|_| late.is_none());
        Ok(Box::new(SuspendedResult { held: self.held, rows: self.rows, read: 0, complete, tag: self.tag, failure: late }))
    }

    fn keep(&mut self, message: &[u8]) -> Result<(), String> {
        if let Some(complete) = self.complete.take() {
            self.held.push(&complete)?;
        }
        match message[0] {
            b'C' => {
                self.complete = Some(message.to_vec());
                self.tag = self.complete.clone();
                return Ok(());
            }
            b'D' => self.rows += 1,
            _ => {}
        }
        self.held.push(message)
    }

    /// Takes the whole messages of `bytes`; how long they are.
    fn take(&mut self, bytes: &[u8]) -> usize {
        let mut at = 0;
        while let Some(message) = super::held_wire::whole(&bytes[at..]) {
            at += message.len();
            if self.failed.is_none()
                && let Err(why) = self.keep(message)
            {
                self.fail(why);
            }
        }
        at
    }

    fn write(&mut self, bytes: &[u8]) {
        // Nothing more is kept, nor asked for.
        if self.failed.is_some() {
            return;
        }
        if self.part.is_empty() {
            let taken = self.take(bytes);
            self.part.extend_from_slice(&bytes[taken..]);
        } else {
            let mut part = std::mem::take(&mut self.part);
            part.extend_from_slice(bytes);
            let taken = self.take(&part);
            part.drain(..taken);
            self.part = part;
        }
        if self.part.is_empty() {
            self.room.clear();
            // One large row is not to hold its memory for the small ones.
            if self.part.capacity() > crate::core::large_memory::LARGE {
                self.part = Vec::new();
            }
        } else if !self.writes
            && let Err(why) = self.room.reach(self.part.capacity() as u64)
        {
            self.fail(why);
        }
        if self.failed.is_some() {
            self.part = Vec::new();
            self.room.clear();
        }
    }

    fn fail(&mut self, why: String) {
        self.failed = Some(why);
        self.held.clear();
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Capture<'_, S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl<S: Unpin> AsyncWrite for Capture<'_, S> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        self.get_mut().write(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: std::pin::Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(tag: u8, body: &[u8]) -> Vec<u8> {
        [&[tag][..], &((body.len() + 4) as i32).to_be_bytes(), body].concat()
    }

    /// Whatever pieces the messages are written in, they are paged whole and
    /// in order; and a portal at its end says so each time it is asked.
    #[tokio::test]
    async fn messages_are_paged_as_they_were_written() {
        let db = crate::replication::test_support::in_memory_database().await;
        let row = |n: u8| message(b'D', &vec![n; 700_000]);
        let all = [message(b'T', b"d"), row(1), row(2), message(b'N', b"n"), row(3), message(b'C', b"SELECT 3\0")].concat();
        for piece in [7001, 1 << 20, all.len()] {
            let mut nobody = std::io::Cursor::new(Vec::<u8>::new());
            let mut capture = Capture::new(&db, &mut nobody, false);
            for bytes in all.chunks(piece) {
                capture.write_all(bytes).await.unwrap();
            }
            let mut result = capture.finish(None).unwrap();
            assert_eq!((result.rows, result.read), (3, 0));
            let mut sent = Vec::new();
            assert!(matches!(send_page(&mut sent, &mut result, 2).await.unwrap(), Page::Suspended));
            assert_eq!(sent, [message(b'T', b"d"), row(1), row(2), message(b'N', b"n"), message(b's', b"")].concat());
            sent.clear();
            assert!(matches!(send_page(&mut sent, &mut result, 2).await.unwrap(), Page::Ended));
            assert_eq!(sent, [row(3), message(b'C', b"SELECT 1\0")].concat(), "the rows of this Execute");
            assert_eq!((result.read, result.ended()), (3, message(b'C', b"SELECT 0\0")));
        }
    }

    #[test]
    fn a_tag_counts_the_rows_of_its_own_page() {
        for (tag, earlier, want) in [
            ("SELECT 20", 10, "SELECT 10"),
            ("SELECT 20", 0, "SELECT 20"),
            ("INSERT 0 7", 3, "INSERT 0 4"),
            ("EXPLAIN", 2, "EXPLAIN"),
        ] {
            assert_eq!(without_earlier(&command_complete(tag), earlier), command_complete(want), "{tag}");
        }
    }

    /// A row past the statement's budget: a read's reply is let go of and told
    /// why, and its memory given back; a write's, which is done, is kept.
    #[tokio::test]
    async fn only_a_reads_reply_is_refused_for_its_size() {
        use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel};
        let db = crate::replication::test_support::in_memory_database().await;
        let row = message(b'D', &vec![7; 12 << 20]);
        for writes in [false, true] {
            let signal = StdArc::new(StatementCancel::new(None).with_memory_budget(4 << 20));
            let mut nobody = std::io::Cursor::new(Vec::<u8>::new());
            let mut capture = Capture::new(&db, &mut nobody, writes);
            STATEMENT_CANCEL
                .scope(signal.clone(), async {
                    for bytes in row.chunks(1 << 20) {
                        capture.write_all(bytes).await.unwrap();
                    }
                })
                .await;
            assert_eq!(signal.holding(), 0, "writes: {writes}");
            assert_eq!(signal.tripped().is_none(), writes);
            match capture.finish(None) {
                Ok(result) => assert!(writes && result.rows == 1),
                Err(why) => assert!(!writes && sqlstate_for(&why) == "53200", "{why}"),
            }
        }
    }

    /// An error the rows end at is met by who asks past them.
    #[tokio::test]
    async fn a_late_error_waits_until_it_is_reached() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut nobody = std::io::Cursor::new(Vec::<u8>::new());
        let mut capture = Capture::new(&db, &mut nobody, false);
        let all = [message(b'D', b"1"), message(b'D', b"2"), message(b'C', b"SELECT 2\0")].concat();
        capture.write_all(&all).await.unwrap();
        let mut result = capture.finish(Some(("22012", "division by zero".to_string()))).unwrap();
        let mut sent = Vec::new();
        assert!(matches!(send_page(&mut sent, &mut result, 2).await.unwrap(), Page::Suspended));
        assert_eq!(sent.last(), Some(&4), "no CommandComplete");
        assert!(matches!(send_page(&mut sent, &mut result, 2).await.unwrap(), Page::Ended));
        assert!(result.failure.is_some());
        // Nor with a message after it.
        let mut capture = Capture::new(&db, &mut nobody, false);
        capture.write_all(&[all, message(b'N', b"n")].concat()).await.unwrap();
        let mut result = capture.finish(Some(("22012", "division by zero".to_string()))).unwrap();
        sent.clear();
        assert!(matches!(send_page(&mut sent, &mut result, 0).await.unwrap(), Page::Ended));
        assert_eq!(sent, [message(b'D', b"1"), message(b'D', b"2"), message(b'N', b"n")].concat());
    }
}
