//! The rows of a `COPY … TO STDOUT` on their way to the client.
//!
//! The query's messages were read whole and then written out as the copy's:
//! a table of 2 GB was 2 GB in the server beside what the query itself held.
//! They come through a pipe now, whose writer waits while the client does,
//! and each row is written out as it comes.

use std::io;

use tokio::io::{AsyncReadExt, AsyncWrite, DuplexStream};

use super::super::trigger_exec::decode;
use super::{BINARY_SIGNATURE, Copy, Format, Refusal, csv_value, data_row_fields, send_message, sqlstate_for, text_field};

/// Bytes of the query's messages on their way at a time.
pub(super) const PIPE: usize = 256 << 10;

/// The copy's own messages, as far as they have been sent.
pub(super) struct Sent<'a> {
    copy: &'a Copy,
    /// The columns' names, once the query has said them.
    names: Option<Vec<String>>,
    forced: Vec<bool>,
    began: bool,
    out: Vec<u8>,
    pub(super) rows: u64,
}

impl<'a> Sent<'a> {
    pub(super) fn new(copy: &'a Copy) -> Sent<'a> {
        Sent { copy, names: None, forced: Vec::new(), began: false, out: Vec::new(), rows: 0 }
    }

    pub(super) fn describe(&mut self, names: Vec<String>) {
        let copy = self.copy;
        self.forced =
            names.iter().map(|n| copy.force_quote_all || copy.force_quote.iter().any(|f| crate::core::sql_scan::shown_spaces(f).eq_ignore_ascii_case(n))).collect();
        self.names = Some(names);
    }

    /// The refusal of a column that `FORCE_QUOTE` names and the query has not.
    fn unnamed(&self) -> Option<Refusal> {
        let names = self.names.as_ref()?;
        let shown = |f: &String| crate::core::sql_scan::shown_spaces(f).into_owned();
        let missing = self.copy.force_quote.iter().map(shown).find(|f| !names.iter().any(|n| n.eq_ignore_ascii_case(f)))?;
        Some(("42703", format!("column \"{missing}\" does not exist")))
    }

    /// Whether the query gives rows at all.
    pub(super) fn described(&self) -> bool {
        self.names.is_some()
    }

    /// What stands before the first row. Not sent before there is one or the
    /// query has ended well: one that fails at once is answered by its error
    /// alone.
    async fn begin<S>(&mut self, stream: &mut S) -> io::Result<()>
    where
        S: AsyncWrite + Unpin,
    {
        if std::mem::replace(&mut self.began, true) {
            return Ok(());
        }
        let binary = self.copy.format == Format::Binary;
        let names = self.names.clone().unwrap_or_default();
        let mut response = vec![u8::from(binary)];
        response.extend_from_slice(&(names.len() as i16).to_be_bytes());
        for _ in &names {
            response.extend_from_slice(&i16::from(binary).to_be_bytes());
        }
        send_message(stream, b'H', &response).await?;
        if binary {
            // The header goes out with the first tuple, or with the trailer
            // when there is none, as PostgreSQL sends it: psycopg reads a
            // first piece that is the header alone as a file with no rows.
            self.out.extend_from_slice(BINARY_SIGNATURE);
            self.out.extend_from_slice(&0i32.to_be_bytes());
            self.out.extend_from_slice(&0i32.to_be_bytes());
        } else if self.copy.header {
            for (i, name) in names.iter().enumerate() {
                if i > 0 {
                    self.out.push(self.copy.delimiter);
                }
                if self.copy.format == Format::Csv {
                    csv_value(Some(name), false, self.copy, &mut self.out);
                } else {
                    text_field(Some(name), self.copy, &mut self.out);
                }
            }
            self.line(stream).await?;
        }
        Ok(())
    }

    async fn line<S>(&mut self, stream: &mut S) -> io::Result<()>
    where
        S: AsyncWrite + Unpin,
    {
        self.out.push(b'\n');
        self.piece(stream).await
    }

    async fn piece<S>(&mut self, stream: &mut S) -> io::Result<()>
    where
        S: AsyncWrite + Unpin,
    {
        send_message(stream, b'd', &self.out).await?;
        self.out.clear();
        // (One wide row is no reason to keep its room.)
        self.out.shrink_to(PIPE);
        Ok(())
    }

    fn value(&mut self, i: usize, value: Option<&str>) {
        if i > 0 {
            self.out.push(self.copy.delimiter);
        }
        if self.copy.format == Format::Csv {
            csv_value(value, self.forced.get(i).copied().unwrap_or(false), self.copy, &mut self.out);
        } else {
            text_field(value, self.copy, &mut self.out);
        }
    }

    /// A row there is only the text of.
    pub(super) async fn texts<S>(&mut self, stream: &mut S, row: &[Option<String>]) -> io::Result<()>
    where
        S: AsyncWrite + Unpin,
    {
        self.begin(stream).await?;
        for (i, value) in row.iter().enumerate() {
            self.value(i, value.as_deref());
        }
        self.rows += 1;
        self.line(stream).await
    }

    /// The row of a `DataRow`.
    async fn row<S>(&mut self, stream: &mut S, message: &[u8]) -> io::Result<()>
    where
        S: AsyncWrite + Unpin,
    {
        self.begin(stream).await?;
        self.rows += 1;
        let fields = data_row_fields(message);
        if self.copy.format != Format::Binary {
            for (i, value) in fields.into_iter().enumerate() {
                self.value(i, value.map(String::from_utf8_lossy).as_deref());
            }
            return self.line(stream).await;
        }
        self.out.extend_from_slice(&(fields.len() as i16).to_be_bytes());
        for field in fields {
            match field {
                None => self.out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    self.out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    self.out.extend_from_slice(bytes);
                }
            }
        }
        self.piece(stream).await
    }

    /// What stands after the last row, the query having ended well.
    pub(super) async fn end<S>(&mut self, stream: &mut S) -> io::Result<()>
    where
        S: AsyncWrite + Unpin,
    {
        self.begin(stream).await?;
        if self.copy.format == Format::Binary {
            self.out.extend_from_slice(&(-1i16).to_be_bytes());
            self.piece(stream).await?;
        }
        send_message(stream, b'c', &[]).await
    }

    /// Sends the rows among the messages `from` gives until it ends. An error
    /// is the client's connection's; a refusal, that the statement is to stop:
    /// what is left is read and dropped, so that the query can end.
    /// `reads`: the query only reads. One that writes may have ended for good
    /// by now, and is not called stopped here.
    pub(super) async fn forward<S>(&mut self, stream: &mut S, mut from: DuplexStream, reads: bool) -> io::Result<Option<Refusal>>
    where
        S: AsyncWrite + Unpin,
    {
        let mut read: Vec<u8> = Vec::with_capacity(PIPE);
        let mut refusal: Option<Refusal> = None;
        // `Ok(0)`: the query's end of the pipe is gone.
        while from.read_buf(&mut read).await? > 0 {
            if reads
                && refusal.is_none()
                && let Err(why) = crate::core::cancel::go_on()
            {
                refusal = Some((sqlstate_for(&why), why));
            }
            let mut at = 0;
            while let Some(head) = read.get(at..at + 5) {
                let end = at + 1 + u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
                let Some(message) = read.get(at..end) else { break };
                at = end;
                match message[0] {
                    _ if refusal.is_some() => {}
                    b'T' if !self.described() => {
                        self.describe(decode(message).names);
                        // (A query that writes has written by now.)
                        if reads {
                            refusal = self.unnamed();
                        }
                    }
                    b'D' => self.row(stream, message).await?,
                    _ => {}
                }
            }
            read.drain(..at);
            if read.is_empty() {
                read.shrink_to(PIPE);
            }
        }
        Ok(refusal)
    }
}
