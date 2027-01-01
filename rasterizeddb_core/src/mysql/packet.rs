//! MySQL packet framing: a 3-byte little-endian length, a sequence id, then
//! the payload. A payload of 2^24-1 bytes or more is split, and the reader
//! joins it back.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
#[cfg(test)]
use tokio::io::AsyncWriteExt;

pub(crate) const MAX_PAYLOAD: usize = 0xff_ffff;

/// The largest packet a client may send (`max_allowed_packet`).
pub(crate) const MAX_ALLOWED_PACKET: usize = 64 * 1024 * 1024;

/// A client connection: TCP, TLS over TCP, or the unix socket.
pub(crate) enum MyStream {
    Tcp(tokio::net::TcpStream),
    Tls(Box<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
    /// TLS on the unix socket: MariaDB's client asks for it there too.
    #[cfg(unix)]
    TlsUnix(Box<tokio_rustls::server::TlsStream<tokio::net::UnixStream>>),
    /// Between the plain stream and TLS, during the upgrade.
    Upgrading,
}

impl MyStream {
    pub(crate) fn is_secure(&self) -> bool {
        match self {
            MyStream::Tls(_) => true,
            #[cfg(unix)]
            MyStream::Unix(_) | MyStream::TlsUnix(_) => true,
            _ => false,
        }
    }

    pub(crate) fn is_tls_unix(&self) -> bool {
        #[cfg(unix)]
        {
            matches!(self, MyStream::TlsUnix(_))
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    pub(crate) fn is_unix(&self) -> bool {
        #[cfg(unix)]
        {
            matches!(self, MyStream::Unix(_) | MyStream::TlsUnix(_))
        }
        #[cfg(not(unix))]
        {
            false
        }
    }
}

#[cfg(unix)]
impl std::os::fd::AsFd for MyStream {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        match self {
            MyStream::Tcp(s) => s.as_fd(),
            MyStream::Tls(s) => s.get_ref().0.as_fd(),
            MyStream::Unix(s) => s.as_fd(),
            MyStream::TlsUnix(s) => s.get_ref().0.as_fd(),
            MyStream::Upgrading => unreachable!("a stream is never watched mid-upgrade"),
        }
    }
}

#[cfg(not(unix))]
impl std::os::windows::io::AsSocket for MyStream {
    fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
        match self {
            MyStream::Tcp(s) => s.as_socket(),
            MyStream::Tls(s) => s.get_ref().0.as_socket(),
            MyStream::Upgrading => unreachable!("a stream is never watched mid-upgrade"),
        }
    }
}

macro_rules! each {
    ($self:ident, $s:ident => $e:expr) => {
        match $self.get_mut() {
            MyStream::Tcp($s) => $e,
            MyStream::Tls($s) => $e,
            #[cfg(unix)]
            MyStream::Unix($s) => $e,
            #[cfg(unix)]
            MyStream::TlsUnix($s) => $e,
            MyStream::Upgrading => Poll::Ready(Err(io::Error::other("stream mid-upgrade"))),
        }
    };
}

impl AsyncRead for MyStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        each!(self, s => Pin::new(s).poll_read(cx, buf))
    }
}

impl AsyncWrite for MyStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        each!(self, s => Pin::new(s).poll_write(cx, buf))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        each!(self, s => Pin::new(s).poll_flush(cx))
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        each!(self, s => Pin::new(s).poll_shutdown(cx))
    }
}

/// Reads and writes packets, tracking the sequence id.
pub(crate) struct Packets {
    pub(crate) stream: MyStream,
    rbuf: Vec<u8>,
    rpos: usize,
    out: Vec<u8>,
    pub(crate) seq: u8,
    /// Read exactly a packet at a time, never ahead: during the handshake,
    /// where TLS bytes may follow an SSL request in the same segment.
    pub(crate) exact: bool,
    /// The largest packet accepted: small until the client has logged in, so
    /// an unauthenticated one cannot make the server hold megabytes.
    pub(crate) max_packet: usize,
    /// How many times the output was sent: a [`Mark`] from before a send
    /// cannot be rewound to.
    flushes: u64,
    /// How long the client may leave a write waiting (`net_write_timeout`).
    pub(crate) write_limit: Option<std::time::Duration>,
    /// The room a large packet takes while it is received.
    pub(crate) receiving: crate::core::receive::Receiving,
}

/// A point in the output, to take back what was written after it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Mark {
    at: usize,
    seq: u8,
    flushes: u64,
}

/// A packet the server had no room for, read off unseen.
struct Refused {
    why: &'static str,
    /// Its first byte: the command.
    command: u8,
}

/// Answered with nothing, not even an error: the client reads no reply.
const COM_STMT_SEND_LONG_DATA: u8 = 0x18;

/// What a client may send before it has authenticated.
pub(crate) const MAX_LOGIN_PACKET: usize = 64 * 1024;

impl Packets {
    pub(crate) fn new(stream: MyStream) -> Self {
        Packets {
            stream,
            rbuf: Vec::new(),
            rpos: 0,
            out: Vec::with_capacity(1024),
            seq: 0,
            exact: true,
            max_packet: MAX_LOGIN_PACKET,
            flushes: 0,
            write_limit: None,
            receiving: Default::default(),
        }
    }

    pub(crate) fn mark(&self) -> Mark {
        Mark {
            at: self.out.len(),
            seq: self.seq,
            flushes: self.flushes,
        }
    }

    /// The first byte of the first packet written since `mark` (0x00 OK,
    /// 0xff ERR, else a result set's column count), if it is still here.
    pub(crate) fn first_since(&self, mark: Mark) -> Option<u8> {
        if mark.flushes != self.flushes {
            return None;
        }
        self.out.get(mark.at + 4).copied()
    }

    /// Takes back what was written since `mark`; false when it was sent.
    pub(crate) fn rewind(&mut self, mark: Mark) -> bool {
        if mark.flushes != self.flushes || self.out.len() < mark.at {
            return false;
        }
        self.out.truncate(mark.at);
        self.seq = mark.seq;
        true
    }

    async fn fill(&mut self, want: usize) -> io::Result<()> {
        while self.rbuf.len() - self.rpos < want {
            if self.rpos > 0 {
                self.rbuf.drain(..self.rpos);
                self.rpos = 0;
            }
            let have = self.rbuf.len();
            let need = want - have;
            let chunk = if self.exact {
                need
            } else {
                need.max(16 * 1024)
            };
            self.rbuf.resize(have + chunk, 0);
            let n = self.receiving.wait(self.stream.read(&mut self.rbuf[have..])).await;
            match n {
                Ok(0) => {
                    self.rbuf.truncate(have);
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "client closed the connection",
                    ));
                }
                Ok(n) => self.rbuf.truncate(have + n),
                Err(e) => {
                    self.rbuf.truncate(have);
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    /// The next packet's payload, joined if it was split. One the server
    /// has no room for ends the connection, with the reason.
    pub(crate) async fn read(&mut self) -> io::Result<Vec<u8>> {
        let read = self.read_joined().await;
        self.received(read).await
    }

    /// [`Self::read`] for a command: one the server has no room for fails,
    /// and the connection goes on with the next, its transaction still open.
    pub(crate) async fn read_command(&mut self) -> io::Result<Vec<u8>> {
        loop {
            match self.read_joined().await {
                Ok(Err(refused)) if refused.command != COM_STMT_SEND_LONG_DATA => {
                    self.receiving.let_go();
                    self.no_room(refused.why);
                    self.flush().await?;
                }
                read => return self.received(read).await,
            }
        }
    }

    async fn received(&mut self, read: io::Result<Result<Vec<u8>, Refused>>) -> io::Result<Vec<u8>> {
        // The statement asks for its own room when it runs.
        self.receiving.let_go();
        let failed = match read {
            Ok(Ok(payload)) => return Ok(payload),
            Ok(Err(refused)) => io::Error::new(io::ErrorKind::OutOfMemory, refused.why),
            Err(e) => e,
        };
        if failed.kind() == io::ErrorKind::OutOfMemory {
            self.no_room(&failed.to_string());
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.flush()).await;
        }
        Err(failed)
    }

    fn no_room(&mut self, why: &str) {
        super::results::write_err(self, &super::translate::MyError::new(1041, "HY000", why));
    }

    /// Reads `n` bytes and keeps none.
    async fn discard(&mut self, mut n: usize) -> io::Result<()> {
        while n > 0 {
            self.fill(1).await?;
            let took = n.min(self.rbuf.len() - self.rpos);
            self.rpos += took;
            n -= took;
        }
        Ok(())
    }

    /// The next packet, waiting for the room a large one takes; when there
    /// is none, read to its end all the same.
    async fn read_joined(&mut self) -> io::Result<Result<Vec<u8>, Refused>> {
        let mut payload: Vec<u8> = Vec::new();
        let mut refused: Option<Refused> = None;
        let mut whole = 0usize;
        loop {
            self.fill(4).await?;
            let h = &self.rbuf[self.rpos..self.rpos + 4];
            let len = h[0] as usize | (h[1] as usize) << 8 | (h[2] as usize) << 16;
            self.seq = h[3].wrapping_add(1);
            self.rpos += 4;
            whole += len;
            if whole > self.max_packet {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "packet larger than max_allowed_packet",
                ));
            }
            if refused.is_none()
                // This buffer's part and the joined payload's.
                && let Err(why) = self.receiving.hold_soon(payload.len() + 2 * len).await
            {
                let command = match payload.first() {
                    Some(first) => *first,
                    None => {
                        self.fill(1).await?;
                        self.rbuf[self.rpos]
                    }
                };
                refused = Some(Refused { why, command });
                payload = Vec::new();
                self.receiving.let_go();
            }
            if refused.is_some() {
                self.discard(len).await?;
                if len < MAX_PAYLOAD {
                    break;
                }
                continue;
            }
            self.fill(len).await?;
            payload.reserve_exact(len);
            payload.extend_from_slice(&self.rbuf[self.rpos..self.rpos + len]);
            self.rpos += len;
            if self.rpos == self.rbuf.len() {
                self.rbuf.clear();
                self.rpos = 0;
                if self.rbuf.capacity() > 256 * 1024 {
                    self.rbuf = Vec::new();
                }
            }
            if len < MAX_PAYLOAD {
                break;
            }
        }
        Ok(refused.map_or(Ok(payload), Err))
    }

    /// Whether unread bytes are buffered (a TLS upgrade must find none).
    pub(crate) fn has_buffered_input(&self) -> bool {
        self.rpos < self.rbuf.len()
    }

    /// Starts a packet; returns where its header is, for [`Packets::end`].
    pub(crate) fn begin(&mut self) -> usize {
        let at = self.out.len();
        self.out.extend_from_slice(&[0, 0, 0, 0]);
        at
    }

    /// The buffer a packet's payload is written into.
    pub(crate) fn buf(&mut self) -> &mut Vec<u8> {
        &mut self.out
    }

    /// Ends the packet begun at `at`: its header is filled in, and a payload
    /// too long for one packet is split.
    pub(crate) fn end(&mut self, at: usize) {
        let len = self.out.len() - at - 4;
        if len < MAX_PAYLOAD {
            self.out[at] = len as u8;
            self.out[at + 1] = (len >> 8) as u8;
            self.out[at + 2] = (len >> 16) as u8;
            self.out[at + 3] = self.seq;
            self.seq = self.seq.wrapping_add(1);
            return;
        }
        let payload: Vec<u8> = self.out.split_off(at + 4);
        self.out.truncate(at);
        let mut chunks = payload.chunks(MAX_PAYLOAD).peekable();
        let mut last_full = false;
        while let Some(chunk) = chunks.next() {
            let n = chunk.len();
            self.out
                .extend_from_slice(&[n as u8, (n >> 8) as u8, (n >> 16) as u8, self.seq]);
            self.seq = self.seq.wrapping_add(1);
            self.out.extend_from_slice(chunk);
            last_full = n == MAX_PAYLOAD && chunks.peek().is_none();
        }
        if last_full {
            self.out.extend_from_slice(&[0, 0, 0, self.seq]);
            self.seq = self.seq.wrapping_add(1);
        }
    }

    /// One whole packet.
    pub(crate) fn packet(&mut self, payload: &[u8]) {
        let at = self.begin();
        self.out.extend_from_slice(payload);
        self.end(at);
    }

    pub(crate) fn pending(&self) -> usize {
        self.out.len()
    }

    pub(crate) async fn flush(&mut self) -> io::Result<()> {
        if !self.out.is_empty() {
            self.flushes += 1;
            crate::pgwire::proxied::write_within(&mut self.stream, &self.out, self.write_limit).await?;
            self.out.clear();
            if self.out.capacity() > 1024 * 1024 {
                self.out = Vec::with_capacity(1024);
            }
        }
        crate::pgwire::proxied::flush_within(&mut self.stream, self.write_limit).await
    }
}

// ---------------------------------------------------------------------------
// Encodings
// ---------------------------------------------------------------------------

pub(crate) fn put_lenenc_int(out: &mut Vec<u8>, n: u64) {
    if n < 251 {
        out.push(n as u8);
    } else if n < 1 << 16 {
        out.push(0xfc);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n < 1 << 24 {
        out.push(0xfd);
        out.extend_from_slice(&(n as u32).to_le_bytes()[..3]);
    } else {
        out.push(0xfe);
        out.extend_from_slice(&n.to_le_bytes());
    }
}

pub(crate) fn put_lenenc_str(out: &mut Vec<u8>, s: &[u8]) {
    put_lenenc_int(out, s.len() as u64);
    out.extend_from_slice(s);
}

/// A reader over a packet's payload.
pub(crate) struct Reader<'a> {
    pub(crate) buf: &'a [u8],
    pub(crate) pos: usize,
}

fn short() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "packet shorter than its contents",
    )
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }
    pub(crate) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }
    pub(crate) fn u8(&mut self) -> io::Result<u8> {
        let v = *self.buf.get(self.pos).ok_or_else(short)?;
        self.pos += 1;
        Ok(v)
    }
    pub(crate) fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.bytes(2)?.try_into().unwrap()))
    }
    pub(crate) fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }
    pub(crate) fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }
    pub(crate) fn bytes(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let v = self.buf.get(self.pos..self.pos + n).ok_or_else(short)?;
        self.pos += n;
        Ok(v)
    }
    pub(crate) fn rest(&mut self) -> &'a [u8] {
        let v = &self.buf[self.pos.min(self.buf.len())..];
        self.pos = self.buf.len();
        v
    }
    /// A NUL-terminated string (or the rest, if there is no NUL).
    pub(crate) fn cstr(&mut self) -> io::Result<&'a [u8]> {
        let rest = &self.buf[self.pos.min(self.buf.len())..];
        match rest.iter().position(|b| *b == 0) {
            Some(end) => {
                self.pos += end + 1;
                Ok(&rest[..end])
            }
            None => {
                self.pos = self.buf.len();
                Ok(rest)
            }
        }
    }
    pub(crate) fn lenenc_int(&mut self) -> io::Result<u64> {
        let first = self.u8()?;
        Ok(match first {
            0xfc => self.u16()? as u64,
            0xfd => {
                let b = self.bytes(3)?;
                b[0] as u64 | (b[1] as u64) << 8 | (b[2] as u64) << 16
            }
            0xfe => self.u64()?,
            n => n as u64,
        })
    }
    pub(crate) fn lenenc_str(&mut self) -> io::Result<&'a [u8]> {
        let n = self.lenenc_int()? as usize;
        self.bytes(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A statement the server has no room for fails; the connection, and
    /// the transaction it is in, go on.
    #[tokio::test]
    async fn a_command_without_room_is_refused_and_the_next_one_read() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut io = Packets::new(MyStream::Tcp(server));
        io.exact = false;
        io.max_packet = MAX_ALLOWED_PACKET;
        io.receiving.refuse = true;
        // Split in two, a query and its rest; then a ping.
        let mut sent = vec![0xff, 0xff, 0xff, 0, 0x03];
        sent.resize(4 + MAX_PAYLOAD, b'x');
        sent.extend_from_slice(&[2, 0, 0, 1, b'x', b'x', 1, 0, 0, 0, 0x0e]);
        let asks = tokio::spawn(async move {
            client.write_all(&sent).await.unwrap();
            let mut head = [0u8; 7];
            client.read_exact(&mut head).await.unwrap();
            (head, client)
        });
        assert_eq!(io.read_command().await.unwrap(), [0x0e]);
        let (head, mut client) = asks.await.unwrap();
        assert_eq!((head[3], head[4]), (2, 0xff), "an error, in the command's sequence");
        assert_eq!(u16::from_le_bytes([head[5], head[6]]), 1041);

        // Nobody reads an answer to this one: it ends the connection.
        let mut data = vec![0, 0, 0x10, 0, COM_STMT_SEND_LONG_DATA];
        data.resize(4 + (1 << 20), 0);
        let sends = tokio::spawn(async move { client.write_all(&data).await.map(|()| client) });
        assert_eq!(io.read_command().await.unwrap_err().kind(), io::ErrorKind::OutOfMemory);
        let _ = sends.await;
    }

    #[test]
    fn lenenc_round_trips() {
        for n in [
            0u64,
            250,
            251,
            65535,
            65536,
            (1 << 24) - 1,
            1 << 24,
            u64::MAX,
        ] {
            let mut out = Vec::new();
            put_lenenc_int(&mut out, n);
            assert_eq!(Reader::new(&out).lenenc_int().unwrap(), n);
        }
    }
}
