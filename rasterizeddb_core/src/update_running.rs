//! `rasterizeddb --update-running PID|UNIT`: replaces a running server by the
//! program now at its path ([`crate::handover`]) and says what became of it.
//!
//! It asks before it does anything: the running server whether it reports a
//! handover (`--supports handover-report`; one before 1.2.10 is ended by
//! `SIGUSR2`), and that server asks the new program. Then it sends the signal
//! and waits. The server reports to a datagram socket this process holds
//! ([`crate::handover::report_name`]); a report counts only when the kernel
//! says the server's process sent it. Its process id is the same through the
//! whole of a handover, until another process serves.

/// Another process serves.
pub const REPLACED: i32 = 0;
/// Not replaced: the server that ran goes on serving.
pub const KEPT: i32 = 1;
/// It cannot be told, or nothing serves: look.
pub const UNKNOWN: i32 = 2;
/// Not replaced, and only a restart updates this server.
pub const RESTART: i32 = 3;

/// Updates the server `which` names (a process id, or a systemd unit) and
/// returns the exit code. Blocks for as long as the update takes.
pub fn run(which: &str) -> i32 {
    match update(which) {
        Ok(pid) => {
            println!("updated: process {pid} serves");
            REPLACED
        }
        Err((code, why)) => {
            eprintln!(
                "{}: {why}",
                match code {
                    KEPT => "not updated, the server serves on",
                    RESTART => "not updated, the server serves on; restart it to update it",
                    _ => "the update's outcome is not known, or no server runs",
                }
            );
            code
        }
    }
}

#[cfg(windows)]
fn update(_which: &str) -> Result<String, (i32, String)> {
    Err((RESTART, "a running server is not replaced on Windows".into()))
}

#[cfg(not(any(windows, target_os = "linux")))]
fn update(_which: &str) -> Result<String, (i32, String)> {
    Err((KEPT, "--update-running needs Linux; send the server SIGUSR2 and read its log".into()))
}

#[cfg(target_os = "linux")]
use linux::update;

#[cfg(target_os = "linux")]
mod linux {
    use super::{KEPT, RESTART, UNKNOWN};
    use crate::handover::{report, report_name};
    use std::io;
    use std::os::fd::AsRawFd;
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::net::{SocketAddr, UnixDatagram};
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    /// The whole update, the waits its options allow included.
    const LIMIT: Duration = Duration::from_secs(3600);

    type Failed = (i32, String);

    pub fn update(which: &str) -> Result<String, Failed> {
        let pid = server(which)?;
        let gone = || (UNKNOWN, format!("process {pid} does not run"));
        let started = start_time(pid).ok_or_else(gone)?;
        let owner = std::fs::metadata(format!("/proc/{pid}")).map_err(|_| gone())?;
        // SAFETY: asks for a number.
        let me = unsafe { libc::geteuid() };
        if me != 0 && me != owner.uid() {
            return Err((KEPT, format!("process {pid} is another user's: run this as root or as that user")));
        }
        // The reports go to an address of the server's network namespace.
        let net = |p: &str| std::fs::read_link(format!("/proc/{p}/ns/net")).ok();
        if net("self") != net(&pid.to_string()) {
            return Err((KEPT, format!("process {pid} runs in a container: run this inside it, with the process id it has there")));
        }

        reports(pid, me == 0, owner.uid(), owner.gid())?;
        if !catches_usr2(pid) {
            return Err((KEPT, format!("process {pid} is not ready to be updated (it is starting, or is no server)")));
        }
        let own_number = own_number(pid).unwrap_or(pid as u32);
        let inbox = listen(own_number).map_err(|e| match e.kind() {
            io::ErrorKind::AddrInUse => (KEPT, format!("another --update-running waits for process {pid}")),
            _ => (KEPT, format!("cannot listen for the server's reports: {e}")),
        })?;
        // Still the process asked above.
        if start_time(pid).as_ref() != Some(&started) {
            return Err(gone());
        }
        // SAFETY: a signal the process was just seen to catch.
        if unsafe { libc::kill(pid, libc::SIGUSR2) } != 0 {
            return Err((KEPT, format!("process {pid} could not be signalled: {}", io::Error::last_os_error())));
        }

        let deadline = Instant::now() + LIMIT;
        let mut buf = [0u8; 4096];
        loop {
            // Asked before the reading: a report sent just before the end is
            // read below.
            let runs = start_time(pid).as_ref() == Some(&started);
            match receive(&inbox, &mut buf) {
                Ok((n, Some(from))) if from == pid => {
                    let text = String::from_utf8_lossy(&buf[..n]).into_owned();
                    let mut chars = text.chars();
                    let kind = chars.next();
                    let rest = chars.as_str().to_string();
                    match kind {
                        Some(report::PROGRESS) => println!("{rest}"),
                        Some(report::REPLACED) => return Ok(rest),
                        Some(report::KEPT) => return Err((KEPT, rest)),
                        Some(report::RESTART) => return Err((RESTART, rest)),
                        _ => return Err((UNKNOWN, rest)),
                    }
                    continue;
                }
                // Not the server's.
                Ok(_) => continue,
                Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted) => {}
                Err(e) => return Err((UNKNOWN, format!("reading the server's reports: {e}"))),
            }
            if !runs {
                return Err((UNKNOWN, format!("process {pid} ended and did not say what took its place; see its log")));
            }
            if Instant::now() >= deadline {
                return Err((UNKNOWN, format!("nothing came of it within {LIMIT:?}; see the server's log")));
            }
        }
    }

    /// The process `which` names.
    fn server(which: &str) -> Result<libc::pid_t, Failed> {
        if let Ok(pid) = which.parse::<libc::pid_t>() {
            return if pid > 0 { Ok(pid) } else { Err((UNKNOWN, format!("{which} is not a process id"))) };
        }
        let mut why = String::new();
        for user in [false, true] {
            let mut c = Command::new("systemctl");
            if user {
                c.arg("--user");
            }
            match c.args(["show", "--property=MainPID", "--value", "--", which]).stdin(Stdio::null()).output() {
                Ok(out) => match String::from_utf8_lossy(&out.stdout).trim().parse::<libc::pid_t>() {
                    Ok(pid) if pid > 0 => return Ok(pid),
                    _ => why = format!("the unit {which} runs no process {}", String::from_utf8_lossy(&out.stderr).trim()),
                },
                Err(e) => why = format!("systemctl: {e}"),
            }
        }
        Err((UNKNOWN, why.trim_end().to_string()))
    }

    /// The fields of `/proc/PID/stat` after the name, which may hold anything.
    fn start_time(pid: libc::pid_t) -> Option<String> {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
        // The third field is the state, the 22nd the start time.
        let state = fields.next()?;
        (!matches!(state, "Z" | "X")).then(|| fields.nth(18).map(str::to_string)).flatten()
    }

    fn status(pid: libc::pid_t, name: &str) -> Option<String> {
        let all = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        all.lines().find_map(|l| l.strip_prefix(name)?.strip_prefix(':')).map(|v| v.trim().to_string())
    }

    fn catches_usr2(pid: libc::pid_t) -> bool {
        status(pid, "SigCgt")
            .and_then(|mask| u64::from_str_radix(&mask, 16).ok())
            .is_some_and(|mask| mask & (1 << (libc::SIGUSR2 - 1)) != 0)
    }

    /// The process id the process has for itself, in its own namespace.
    fn own_number(pid: libc::pid_t) -> Option<u32> {
        status(pid, "NSpid")?.split_whitespace().last()?.parse().ok()
    }

    /// Asks the program that runs (whatever is at its path by now) whether
    /// it reports a handover. As its own user, never as root.
    fn reports(pid: libc::pid_t, root: bool, uid: u32, gid: u32) -> Result<(), Failed> {
        let mut c = Command::new(format!("/proc/{pid}/exe"));
        c.args(["--supports", "handover-report"]).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
        if root && uid != 0 {
            c.gid(gid).uid(uid);
        }
        let mut child = c.spawn().map_err(|e| (KEPT, format!("asking the running program what it supports: {e}")))?;
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match child.try_wait() {
                Ok(Some(s)) if s.success() => return Ok(()),
                Ok(Some(_)) => return Err((RESTART, format!("process {pid} runs a version before 1.2.10"))),
                Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
                other => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err((KEPT, format!("the running program did not say what it supports ({other:?})")));
                }
            }
        }
    }

    fn listen(number: u32) -> io::Result<UnixDatagram> {
        let socket = UnixDatagram::bind_addr(&SocketAddr::from_abstract_name(report_name(number))?)?;
        let on: libc::c_int = 1;
        // SAFETY: `on` lives through the call, and its size is given.
        let r = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PASSCRED,
                (&raw const on).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if r != 0 {
            return Err(io::Error::last_os_error());
        }
        socket.set_read_timeout(Some(Duration::from_millis(500)))?;
        Ok(socket)
    }

    /// One report and the process that sent it, as the kernel knows it.
    fn receive(socket: &UnixDatagram, buf: &mut [u8]) -> io::Result<(usize, Option<libc::pid_t>)> {
        let mut control = [0u64; 16];
        let mut iov = libc::iovec { iov_base: buf.as_mut_ptr().cast(), iov_len: buf.len() };
        // SAFETY: all zeroes is a valid empty header; every pointer put in it
        // outlives the calls; the control messages are walked as the kernel
        // left them, and read unaligned.
        unsafe {
            let mut msg: libc::msghdr = std::mem::zeroed();
            msg.msg_iov = &mut iov;
            msg.msg_iovlen = 1;
            msg.msg_control = control.as_mut_ptr().cast();
            msg.msg_controllen = std::mem::size_of_val(&control) as _;
            let n = libc::recvmsg(socket.as_raw_fd(), &mut msg, 0);
            if n < 0 {
                return Err(io::Error::last_os_error());
            }
            let mut from = None;
            let mut c = libc::CMSG_FIRSTHDR(&msg);
            while !c.is_null() {
                if (*c).cmsg_level == libc::SOL_SOCKET && (*c).cmsg_type == libc::SCM_CREDENTIALS {
                    from = Some(std::ptr::read_unaligned(libc::CMSG_DATA(c).cast::<libc::ucred>()).pid);
                }
                c = libc::CMSG_NXTHDR(&msg, c);
            }
            Ok((n as usize, from))
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_report_comes_with_the_process_that_sent_it() {
            // A number no process has.
            let number = u32::MAX - std::process::id();
            let inbox = listen(number).unwrap();
            assert_eq!(listen(number).unwrap_err().kind(), io::ErrorKind::AddrInUse);
            let out = UnixDatagram::unbound().unwrap();
            out.send_to_addr(b"-on its way", &SocketAddr::from_abstract_name(report_name(number)).unwrap()).unwrap();
            let mut buf = [0u8; 64];
            let (n, from) = receive(&inbox, &mut buf).unwrap();
            assert_eq!(&buf[..n], b"-on its way");
            assert_eq!(from, Some(std::process::id() as libc::pid_t));
            assert!(receive(&inbox, &mut buf).is_err(), "it does not wait for ever");
        }

        #[test]
        fn a_process_is_told_from_another_of_its_number() {
            let me = std::process::id() as libc::pid_t;
            assert_eq!(start_time(me), start_time(me));
            assert!(start_time(me).unwrap().parse::<u64>().unwrap() > 0);
            assert!(own_number(me).is_some());
            assert_eq!(server("0").unwrap_err().0, UNKNOWN);
            assert_eq!(start_time(libc::pid_t::MAX), None);
        }
    }
}
