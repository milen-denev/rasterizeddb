//! The worker process: JavaScript runs here and nowhere else.
//!
//! An interpreter written in C is one memory error away from whatever its
//! process may do. So its process may do nothing: it is started with no
//! environment and three pipes, closes every other descriptor, and on Linux
//! takes from itself every system call but those that move bytes over the
//! pipes and manage its own memory. A worker that cannot do that does not
//! run ([`confine`]).
//!
//! It answers one frame at a time (`super::wire`), and leaves when the pipe
//! from its server closes.

use std::fs::File;
use std::io::{BufReader, Write};
use std::sync::mpsc;

use super::engine::{Engine, Outcome};
use super::wire;

/// Ends the process at once: nothing of the interpreter is freed, which is
/// where a damaged one crashes.
fn leave(code: i32) -> ! {
    #[cfg(unix)]
    // SAFETY: ends the process; nothing after it runs.
    unsafe {
        libc::_exit(code)
    }
    #[cfg(not(unix))]
    std::process::exit(code)
}

/// `file` for as long as the process lives. A `File` that is dropped closes
/// its descriptor, and two threads use these.
fn never_closed(file: File) -> &'static File {
    Box::leak(Box::new(file))
}

/// The pipe from the server: standard input.
#[cfg(unix)]
fn input() -> &'static File {
    use std::os::fd::FromRawFd;
    // SAFETY: the descriptor this process was started with, never closed.
    never_closed(unsafe { File::from_raw_fd(0) })
}

/// The pipe to the server: standard output, past the standard library's own
/// buffer of it, which would write a frame with a newline in it in two.
#[cfg(unix)]
fn output() -> &'static File {
    use std::os::fd::FromRawFd;
    // SAFETY: as above.
    never_closed(unsafe { File::from_raw_fd(1) })
}

#[cfg(windows)]
fn input() -> &'static File {
    use std::os::windows::io::{AsRawHandle, FromRawHandle};
    // SAFETY: the handle this process was started with, never closed.
    never_closed(unsafe { File::from_raw_handle(std::io::stdin().as_raw_handle()) })
}

#[cfg(windows)]
fn output() -> &'static File {
    use std::os::windows::io::{AsRawHandle, FromRawHandle};
    // SAFETY: as above.
    never_closed(unsafe { File::from_raw_handle(std::io::stdout().as_raw_handle()) })
}

/// Is a worker until the server is gone.
pub(super) fn serve() -> ! {
    let parent = settle_down();
    let mut input = BufReader::with_capacity(64 * 1024, input());
    let mut output = output();

    let mut frame = Vec::new();
    if wire::read_frame(&mut input, 64, &mut frame).is_err() {
        leave(0);
    }
    let mut hello = wire::Cursor::new(&frame);
    let (Some(wire::HELLO), Some(protocol), Some(limit), Some(cap)) = (hello.u8(), hello.u32(), hello.u64(), hello.u64()) else {
        leave(2);
    };

    // The thread is made before the process gives up making threads, and
    // waits until it has. Its stack is counted in what the process has now.
    let (up, is_up) = mpsc::channel::<()>();
    let (go, may_go) = mpsc::channel::<()>();
    let made = std::thread::Builder::new().name("js".to_string()).stack_size(16 * 1024 * 1024).spawn(move || {
        let _ = up.send(());
        if may_go.recv().is_ok() {
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| answer_all(input, output, limit as usize)));
            leave(if ran.is_ok() { 0 } else { 101 });
        }
    });
    let ready = if protocol != wire::PROTOCOL {
        Err("it is of another build than its server".to_string())
    } else if made.is_err() || is_up.recv().is_err() {
        Err("it could not start a thread".to_string())
    } else {
        confine(cap)
    };

    let mut said = wire::MAGIC.to_vec();
    let framed = wire::frame(&mut said, wire::READY, |out| {
        wire::put_u32(out, wire::PROTOCOL);
        wire::put_text(out, ready.as_ref().err().map_or("", String::as_str));
    });
    if framed.is_err() || output.write_all(&said).is_err() || ready.is_err() {
        leave(1);
    }
    let _ = go.send(());
    watch_parent(parent)
}

/// Answers requests until the pipe closes or the runtime is spent.
fn answer_all(mut input: BufReader<&'static File>, mut output: &'static File, limit: usize) {
    let mut engine = Engine::new(limit);
    let mut request = Vec::new();
    let mut said = Vec::new();
    while wire::read_frame(&mut input, u32::MAX as usize, &mut request).is_ok() {
        let mut from = wire::Cursor::new(&request);
        let outcome: Option<Outcome> = match from.u8() {
            Some(wire::RESET) => {
                engine.reset();
                continue;
            }
            Some(wire::DEFINE) => match (from.u32(), from.definition()) {
                (Some(id), Some(definition)) => {
                    engine.define(id, definition);
                    continue;
                }
                _ => None,
            },
            Some(wire::CALL) => from.call().map(|call| engine.call(&call)),
            Some(wire::CHECK) => match (from.u32(), from.definition()) {
                (Some(timeout), Some(definition)) => Some(engine.check(&definition, timeout)),
                _ => None,
            },
            _ => None,
        };
        // A frame the server does not write: the two are out of step.
        let Some(Outcome { answer, spent, stale }) = outcome else { return };
        said.clear();
        let framed = wire::frame(&mut said, wire::ANSWER, |out| {
            out.push(if spent { wire::SPENT } else { 0 } | if stale { wire::STALE } else { 0 });
            wire::put_answer(out, &answer);
        });
        if framed.is_err() || output.write_all(&said).is_err() || spent {
            return;
        }
        // One large call is not paid for by every later one.
        for buffer in [&mut request, &mut said] {
            if buffer.capacity() > 1 << 20 {
                *buffer = Vec::new();
            }
        }
    }
}

/// `setrlimit`, whose resource is of another integer type on every C library.
#[cfg(unix)]
macro_rules! cap_at {
    ($what:expr, $to:expr) => {{
        let to = libc::rlimit { rlim_cur: $to, rlim_max: $to };
        // SAFETY: reads the one struct it is given.
        unsafe { libc::setrlimit($what, &to) == 0 }
    }};
}

/// What any worker does first, as trusted code: before it has read anything.
/// Answers the process that started it.
#[cfg(unix)]
fn settle_down() -> i32 {
    // A core would hold a customer's arguments.
    cap_at!(libc::RLIMIT_CORE, 0);
    // SAFETY (all): plain calls about this process alone, with no pointer
    // kept past them.
    unsafe {
        let parent = libc::getppid();
        // A signal to the service's whole group is the server's to act on: it
        // still finishes the statements that need a worker, and closes the
        // pipe when it is done.
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            libc::signal(signal, libc::SIG_IGN);
        }
        libc::chdir(c"/".as_ptr());
        // The server opens everything close-on-exec, but a descriptor some C
        // library left open would hold its data directory's lock and its
        // ports after it is gone.
        close_from_three();
        let _ = libc::nice(5);
        // Reads the time zone now: later it could open nothing.
        let now = 0;
        let mut broken_down: libc::tm = std::mem::zeroed();
        libc::localtime_r(&now, &mut broken_down);
        parent
    }
}

#[cfg(not(unix))]
fn settle_down() -> i32 {
    #[cfg(all(windows, target_pointer_width = "64"))]
    utc::keep();
    0
}

/// QuickJS asks Windows for the machine's time zone, which no environment
/// variable changes for one process. The worker's own import of that function
/// is pointed at one that answers UTC.
#[cfg(all(windows, target_pointer_width = "64"))]
mod utc {
    use std::ffi::{CStr, c_void};

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetModuleHandleW(name: *const u16) -> *mut u8;
        fn VirtualProtect(at: *mut c_void, len: usize, new: u32, old: *mut u32) -> i32;
    }

    /// A `TIME_ZONE_INFORMATION` of no bias, and `TIME_ZONE_ID_UNKNOWN`: a
    /// zone without summer time.
    unsafe extern "system" fn zone(out: *mut [u32; 43]) -> u32 {
        // SAFETY: the caller's structure, of 172 bytes.
        unsafe { out.write([0; 43]) };
        0
    }

    pub(super) fn keep() {
        // SAFETY: reads this executable's own headers, as the loader has
        // mapped them, and writes one pointer of its import table, before
        // anything of this process has asked for the time zone.
        unsafe {
            let base = GetModuleHandleW(std::ptr::null());
            let word = |at: usize| base.add(at).cast::<u32>().read_unaligned() as usize;
            let optional = word(0x3c) + 24;
            // The second data directory: the imports, 20 bytes for each DLL,
            // ended by one of zeros.
            let mut dll = word(optional + 112 + 8);
            while dll != 0 && word(dll + 12) != 0 {
                let (names, pointers) = (word(dll), word(dll + 16));
                let mut i = 0;
                while names != 0 {
                    let name = base.add(names + i * 8).cast::<u64>().read_unaligned();
                    if name == 0 {
                        break;
                    }
                    // Not one imported by number; its name is after a hint.
                    if name >> 63 == 0
                        && CStr::from_ptr(base.add(name as usize + 2).cast()) == c"GetTimeZoneInformation"
                    {
                        let slot = base.add(pointers + i * 8).cast::<usize>();
                        let mut old = 0;
                        // PAGE_READWRITE
                        if VirtualProtect(slot.cast(), 8, 4, &mut old) != 0 {
                            slot.write(zone as *const () as usize);
                            VirtualProtect(slot.cast(), 8, old, &mut old);
                        }
                    }
                    i += 1;
                }
                dll += 20;
            }
        }
    }
}

#[cfg(unix)]
fn close_from_three() {
    // SAFETY: closes descriptors nothing in this process has opened.
    unsafe {
        #[cfg(target_os = "linux")]
        if libc::syscall(libc::SYS_close_range, 3 as libc::c_uint, libc::c_uint::MAX, 0 as libc::c_uint) == 0 {
            return;
        }
        let open = match libc::sysconf(libc::_SC_OPEN_MAX) {
            n if n > 0 => n.min(1 << 20) as i32,
            _ => 1 << 16,
        };
        for fd in 3..open {
            libc::close(fd);
        }
    }
}

/// Gives up what a worker does not need, for good, before it is given any
/// JavaScript. An error is why it must not run.
#[cfg(target_os = "linux")]
fn confine(cap: u64) -> Result<(), String> {
    // When memory is short the kernel is to end a worker and not the server.
    // Best effort: a container may forbid it.
    let _ = std::fs::write("/proc/self/oom_score_adj", "1000");
    if cap > 0 {
        // Over what the process has now: the executable's own data and the
        // thread's stack are not JavaScript's. Not `RLIMIT_AS`, which would
        // count the whole executable.
        let pages = std::fs::read_to_string("/proc/self/statm")
            .ok()
            .and_then(|s| s.split_whitespace().nth(5).and_then(|n| n.parse::<u64>().ok()))
            .ok_or("it could not read its own memory use (/proc/self/statm)")?;
        // SAFETY: reads a constant of the system.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as u64;
        if !cap_at!(libc::RLIMIT_DATA, pages.saturating_mul(page).saturating_add(cap) as _) {
            return Err(format!("it could not limit its memory: {}", std::io::Error::last_os_error()));
        }
    }
    cap_at!(libc::RLIMIT_NOFILE, 3);
    // SAFETY: `prctl` with plain numbers; the filter outlives the call that
    // reads it.
    unsafe {
        let none = 0 as libc::c_ulong;
        // No core and no `/proc/<pid>/mem`, also where `core_pattern` is a
        // program, which does not ask `RLIMIT_CORE`.
        libc::prctl(libc::PR_SET_DUMPABLE, none, none, none, none);
        if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1 as libc::c_ulong, none, none, none) != 0 {
            return Err(format!("it could not give up its privileges: {}", std::io::Error::last_os_error()));
        }
        let mut program = filter(libc::getpid() as u32)?;
        let program = libc::sock_fprog { len: program.len() as libc::c_ushort, filter: program.as_mut_ptr() };
        // For every thread there is, or for none and not zero.
        let refused = libc::syscall(
            libc::SYS_seccomp,
            libc::SECCOMP_SET_MODE_FILTER,
            libc::SECCOMP_FILTER_FLAG_TSYNC as libc::c_uint,
            &program as *const libc::sock_fprog,
        );
        match refused {
            0 => Ok(()),
            -1 => Err(format!("it could not limit its system calls (seccomp): {}", std::io::Error::last_os_error())),
            _ => Err("it could not limit the system calls of all its threads (seccomp)".to_string()),
        }
    }
}

/// Elsewhere a worker contains a crash, a hang and memory, and not an
/// attacker who takes over the interpreter (docs/javascript-functions.md).
#[cfg(all(unix, not(target_os = "linux")))]
fn confine(cap: u64) -> Result<(), String> {
    if cap > 0 {
        cap_at!(libc::RLIMIT_DATA, cap as _);
    }
    cap_at!(libc::RLIMIT_NOFILE, 3);
    Ok(())
}

#[cfg(not(unix))]
fn confine(_cap: u64) -> Result<(), String> {
    Ok(())
}

/// The system calls a worker may make, as a seccomp program: those that read
/// and write its pipes, manage its own memory and threads' waiting, tell the
/// time and end it. Not one that opens, connects, starts or signals.
/// Anything else fails with `EPERM`, so a stray call of a C library is an
/// error and not a death.
#[cfg(all(target_os = "linux", target_pointer_width = "64", any(target_arch = "x86_64", target_arch = "aarch64")))]
fn filter(pid: u32) -> Result<Vec<libc::sock_filter>, String> {
    // linux/bpf_common.h, linux/audit.h and `struct seccomp_data`.
    const LOAD: u16 = 0x20;
    const IF_EQUAL: u16 = 0x15;
    #[cfg(target_arch = "x86_64")]
    const IF_AT_LEAST: u16 = 0x35;
    const IF_ANY_BIT: u16 = 0x45;
    const ANSWER: u16 = 0x06;
    const NUMBER: u32 = 0;
    const MACHINE: u32 = 4;
    const FIRST_ARGUMENT: u32 = 16;
    const THIRD_ARGUMENT: u32 = 32;
    #[cfg(target_arch = "x86_64")]
    const THIS_MACHINE: u32 = 0xC000_003E;
    #[cfg(target_arch = "aarch64")]
    const THIS_MACHINE: u32 = 0xC000_00B7;
    let refuse = libc::SECCOMP_RET_ERRNO | libc::EPERM as u32;

    let step = |code: u16, k: u32, jt: u8, jf: u8| libc::sock_filter { code, jt, jf, k };
    let mut program = vec![
        step(LOAD, MACHINE, 0, 0),
        step(IF_EQUAL, THIS_MACHINE, 1, 0),
        step(ANSWER, libc::SECCOMP_RET_KILL_PROCESS, 0, 0),
        step(LOAD, NUMBER, 0, 0),
    ];
    // The same calls under the numbers of the x32 ABI.
    #[cfg(target_arch = "x86_64")]
    program.extend([step(IF_AT_LEAST, 0x4000_0000, 0, 1), step(ANSWER, refuse, 0, 0)]);
    let allowed = [
        libc::SYS_read,
        libc::SYS_write,
        libc::SYS_readv,
        libc::SYS_writev,
        libc::SYS_close,
        libc::SYS_fstat,
        libc::SYS_newfstatat,
        libc::SYS_lseek,
        libc::SYS_munmap,
        libc::SYS_mremap,
        libc::SYS_brk,
        libc::SYS_madvise,
        libc::SYS_futex,
        libc::SYS_rt_sigaction,
        libc::SYS_rt_sigprocmask,
        libc::SYS_rt_sigreturn,
        libc::SYS_sigaltstack,
        libc::SYS_clock_gettime,
        libc::SYS_gettimeofday,
        libc::SYS_clock_nanosleep,
        libc::SYS_nanosleep,
        libc::SYS_getrandom,
        libc::SYS_sched_yield,
        libc::SYS_getcpu,
        libc::SYS_getpid,
        libc::SYS_getppid,
        libc::SYS_gettid,
        #[cfg(target_arch = "x86_64")]
        libc::SYS_poll,
        libc::SYS_ppoll,
        libc::SYS_restart_syscall,
        libc::SYS_exit,
        libc::SYS_exit_group,
    ];
    for number in allowed {
        program.extend([step(IF_EQUAL, number as u32, 0, 1), step(ANSWER, libc::SECCOMP_RET_ALLOW, 0, 0)]);
    }
    // Memory, never to execute: an interpreter has no use for it.
    for number in [libc::SYS_mmap, libc::SYS_mprotect] {
        program.extend([
            step(IF_EQUAL, number as u32, 0, 4),
            step(LOAD, THIRD_ARGUMENT, 0, 0),
            step(IF_ANY_BIT, libc::PROT_EXEC as u32, 1, 0),
            step(ANSWER, libc::SECCOMP_RET_ALLOW, 0, 0),
            step(ANSWER, refuse, 0, 0),
        ]);
    }
    // `abort` signals its own process; no other, as the server's is of the
    // same user.
    program.extend([
        step(IF_EQUAL, libc::SYS_tgkill as u32, 0, 4),
        step(LOAD, FIRST_ARGUMENT, 0, 0),
        step(IF_EQUAL, pid, 0, 1),
        step(ANSWER, libc::SECCOMP_RET_ALLOW, 0, 0),
        step(ANSWER, refuse, 0, 0),
        step(ANSWER, refuse, 0, 0),
    ]);
    Ok(program)
}

#[cfg(all(
    target_os = "linux",
    not(all(target_pointer_width = "64", any(target_arch = "x86_64", target_arch = "aarch64")))
))]
fn filter(_pid: u32) -> Result<Vec<libc::sock_filter>, String> {
    Err("its system calls cannot be limited on this processor".to_string())
}

/// Leaves when the server is gone, whatever JavaScript is doing: the server's
/// end of the pipe closes as it exits, is killed or replaces itself. Not
/// `PR_SET_PDEATHSIG`: that fires when the *thread* that started this process
/// ends, and the server's blocking threads come and go.
#[cfg(unix)]
fn watch_parent(parent: i32) -> ! {
    loop {
        let mut pipe = libc::pollfd { fd: 0, events: 0, revents: 0 };
        // SAFETY: one descriptor, in a struct that outlives the call.
        let ready = unsafe { libc::poll(&mut pipe, 1, 1000) };
        let closed = ready > 0 && pipe.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0;
        if closed || unsafe { libc::getppid() } != parent {
            leave(0);
        }
    }
}

/// On Windows the pool's job object ends a worker with its server.
#[cfg(not(unix))]
fn watch_parent(_parent: i32) -> ! {
    loop {
        std::thread::park();
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    /// Not a test of its own: the child of the next one, which gives up this
    /// whole process's system calls.
    #[test]
    fn a_confined_process() {
        if std::env::var_os("RDB_JS_CONFINED").is_none() {
            return;
        }
        let failed = |r: i64| {
            let e = std::io::Error::last_os_error().raw_os_error();
            r == -1 && matches!(e, Some(libc::EPERM | libc::EMFILE))
        };
        super::confine(64 << 20).expect("confined");
        // SAFETY (all): calls that the filter refuses; none has an effect.
        unsafe {
            let path = c"/etc/passwd".as_ptr();
            assert!(failed(libc::open(path, libc::O_RDONLY).into()), "open");
            assert!(failed(libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0).into()), "socket");
            assert!(failed(libc::kill(libc::getppid(), 0).into()), "kill the parent");
            assert!(failed(libc::fork().into()), "fork");
            let exec = libc::mmap(std::ptr::null_mut(), 4096, libc::PROT_EXEC, libc::MAP_PRIVATE | libc::MAP_ANON, -1, 0);
            assert!(failed(exec as i64), "memory to execute");
            let plain = libc::mmap(
                std::ptr::null_mut(),
                4096,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANON,
                -1,
                0,
            );
            assert_ne!(plain, libc::MAP_FAILED, "plain memory");
            // Over the pipe and out: the harness could not end this process
            // in its usual way.
            let said = b"confined\n";
            libc::write(1, said.as_ptr().cast(), said.len());
            libc::_exit(0);
        }
    }

    #[test]
    fn a_worker_can_open_and_start_nothing() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["core::js::worker::tests::a_confined_process", "--exact", "--nocapture", "--test-threads=1"])
            .env("RDB_JS_CONFINED", "1")
            .output()
            .unwrap();
        let (said, errors) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success() && said.contains("confined"), "{:?}\n{said}\n{errors}", out.status);
    }
}
