//! Administration, on the host only: a unix socket (never the network
//! listener), one JSON request per connection, one JSON answer.
//!
//! Who may connect is the socket file's mode (0660) and group
//! (`admin_group`), and each caller is checked again by the kernel's word
//! (`SO_PEERCRED`): root or a member of the admin group. Not the service's
//! own user (unless `admin_allow_service_user`): it is in the admin group
//! only so it can give the socket that group, and a process running as the
//! network-facing service must not administer it. The audit names the
//! caller by uid; with `admin_quorum`, distinct uids approve.

use std::path::Path;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use crate::service::Service;

const MAX_REQUEST: usize = 256 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Request {
    pub op: String,
    #[serde(default)]
    pub args: serde_json::Value,
}

/// The group's id, by name or number.
pub fn group_id(name: &str) -> Result<u32, String> {
    if let Ok(n) = name.parse::<u32>() {
        return Ok(n);
    }
    let text = std::fs::read_to_string("/etc/group").map_err(|e| format!("/etc/group: {e}"))?;
    for line in text.lines() {
        let mut f = line.split(':');
        if f.next() == Some(name) {
            let _ = f.next();
            if let Some(Ok(gid)) = f.next().map(str::parse::<u32>) {
                return Ok(gid);
            }
        }
    }
    Err(format!("no group {name}"))
}

/// Binds the socket: a stale one replaced, mode 0660, the admin group's.
pub fn bind(path: &Path, group: Option<u32>) -> Result<UnixListener, String> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    match std::fs::symlink_metadata(path) {
        Ok(m) => {
            use std::os::unix::fs::FileTypeExt;
            if !m.file_type().is_socket() {
                return Err(format!("{} exists and is not a socket", path.display()));
            }
            if std::os::unix::net::UnixStream::connect(path).is_ok() {
                return Err(format!("{}: another service is listening there", path.display()));
            }
            std::fs::remove_file(path).map_err(|e| format!("{}: {e}", path.display()))?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("{}: {e}", path.display())),
    }
    // Made with no permissions for anyone else, then opened to the group.
    let old = unsafe { libc::umask(0o177) };
    let listener = UnixListener::bind(path);
    unsafe { libc::umask(old) };
    let listener = listener.map_err(|e| format!("{}: {e}", path.display()))?;
    if let Some(gid) = group {
        let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).map_err(|_| "a NUL in the admin socket's path")?;
        if unsafe { libc::chown(c.as_ptr(), u32::MAX, gid) } != 0 {
            return Err(format!("{}: chown to group {gid}: {}", path.display(), std::io::Error::last_os_error()));
        }
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660)).map_err(|e| e.to_string())?;
    }
    Ok(listener)
}

/// The uid and every group of the process at the other end.
fn peer(stream: &UnixStream) -> Option<(u32, Vec<u32>)> {
    let cred = stream.peer_cred().ok()?;
    let mut groups = vec![cred.gid()];
    if let Some(pid) = cred.pid() {
        if let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) {
            if let Some(line) = status.lines().find(|l| l.starts_with("Groups:")) {
                groups.extend(line[7..].split_whitespace().filter_map(|g| g.parse::<u32>().ok()));
            }
        }
    }
    // The unit hides other users' processes from the service
    // (ProtectProc=invisible), so /proc says nothing there: the groups the
    // system's own database gives the user count as well.
    groups.extend(database_groups(cred.uid(), cred.gid()));
    Some((cred.uid(), groups))
}

/// The groups the user database (NSS: /etc/passwd, /etc/group) gives `uid`.
fn database_groups(uid: u32, gid: u32) -> Vec<u32> {
    let mut buf = vec![0 as libc::c_char; 16 * 1024];
    let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
    let mut found: *mut libc::passwd = std::ptr::null_mut();
    // SAFETY: the buffers are ours and live through both calls; `pw_name`
    // points into `buf`, used before it is dropped.
    unsafe {
        if libc::getpwuid_r(uid, &mut pwd, buf.as_mut_ptr(), buf.len(), &mut found) != 0 || found.is_null() {
            return Vec::new();
        }
        let mut count: libc::c_int = 256;
        let mut list = vec![0 as libc::gid_t; count as usize];
        if libc::getgrouplist(pwd.pw_name, gid as libc::gid_t, list.as_mut_ptr(), &mut count) < 0 {
            return Vec::new();
        }
        list.truncate(count.max(0) as usize);
        list
    }
}

pub async fn serve(service: Arc<Service>, listener: UnixListener, group: Option<u32>) {
    let me = unsafe { libc::geteuid() };
    let allow_me = service.config.admin_allow_service_user;
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            continue;
        };
        let service = service.clone();
        tokio::spawn(async move {
            let Some((uid, groups)) = peer(&stream) else { return };
            let allowed = if uid == me && me != 0 { allow_me } else { uid == 0 || group.is_some_and(|g| groups.contains(&g)) };
            let mut stream = stream;
            if !allowed {
                log::warn!("admin socket: uid {uid} is not root or in the admin group (or is the service's own user); refused");
                let _ = stream.write_all(b"{\"ok\":false,\"error\":\"not allowed\"}\n").await;
                return;
            }
            let answer = match tokio::time::timeout(std::time::Duration::from_secs(30), read_request(&mut stream)).await {
                Ok(Ok(req)) => match service.admin(&format!("admin:uid={uid}"), &req.op, &req.args).await {
                    Ok(result) => serde_json::json!({ "ok": true, "result": result }),
                    Err(e) => serde_json::json!({ "ok": false, "error": e }),
                },
                Ok(Err(e)) => serde_json::json!({ "ok": false, "error": e }),
                Err(_) => return,
            };
            let mut text = zeroize::Zeroizing::new(answer.to_string());
            text.push('\n');
            let _ = stream.write_all(text.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
    }
}

async fn read_request(stream: &mut UnixStream) -> Result<Request, String> {
    let mut line = String::new();
    let mut reader = BufReader::new(stream).take(MAX_REQUEST as u64);
    reader.read_line(&mut line).await.map_err(|e| e.to_string())?;
    serde_json::from_str(&line).map_err(|e| format!("not an admin request: {e}"))
}

/// The CLI's side: sends `request`, returns the answer's `result` or its error.
pub async fn call(socket: &Path, request: &Request) -> Result<serde_json::Value, String> {
    let mut stream = UnixStream::connect(socket).await.map_err(|e| format!("{}: {e}", socket.display()))?;
    let mut text = serde_json::to_string(request).map_err(|e| e.to_string())?;
    text.push('\n');
    stream.write_all(text.as_bytes()).await.map_err(|e| e.to_string())?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.map_err(|e| e.to_string())?;
    let v: serde_json::Value = serde_json::from_str(&answer).map_err(|_| format!("the service answered: {}", answer.trim()))?;
    if v["ok"].as_bool() == Some(true) {
        Ok(v["result"].clone())
    } else {
        Err(v["error"].as_str().unwrap_or("the operation failed").to_string())
    }
}
