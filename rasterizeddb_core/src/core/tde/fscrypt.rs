//! The kernel's per-directory encryption (fscrypt, policy v2), driven by its
//! ioctls (`linux/fscrypt.h`; Documentation/filesystems/fscrypt.rst).
//!
//! Why the kernel and not this process: the engine reads its files through
//! memory maps and the page cache, and its crash semantics (the WAL's
//! physical redo, torn tails, in-place overwrites at any byte offset) assume
//! a file's bytes sit at their own offsets with the length the inode says.
//! fscrypt encrypts each 4 KiB block when it is written back and decrypts it
//! when it is read into the page cache, and keeps `i_size` apart from the
//! padded last block, so all of that holds unchanged: a cached read, a
//! mapped read and every byte offset cost nothing more than they did. See
//! docs/customer-keys.md §2 for the alternatives that were rejected.
//!
//! Contents: AES-256-XTS, one tweak per 4 KiB data unit (its logical block
//! number), under a per-file key the kernel derives (HKDF-SHA512) from the
//! master key and a random 16-byte nonce it stores in the file's inode. So no
//! two files share a key stream, and rewriting a block in place shows only
//! which 16-byte blocks changed, never how. Names: AES-256-CTS-CBC.
//!
//! Keys are added per filesystem (`FS_IOC_ADD_ENCRYPTION_KEY`, v2: allowed
//! to an unprivileged user, charged to its key quota) and removed with
//! `FS_IOC_REMOVE_ENCRYPTION_KEY`, after which the kernel evicts the
//! plaintext pages and the files read as `ENOKEY`.

use std::io;
use std::path::Path;

/// `FSCRYPT_MODE_AES_256_XTS`.
const MODE_AES_256_XTS: u8 = 1;
/// `FSCRYPT_MODE_AES_256_CTS`.
const MODE_AES_256_CTS: u8 = 4;
/// `FSCRYPT_POLICY_FLAGS_PAD_32`: names padded to 32 bytes, so a name's
/// length leaks less.
const FLAGS_PAD_32: u8 = 0x03;
/// `FSCRYPT_POLICY_V2`.
const POLICY_V2: u8 = 2;
/// `FSCRYPT_KEY_SPEC_TYPE_IDENTIFIER`.
const KEY_SPEC_IDENTIFIER: u32 = 2;
/// `FSCRYPT_KEY_REMOVAL_STATUS_FLAG_FILES_BUSY`.
pub const REMOVAL_FILES_BUSY: u32 = 0x1;
/// The master key's length: the most fscrypt takes, and what AES-256-XTS
/// needs (`fscrypt_valid_master_key_size`).
pub const MASTER_KEY_LEN: usize = 64;

/// `_IOR('f', 19, struct fscrypt_policy_v1)`.
const FS_IOC_SET_ENCRYPTION_POLICY: libc::c_ulong = 0x800c_6613;
/// `_IOWR('f', 22, __u8[9])`.
const FS_IOC_GET_ENCRYPTION_POLICY_EX: libc::c_ulong = 0xc009_6616;
/// `_IOWR('f', 23, struct fscrypt_add_key_arg)`.
const FS_IOC_ADD_ENCRYPTION_KEY: libc::c_ulong = 0xc050_6617;
/// `_IOWR('f', 24, struct fscrypt_remove_key_arg)`.
const FS_IOC_REMOVE_ENCRYPTION_KEY: libc::c_ulong = 0xc040_6618;
/// `_IOWR('f', 26, struct fscrypt_get_key_status_arg)`.
const FS_IOC_GET_ENCRYPTION_KEY_STATUS: libc::c_ulong = 0xc080_661a;

#[repr(C)]
#[derive(Clone, Copy)]
struct KeySpec {
    kind: u32,
    reserved: u32,
    identifier: [u8; 32],
}

impl KeySpec {
    fn of(identifier: &[u8; 16]) -> Self {
        let mut u = [0u8; 32];
        u[..16].copy_from_slice(identifier);
        Self { kind: KEY_SPEC_IDENTIFIER, reserved: 0, identifier: u }
    }
}

#[repr(C)]
struct AddKeyArg {
    spec: KeySpec,
    raw_size: u32,
    key_id: u32,
    reserved: [u32; 8],
    raw: [u8; MASTER_KEY_LEN],
}

impl Drop for AddKeyArg {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.raw);
    }
}

#[repr(C)]
struct RemoveKeyArg {
    spec: KeySpec,
    removal_status_flags: u32,
    reserved: [u32; 5],
}

#[repr(C)]
struct KeyStatusArg {
    spec: KeySpec,
    reserved: [u32; 6],
    status: u32,
    status_flags: u32,
    user_count: u32,
    out_reserved: [u32; 13],
}

#[repr(C)]
#[derive(Clone, Copy)]
struct PolicyV2 {
    version: u8,
    contents_mode: u8,
    filenames_mode: u8,
    flags: u8,
    log2_data_unit_size: u8,
    reserved: [u8; 3],
    identifier: [u8; 16],
}

#[repr(C)]
struct GetPolicyEx {
    size: u64,
    policy: PolicyV2,
}

const _: () = {
    assert!(std::mem::size_of::<KeySpec>() == 40);
    assert!(std::mem::size_of::<AddKeyArg>() == 80 + MASTER_KEY_LEN);
    assert!(std::mem::size_of::<RemoveKeyArg>() == 64);
    assert!(std::mem::size_of::<KeyStatusArg>() == 128);
    assert!(std::mem::size_of::<PolicyV2>() == 24);
};

/// What a key's status is on a filesystem.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyStatus {
    Absent,
    Present,
    /// Removed while files were still open: new opens fail, the open ones
    /// read on until they close.
    IncompletelyRemoved,
}

/// The policy a directory carries, as far as this module cares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    /// Not encrypted.
    None,
    /// Ours: v2, AES-256-XTS/CTS, the key with this identifier.
    V2([u8; 16]),
    /// Encrypted some other way (v1, other modes): never treated as ours.
    Other,
}

fn open_dir(path: &Path) -> io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
        .open(path)
}

fn ioctl<T>(file: &std::fs::File, request: libc::c_ulong, arg: *mut T) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: `arg` points to a live, correctly sized `repr(C)` value the
    // request's encoding names; the kernel reads and writes only within it.
    let rc = unsafe { libc::ioctl(file.as_raw_fd(), request as _, arg) };
    if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

/// Adds `master` to the filesystem holding `on` and returns the identifier
/// the kernel computed for it (HKDF of the key: the same key always gets the
/// same identifier, a different key never does).
pub fn add_key(on: &Path, master: &[u8; MASTER_KEY_LEN]) -> io::Result<[u8; 16]> {
    let file = open_dir(on)?;
    let mut arg = AddKeyArg {
        spec: KeySpec { kind: KEY_SPEC_IDENTIFIER, reserved: 0, identifier: [0; 32] },
        raw_size: MASTER_KEY_LEN as u32,
        key_id: 0,
        reserved: [0; 8],
        raw: *master,
    };
    ioctl(&file, FS_IOC_ADD_ENCRYPTION_KEY, &mut arg as *mut AddKeyArg)?;
    let mut identifier = [0u8; 16];
    identifier.copy_from_slice(&arg.spec.identifier[..16]);
    Ok(identifier)
}

/// Removes this user's claim on the key. Returns the removal status flags:
/// [`REMOVAL_FILES_BUSY`] when files are still open, so their plaintext is
/// still reachable through them until they close and this is called again.
pub fn remove_key(on: &Path, identifier: &[u8; 16]) -> io::Result<u32> {
    let file = open_dir(on)?;
    let mut arg = RemoveKeyArg { spec: KeySpec::of(identifier), removal_status_flags: 0, reserved: [0; 5] };
    match ioctl(&file, FS_IOC_REMOVE_ENCRYPTION_KEY, &mut arg as *mut RemoveKeyArg) {
        Ok(()) => Ok(arg.removal_status_flags),
        // Not there (never added, or already removed): removed is what the
        // caller wanted.
        Err(e) if e.raw_os_error() == Some(libc::ENOKEY) => Ok(0),
        Err(e) => Err(e),
    }
}

pub fn key_status(on: &Path, identifier: &[u8; 16]) -> io::Result<KeyStatus> {
    let file = open_dir(on)?;
    let mut arg = KeyStatusArg {
        spec: KeySpec::of(identifier),
        reserved: [0; 6],
        status: 0,
        status_flags: 0,
        user_count: 0,
        out_reserved: [0; 13],
    };
    ioctl(&file, FS_IOC_GET_ENCRYPTION_KEY_STATUS, &mut arg as *mut KeyStatusArg)?;
    Ok(match arg.status {
        2 => KeyStatus::Present,
        3 => KeyStatus::IncompletelyRemoved,
        _ => KeyStatus::Absent,
    })
}

/// Encrypts the **empty** directory `dir` under the key `identifier`, which
/// must have been added by this user. Everything made in it afterwards, at
/// any depth, inherits the policy.
pub fn set_policy(dir: &Path, identifier: &[u8; 16]) -> io::Result<()> {
    let file = open_dir(dir)?;
    let mut policy = PolicyV2 {
        version: POLICY_V2,
        contents_mode: MODE_AES_256_XTS,
        filenames_mode: MODE_AES_256_CTS,
        flags: FLAGS_PAD_32,
        log2_data_unit_size: 0,
        reserved: [0; 3],
        identifier: *identifier,
    };
    ioctl(&file, FS_IOC_SET_ENCRYPTION_POLICY, &mut policy as *mut PolicyV2)
}

/// The policy `dir` carries. `Err` with `EOPNOTSUPP` when its filesystem
/// cannot encrypt at all (ext4 without `-O encrypt`, tmpfs, NTFS).
pub fn policy(dir: &Path) -> io::Result<Policy> {
    let file = open_dir(dir)?;
    let mut arg = GetPolicyEx {
        size: std::mem::size_of::<PolicyV2>() as u64,
        policy: PolicyV2 {
            version: 0,
            contents_mode: 0,
            filenames_mode: 0,
            flags: 0,
            log2_data_unit_size: 0,
            reserved: [0; 3],
            identifier: [0; 16],
        },
    };
    match ioctl(&file, FS_IOC_GET_ENCRYPTION_POLICY_EX, &mut arg as *mut GetPolicyEx) {
        Ok(()) => {
            let p = arg.policy;
            Ok(
                if p.version == POLICY_V2
                    && p.contents_mode == MODE_AES_256_XTS
                    && p.filenames_mode == MODE_AES_256_CTS
                {
                    Policy::V2(p.identifier)
                } else {
                    Policy::Other
                },
            )
        }
        Err(e) if e.raw_os_error() == Some(libc::ENODATA) => Ok(Policy::None),
        Err(e) => Err(e),
    }
}

/// Whether directories on `path`'s filesystem can be encrypted.
pub fn supported(path: &Path) -> bool {
    policy(path).is_ok()
}
