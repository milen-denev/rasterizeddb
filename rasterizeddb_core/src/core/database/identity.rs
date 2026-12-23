//! A database's identity: which database a directory holds, whatever its
//! name is.
//!
//! A backup keeps databases by name, and a name dropped and made again is
//! another customer's database. A restore out of a backup compares the
//! identity in the backup with the one in the database it is asked for
//! (`branch::restore_point`), so nobody is given what an earlier database of
//! the name held.
//!
//! Sixteen random bytes, made with the database and never changed. They are
//! in a file of the database's directory, so a snapshot takes them with the
//! rest. A branch has its parent's: it is the same customer's data, and
//! `PROMOTE BRANCH` puts it under the parent's name, whose earlier backups
//! stay its own. A database from before identities gets one at its next open
//! under a tenancy policy; backups made until then hold none. An earlier
//! build leaves the file alone.

use std::io::{self, Write};
use std::path::Path;

/// In a database's directory: its identity, as 32 hex digits. Copied by
/// every backup and branch, so its name must stay off their lists of what is
/// left out (`backup::excluded_file`, `branch::excluded`).
pub const IDENTITY_FILE: &str = "db_identity";

/// Two callers of [`ensure`] must not each make an identity: one would be
/// answered with the one the other replaced.
static MAKING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// The identity of the database in `dir`; `None` when it has none. A file
/// that does not read as one is an error, never "none".
pub fn read(dir: &Path) -> io::Result<Option<[u8; 16]>> {
    let path = dir.join(IDENTITY_FILE);
    let text = match std::fs::read(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    match parse(text.trim_ascii()) {
        Some(id) => Ok(Some(id)),
        None => Err(io::Error::new(io::ErrorKind::InvalidData, format!("{} does not hold an identity", path.display()))),
    }
}

/// The identity of the database in `dir`, made now when it has none.
pub fn ensure(dir: &Path) -> io::Result<[u8; 16]> {
    let _making = MAKING.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(id) = read(dir)? {
        return Ok(id);
    }
    let mut id = [0u8; 16];
    crate::auth::fill_random(&mut id);
    write(dir, &id)?;
    Ok(id)
}

/// Makes `id` the identity of the database in `dir`: for a branch, which
/// has its parent's.
pub(super) fn write(dir: &Path, id: &[u8; 16]) -> io::Result<()> {
    // A database in memory has no directory, and an empty path would put the
    // file in the server's working directory.
    if dir.as_os_str().is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "a database in memory has no identity"));
    }
    let text: String = id.iter().map(|b| format!("{b:02x}")).collect();
    let path = dir.join(IDENTITY_FILE);
    // `.partial`: no snapshot takes one.
    let temp = dir.join(format!("{IDENTITY_FILE}.partial"));
    {
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
    }
    std::fs::rename(&temp, &path)?;
    crate::core::wal::sync_parent_dir(&path)
}

fn parse(text: &[u8]) -> Option<[u8; 16]> {
    if text.len() != 32 || !text.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    let value = u128::from_str_radix(std::str::from_utf8(text).ok()?, 16).ok()?;
    Some(value.to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_identity_is_made_once_and_is_each_databases_own() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        assert_eq!(read(a.path()).unwrap(), None);
        let id = ensure(a.path()).unwrap();
        assert_eq!(ensure(a.path()).unwrap(), id, "made again");
        assert_eq!(read(a.path()).unwrap(), Some(id));
        assert_ne!(ensure(b.path()).unwrap(), id);
        write(b.path(), &id).unwrap();
        assert_eq!(read(b.path()).unwrap(), Some(id));
        assert_eq!(std::fs::read_dir(a.path()).unwrap().count(), 1, "no temporary file is left");
    }

    #[test]
    fn a_damaged_identity_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        for text in ["", "abc", "+123456789012345678901234567890f", "zz345678901234567890123456789012"] {
            std::fs::write(dir.path().join(IDENTITY_FILE), text).unwrap();
            assert!(read(dir.path()).is_err(), "{text:?}");
            assert!(ensure(dir.path()).is_err(), "{text:?}");
        }
    }

    #[test]
    fn a_path_that_is_no_directory_is_refused() {
        assert!(ensure(Path::new("")).is_err());
        assert!(!Path::new(IDENTITY_FILE).exists());
    }

    /// A backup without it would be refused to its own database.
    #[cfg(feature = "s3_backup")]
    #[test]
    fn a_backup_takes_it() {
        assert!(!crate::core::backup::excluded_from_copy(IDENTITY_FILE));
        assert!(crate::core::backup::excluded_from_copy(&format!("{IDENTITY_FILE}.partial")));
    }
}
