//! What a streamed result's client was too slow to take while the scan ran
//! (`core::row::row_stream`): in a file without a name, sent once the scan
//! has let go of the table. In memory, one client that stopped reading held
//! a whole table there.

use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

use rclite::Arc;

use super::cursors::{files_in, files_most, nameless, read_at, write_at};
use crate::core::database::Database;
use crate::core::temp_files::OnFiles;

/// See the module docs.
pub(crate) struct Rest {
    of: Option<Arc<Database>>,
    /// Made with the first chunk; `None` where that failed.
    file: OnceLock<Option<Kept>>,
    /// Where each chunk lies, and its length.
    chunks: Mutex<Vec<(u64, usize)>>,
}

struct Kept {
    file: File,
    on_files: OnFiles,
    end: AtomicU64,
    most: u64,
}

impl Rest {
    pub(crate) fn new(database: &Arc<Database>) -> Rest {
        Rest { of: Some(database.clone()), file: OnceLock::new(), chunks: Mutex::default() }
    }

    /// Whether every chunk went to the client as it was made.
    pub(crate) fn is_empty(&self) -> bool {
        self.file.get().is_none()
    }

    /// Takes `chunk`; `false` when there is no file for it, or no room in one:
    /// it stays in memory then, and is counted there.
    pub(crate) fn put(&self, chunk: &[u8]) -> bool {
        let kept = self.file.get_or_init(|| {
            use crate::core::policy_hooks;
            let of = self.of.as_ref().and_then(|d| d.location.as_ref()).map(PathBuf::from);
            // The storage limit of a database on a shared server.
            let shared = self
                .of
                .as_ref()
                .filter(|_| policy_hooks::installed())
                .map(|d| policy_hooks::tenancy().limits(&d.name).max_bytes.unwrap_or(u64::MAX));
            let dir = files_in(of.as_deref());
            let most = files_most(&dir);
            match nameless(&dir) {
                Ok(file) => {
                    let on_files = OnFiles::new(dir, of.as_deref(), shared);
                    Some(Kept { file, on_files, end: AtomicU64::new(0), most })
                }
                Err(e) => {
                    log::warn!("no temporary file for a result whose client reads slowly: {e}");
                    None
                }
            }
        });
        let Some(kept) = kept else { return false };
        let len = chunk.len() as u64;
        if kept.end.load(Ordering::Relaxed) + len > kept.most || kept.on_files.grow(len).is_err() {
            return false;
        }
        let at = kept.end.fetch_add(len, Ordering::Relaxed);
        if let Err(e) = write_at(&kept.file, chunk, at) {
            log::warn!("could not write to a temporary file: {e}");
            return false;
        }
        self.chunks.lock().unwrap_or_else(PoisonError::into_inner).push((at, chunk.len()));
        FILED.fetch_add(1, Ordering::Relaxed);
        true
    }

    pub(crate) fn len(&self) -> usize {
        self.chunks.lock().unwrap_or_else(PoisonError::into_inner).len()
    }

    /// Chunk `i`, counted from 0; `None` past the last.
    pub(crate) fn chunk(&self, i: usize) -> Option<Result<Vec<u8>, String>> {
        let len = self.chunks.lock().unwrap_or_else(PoisonError::into_inner).get(i)?.1;
        self.part(i, 0, len)
    }

    /// The `len` bytes of chunk `i` from `from` on; `None` where it has not so
    /// many.
    pub(crate) fn part(&self, i: usize, from: u64, len: usize) -> Option<Result<Vec<u8>, String>> {
        let (at, whole) = *self.chunks.lock().unwrap_or_else(PoisonError::into_inner).get(i)?;
        if from + len as u64 > whole as u64 {
            return None;
        }
        let kept = self.file.get()?.as_ref()?;
        let mut bytes = vec![0u8; len];
        Some(match read_at(&kept.file, &mut bytes, at + from) {
            Ok(()) => Ok(bytes),
            Err(e) => Err(format!("could not read a temporary file: {e}")),
        })
    }
}

/// Chunks that waited in a file. For tests.
pub static FILED: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
mod tests {
    use super::*;

    fn rest(most: u64) -> Rest {
        let rest = Rest { of: None, file: OnceLock::new(), chunks: Mutex::default() };
        let dir = std::env::temp_dir();
        let kept = Kept { file: nameless(&dir).unwrap(), on_files: OnFiles::new(dir, None, None), end: AtomicU64::new(0), most };
        assert!(rest.file.set(Some(kept)).is_ok());
        rest
    }

    #[test]
    fn chunks_come_back_as_they_were_and_one_too_many_is_not_taken() {
        let rest = rest(100);
        assert!(rest.put(&[1; 60]));
        assert!(!rest.put(&[2; 60]));
        assert!(rest.put(&[3; 40]));
        assert_eq!(rest.chunk(0), Some(Ok(vec![1; 60])));
        assert_eq!(rest.chunk(1), Some(Ok(vec![3; 40])));
        assert_eq!(rest.chunk(2), None);
    }
}
