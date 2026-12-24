//! Which snapshots are being read, by any process.
//!
//! A restore, or a standby's first copy, takes as long as its download, and
//! retention on the server that writes the backup must not remove what it
//! reads. Inside one process [`PinnedSnapshot`] says so. A restore from the
//! command line, or on another server, says so in the backup's own location:
//! an object under `readers/` with the snapshot's id and when the pin expires,
//! written again while the read goes on and deleted at its end. A reader that
//! was killed leaves one that expires.
//!
//! The reader writes its pin and *then* reads the catalogue it goes by;
//! retention publishes the catalogue without a snapshot and *then* looks at
//! the pins again before it deletes. So either the reader sees the snapshot
//! gone and picks another, or retention sees the pin and puts it back.
//!
//! A server from before 1.2.10 neither writes nor reads these and touches
//! nothing under `readers/`. A reader whose credentials cannot write goes on
//! without a pin, as it did then.

use std::collections::HashSet;
use std::io;
use std::time::Duration;

use log::{debug, warn};
use serde::{Deserialize, Serialize};

use super::crypt::BackupClient;
use super::s3::S3Client;
use super::{BackupConfig, PinnedSnapshot, timeutil};

/// Where the pins are, under the backup's prefix. Neither `snapshots/` nor
/// `wal/`, which are swept.
pub(super) const READERS: &str = "readers/";

/// How long a pin holds without being renewed. A store refuses requests from
/// a clock more than 15 minutes off, so this is well past what two clocks can
/// differ by.
const HOLDS_SECS: u64 = 3600;
const RENEW: Duration = Duration::from_secs(300);
/// How often, and after what waits, a reader looks for a snapshot that went
/// from the catalogue as it was pinned: retention puts it back, once it has
/// seen the pin.
pub(super) const PUT_BACK_WAITS_MS: [u64; 6] = [100, 300, 600, 1_000, 2_000, 4_000];
/// A pin that claims to hold longer than this was not written by a reader.
const LONGEST_SECS: u64 = 86_400;

#[derive(Serialize, Deserialize)]
struct Pin {
    snapshot: String,
    /// Unix seconds.
    until: u64,
}

fn body(snapshot: &str) -> io::Result<Vec<u8>> {
    let pin = Pin { snapshot: snapshot.to_string(), until: timeutil::now_unix() + HOLDS_SECS };
    serde_json::to_vec(&pin).map_err(io::Error::other)
}

/// Keeps a snapshot, and the log it needs, from every server's retention
/// until it is released or dropped.
pub(super) struct ReadPin {
    snapshot: String,
    _here: PinnedSnapshot,
    /// Dropping it ends the renewals, and the object goes.
    _held: Option<tokio::sync::oneshot::Sender<()>>,
    renewing: Option<tokio::task::JoinHandle<()>>,
}

impl ReadPin {
    /// Taken under [`super::retention_gate`]. The catalogue read *after* this
    /// is the one to go by; see the module docs.
    pub(super) async fn new(client: &BackupClient, config: &BackupConfig, snapshot: &str) -> Self {
        let mut pin = ReadPin {
            snapshot: snapshot.to_string(),
            _here: PinnedSnapshot::new(config, snapshot),
            _held: None,
            renewing: None,
        };
        let client = client.raw().clone();
        let key = config.key(&format!("{READERS}{:016x}{:016x}.json", fastrand::u64(..), fastrand::u64(..)));
        if let Err(e) = write(&client, &key, snapshot).await {
            warn!(
                "Could not note in s3://{}/{key} that snapshot {snapshot} is being read ({e}); if the server \
                 that writes this backup removes the snapshot meanwhile, this read fails and can be repeated",
                config.bucket
            );
            if e.kind() == io::ErrorKind::PermissionDenied {
                return pin;
            }
        }
        let (held, mut released) = tokio::sync::oneshot::channel::<()>();
        let snapshot = snapshot.to_string();
        pin._held = Some(held);
        pin.renewing = Some(tokio::spawn(async move {
            while tokio::time::timeout(RENEW, &mut released).await.is_err() {
                if let Err(e) = write(&client, &key, &snapshot).await {
                    warn!("Could not renew the pin of snapshot {snapshot}: {e}");
                }
            }
            if let Err(e) = client.delete_objects(std::slice::from_ref(&key)).await {
                debug!("Could not remove {key}, which expires by itself: {e}");
            }
        }));
        pin
    }

    pub(super) fn is_of(&self, snapshot: &str) -> bool {
        self.snapshot == snapshot
    }

    /// Dropping does the same, but a process that ends right after would
    /// leave the object to expire.
    pub(super) async fn release(mut self) {
        self._held = None;
        if let Some(renewing) = self.renewing.take() {
            let _ = tokio::time::timeout(Duration::from_secs(10), renewing).await;
        }
    }
}

async fn write(client: &S3Client, key: &str, snapshot: &str) -> io::Result<()> {
    client.put_object(key, &body(snapshot)?).await.map(|_| ())
}

/// The snapshots pinned in the backup at `config`, by any process. Pins that
/// expired are removed on the way.
///
/// Credentials that may not list find none, as before 1.2.10.
pub(super) async fn pinned_in(client: &S3Client, config: &BackupConfig) -> io::Result<HashSet<String>> {
    let listed = match client.list_prefix(&config.key(READERS)).await {
        Ok(listed) => listed,
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            warn!("The readers of this backup cannot be listed ({e}); retention does not wait for those of other servers");
            return Ok(HashSet::new());
        }
        Err(e) => return Err(e),
    };
    let now = timeutil::now_unix();
    let (mut pinned, mut expired) = (HashSet::new(), Vec::new());
    for (key, _) in listed {
        let Some(bytes) = client.get_object_opt(&key).await? else { continue };
        match serde_json::from_slice::<Pin>(&bytes) {
            Ok(pin) if pin.until <= now => expired.push(key),
            Ok(pin) if pin.until - now > LONGEST_SECS => {
                warn!("{key} pins snapshot {} for longer than any reader does; it is not regarded", pin.snapshot);
            }
            Ok(pin) => {
                pinned.insert(pin.snapshot);
            }
            Err(e) => warn!("{key} is not a pin this version reads ({e}); it is not regarded"),
        }
    }
    if !expired.is_empty()
        && let Err(e) = client.delete_objects(&expired).await
    {
        debug!("Could not remove {} expired pin(s): {e}", expired.len());
    }
    Ok(pinned)
}
