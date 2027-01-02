//! A second copy of the backup prefix, in another bucket or region.
//!
//! Losing the bucket loses every backup in it, whatever retention kept. With
//! `--s3-copy-bucket` this server keeps a copy: after each catalogue it
//! publishes (a snapshot, a log flush, a prune) and on `BACKUP COPY`, what the
//! copy lacks is copied, then the catalogue, last.
//!
//! - **The catalogue goes last**, naming the copy's own keys. A copy cut short
//!   leaves the older catalogue, whose objects are all still there: those are
//!   deleted only after the new one is in place.
//! - **Resumable.** An object the copy's catalogue names and the listing shows
//!   at its size is done. One only the listing shows (an earlier copy was cut
//!   short before its catalogue) is read back and checked before it counts.
//! - **Verified.** Each object is decoded as it passes: unsealed when the
//!   backup is encrypted, decompressed, and compared with the hash and length
//!   the catalogue has for it. Every request carries the MD5 of its body, so
//!   the store refuses what did not arrive whole. A damaged source object
//!   stops the copy and is named: copying it would replace a warning with a
//!   second bad backup.
//! - **Sealed objects stay sealed**, under the same keys.
//!
//! The bytes go through this server, so the two buckets need not belong to one
//! provider or account.

use std::collections::{HashMap, HashSet};
use std::io::{self, Read};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use log::{debug, error, info, warn};

use super::crypt::BackupClient;
use super::manifest::{self, Manifest};
use super::restore::ChannelReader;
use super::s3::{Credentials, Endpoint, S3Client};
use super::{BackupConfig, BackupService, activity, timeutil};

/// Where the second copy goes.
#[derive(Clone, Debug)]
pub struct CopyTarget {
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub endpoint: Endpoint,
    pub credentials: Credentials,
    pub path_style: bool,
    /// Copy after every change to the backup. Without it only `BACKUP COPY`
    /// does.
    pub automatic: bool,
}

impl CopyTarget {
    /// `source`, pointed at the copy: what a restore from it is given.
    pub fn config(&self, source: &BackupConfig) -> BackupConfig {
        let mut config = source.clone();
        config.bucket = self.bucket.clone();
        config.prefix = self.prefix.clone();
        config.region = self.region.clone();
        config.endpoint = self.endpoint.clone();
        config.credentials = self.credentials.clone();
        config.path_style = self.path_style;
        config.options.copy = None;
        config
    }

    /// Refuses a copy onto, inside or around its source, whose retention
    /// would delete the other's objects.
    pub fn check(&self, source: &BackupConfig) -> io::Result<()> {
        let here = &source.endpoint;
        if (here.host.as_str(), here.port, source.bucket.as_str())
            != (self.endpoint.host.as_str(), self.endpoint.port, self.bucket.as_str())
        {
            return Ok(());
        }
        let (a, b) = (source.normalized_prefix(), self.config(source).normalized_prefix());
        if a.starts_with(&b) || b.starts_with(&a) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "the backup copy at s3://{}/{b} overlaps the backup itself at s3://{}/{a}; \
                     give it another bucket or a prefix beside it",
                    self.bucket, source.bucket
                ),
            ));
        }
        Ok(())
    }
}

/// What the last finished copy left, for `SHOW BACKUP STATUS`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CopyStatus {
    pub copied_at: u64,
    /// The `updated_at` of the catalogue that was copied.
    pub catalogue_at: u64,
    pub objects: u64,
    /// The marks in it, by name and sequence. A mark taken or dropped may
    /// change nothing else, in the second the last copy was made.
    pub marks: Vec<(String, u64)>,
}

/// The marks of a catalogue, for [`CopyStatus::marks`].
fn marks_of(manifest: &Manifest) -> Vec<(String, u64)> {
    manifest.marks.iter().map(|m| (m.name.clone(), m.segment_sequence)).collect()
}

/// How long `SHOW BACKUPS` waits for the copy's catalogue when no copy was
/// made since the start.
const READ_COPY_WITHIN: Duration = Duration::from_secs(1);

/// What `SHOW BACKUPS` knows of the second copy.
#[derive(Debug, Clone)]
pub enum CopyHolds {
    NotConfigured,
    /// Why nothing is known of it, in words for the row.
    Unknown(&'static str),
    /// Its objects, by their keys in the backup.
    Objects(Arc<HashSet<String>>),
}

#[derive(Default)]
pub(super) struct CopyState {
    wake: tokio::sync::Notify,
    /// One copy at a time.
    running: tokio::sync::Mutex<()>,
    last: parking_lot::Mutex<Option<CopyStatus>>,
    /// The objects the copy's catalogue names, by their keys in the backup;
    /// `None` until a copy was made or its catalogue read.
    held: parking_lot::Mutex<Option<Arc<HashSet<String>>>>,
}

impl CopyState {
    /// The backup changed. Kept until the loop takes it, so changes made
    /// while a copy runs start another.
    pub(super) fn wake(&self) {
        self.wake.notify_one();
    }
}

/// What `BACKUP COPY` did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CopyReport {
    /// Objects the copied catalogue names.
    pub objects: u64,
    pub copied: u64,
    pub copied_bytes: u64,
    /// Objects a copy cut short had left, read back and found whole.
    pub verified: u64,
    pub removed: u64,
}

/// What an object must decode to.
#[derive(Clone, Debug)]
enum Expected {
    /// The length and hash of the file, or piece, it holds.
    Bytes { len: u64, sha256: String },
    /// An archive, a log bundle or a sidecar shipment: a whole zstd frame,
    /// whose own checksum covers it.
    Frame,
}

const RETRY_START: Duration = Duration::from_secs(60);
const RETRY_CEILING: Duration = Duration::from_secs(3600);
/// Changes this close together are one copy: a snapshot publishes its
/// catalogue, and so does the prune after it.
const SETTLE: Duration = if cfg!(test) { Duration::from_millis(20) } else { Duration::from_secs(2) };

impl BackupService {
    pub fn copy_status(&self) -> Option<CopyStatus> {
        self.copy.last.lock().clone()
    }

    /// The objects the second copy holds, by their keys in the backup. Its
    /// catalogue is read for it when no copy was made since the start.
    pub async fn copy_holds(&self) -> CopyHolds {
        let Some(target) = self.config.options.copy.as_ref() else {
            return CopyHolds::NotConfigured;
        };
        if let Some(held) = self.copy.held.lock().clone() {
            return CopyHolds::Objects(held);
        }
        let read = async {
            let config = target.config(&self.config);
            let there = BackupClient::new(&config)?;
            let bytes = match there.get_object(&config.key(manifest::MANIFEST_KEY)).await {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashSet::new()),
                Err(e) => return Err(e),
            };
            let copied = there.open_catalogue(&bytes).await?;
            if copied.instance_id != self.instance_id {
                return Err(io::Error::other("it holds the backup of another database"));
            }
            let here = copied.rebased(&config.normalized_prefix(), &self.config.normalized_prefix());
            Ok::<_, io::Error>(here.object_keys().map(str::to_string).collect::<HashSet<String>>())
        };
        match tokio::time::timeout(READ_COPY_WITHIN, read).await {
            // A copy made meanwhile knows better.
            Ok(Ok(held)) => CopyHolds::Objects(self.copy.held.lock().get_or_insert_with(|| Arc::new(held)).clone()),
            Ok(Err(e)) => {
                debug!("The catalogue of the backup copy could not be read: {e}");
                CopyHolds::Unknown("the second copy could not be read")
            }
            Err(_) => {
                debug!("The catalogue of the backup copy did not arrive within {}s", READ_COPY_WITHIN.as_secs());
                CopyHolds::Unknown("the second copy did not answer")
            }
        }
    }

    /// Brings the second copy up to this server's catalogue.
    pub async fn copy_now(self: &Arc<Self>) -> io::Result<CopyReport> {
        self.require_catalogue()?;
        let Some(target) = self.config.options.copy.clone() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "no second copy is configured: start the server with --s3-copy-bucket",
            ));
        };
        let _one_at_a_time = self.copy.running.lock().await;
        let attempt = self.activity.begin(activity::Operation::Copy);
        let result = self.copy_to(&target).await;
        attempt.finish(&result, |r| {
            format!(
                "{} object(s): {} copied ({} bytes), {} found whole from an earlier copy, {} removed",
                r.objects, r.copied, r.copied_bytes, r.verified, r.removed
            )
        });
        result
    }

    pub(super) async fn copy_to(self: &Arc<Self>, target: &CopyTarget) -> io::Result<CopyReport> {
        target.check(&self.config)?;
        let config = target.config(&self.config);
        let there = BackupClient::new(&config)?;

        // What the copy holds, and whose it is.
        let manifest_key = config.key(manifest::MANIFEST_KEY);
        let previous = match there.get_object(&manifest_key).await {
            Ok(bytes) => {
                let outer = Manifest::decode_outer(&bytes, manifest::MANIFEST_VERSION)?;
                if outer.instance_id != self.instance_id {
                    return Err(io::Error::other(format!(
                        "s3://{}/{manifest_key} already holds a backup of instance {}, and this database is {}; \
                         point --s3-copy-prefix somewhere else",
                        config.bucket, outer.instance_id, self.instance_id
                    )));
                }
                match there.open_catalogue(&bytes).await {
                    Ok(previous) => Some(previous),
                    Err(e) if e.kind() == io::ErrorKind::NotConnected => return Err(e),
                    // Its keys are lost: nothing it lists counts as done, and
                    // every object is read back instead.
                    Err(e) => {
                        warn!("The catalogue of the backup copy cannot be opened ({e}); every object in it is checked");
                        None
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };

        // Uploads an earlier copy left open: only this server writes here.
        if let Ok(open) = there.list_multipart_uploads(&config.normalized_prefix()).await {
            for (key, id) in open.iter().filter(|(key, _)| key.starts_with(&config.normalized_prefix())) {
                let _ = there.abort_multipart_upload(key, id).await;
            }
        }

        // Retention may delete an object while it is about to be copied. The
        // catalogue as it then is no longer names it.
        let mut report = CopyReport::default();
        let mut attempts = 0;
        let manifest = loop {
            attempts += 1;
            let manifest = self.manifest.lock().await.clone();
            match self.copy_objects(&manifest, previous.as_ref(), &there, &config, &mut report).await {
                Ok(()) => break manifest,
                Err(e) if e.kind() == io::ErrorKind::NotFound && attempts < 5 => {
                    debug!("The backup changed while it was copied ({e}); starting again from the current catalogue");
                }
                Err(e) => return Err(e),
            }
        };

        let source_prefix = self.config.normalized_prefix();
        let copied_at = timeutil::now_unix();
        let mut copied = manifest.rebased(&source_prefix, &config.normalized_prefix());
        copied.source_location = self.location.clone();
        copied.copied_from = Some(manifest::CopiedFrom {
            source: format!("s3://{}/{source_prefix}", self.config.bucket),
            copied_at,
        });
        // Encoded with this backup's keys: the copy opens with the same ones.
        there.raw().put_object(&manifest_key, &self.client.encode_catalogue(&copied)?).await?;

        // A restore that chose its snapshot from the older catalogue reads on:
        // nothing is removed under it, and the next copy lists it again.
        let reading = {
            let _gate = super::retention_gate().write().await;
            let mut pinned = super::pinned_snapshots(&config);
            // And those of other processes, now that the new catalogue is
            // there to be seen (`pins`).
            pinned.extend(super::pins::pinned_in(there.raw(), &config).await?);
            pinned.into_iter().any(|id| !copied.snapshots.iter().any(|s| s.id == id))
        };
        // Only now: until the new catalogue was in place, a restore from the
        // copy could still be reading what the older one named.
        let kept: HashSet<&str> = copied.object_keys().collect();
        let doomed: Vec<String> = there
            .list_prefix(&config.normalized_prefix())
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| {
                (key.starts_with(&config.key("snapshots/")) || key.starts_with(&config.key("wal/")))
                    && !kept.contains(key.as_str())
            })
            .collect();
        let doomed = if reading { Vec::new() } else { doomed };
        if !doomed.is_empty() {
            there.delete_objects(&doomed).await?;
        }
        report.removed = doomed.len() as u64;
        report.objects = kept.len() as u64;
        *self.copy.held.lock() = Some(Arc::new(manifest.object_keys().map(str::to_string).collect()));
        *self.copy.last.lock() = Some(CopyStatus {
            copied_at,
            catalogue_at: manifest.updated_at,
            objects: report.objects,
            marks: marks_of(&manifest),
        });
        info!(
            "Backup copied to s3://{}/{}: {} object(s), {} new ({} bytes)",
            config.bucket,
            config.normalized_prefix(),
            report.objects,
            report.copied,
            report.copied_bytes
        );
        Ok(report)
    }

    /// Every object `manifest` names, in the copy and whole.
    async fn copy_objects(
        &self,
        manifest: &Manifest,
        previous: Option<&Manifest>,
        there: &BackupClient,
        config: &BackupConfig,
        report: &mut CopyReport,
    ) -> io::Result<()> {
        let (from, to) = (self.config.normalized_prefix(), config.normalized_prefix());
        let sizes = |listed: Vec<(String, u64)>| listed.into_iter().collect::<HashMap<String, u64>>();
        let here = sizes(self.client.list_prefix(&from).await?);
        let held = sizes(there.list_prefix(&to).await?);
        let done: HashSet<&str> = previous.iter().flat_map(|m| m.object_keys()).collect();

        let mut work = Vec::new();
        for (key, expected) in expectations(manifest) {
            let size = *here.get(&key).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("the backup's catalogue names s3://{}/{key}, which is not there", self.config.bucket),
                )
            })?;
            let destination = format!("{to}{}", key.strip_prefix(&from).unwrap_or(&key));
            let present = held.get(&destination) == Some(&size);
            if present && done.contains(destination.as_str()) {
                continue;
            }
            work.push((key, destination, size, expected, present));
        }

        let mut results = futures::stream::iter(work.into_iter().map(|(key, destination, size, expected, present)| async move {
            if present {
                let whole = transfer(there.raw(), &destination, size, None, &self.client, &key, &expected, self.part_size(size)).await;
                match whole {
                    Ok(()) => return Ok((0u64, true)),
                    Err(e) => warn!("{destination} in the backup copy is not whole ({e}); copying it again"),
                }
            }
            transfer(
                self.client.raw(),
                &key,
                size,
                Some((there.raw(), &destination)),
                &self.client,
                &key,
                &expected,
                self.part_size(size),
            )
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("copying s3://{}/{key}: {e}", self.config.bucket)))?;
            Ok::<_, io::Error>((size, false))
        }))
        .buffer_unordered(self.config.upload_concurrency.max(1));
        while let Some(result) = results.next().await {
            let (bytes, verified) = result?;
            if verified {
                report.verified += 1;
            } else {
                report.copied += 1;
                report.copied_bytes += bytes;
            }
        }
        Ok(())
    }

    fn part_size(&self, size: u64) -> usize {
        super::part_size_for(self.config.part_size, size)
    }

    /// Copies after every change to the backup, and once at the start, which
    /// is what finishes a copy the last stop cut short.
    pub(super) fn spawn_copy(self: &Arc<Self>) {
        if !self.config.options.copy.as_ref().is_some_and(|c| c.automatic) {
            return;
        }
        let service = Arc::downgrade(self);
        self.copy.wake();
        tokio::spawn(async move {
            let mut retry = RETRY_START;
            loop {
                {
                    let Some(service) = service.upgrade() else { return };
                    // Bounded, so a stop, or a service that is gone, is noticed.
                    if tokio::time::timeout(Duration::from_secs(60), service.copy.wake.notified()).await.is_ok() {
                        tokio::time::sleep(SETTLE).await;
                    }
                    if service.shutting_down.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                }
                let Some(service) = service.upgrade() else { return };
                if !service.copy_is_behind().await {
                    continue;
                }
                match service.copy_now().await {
                    Ok(_) => retry = RETRY_START,
                    Err(e) => {
                        error!("Copying the backup to its second place failed: {e}; trying again in {}s", retry.as_secs());
                        drop(service);
                        tokio::time::sleep(retry).await;
                        retry = (retry * 2).min(RETRY_CEILING);
                    }
                }
            }
        });
    }

    /// Whether the catalogue changed since the last copy of it.
    pub async fn copy_is_behind(&self) -> bool {
        let (now, updated, marks) = {
            let manifest = self.manifest.lock().await;
            (manifest.object_keys().collect::<HashSet<_>>().len() as u64, manifest.updated_at, marks_of(&manifest))
        };
        self.copy_status().is_none_or(|last| last.catalogue_at < updated || last.objects != now || last.marks != marks)
    }
}

/// Every object of `manifest`, once, and what it decodes to.
fn expectations(manifest: &Manifest) -> Vec<(String, Expected)> {
    let mut out: HashMap<String, Expected> = HashMap::new();
    for snapshot in &manifest.snapshots {
        out.insert(snapshot.key.clone(), Expected::Frame);
        for object in &snapshot.objects {
            if object.pieces.is_empty() {
                out.insert(object.key.clone(), Expected::Bytes { len: object.len, sha256: object.sha256.clone() });
            }
            for piece in &object.pieces {
                out.insert(piece.key.clone(), Expected::Bytes { len: piece.len, sha256: piece.sha256.clone() });
            }
        }
    }
    for key in manifest.segments.iter().map(|s| &s.key).chain(manifest.sidecars.iter().map(|s| &s.key)) {
        out.insert(key.clone(), Expected::Frame);
    }
    let mut out: Vec<_> = out.into_iter().collect();
    // Oldest first by name, so a copy that keeps being cut short moves on.
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Reads `key` in parts, decodes it to `expected`, and with a destination
/// writes the same parts there. A destination of several parts is completed
/// only once the whole object decoded, so no damaged object appears.
#[allow(clippy::too_many_arguments)]
async fn transfer(
    from: &Arc<S3Client>,
    key: &str,
    size: u64,
    to: Option<(&Arc<S3Client>, &str)>,
    keys: &BackupClient,
    sealed_as: &str,
    expected: &Expected,
    part: usize,
) -> io::Result<()> {
    let (tx, rx) = kanal::bounded::<Vec<u8>>(2);
    let checker = {
        let (keys, name, expected) = (keys.clone(), sealed_as.to_string(), expected.clone());
        tokio::task::spawn_blocking(move || check(&keys, &name, ChannelReader::new(rx), &expected))
    };
    let mut upload: Option<(String, Vec<(u32, String)>)> = None;
    let mut only: Option<Vec<u8>> = None;
    let moved: io::Result<()> = async {
        let mut offset = 0u64;
        while offset < size {
            let want = (part as u64).min(size - offset) as usize;
            let body = from.get_object_range(key, offset, want).await?.ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, format!("{key} was removed while it was read"))
            })?;
            if body.len() != want {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("{key} gave {} of {want} bytes at {offset}", body.len()),
                ));
            }
            // A checker that stopped has its own error, reported below.
            if tx.as_async().send(body.clone()).await.is_err() {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            if let Some((client, destination)) = to {
                if size <= part as u64 {
                    only = Some(body);
                } else {
                    if upload.is_none() {
                        upload = Some((client.create_multipart_upload(destination).await?, Vec::new()));
                    }
                    let (id, parts) = upload.as_mut().expect("opened above");
                    let number = parts.len() as u32 + 1;
                    let etag = client.upload_part_checked(destination, id, number, &body).await?;
                    parts.push((number, etag));
                }
            }
            offset += want as u64;
        }
        Ok(())
    }
    .await;
    drop(tx);
    let checked = checker.await.map_err(|e| io::Error::other(format!("the object checker panicked: {e}")))?;
    let outcome = match (moved, checked) {
        (Err(e), Err(found)) if e.kind() == io::ErrorKind::InvalidData => Err(found),
        (Err(e), _) => Err(e),
        (Ok(()), checked) => checked,
    };
    let Some((client, destination)) = to else { return outcome };
    match (outcome, upload) {
        (Ok(()), Some((id, parts))) => client.complete_multipart_upload(destination, &id, &parts).await,
        (Ok(()), None) => client.put_object_checked(destination, &only.unwrap_or_default()).await,
        (Err(e), Some((id, _))) => {
            let _ = client.abort_multipart_upload(destination, &id).await;
            Err(e)
        }
        (Err(e), None) => Err(e),
    }
}

/// Decodes `source` whole and compares it with what the catalogue says.
fn check(keys: &BackupClient, name: &str, source: ChannelReader, expected: &Expected) -> io::Result<()> {
    let mut opened = io::BufReader::with_capacity(128 * 1024, keys.opening(name, source)?);
    // A customer-controlled database's bundle is an envelope of its own
    // inside: its tags are checked by the restore that holds that key, and
    // here it is read to its end.
    let sealed_inside = io::BufRead::fill_buf(&mut opened)?.starts_with(b"RDBE");
    if sealed_inside {
        io::copy(&mut opened, &mut io::sink())?;
        return Ok(());
    }
    let mut decoder = zstd::stream::read::Decoder::with_buffer(opened)?;
    let mut digest = crate::core::fips::Sha256::new();
    let mut total = 0u64;
    let mut chunk = vec![0u8; 256 * 1024];
    loop {
        let n = decoder.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        if matches!(expected, Expected::Bytes { .. }) {
            digest.update(&chunk[..n]);
        }
        total += n as u64;
    }
    if let Expected::Bytes { len, sha256 } = expected {
        let found = super::to_hex(&digest.finalize());
        if total != *len || found != *sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("it holds {total} bytes with SHA-256 {found}, and the catalogue says {len} with {sha256}"),
            ));
        }
    }
    Ok(())
}
