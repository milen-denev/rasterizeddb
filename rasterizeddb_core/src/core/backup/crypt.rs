//! Client-side encryption of a backup: what leaves this process for the
//! bucket is sealed here first, whatever the bucket does at rest.
//!
//! # Keys
//!
//! - A **data key** (32 random bytes) seals objects. The catalogue lists every
//!   data key any object still uses, each wrapped by the key-encryption key.
//! - The **key-encryption key** is a [`kek`](crate::core::tde::kek) provider
//!   (`--s3-encryption-key file:… | kms+https://… | okms+https://…`, and what
//!   the enterprise build registers). It never leaves the provider, except
//!   for `file:`, which is read when a key is wrapped or unwrapped.
//!
//! `BACKUP ROTATE KEY` makes a new data key, seals from then on under it, and
//! wraps every key again under the configured provider. No object is
//! rewritten: each names the key that opens it.
//!
//! # Objects
//!
//! A sealed object's name ends in `.k<id>`, the id of its data key. The name
//! is what says an object is sealed: the catalogue lists it, and an object of
//! that name which does not open under that key is an error, never read as
//! plain. The bytes are an [`envelope`](crate::core::tde::envelope)
//! (AES-256-GCM in 64 KiB chunks, a fresh key derived per object), bound to
//! the object's name below the prefix, so one swapped for another fails, and
//! a copy of the whole prefix elsewhere still opens.
//!
//! # The catalogue
//!
//! `MANIFEST.json` keeps its place and stays JSON, with the version, the
//! instance, the wrapped keys, and the catalogue itself compressed and sealed
//! in one field: file names are table names, and a hash of a plaintext tells
//! who holds the same bytes. It is version 8, which an older build refuses by
//! number.

use std::io;
use std::ops::Deref;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::manifest::Manifest;
use super::s3::{S3Client, S3Config};
use super::{BackupConfig, BackupOptions};

/// The wrapped data keys of a sealed catalogue.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct EncryptionHeader {
    pub algorithm: String,
    /// The key new objects are sealed under.
    pub current: String,
    pub keys: Vec<WrappedKey>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WrappedKey {
    /// 16 hex digits, random.
    pub id: String,
    /// The provider that wrapped it, for messages: no query, no secret.
    pub provider: String,
    /// Base64 of the wrapped key.
    pub wrapped: String,
    pub created_at: u64,
}

pub const ALGORITHM: &str = "AES-256-GCM";
const SUFFIX: &str = ".k";
const ID_LEN: usize = 16;

/// The data key an object's name says it is sealed under.
pub fn key_id_of(object: &str) -> Option<&str> {
    let (_, id) = object.rsplit_once(SUFFIX)?;
    (id.len() == ID_LEN && id.bytes().all(|b| b.is_ascii_hexdigit())).then_some(id)
}

/// The S3 client a backup reads and writes through: seals and opens the
/// objects whose names say so, and passes everything else through.
///
/// It derefs to the [`S3Client`], whose calls move bytes as they are.
#[derive(Clone)]
pub struct BackupClient {
    s3: Arc<S3Client>,
    /// The normalised prefix, which an object's sealed name leaves out.
    prefix: String,
    options: Arc<BackupOptions>,
    ring: Arc<parking_lot::RwLock<Option<Arc<Ring>>>>,
}

impl Deref for BackupClient {
    type Target = S3Client;
    fn deref(&self) -> &S3Client {
        &self.s3
    }
}

#[cfg(feature = "tde")]
type SealingKey = crate::core::tde::kek::DataKey;

/// The unwrapped data keys, in memory only.
struct Ring {
    header: EncryptionHeader,
    #[cfg(feature = "tde")]
    keys: std::collections::HashMap<String, Arc<SealingKey>>,
}

#[cfg(feature = "tde")]
impl Ring {
    fn key(&self, id: &str) -> io::Result<Arc<SealingKey>> {
        self.keys.get(id).cloned().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("the backup catalogue holds no key {id}, which this object is sealed under"),
            )
        })
    }
}

impl BackupClient {
    pub fn new(config: &BackupConfig) -> io::Result<Self> {
        let s3 = S3Client::new(S3Config {
            endpoint: config.endpoint.clone(),
            region: config.region.clone(),
            bucket: config.bucket.clone(),
            credentials: config.credentials.clone(),
            path_style: config.path_style,
            max_attempts: config.max_attempts,
        })?;
        config.options.check()?;
        Ok(Self {
            s3: Arc::new(s3),
            prefix: config.normalized_prefix(),
            options: Arc::new(config.options.clone()),
            ring: Default::default(),
        })
    }

    /// This client reading another prefix of the same bucket, with keys of
    /// its own (a standby's source).
    pub fn for_prefix(&self, prefix: String) -> Self {
        Self { prefix, ring: Default::default(), ..self.clone() }
    }

    /// The client underneath, whose calls move sealed bytes sealed.
    pub fn raw(&self) -> &Arc<S3Client> {
        &self.s3
    }

    /// Whether new objects are sealed.
    pub fn encrypts(&self) -> bool {
        self.ring.read().is_some()
    }

    /// The wrapped keys, for `SHOW BACKUP STATUS`.
    pub fn encryption_header(&self) -> Option<EncryptionHeader> {
        self.ring.read().as_ref().map(|r| r.header.clone())
    }

    /// The name `key` is stored under: with the current data key's id when
    /// objects are sealed.
    pub fn object_name(&self, key: String) -> String {
        match self.ring.read().as_ref() {
            Some(ring) => format!("{key}{SUFFIX}{}", ring.header.current),
            None => key,
        }
    }

    /// Whether a new snapshot may reuse `object`: not one stored in the clear
    /// before encryption was turned on.
    pub fn reusable(&self, object: &str) -> bool {
        !self.encrypts() || key_id_of(object).is_some()
    }

    /// Uploads `body`, sealed when `key` says so.
    pub async fn put_object(&self, key: &str, body: &[u8]) -> io::Result<String> {
        if key_id_of(key).is_none() {
            return self.s3.put_object(key, body).await;
        }
        let sealed = self.seal(key, body)?;
        self.s3.put_object(key, &sealed).await
    }

    /// Fetches a whole object, opened when `key` says it is sealed.
    pub async fn get_object(&self, key: &str) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        self.get_object_streaming(key, |chunk| {
            out.extend_from_slice(chunk);
            Ok(())
        })
        .await?;
        Ok(out)
    }

    /// [`S3Client::get_object_streaming`], handing `sink` only bytes that
    /// authenticated when `key` says the object is sealed.
    pub async fn get_object_streaming(
        &self,
        key: &str,
        #[allow(unused_mut)] mut sink: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<u64> {
        let Some(_id) = key_id_of(key) else {
            return self.s3.get_object_streaming(key, sink).await;
        };
        #[cfg(feature = "tde")]
        {
            use crate::core::tde::envelope::{Kind, OpenWriter};
            let secret = self.sealing_key(_id)?;
            let mut opened = 0u64;
            let mut writer = OpenWriter::new(
                |plain: &[u8]| {
                    opened += plain.len() as u64;
                    sink(plain)
                },
                &secret,
                Kind::BackupObject,
                &self.context(key),
            );
            // An error from the opener (an altered object) is not a dropped
            // connection: it is kept aside, so the transport is not asked to
            // resume, and says which object it was.
            let mut refused = None;
            let read = self
                .s3
                .get_object_streaming(key, |chunk| {
                    writer.push(chunk).map_err(|e| {
                        refused = Some(e);
                        io::Error::from(io::ErrorKind::PermissionDenied)
                    })
                })
                .await;
            if let Some(e) = refused {
                return Err(describe(key, e));
            }
            read?;
            writer.finish().map_err(|e| describe(key, e))?;
            Ok(opened)
        }
        #[cfg(not(feature = "tde"))]
        {
            let _ = &mut sink;
            Err(unsupported())
        }
    }

    fn context(&self, key: &str) -> String {
        format!("object|{}", key.strip_prefix(&self.prefix).unwrap_or(key))
    }

    #[cfg(feature = "tde")]
    fn sealing_key(&self, id: &str) -> io::Result<Arc<SealingKey>> {
        match self.ring.read().as_ref() {
            Some(ring) => ring.key(id),
            None => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("this object is sealed under key {id}, and the catalogue that lists the keys is not open"),
            )),
        }
    }

    fn seal(&self, #[allow(unused)] key: &str, #[allow(unused)] body: &[u8]) -> io::Result<Vec<u8>> {
        #[cfg(feature = "tde")]
        {
            let secret = self.sealing_key(key_id_of(key).unwrap_or_default())?;
            crate::core::tde::envelope::seal(&secret, crate::core::tde::envelope::Kind::BackupObject, &self.context(key), body)
        }
        #[cfg(not(feature = "tde"))]
        Err(unsupported())
    }

    /// Wraps `sink` so that what is written through it is stored as `key`
    /// says: sealed, or as it is.
    pub fn sealing<W: io::Write>(&self, #[allow(unused)] key: &str, sink: W) -> io::Result<ObjectSink<W>> {
        match key_id_of(key) {
            None => Ok(ObjectSink::Plain(sink)),
            #[cfg(feature = "tde")]
            Some(id) => {
                use crate::core::tde::envelope::{Kind, SealWriter};
                let secret = self.sealing_key(id)?;
                Ok(ObjectSink::Sealed(SealWriter::new(sink, &secret, Kind::BackupObject, &self.context(key))?))
            }
            #[cfg(not(feature = "tde"))]
            Some(_) => Err(unsupported()),
        }
    }

    /// Reads `source`, the bytes of `key`, opened when `key` says so.
    pub fn opening<'a, R: io::Read + Send + 'a>(&self, key: &str, source: R) -> io::Result<Box<dyn io::Read + Send + 'a>> {
        match key_id_of(key) {
            None => Ok(Box::new(source)),
            #[cfg(feature = "tde")]
            Some(id) => {
                use crate::core::tde::envelope::{Kind, OpenReader};
                let secret = self.sealing_key(id)?;
                let reader = OpenReader::new(source, &secret, Kind::BackupObject, &self.context(key))
                    .map_err(|e| describe(key, e))?;
                Ok(Box::new(reader))
            }
            #[cfg(not(feature = "tde"))]
            Some(_) => Err(unsupported()),
        }
    }

    /// Reads a catalogue as it is stored, unwrapping its keys first when it is
    /// sealed. [`io::ErrorKind::NotConnected`] means a key service did not
    /// answer: worth trying again, unlike every other error.
    pub async fn open_catalogue(&self, bytes: &[u8]) -> io::Result<Manifest> {
        let outer = Manifest::decode_outer(bytes, super::manifest::MANIFEST_VERSION)?;
        let (Some(_header), Some(_sealed)) = (outer.encryption.clone(), outer.sealed.as_ref()) else {
            if outer.encryption.is_some() || outer.sealed.is_some() {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "the backup catalogue is sealed but incomplete"));
            }
            return Ok(outer);
        };
        #[cfg(feature = "tde")]
        {
            use base64::Engine;
            let ring = Arc::new(self.unwrap_ring(_header).await?);
            let key = ring.key(&ring.header.current)?;
            let sealed = base64::engine::general_purpose::STANDARD
                .decode(_sealed)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "the sealed backup catalogue is not base64"))?;
            let packed = crate::core::tde::envelope::open(
                &key,
                crate::core::tde::envelope::Kind::BackupCatalogue,
                &catalogue_context(&outer.instance_id),
                &sealed,
            )
            .map_err(|e| describe("the backup catalogue", e))?;
            let manifest = Manifest::decode(&zstd::stream::decode_all(&packed[..])?)?;
            if manifest.instance_id != outer.instance_id {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "the sealed backup catalogue names another instance"));
            }
            *self.ring.write() = Some(ring);
            Ok(manifest)
        }
        #[cfg(not(feature = "tde"))]
        Err(unsupported())
    }

    /// `manifest` as it is stored: sealed once this client seals.
    pub fn encode_catalogue(&self, manifest: &Manifest) -> io::Result<Vec<u8>> {
        let Some(_ring) = self.ring.read().clone() else {
            return Ok(manifest.encode());
        };
        #[cfg(feature = "tde")]
        {
            use base64::Engine;
            let packed = zstd::stream::encode_all(&manifest.encode()[..], 3)?;
            let sealed = crate::core::tde::envelope::seal(
                &**_ring.key(&_ring.header.current)?,
                crate::core::tde::envelope::Kind::BackupCatalogue,
                &catalogue_context(&manifest.instance_id),
                &packed,
            )?;
            let mut outer = Manifest::new(manifest.instance_id.clone());
            outer.updated_at = manifest.updated_at;
            outer.encryption = Some(_ring.header.clone());
            outer.sealed = Some(base64::engine::general_purpose::STANDARD.encode(sealed));
            Ok(outer.encode())
        }
        #[cfg(not(feature = "tde"))]
        Err(unsupported())
    }

    /// Starts sealing a prefix that held nothing sealed so far, when a key
    /// provider is configured. What is already there stays as it is until
    /// retention removes it.
    pub async fn start_encrypting(&self) -> io::Result<bool> {
        if self.options.encryption_key.is_none() || self.encrypts() {
            return Ok(false);
        }
        self.rotate().await?;
        Ok(true)
    }

    /// Makes a new data key the current one and wraps every key under the
    /// configured provider. Returns the new key's id; the caller publishes
    /// the catalogue, which is what makes it last.
    pub async fn rotate(&self) -> io::Result<String> {
        let Some(_uri) = self.options.encryption_key.clone() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "backups are not encrypted: start the server with --s3-encryption-key",
            ));
        };
        #[cfg(feature = "tde")]
        {
            use crate::core::tde::{fill_random, kek};
            use base64::Engine;
            let held = self.ring.read().clone();
            let ring = tokio::task::spawn_blocking(move || -> io::Result<Ring> {
                let provider = kek::provider(&_uri).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
                let mut id = [0u8; ID_LEN / 2];
                fill_random(&mut id)?;
                let id = super::to_hex(&id);
                let mut secret: SealingKey = zeroize::Zeroizing::new([0u8; 32]);
                fill_random(&mut secret[..])?;
                let mut keys = held.as_ref().map(|r| r.keys.clone()).unwrap_or_default();
                keys.insert(id.clone(), Arc::new(secret));
                let created = |id: &str| {
                    held.as_ref()
                        .and_then(|r| r.header.keys.iter().find(|k| k.id == id))
                        .map_or_else(super::timeutil::now_unix, |k| k.created_at)
                };
                let mut wrapped = Vec::with_capacity(keys.len());
                for (id, secret) in &keys {
                    let sealed = provider.wrap(secret, &kek_context(id)).map_err(|e| kek_error(id, &provider.describe(), e))?;
                    wrapped.push(WrappedKey {
                        id: id.clone(),
                        provider: crate::core::tde::redact_uri(&provider.describe()),
                        wrapped: base64::engine::general_purpose::STANDARD.encode(sealed),
                        created_at: created(id),
                    });
                }
                wrapped.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
                Ok(Ring {
                    header: EncryptionHeader { algorithm: ALGORITHM.to_string(), current: id, keys: wrapped },
                    keys,
                })
            })
            .await
            .map_err(|e| io::Error::other(format!("wrapping a backup key panicked: {e}")))??;
            let id = ring.header.current.clone();
            *self.ring.write() = Some(Arc::new(ring));
            Ok(id)
        }
        #[cfg(not(feature = "tde"))]
        Err(unsupported())
    }

    /// Unwraps every key of `header`, asking a provider only for those not
    /// already held: a standby reads a catalogue every few seconds.
    #[cfg(feature = "tde")]
    async fn unwrap_ring(&self, header: EncryptionHeader) -> io::Result<Ring> {
        if header.algorithm != ALGORITHM {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("the backup is encrypted with {}, which this build does not read", header.algorithm),
            ));
        }
        let held = self.ring.read().clone();
        let uris: Vec<String> = self
            .options
            .encryption_key
            .iter()
            .chain(&self.options.encryption_old_keys)
            .cloned()
            .collect();
        tokio::task::spawn_blocking(move || {
            use crate::core::tde::kek::{self, KekError};
            use base64::Engine;
            let mut keys = std::collections::HashMap::new();
            let mut providers: Option<Vec<Box<dyn kek::Kek>>> = None;
            for entry in &header.keys {
                let known = held.as_ref().filter(|r| r.header.keys.iter().any(|k| k.id == entry.id));
                if let Some(secret) = known.and_then(|r| r.keys.get(&entry.id)) {
                    keys.insert(entry.id.clone(), secret.clone());
                    continue;
                }
                if uris.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "the backup catalogue is encrypted (key {} is wrapped by {}): give its key provider \
                             with --s3-encryption-key",
                            entry.id, entry.provider
                        ),
                    ));
                }
                if providers.is_none() {
                    let built: Result<Vec<_>, String> = uris.iter().map(|uri| kek::provider(uri)).collect();
                    providers = Some(built.map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?);
                }
                let wrapped = base64::engine::general_purpose::STANDARD
                    .decode(&entry.wrapped)
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("the wrapped backup key {} is not base64", entry.id)))?;
                let mut failures = Vec::new();
                let mut unavailable = false;
                let mut found = None;
                // Only the providers this server was given are asked: the
                // catalogue names one too, but that is text from the bucket.
                for provider in providers.iter().flatten() {
                    match provider.unwrap(&wrapped, &kek_context(&entry.id)) {
                        Ok(secret) => {
                            found = Some(secret);
                            break;
                        }
                        Err(e) => {
                            unavailable |= matches!(e, KekError::Unavailable(_));
                            failures.push(format!("{}: {e}", crate::core::tde::redact_uri(&provider.describe())));
                        }
                    }
                }
                let Some(secret) = found else {
                    return Err(io::Error::new(
                        if unavailable { io::ErrorKind::NotConnected } else { io::ErrorKind::PermissionDenied },
                        format!(
                            "backup key {} (wrapped by {}) could not be unwrapped ({}); give the provider that \
                             wrapped it with --s3-encryption-key, or --s3-encryption-old-key once it was replaced",
                            entry.id,
                            entry.provider,
                            failures.join("; ")
                        ),
                    ));
                };
                keys.insert(entry.id.clone(), Arc::new(secret));
            }
            Ok(Ring { header, keys })
        })
        .await
        .map_err(|e| io::Error::other(format!("unwrapping the backup keys panicked: {e}")))?
    }
}

#[cfg(feature = "tde")]
fn kek_context(id: &str) -> String {
    format!("rasterizeddb-backup:{id}")
}

#[cfg(feature = "tde")]
fn catalogue_context(instance: &str) -> String {
    format!("catalogue|{instance}")
}

#[cfg(feature = "tde")]
fn kek_error(id: &str, provider: &str, e: crate::core::tde::kek::KekError) -> io::Error {
    let kind = match e {
        crate::core::tde::kek::KekError::Unavailable(_) => io::ErrorKind::NotConnected,
        _ => io::ErrorKind::PermissionDenied,
    };
    io::Error::new(
        kind,
        format!("backup key {id} could not be wrapped by {}: {e}", crate::core::tde::redact_uri(provider)),
    )
}

/// An envelope's error, naming the object. Its own text speaks of a
/// customer-controlled database, which this is not about.
#[cfg(feature = "tde")]
fn describe(what: &str, e: io::Error) -> io::Error {
    if e.kind() != io::ErrorKind::InvalidData {
        return e;
    }
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{what} does not open under its backup key: it was altered, cut short, or replaced by another object"),
    )
}

#[cfg(not(feature = "tde"))]
fn unsupported() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "the backup is encrypted, and this server was built without the tde feature, which holds the ciphers",
    )
}

/// Where an object's bytes go: into the upload, or through the envelope first.
pub enum ObjectSink<W: io::Write> {
    Plain(W),
    #[cfg(feature = "tde")]
    Sealed(crate::core::tde::envelope::SealWriter<W>),
}

impl<W: io::Write> ObjectSink<W> {
    /// Must be called: an envelope without its last chunk does not open.
    pub fn finish(self) -> io::Result<W> {
        match self {
            Self::Plain(sink) => Ok(sink),
            #[cfg(feature = "tde")]
            Self::Sealed(writer) => writer.finish(),
        }
    }
}

impl<W: io::Write> io::Write for ObjectSink<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(sink) => sink.write(data),
            #[cfg(feature = "tde")]
            Self::Sealed(writer) => writer.write(data),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(sink) => sink.flush(),
            #[cfg(feature = "tde")]
            Self::Sealed(writer) => writer.flush(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sealed_name_carries_its_key() {
        assert_eq!(key_id_of("p/snapshots/snap-1.rdba.zst.k0123456789abcdef"), Some("0123456789abcdef"));
        assert_eq!(key_id_of("p/snapshots/snap-1.rdba.zst"), None);
        assert_eq!(key_id_of("p/wal/db.kitchen/0001.wseg.zst"), None);
        assert_eq!(key_id_of("p/x.k0123"), None);
    }
}
