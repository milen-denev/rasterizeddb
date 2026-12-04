# Customer-controlled databases: customer-held keys and the operator lock-out

Each customer database runs in one of two modes, which the operator sets per
tenant and can change:

- **managed** (the default). The operator keeps operational access for
  support and recovery, and the keys are the service's.
- **customer-controlled**. The operator cannot read the customer's data:
  - it is locked out of the database (§3);
  - the database is encrypted at rest under a data key wrapped by the
    customer's key (§2);
  - its backups leave the process sealed under that key (§4).

The engine side is the Cargo feature `tde` (in `default`). The tenant side is
the enterprise feature `customer_keys`.

## 1. Threat model

What customer-controlled protects against:

- **The operator's SQL access.**
  - Every protocol refuses its sessions.
  - Its roles are not in the database.
  - The few operator actions still allowed need the customer's signature.
- **Disks.** This covers snapshots of the shard's volumes, a decommissioned
  or stolen disk, and the files read off a stopped node.
- **Backups.** The S3 snapshots and the shipped log are envelopes under the
  customer's key, and the file names are sealed too.
- **Revocation.** Once the customer revokes the key at their KMS, the
  database closes and stays closed:
  - within the key check's interval while it runs;
  - at every later start;
  - for every later restore.

What it does not protect against is a **root operator of a running shard**.
While the database is open, its plaintext is in the page cache and in this
process's memory, and the kernel holds the key. Someone with root on that
node can read memory or ptrace the server, as with any encryption that the
database itself does. Customer-controlled is a guarantee about access paths
and data at rest. It does not stop the host's administrator. That needs
confidential computing (SEV-SNP or TDX), which is outside this design.

## 2. At rest: fscrypt per database directory

### Where encryption sits, and why there

The engine reads its files through memory maps and the page cache. Its crash
semantics assume a file's bytes sit at their own offsets, with the length the
inode says. Those semantics are:

- the WAL's physical redo;
- torn-tail handling;
- in-place overwrites at any byte offset (MVCC's `xmax`, fixed-width
  UPDATEs);
- truncation.

Encryption done in this process at that boundary would have had to choose
between two bad options:

- **A length-preserving stream cipher (CTR) keyed by position.** A rewrite
  in place reuses the keystream. Two disk snapshots then reveal the XOR of
  the old and new plaintext. A balance updated in place leaks.
- **A block mode (XTS or GCM) over pages.** The last partial block of every
  file must be re-encrypted on every append. A crash between that rewrite
  and the inode's length update leaves committed bytes undecryptable. No
  scheme repairs that without per-block metadata outside the file, and that
  metadata is a second crash-consistency problem across 90-odd write sites.

The kernel already solves both. fscrypt does three things:

- It encrypts each 4 KiB block when it is written back, and decrypts it when
  it is read into the page cache.
- It keeps `i_size` apart from the padded last block.
- It covers every file made in the directory, at any depth, whoever writes
  it: the WAL, its `.lsn` and `.txn` files, the status log, the index store,
  sidecars, `.tmp` landing and catalogue files.

So:

- **Reads from the page cache or a mapping cost nothing.** The plaintext is
  what is cached. Only a page-in from disk decrypts, with AES-NI and VAES.
- **Crash semantics are unchanged.** A torn write tears at block
  granularity, exactly as on an unencrypted ext4.
- **A managed database runs no new code on any path.**
  - The diff leaves `file_sync.rs`, `wal.rs`, the row and pointer formats
    and the scan paths untouched.
  - The only additions are one `stat` of a key record on DDL, backup and
    branching paths, and at open.

### Cipher and keys

- **Contents: AES-256-XTS.** The tweak is the logical block number, under a
  per-file key the kernel derives (HKDF-SHA512) from the master key and a
  random 16-byte nonce kept in the inode.
  - No two files share a key, so no tweak ever repeats across files.
  - A rewrite of a block shows only which 16-byte blocks changed, never how.
    That is XTS's standard leakage.
- **Names: AES-256-CTS-CBC**, padded to 32 bytes, so table names do not
  appear on disk.
- **The data key** is 32 random bytes per database, fresh at every mode
  switch or rotation. From it, by HKDF:
  - the 64-byte fscrypt master key, added to the kernel
    (`FS_IOC_ADD_ENCRYPTION_KEY`, v2: no privilege needed) and then wiped;
  - the 32-byte backup key (§4), kept zeroized-on-drop.

  The data key itself lives only while those two are derived.
- **The key record**, `<root>/.rdb_tde/<db>.key`, holds the data key wrapped
  by the customer's KEK, the provider URI, and the fscrypt key identifier.
  The identifier is checked before anything is opened, so a provider that
  unwraps the wrong key is caught.
  - The root itself is never encrypted. It is the default database, and
    fscrypt cannot nest a second policy.
  - The record is written whole, synced, renamed into place, and its
    directory synced.
- **KEK providers** (`core::tde::kek`):
  - `kms+https://host/path?key=<id>&token-file=…|token-env=…[&cert=…&cert-key=…][&ca=…]`
    is a generic wrap/unwrap service.
    - `POST <path>/wrap` takes `{key_id, context, plaintext}` and returns
      `{ciphertext}`.
    - `POST <path>/unwrap` takes `{key_id, context, ciphertext}` and returns
      `{plaintext}`.
    - It authenticates with a bearer token (never in the URI, which is
      refused if it carries one), with mTLS, or with both.
    - 401, 403 and 404 mean revoked. Anything else means unavailable.
    - The context `rasterizeddb:<db>` is bound into every wrap.
    - OCI Vault, AWS KMS and Vault Transit all sit behind this with a thin
      customer-side proxy that holds their credentials. Native SDK clients
      were not added: each would pull in a cloud SDK and its own auth flows.
  - `kms+http://` is allowed to a loopback address only.
  - `file:<path>` holds a 32-byte KEK in a file, for tests and single-host
    setups. Deleting the file revokes the key.

### Lifecycle

- **Create** (`CREATE DATABASE x OWNER o ENCRYPTION KEY 'uri'`), in order:
  1. fence the root with `customer_keys_v1`;
  2. make and wrap a fresh data key;
  3. give it to the kernel;
  4. store the record durably;
  5. `mkdir` the directory and set its policy;
  6. open it.

  A crash leaves one of three states, each settled at the next start:
  - a record without a directory, which is swept;
  - an empty unencrypted directory, which is encrypted then;
  - an encrypted one.

  A directory holding plaintext under a record is never adopted. It stays
  closed with a reason.
- **Open.** `DatabaseCatalog::open` unlocks every record before it scans the
  root. A database whose key cannot be had stays **closed**:
  - it is not served;
  - its name stays taken;
  - `SHOW DATABASE ENCRYPTION` says why;
  - the rest of the server opens.

  A stale kernel key from earlier in the process is removed too.
- **Revocation while running.** Every `RDB_TDE_KEY_CHECK_SECS` (default 300)
  each open database's key is unwrapped again.
  - A refusal closes the database: it is taken out of the catalogue and its
    key is taken out of the kernel.
  - An outage (5xx, timeout) leaves it open.
  - Sessions already inside keep their open files until they end. The
    kernel finishes the key's removal when the last handle closes, and
    retries for a minute.
  - `ALTER DATABASE x ENCRYPTION REOPEN` brings it back once the customer
    grants the key again.
- **Drop** works on a closed database too: unlinking needs no key. The
  directory goes first, then the record.
- **The fence.** `customer_keys_v1` in the root's `incompat_features` makes
  a build without `tde` refuse the whole root. It could not read these
  databases or see their encrypted names, and could create a new database
  over one.

## 3. The lock-out and the narrow path

The core enforces three things for a customer-controlled database whatever
policy is installed:

- **No operator role inside.**
  - `CREATE DATABASE … ENCRYPTION KEY` requires an `OWNER` and copies only
    that role in. The creator is not copied, and no bootstrap role is
    seeded.
  - `ALTER DATABASE … ENCRYPTION KEY` (switching to customer-controlled)
    removes the bootstrap role and the switching administrator. It is
    refused if no other login role would be left.
- **No trust bypass.** `trust_login` never lets the bootstrap role into one.
- **The narrow path.**
  - `ALTER DATABASE x ALTER ROLE r PASSWORD '…'` is the one statement the
    operator may still have run inside: the server runs it on the operator's
    behalf, for an ordinary (non-superuser) role.
  - It is audited (`audit:` log lines, never the password).
  - For a customer-controlled database it is refused unless the tenancy
    policy approves it (`TenancyPolicy::may_set_password`).
  - Likewise `ENCRYPTION NONE` and `ENCRYPTION KEY` on a customer-controlled
    database (`may_change_encryption`).

The enterprise tenancy policy adds:

- **The session refusal** (`StrictTenancy::admit`). It refuses the operator
  role by name, and any superuser, into a customer-controlled database. It
  applies on pgwire, native, rshard (the gateway), redis, MySQL and TDS, and
  covers trust logins too.
- **Approvals** (`core::tde::approval`).
  - An approval is an ML-DSA-65 (FIPS 204) signature, by the approver the
    tenant registered (`APPROVER 'mldsa65:<base64>'`), over the items below.
    An Ed25519 approver (`'ed25519:<base64>'`) registered before is still
    accepted, but a quantum computer could forge its signatures: register an
    ML-DSA-65 one in its place. The signature covers:
    - the tenant;
    - the action (`reset-password`, `mode-managed` or `rekey`);
    - the SHA-256 of its argument;
    - an expiry of at most an hour;
    - a nonce.
  - The tenant directory verifies it, spends the nonce durably
    (`<tenants>.approvals`), and arms a one-shot permit. The core statement
    it rewrote to spends that permit. The core statement on its own finds no
    permit and is refused.

**Why the reset needs an approval token, and not only the directory.** The
narrow path alone narrows what the operator runs: one statement, not a
session. It does not stop the operator getting in. A password the operator
sets is a password the operator knows. So for a customer-controlled tenant:

- the reset takes a **SCRAM-SHA-256 verifier** the customer computed, never
  a password, so the operator relays one it never learns;
- the customer's token approves that exact verifier.

For a managed tenant the directory runs the reset without a token, because
the operator has access anyway. Leaving customer control, or wrapping the key
under another provider or approver, needs an approval for the same reason:
each would hand the data back to the operator. Entering customer control
needs none, because it gives access up.

## 4. Backups and restore

The backup service runs in the serving process and reads the database's
files through the filesystem, which needs the key. Nothing of a
customer-controlled database leaves that process unsealed:

- **Snapshot entries.**
  - Each file becomes the entry `<db>/~sealed-<n>`.
  - Its bytes are an envelope of the file's real name and its contents.
  - The envelope is bound to that entry name.
  - Such files never become incremental objects of their own. Those would
    name the file in the catalogue and record a SHA-256 of its plaintext.
- **Log bundles** are compressed and then sealed, bound to
  `<db>|bundle|<sequence>|<first lsn>`.
- **File names in the catalogue.** A snapshot's file list and a bundle's
  file list become one `~sealed-names/<db>/<envelope>` entry each.
  `MANIFEST_VERSION` 6 makes older builds refuse such a catalogue.
- **The envelope** (`core::tde::envelope`) is AES-256-GCM in 64 KiB chunks
  (the STREAM construction).
  - **Nonces.** Each object gets its own key: HKDF-SHA256 of the backup key
    with a fresh random 256-bit salt. The nonce is the chunk index and a
    last-chunk flag. Nonces never repeat by construction, nothing is counted
    or persisted, and a crash mid-upload cannot cause a reuse.
  - **What it catches.** A reordered, dropped, truncated, renamed or
    cross-object chunk fails to open.
- **Staged log segments** wait in `wal_archive/<db>/`, a directory encrypted
  under the database's key (`tde::encrypt_dir`). The backup refuses to stage
  them anywhere else.
- **A closed database** (key not held) is left out of snapshots, with a
  warning. Its staged segments stay staged until the key is held again.

**Restore** uses the wrapped record that the snapshot itself carries
(`.rdb_tde/<db>.key`). The restoring node asks the customer's key service to
unwrap it, so the customer decides here too. Then:

1. It gives the key to the kernel on the target filesystem.
2. It encrypts the restored database's directory before the first file lands
   in it.
3. It opens the sealed entries, names and bundles.

Without the key the restore is refused, and nothing is written in the clear.
Within one process, unwrapped backup keys are cached for 60 seconds only, so
a revocation also stops later restores. A key-encryption-key rotation
(`ALTER DATABASE x ENCRYPTION KEY '<new>'` on a customer-controlled
database) rewraps the same data key, so old backups stay readable. A data-key
rotation or a mode switch keeps the previous record as
`.rdb_tde/<db>.key.retired-<id>` for the backups taken under it.

## 5. Statements

```sql
CREATE DATABASE shop OWNER shop_admin ENCRYPTION KEY 'kms+https://kms.example/v1?key=k1&token-file=/run/kms.token';
ALTER DATABASE shop ENCRYPTION KEY 'kms+https://…'  -- managed → customer (a fresh copy); customer → rewrap (no copy)
ALTER DATABASE shop ENCRYPTION ROTATE                -- a fresh data key (a fresh copy)
ALTER DATABASE shop ENCRYPTION NONE                  -- customer → managed (a fresh copy)
ALTER DATABASE shop ENCRYPTION REOPEN                -- a closed one whose key is granted again
ALTER DATABASE shop ALTER ROLE shop_admin PASSWORD 'SCRAM-SHA-256$…'   -- the narrow path
SHOW DATABASE ENCRYPTION                             -- database | mode (managed/customer/closed) | key_provider | detail

-- enterprise, in the operator's database
CREATE TENANT acme OWNER acme_admin PASSWORD '…' MODE customer KEY '…' APPROVER 'mldsa65:…';
ALTER TENANT acme SET MODE customer KEY '…' [APPROVER '…'] [APPROVAL 'rdbapprove1.…'];
ALTER TENANT acme SET MODE managed APPROVAL 'rdbapprove1.…';
ALTER TENANT acme RESET PASSWORD 'SCRAM-SHA-256$…' APPROVAL 'rdbapprove1.…';
SHOW TENANTS   -- adds mode, key_provider
```

The encryption statements are the server administrator's. Under a tenancy
policy that means its process admin. They are refused inside a transaction
block.

**The mode switch** is a fresh copy, crash-consistent around one rename
(`core::tde::switch`). In order:

1. The new record is stored as `.key.next`, then the intent
   `<db>.switch`, then the staging directory `.tde-staging-<db>` is made in
   the new mode.
2. The database is closed (refused while anyone is connected) and copied
   with the branch machinery's `copy_live`, which also pulls storage-pool
   locations and key/value-store tables inside.
3. The copy is opened once to prove it.
4. The database's directory is renamed to `.tde-retiring-<db>`.
5. **The commit point**: one rename in `.rdb_tde`. Either `.key.next`
   becomes `.key`, or `.key` becomes `.key.retired-<id>`.
6. Staging is renamed to the database's name, and the database is reopened.
7. The retiring copy is removed.

At start, an intent is settled one way or the other. If the commit happened,
the switch completes forward. If it did not, the old directory comes back and
the staging goes. The gateway's tenant API takes these fields:

- `mode`, `key`, `approver` and `approval` on POST and PATCH;
- `mode` and `key_provider` in the tenant JSON;
- `{verifier, approval}` on the owner's password reset, for a
  customer-controlled tenant.

## 6. What is refused, and why

For a customer-controlled database each of these would copy it outside its
key:

- `CREATE BRANCH` and `RESTORE TENANT`: a branch, and its base, are plaintext
  copies in the root.
- `STORAGE` statements other than `SHOW`: another location or a key/value
  store would hold its rows elsewhere.
- Replication: it ships rows to peers.
- **Standby following.** A standby replays plaintext. Its carry and replay
  files sit beside the copy, outside any encrypted directory. It would also
  need the customer's key on the follower node. A follower refuses such a
  database with that reason. Supporting it means putting those files in a
  directory encrypted under the key, and unwrapping the record the snapshot
  carries, as a restore does. The pieces exist (`tde::backup_key_of`,
  sealed bundle opening in `restore::fetch_bundle`), but that is not
  built yet.

## 7. Performance

Measured 2026-11-28 with the repo's own drivers (profiling build,
x86-64-v3). The setup:

- `docker/tde/bench-fscrypt.sh`, 300k rows, three interleaved rounds;
- one ext4 `-O encrypt` image on NVMe, a plain directory against an fscrypt
  one;
- "cold" means the page cache was dropped first.

Each cell gives the median, with the range of the three rounds.

| measure | plain | encrypted |
|---|---|---|
| insert, synchronous_commit off (rows/s) | 42.6k (35.5k–43.3k) | 42.9k (39.9k–43.3k) |
| insert, synchronous_commit on (rows/s) | 189 (176–189) | 199 (188–200) |
| multi-row INSERT, 10k rows, synced (ms) | 133 (133–136) | 125 (124–133) |
| point read, cold (ms) | 2.12 (1.86–2.44) | 1.94 (1.94–2.04) |
| point read, warm (ms, avg of 20) | 2.27 (2.00–2.35) | 2.21 (2.04–2.43) |
| full scan, cold (ms) | 37.1 (34.8–37.9) | 36.7 (36.6–40.4) |
| full scan, warm (ms, avg of 20) | 27.2 (26.5–27.5) | 26.9 (26.3–27.9) |
| WAL appends (per s) | 1.18M (1.08M–1.20M) | 1.19M (1.19M–1.20M) |

Every difference is within the run-to-run spread (this machine drifts about
15%). Warm reads and appends never touch the cipher, as designed. A cold
read pays the kernel's AES-XTS on page-in, and a synced write pays it on
writeback. At these sizes both disappear next to the I/O itself.

**The backup envelope** (`examples/tde_envelope_bench.rs`, 64 MiB, steady
rounds):

- seal 3.1 GB/s;
- open 3.0 GB/s;
- the zstd level-3 pass on the same bytes, which every bundle already takes:
  0.37 GB/s.

Sealing adds about 12% to a backup's CPU and 16 bytes per 64 KiB. A managed
database's backups are unchanged.

- **The managed mode pays nothing.** No hot path was changed: `file_sync`,
  the WAL and the scan paths are untouched.
- **A customer-controlled database pays only at the disk boundary.**
  - the kernel's AES-256-XTS when a page is read from disk or written back;
  - AES-256-GCM once per backup byte.

Drivers:

- `docker/tde/bench-fscrypt.sh` runs `profile_rw` (insert, point read, scan)
  and `durability_bench` (WAL appends, multi-row inserts). It uses a plain
  directory and an encrypted one on the same ext4 image, interleaved, cold
  and warm.
- `examples/tde_envelope_bench.rs` measures the envelope against the zstd
  pass that a bundle takes anyway.

## 8. Operating it

**Filesystem.** Shards need ext4 (or f2fs) made with `-O encrypt`:

- `tune2fs -O encrypt /dev/…` on an unmounted filesystem;
- Linux 5.4 or later.

`CREATE DATABASE … ENCRYPTION KEY` refuses a root that cannot encrypt.

**Tests.** `docker/tde/run-fscrypt-tests.sh <test-binary> tde_` runs the
kernel-backed tests on such an image, as an ordinary user. Without
`RDB_TDE_TEST_DIR`, those tests say they skipped.

**Old plaintext on disk.** A switch from managed to customer-controlled
leaves the old plaintext in free blocks until they are reused. On SSDs,
discard (`fstrim`) is the most that can be done. Tenants that will be
customer-controlled should be created that way.
