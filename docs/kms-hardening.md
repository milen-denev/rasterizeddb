# The key service's security model

`rasterizeddb_kms` holds key-encryption keys for RasterizedDB vaults and
customer-controlled databases. This note says what it protects against, how,
and what it does not cover. The code is in `rasterizeddb_kms/src`; each module
starts with the details.

## Threats and answers

| A threat | The answer |
|---|---|
| Key bytes reach swap, a core dump, or another process | All of the process's memory is locked (`mlockall`, `memory_lock required`). Key pages come from `memfd_secret`, outside the kernel's direct map. The process cannot be dumped or traced (`PR_SET_DUMPABLE 0`, `RLIMIT_CORE 0`). |
| Copies of keys linger in freed memory | AES key schedules are wiped on drop (the `aes`, `ghash` `zeroize` features). Every freed heap block is wiped (`alloc::Zeroing`, `explicit_bzero`). The stack is scrubbed after every wrap, unwrap and admin operation. The CA key is held in locked pages and parsed only for the moment a certificate is signed. |
| The store (a database engine, another user) reads or leaks keys | Key material and the CA key are sealed under the service's master key before they are sent. The engine holds and returns ciphertext only. |
| Someone with write access to the store adds a grant, a certificate or a token | The metadata is one document per version, signed with an HMAC under the master key. A document the service did not sign is refused at start. |
| The store is put back to an earlier state (a revoked certificate valid again) | Each audit row records the metadata epoch, and the metadata must be at least that new. A signed high-water mark in `state_dir` catches a store that is behind this host. The store's ledger head is anchored outside the host (`--anchor`, S3 Object Lock). `serve --accept-store-rollback`, or under systemd a root-made file `accept-store-rollback` in `state_dir` (used for one start, then removed), overrides this, and the override is audited. |
| Audit rows are forged or removed | Rows are hash-chained by the service and by the server's ledger, and each row's hash carries an HMAC under the master key. `admin audit-verify` checks all three. The ledger refuses deletes for the retention period. |
| One administrator abuses access | With `admin_quorum 2`, grants, certificates, tokens, enabling a key, scheduling or cancelling a destruction, moving the root or master key, and a forced promotion wait for a second administrator (distinct OS users). The service's own user is refused on the admin socket. |
| A stolen bearer token | A client certificate is required by default (`require_client_cert yes`), so a token is a second factor. Tokens expire (`token_days 90`). |
| A credential expires unnoticed and takes databases down | An expired certificate or token is answered 503, not 401/403: the client treats a refusal as "the key was taken away" and closes its database, and an expiry is an oversight, not a revocation. The database stays open; it cannot start again until a new credential is issued. Credentials within `expiry_warn_days` of their end are listed by `admin expiring` and `admin status`, logged daily, exported as metrics, and named to the caller in `X-Rdb-Kms-Credential-Expires-In`, which the client logs as a warning. A revoked or unknown credential is still a refusal. |
| A caller uses a key outside its purpose | A grant can be limited to contexts (`--context 'prefix*'`). |
| Too many encryptions under one key (GCM nonce limit) | Each wrap uses its own key, `HKDF(material, random salt)` (format 2). An HSM key is rotated before 2³⁰ wraps and every `hsm_rotate_days`. |
| A key made just before the disk dies | With `key_durability backup`, a new key or version is used only after a snapshot (`BACKUP DATABASE`) has put it off the host. If that fails, the change is undone. A snapshot and not the log alone: the vault's keyring (each secret's wrapped data key) and the ledger's chain are files beside the tables, and the log archive does not carry them. A master rekey, a CA preparation, a root rotation and a recovery take one too, and a failed one is retried at the next start. |
| The root or master key dies with its machine (TPM) | The master key is also wrapped to an offline escrow key (ML-KEM-768 + X25519), with recovery copies of every software key version and the CA key. `rasterizeddb_kms recover` rebuilds from these. Without an escrow, a TPM-bound key is refused unless `allow_unescrowed_machine_key yes`. |
| Keys in process memory at all | `key create --backend hsm` keys are made and used inside the master key's PKCS#11 token. They never leave it. |
| One node down | A standby on a replica store (`role standby`) is promoted with `admin promote`. Clients list every node in the URI and move past one that is down. The lease stops two nodes from serving at once: a node answers only until its last renewal runs out by its own monotonic clock (checked on every request, counted from before the store was asked), and the audit table is keyed by row number, so two writers on one store cannot both append. |
| The master key has been in use too long, or may have leaked | `admin master-rekey` makes a new master key (the next generation) and seals every key version, the CA's key and the recovery copies again under it, in a new vault. The metadata's next version, signed under the new key, is the one commit; a stop before it changes nothing and the next start removes what was left. The earlier vault's secrets and master key record are erased. Audit rows keep their MACs: a row's MAC names its generation, and the earlier audit keys are kept sealed under the current master key. |
| The CA's key has been in use too long, or may have leaked | `admin ca prepare` makes the next CA and publishes it in `ca.pem` beside the issuing one; `admin ca activate` switches (the server's certificate at once, the earlier CA's key erased); the earlier CA's client certificates are accepted until `admin ca retire`, which refuses while any is valid unless `--force` revokes them. |
| The escrow's private key in one person's hands | `escrow-split` turns it into `n` share files of which any `t` recover it and fewer reveal nothing (Shamir over GF(2⁸)). `recover --escrow-share …` puts it together in locked memory, checks it against the fingerprint the shares name, and never writes it. `escrow-check` lets the holders prove their shares without recovering anything. |
| A fault nobody sees | `metrics_listen` (loopback) answers `GET /metrics`: requests by outcome, audit and backup-barrier failures, lease lapses, the lease's remaining time, the next credential and CA expiry. `/health` answers 503 on a standby and on a node that cannot write its audit. Under systemd the unit is `Type=notify` with a watchdog: a process that stops turning is restarted. |
| Too many connections from one caller | `max_connections_per_ip` (32), as well as `max_connections`, the header timeout and the per-identity rate. |
| The host itself | `install.sh kms` writes a sysctl profile (`ptrace_scope 2`, `kptr_restrict 2`, no unprivileged BPF, no core files). With `--kernel-hardening` it also writes boot options (`init_on_free`, `lockdown=confidentiality`, `secretmem.enable`). The service reports the posture (`admin status`) and can require lockdown, `memfd_secret`, or a confidential VM. |

## What it does not cover

- **Root on the host** can read the process's memory unless the kernel is in
  `lockdown=confidentiality` and keys are in `memfd_secret`. Even then, root
  can replace the binary or the configuration for the next start. Dual control
  is between administrators who are not root.
- **The hypervisor** reads all of a guest's memory unless the guest is a
  confidential VM (AMD SEV-SNP, Intel TDX). Set `require_confidential_vm yes`
  where the platform offers one.
- **Software keys** are in this process's memory while it runs. Only
  `--backend hsm` keys are not.
- **Backups** keep a destroyed key's sealed material until they age out (60
  snapshots by default: the 6-hourly ones and one per key change). The master
  key still opens it during that window.
- **The snapshot per key change grows with the audit.** It copies the whole
  store: half a second on a new one, 2.4 s at 33,000 audit rows. A service
  with millions of audit rows needs the engine to carry a vault's keyring in
  its log archive instead (not built).
- **A restore loses the audit's last minute** (the log's flush interval), and
  leaves the store's own ledger reporting the rows between the last snapshot
  and the restore as outside its chain. The service's chain and signatures
  over the same rows still verify; `audit-verify` says which is which.
- **One node is one point of failure for vault reads.** A caller's
  `VAULT … GET SECRET` asks the service on every read and fails while it is
  down; an encrypted column keeps its key in memory and reads on. Neither
  closes a database, but a caller that must read secrets through an outage
  needs the standby.
- **A TPM offers no AES-GCM.** A key on one is wrapped with AES-CBC and a
  SHA-256 check of the key (`mechanism=cbc`), and `--backend hsm` keys are
  not available there.
- **Promotion is manual.** Automatic failover would need consensus between
  the nodes to avoid two of them serving at once, and the store's replication
  does not provide it. An operator fences the old node, then promotes. Each
  node's lease lives in its own store; a node cut off from its standby keeps
  renewing in its own, so the lease protects against a node that lost its
  store, not against a partition between two healthy nodes.
- **A rekey does not un-leak anything.** Whoever copied the old master key
  and the store's files as they were then still opens that copy. After a
  suspected leak, rekey and then rotate every key (`admin key rotate`), and
  have callers rewrap their data keys.
- **The escrow shares are only as separate as their holders.** Three shares
  in one safe are one file.
- **HSM-backed keys** are not in the escrow. They come back only from the
  token's own backup or cluster.

## Formats

- A wrap: `format (1) ‖ version (4)`, followed by:
  - format 2: `salt (32) ‖ nonce (12) ‖ ciphertext ‖ tag`, under
    `HKDF-SHA256(material, salt, "rdb-kms-wrap-v2")`;
  - format 3: the token's `iv ‖ ciphertext ‖ tag`.

  Format 1 (direct, the first release) still unwraps. The AAD binds the
  format, the key id, the version and the caller's context.
- Master subkeys: `HKDF-SHA256(mk, "rdb-kms-master-v1", "seal" | "recovery" |
  "meta-mac" | "audit-mac" | "lease-mac")`.
- Master key generations: `kms_master(id PRIMARY KEY, …)`, `id` the
  generation; the metadata's `master_gen` names the one it is signed under
  (absent: 1). An audit row's or a high-water mark's MAC is `<hex>` for
  generation 1 and `g<n>:<hex>` after; `retired_audit_keys` holds the earlier
  audit keys, each sealed under the current master key (`"audit-key"`,
  `"g<n>"`).
- CAs: `ca_cert` issues; `ca_next` is prepared; `ca_trusted` are earlier ones
  still accepted. Their keys are vault secrets `ca/key` (the first) and
  `ca/key-<fingerprint prefix>`. A certificate records the fingerprint of
  the CA that signed it.
- The audit: `kms_audit(seq PRIMARY KEY, …)`. The metadata epoch a row
  records never decreases along the chain (checked with the chain), so the
  head row's epoch is the newest the audit saw.
- An escrow share: see `rasterizeddb_kms/src/shares.rs`.
- A PKCS#11 wrap with `mechanism=cbc`: `IV(16) || AES-CBC(key(32) ||
  SHA-256("rdb-pkcs11-cbc-wrap-v2\0" || key))`, 80 bytes, no padding; the
  check is compared in constant time. An earlier CBC-PAD wrap (another
  length) still opens.
- A retired vault: `retired_vaults` in the metadata (`vault`, `at_us`,
  `secrets`); the sweep purges it once `destroy_min_days` have passed.
- Metadata: `kms_meta(epoch PRIMARY KEY, doc, mac)`. The newest epoch is
  loaded, and its canonical JSON must match the stored bytes exactly.

## Not deployed before this

The first release was not deployed anywhere, so this one does not migrate its
tables (`kms_keys`, `kms_grants`, `kms_certs`, `kms_tokens`, `kms_ca`, the old
audit columns). It starts on an empty store.
