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
| The store is put back to an earlier state (a revoked certificate valid again) | Each audit row records the metadata epoch, and the metadata must be at least that new. A signed high-water mark in `state_dir` catches a store that is behind this host. The store's ledger head is anchored outside the host (`--anchor`, S3 Object Lock). `serve --accept-store-rollback` overrides this, and the override is audited. |
| Audit rows are forged or removed | Rows are hash-chained by the service and by the server's ledger, and each row's hash carries an HMAC under the master key. `admin audit-verify` checks all three. The ledger refuses deletes for the retention period. |
| One administrator abuses access | With `admin_quorum 2`, grants, certificates, tokens, enabling a key, scheduling or cancelling a destruction, moving the root or master key, and a forced promotion wait for a second administrator (distinct OS users). The service's own user is refused on the admin socket. |
| A stolen bearer token | A client certificate is required by default (`require_client_cert yes`), so a token is a second factor. Tokens expire (`token_days 90`). |
| A caller uses a key outside its purpose | A grant can be limited to contexts (`--context 'prefix*'`). |
| Too many encryptions under one key (GCM nonce limit) | Each wrap uses its own key, `HKDF(material, random salt)` (format 2). An HSM key is rotated before 2³⁰ wraps and every `hsm_rotate_days`. |
| A key made just before the disk dies | With `key_durability backup`, a new key or version is used only after `BACKUP WAL` has put it off the host. If that fails, the change is undone. |
| The root or master key dies with its machine (TPM) | The master key is also wrapped to an offline escrow key (ML-KEM-768 + X25519), with recovery copies of every software key version and the CA key. `rasterizeddb_kms recover` rebuilds from these. Without an escrow, a TPM-bound key is refused unless `allow_unescrowed_machine_key yes`. |
| Keys in process memory at all | `key create --backend hsm` keys are made and used inside the master key's PKCS#11 token. They never leave it. |
| One node down | A standby on a replica store (`role standby`) is promoted with `admin promote`. Clients list every node in the URI and move past one that is down. The lease stops two nodes from serving at once. |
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
- **Backups** keep a destroyed key's sealed material until they age out (14
  snapshots of 6 hours by default). The master key still opens it during that
  window.
- **Promotion is manual.** Automatic failover would need consensus between
  the nodes to avoid two of them serving at once, and the store's replication
  does not provide it. An operator fences the old node, then promotes.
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
- Metadata: `kms_meta(epoch PRIMARY KEY, doc, mac)`. The newest epoch is
  loaded, and its canonical JSON must match the stored bytes exactly.

## Not deployed before this

The first release was not deployed anywhere, so this one does not migrate its
tables (`kms_keys`, `kms_grants`, `kms_certs`, `kms_tokens`, `kms_ca`, the old
audit columns). It starts on an empty store.
