# RasterizedDB Key Service (`rdb-kms`): requirements

Status: to build. It replaces OVHcloud KMS (OKMS) as the holder of the
key-encryption keys (KEKs) of

1. the control-plane store's vaults (`cp_pii`, `cp_auth`, `cp_secrets`,
   `cp_infra`, and the sandbox store's), and
2. customer-controlled databases (`ENCRYPTION KEY 'kms+https://…'`, TDE), as
   a managed key service offered in RasterizedDB Cloud.

Until it ships, the vaults use OKMS (`okms+https://…`, domain
`24002dcc-7f60-46d7-ae6e-5d2337a32caf` in `eu-west-lim`). Migration is one
statement per vault: `VAULT <v> ROTATE KEY TO '<kms+https URI>'`, which
unwraps every data key with the old provider and rewraps it with the new one.

## 1. The contract (fixed: do not change it)

The client already exists: `rasterizeddb_core/src/core/tde/kek.rs`
(`HttpKek`, scheme `kms+https://`). The vault uses the same client
(`rasterizeddb_enterprise/src/crypto/mod.rs`, `RemoteKey`). The service must
speak exactly this protocol:

- `POST <path>/wrap` with body
  `{"key_id": "<id>", "context": "<text>", "plaintext": "<base64>"}`
  answers 200 `{"ciphertext": "<base64>"}`.
- `POST <path>/unwrap` with
  `{"key_id": "<id>", "context": "<text>", "ciphertext": "<base64>"}`
  answers 200 `{"plaintext": "<base64>"}`.
- The plaintext is a 32-byte data key; accept up to 4 KiB anyway.
- **401, 403 and 404 mean "denied"**: the client treats them as revoked. A
  running database closes on them. Use them only for real refusals: unknown
  key, identity not granted, key disabled or destroyed, and a context or
  ciphertext that does not authenticate.
- **Every other status means "unavailable"** (the client retries or stays
  open). Use 400 for malformed requests and 5xx for the service's own
  faults.
- The client sends `Connection: close`, `Content-Length` and at most 1 MiB.
  It reads `Content-Length` or chunked answers.
- The context is bound into the ciphertext, so a ciphertext made under one
  context never unwraps under another. The vault uses `rasterizeddb-vault`;
  TDE uses `rasterizeddb:<database>`.
- Authentication: a **client certificate (mTLS)**, a **bearer token**, or
  both. The URI names files (`cert=`, `cert-key=`, `ca=`, `token-file=`) and
  never carries a secret itself.

Extensions are allowed only if they are additive and old clients ignore them.

## 2. Cryptography

- AES-256-GCM through the same crates the vault uses (`aes-gcm`, or AWS-LC
  under `fips`). Use a random 96-bit nonce per wrap.
- AAD = `rdb-kms-v1 | key_id | key_version | context` (length-prefixed).
- The ciphertext carries a format byte, the key version and the nonce
  ahead of the GCM output, so rotation never breaks old ciphertexts.
- Rotation creates a new version. Wrap always uses the latest version;
  unwrap uses the version the ciphertext names. A rotation never re-encrypts
  anything on the service side.
- Key material is `Zeroizing`, never logged and never in an error message.
  Use mlock'd memory where the vault's `crypto::secure` helpers give it.
- A key cannot be exported. There is no API that returns key material.

## 3. Storage and the root of trust

- Keys are kept in **RasterizedDB itself**: an enterprise server on the
  service's host, on a unix socket only, as in `deploy` for the control-plane
  store (`/opt/rdb-cloud/bin/cp-store.sh` on 57.129.119.2 is the model).
  Keys are vault keys (`VAULT … CREATE KEY … TYPE 'aes256-gcm'`), or rows in
  a table whose columns are `ENCRYPTED WITH VAULT`, whichever keeps the
  material inside the vault's envelope.
- The service's own root key (that vault's `KEY PROVIDER`) must be
  configurable among `pkcs11:` (an HSM or TPM through tpm2-pkcs11), `tpm:`,
  `okms+https://` (OVH OKMS as the root while no HSM exists) and `file:`
  (development only, behind `RDB_VAULT_ALLOW_FILE_KEY=1`).
- **Audit**: a ledger table (append-only, hash-chained, under a retention
  lock). It takes one row per wrap, unwrap, refusal and admin operation:
  time, client identity (certificate subject and fingerprint, or token
  name), key id and version, context, operation, outcome and request id.
  Never secrets, plaintexts or ciphertexts.
- Back up through the server's own S3 backup (it is encrypted), to a bucket
  no other service writes.

## 4. Access control

- Identities: client certificates issued by the service's own CA (the
  admin CLI issues them from a CSR, so a private key never leaves its
  host), and bearer tokens. Store only a token's hash (SHA-256 or better).
- Per-key grants: identity × {wrap, unwrap}. Grant nothing by default.
- Per-key state: enabled, disabled (every call 403; reversible), and
  scheduled for destruction (a waiting period of at least 7 days, then the
  material is erased and the key's audit rows stay).
- Admin operations happen **only on the host**: a CLI over a unix socket
  (root or a dedicated group), never on the network listener. They cover:
  creating, listing (metadata only), rotating, disabling, enabling and
  scheduling the destruction of a key; granting and revoking; issuing and
  revoking client certificates; listing identities; and reading the audit
  log.

## 5. Network service

- TLS 1.3 only (`rustls`). The service's certificate comes from its own CA
  or a public one (configurable).
- It listens on configurable addresses: IPv6 first (the cloud is IPv6
  between hosts), IPv4 optional.
- Limits:
  - request body at most 64 KiB;
  - header, read and write timeouts;
  - at most N concurrent connections;
  - a rate limit per identity, with 429 meaning unavailable to the client.
- `GET /health` without authentication answers 200 and an empty body. It
  reveals nothing.
- Every answer carries `X-Request-Id`, which the audit row also records.
- No admin or listing endpoints on the network.

## 6. Operations

- A single binary, `rasterizeddb_kms`, in this workspace (a new crate). It
  depends on `rasterizeddb_core` and `rasterizeddb_enterprise` only as
  needed.
- A hardened systemd unit: a dedicated user, `ProtectSystem=strict`,
  `NoNewPrivileges`, an empty `CapabilityBoundingSet`, `MemoryDenyWriteExecute`
  where the crates allow it, and `IPAddressDeny`/`IPAddressAllow` set to the
  callers.
- An install script in the style of `deploy/cloud/install.sh` (an `install.sh
  kms` role is welcome).
- Startup refuses `file:` roots unless `RDB_VAULT_ALLOW_FILE_KEY=1`.
- Logs: one line per request (identity, key, operation, status, duration),
  with no secrets.
- v1 is a single node. Design so read-only replicas or a standby can be added
  later (the store already replicates). Do not build them now.

## 7. Tests (written after the feature is complete, then run in one go)

Run them locally only: never GitHub CI. Run heavy cargo commands under
`RDB_SESSION=kms .claude/heavy/rdb-heavy …`.

- **Compatibility:** core's real client (`kek::provider("kms+https://…")`)
  against the real service, over mTLS and over a bearer token. Cover a wrap
  and unwrap round trip, a wrong context (Denied), an ungranted identity
  (Denied), a disabled key (Denied), the service down (Unavailable) and a
  malformed request (Unavailable).
- **Rotation:** an old ciphertext still unwraps; a new wrap uses the new
  version.
- **Restart:** keys, grants and the audit log persist.
- **Vault end to end:** an enterprise server with
  `CREATE VAULT v KEY PROVIDER 'kms+https://…'`, an encrypted column, a
  restart, then a read. Also `VAULT v ROTATE KEY TO` from a `file:`
  provider to `kms+https` and back.
- **Audit:** every operation has a row; the chain verifies; no secret
  appears in it or in the logs (grep the captured log for the test
  plaintexts).

## 8. Rules for the builder

- Work on a local branch `wip/kms` in your own worktree, created from the
  commit you are given. Commit locally. **Never push.** Do not open PRs.
- Do not touch the hosts (57.129.119.2, the gateways, OVH) or anyone
  else's worktree.
- Do not change the protocol in §1. If it needs something, propose an
  additive change in your report.
- When done, report:
  - the commits;
  - how to build;
  - the exact test command and its output;
  - the install steps for a host;
  - the `ROTATE KEY TO` URI the vaults would use.
