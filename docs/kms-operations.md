# Running the key service

For the operator of `rasterizeddb_kms`. The security model is in
[kms-hardening.md](kms-hardening.md); this is what to type, in what order,
and what to watch. Every command is run on the service's host unless it says
otherwise. `admin` commands need root or membership of `rdb-kms-admin`.

## 1. Before the install

Decide these first. The installer asks for each.

| Decision | Options | Notes |
|---|---|---|
| Root key (the store vault's key provider) | `pkcs11:` (HSM, or a TPM through tpm2-pkcs11), `tpm:`, `okms+https://` | Opened by the store. `file:` is development only. |
| Master key (seals everything before the store sees it) | the same kinds | Opened by the service, never by the store. Put it on a different provider than the root key if you can: then neither alone opens a key. |
| Escrow | a key pair made offline, split among holders | Required with a TPM-bound key. Strongly advised always: it is the only way back when the root or master key is lost. |
| Administrators | two or more OS users | Two `--admin` users turn dual control on (`admin_quorum 2`). |
| Backup bucket | an S3 bucket nothing else writes | Without one, `key_durability` is `local`: a key made just before the disk dies is lost. |
| Audit anchor | an S3 Object Lock bucket, or an append-only directory | Without one, a rollback of the whole store is caught only by this host's own high-water mark. |
| Callers' addresses | each caller's address or prefix | The unit accepts no other address. |

### The escrow key ceremony

On a machine that is offline and will stay offline:

```sh
rasterizeddb_kms escrow-keygen --private-out escrow.key --public-out escrow.pub
rasterizeddb_kms escrow-split --private escrow.key --shares 5 --threshold 3 --out-dir shares/
rasterizeddb_kms escrow-check --escrow-share shares/share-1 --escrow-share shares/share-3 --escrow-share shares/share-5 --public escrow.pub
shred -u escrow.key
```

Give each `share-N` to a different holder (a different safe, a different
person). `escrow.pub` goes to the service's host. Write the fingerprint the
commands print into your records: it is how a share is recognised later.

Once a year, have three holders run `escrow-check` with their shares. A
share that no longer reads is replaced by splitting again (recover the key
from three shares on the offline machine, split anew, destroy the old
shares).

## 2. Install

From the kit, as root:

```sh
./install.sh kms \
  --root-key '<uri>' [--root-file <file>…] \
  --master-key '<uri>' [--master-file <file>…] \
  --escrow-key ./escrow.pub \
  --admin alice --admin bob \
  --server-name kms.example.com --server-name 2001:db8::5 \
  --allow 2001:db8:1::10 \
  --s3-bucket <bucket> --s3-region <region> --s3-endpoint <url> \
  --s3-access-key-file ./ak --s3-secret-key-file ./sk \
  --anchor s3://<anchor-bucket>/kms
```

Then check:

```sh
systemctl status rdb-kms-store rdb-kms
rasterizeddb_kms admin status          # serving, healthy, posture, escrow, quorum
curl -s http://127.0.0.1:9464/metrics | grep -E 'rdb_kms_(serving|audit_broken) '
```

`status` must show `"serving": true`, `"healthy": true`, the escrow's
fingerprint, `"key_durability": "backup"` and `"memory_locked": true` in the
posture. If the service refuses to start, `journalctl -u rdb-kms` says which
requirement the host does not meet.

## 3. Keys and callers

```sh
rasterizeddb_kms admin key create cp-vaults --description 'control-plane vaults'
rasterizeddb_kms admin identity create cp-store
```

On the caller's host (its private key never leaves it):

```sh
rasterizeddb_kms csr --name cp-store --key-out cp-store.key --csr-out cp-store.csr
```

Back on the service's host, with the CSR copied over:

```sh
rasterizeddb_kms admin cert issue cp-store --csr cp-store.csr --out cp-store.pem
rasterizeddb_kms admin grant cp-vaults cp-store --context 'rasterizeddb-vault'
rasterizeddb_kms admin ca > ca.pem
```

With a quorum of 2, `cert issue` and `grant` answer a pending id instead; a
second administrator runs `rasterizeddb_kms admin approve <id>`. For a
certificate or a token, the result is in the approver's answer (its
`certificate` or `token` field), not in the requester's `--out` file.

The caller gets `cp-store.pem` and `ca.pem`, and uses

```
kms+https://kms.example.com:8443/v1?key=cp-vaults&cert=/path/cp-store.pem&cert-key=/path/cp-store.key&ca=/path/ca.pem
```

With a standby node, name both hosts: `kms+https://kms-a:8443,kms-b:8443/v1?…`.

A grant's `--context` limits what the key may be used for: a vault uses the
context `rasterizeddb-vault`, a database `rasterizeddb:<database>`. Grant
the narrowest that works.

## 4. What to watch

Scrape `http://127.0.0.1:9464/metrics` and alert on:

| Alert when | Meaning | What to do |
|---|---|---|
| `rdb_kms_up` absent, or `rdb_kms_serving == 0` on the active node for 1 minute | The service is down or lost its lease | `systemctl status rdb-kms rdb-kms-store`, `journalctl -u rdb-kms` |
| `rdb_kms_audit_broken == 1` | The audit cannot be written; every request gets 503 | The store: disk full, the anchor sink unreachable (it fails closed), the store down |
| `increase(rdb_kms_backup_barrier_failures_total[1h]) > 0` | A new key or version was undone: S3 was unreachable | Fix the backup, then repeat the operation |
| `rdb_kms_credential_expiry_seconds < 14 * 86400` | A certificate or token ends in two weeks | `admin expiring`, then section 5 |
| `rdb_kms_ca_expiry_seconds < 365 * 86400` | The CA ends within a year | Section 7 |
| `increase(rdb_kms_lease_lapses_total[1h]) > 0` | The node stopped answering for a while | The store was unreachable for longer than `lease_secs` |
| `increase(rdb_kms_sweep_failures_total[1d]) > 0` | A scheduled rotation or destruction failed | `admin audit --limit 50`, look for `rotate` / `destroy` with outcome `error` |
| `rdb_kms_last_sweep_age_seconds > 7200` | The hourly sweep is not running | The node is not serving, or hung |
| `rate(rdb_kms_tls_handshakes_failed_total[5m])` above its usual level | Callers without a valid certificate, or an expired one | The log names the peers at debug level |
| `rdb_kms_pending_requests > 0` for a day | An approval nobody gave | `admin pending` |

`GET /health` (no credential) answers 200 only on a node that serves and
writes its audit; point a balancer or a blackbox probe at it.

The log (`journalctl -u rdb-kms`) has one line per request (`request_id`,
`identity`, `key`, `op`, `status`, `duration_ms`) and never a secret. The
audit (`admin audit`) has the same and is the record that counts: verify it
weekly with `admin audit-verify`.

## 5. Renewing a credential

An expired certificate or token does **not** close a running database (the
service answers 503, not a refusal), but that database cannot be started
again until it has a valid one. The client logs a warning from 30 days
before; `admin expiring` lists what is due.

Renewing is issuing again; both stay valid until the old one ends, so there
is no moment without one:

```sh
# on the caller's host
rasterizeddb_kms csr --name cp-store --key-out cp-store-2027.key --csr-out cp-store-2027.csr
# on the service's host
rasterizeddb_kms admin cert issue cp-store --csr cp-store-2027.csr --out cp-store-2027.pem
```

Replace the caller's certificate and key files in place (the certificate
and its key together): the client reads them on each call, so nothing needs
restarting. If the new files have other names, point the caller's URI at
them: for a vault `VAULT <v> ROTATE KEY TO '<the URI with the new files>'`,
for a customer-controlled database `ALTER DATABASE <db> ENCRYPTION KEY '<uri>'`.

A token is the same: `admin token issue <identity> --out <file>`, replace
the caller's token file.

To take a credential away on purpose: `admin cert revoke <fingerprint>` or
`admin token revoke <id>`. That **is** a refusal, and a database using it
closes.

## 6. Rotating keys

- A key: `admin key rotate <key>`. New wraps use the new version; old
  ciphertexts still open. `admin key set-rotation <key> <days>` does it on a
  schedule. Callers rewrap at their own pace (`VAULT … ROTATE KEY TO` with
  the same URI rewraps a vault's data keys under the newest version).
- The root key (the store vault's provider): `admin root-rotate '<uri>'`,
  then write the URI into `root_key` in `/etc/rdb-kms/kms.conf`.
- The master key's provider (the same key, wrapped elsewhere):
  `admin master-rotate '<uri>'`, then write the URI into `master_key`.
- The master key itself: `admin master-rekey`. A new key, everything sealed
  again, the old vault emptied. Callers notice nothing. Do it yearly, and at
  once if the key or a copy of the store may have leaked; in that case also
  rotate every key afterwards.

After any of these: `admin status` (the generation, the vault) and
`admin audit-verify`.

## 7. Replacing the CA

The CA lasts ten years. To replace it earlier (or at year nine):

1. `admin ca prepare`. Nothing changes for callers yet.
2. `admin ca > ca.pem` now prints both CAs. Put that file in place of every
   caller's `ca=` file. **Every** caller, before the next step: one that
   still trusts only the old CA cannot reach the service after it.
3. `admin ca activate`. The service's own certificate comes from the new CA
   at once. Callers' existing certificates keep working.
4. Issue each caller a new certificate (section 5).
5. `admin ca retire`. It refuses while a certificate of the old CA is still
   valid and names them; `--force` revokes those.

## 8. Backup and restore

The store backs itself up to S3 (a snapshot every 6 hours, the log every
minute; 14 snapshots kept) and, with `key_durability backup`, a new key or
version is not used until the log holding it is in the bucket.

To restore the store on a new host: install with the same options and
`--no-start`, restore the store's data directory from the bucket (see
[s3-backup.md](s3-backup.md)), then start `rdb-kms-store` and `rdb-kms`.

- With the same root and master key providers reachable, the service starts.
  If the backup is older than what this host last saw, it refuses ("the
  store is behind this host's high-water mark"). On a new host there is no
  mark; on the same host, find out why the store went back, then
  `rasterizeddb_kms serve --config /etc/rdb-kms/kms.conf --accept-store-rollback`
  once (it is audited).
- With the root or master key gone (the machine's TPM, a deleted OKMS key):
  recover from the escrow, section 9.

Restore somewhere at least twice a year. A backup that was never restored
is a hope.

## 9. Disaster recovery from the escrow

When the root key or the master key cannot be opened any more, and the
store's data (or its backup) survives:

1. Install on the new host with the **new** root and master keys and
   `--no-start`. Restore the store's data. Start only the store:
   `systemctl start rdb-kms-store`.
2. Three share holders bring their shares (on removable media, read on this
   host, removed after):

   ```sh
   sudo -u rdb-kms rasterizeddb_kms recover --config /etc/rdb-kms/kms.conf \
     --escrow-share /media/a/share-1 --escrow-share /media/b/share-3 --escrow-share /media/c/share-4
   ```

   It prints how many key versions it restored and the new vault's name.
3. `systemctl start rdb-kms`, then `admin status` and `admin audit-verify`.
   The audit has a `recover` row.

Keys made with `--backend hsm` are not in the escrow; they come back only
from the token's own backup.

## 10. A standby node

The standby's store is a replica of the active node's (`--store-arg` on both
installs, see [replication.md](replication.md)); the standby is installed
with `--role standby` and the same master key provider. It answers 503 to
everything until promoted.

When the active node is lost:

1. **Fence it.** Make sure it cannot come back serving: power it off, or
   remove its address from the network. This is the step that prevents two
   nodes answering; nothing in the software can do it for you across a
   network partition.
2. On the standby: `rasterizeddb_kms admin promote`. If the old node's lease
   has not run out yet (30 seconds), wait, or `promote --force` once step 1
   is certain.
3. Callers that name both hosts in their URI move over by themselves.

Bringing the old node back: reinstall it as the standby of the new active
node. Do not start it with its old store.

## 11. Moving a vault from OVHcloud KMS to this service

For each vault (`cp_pii`, `cp_auth`, `cp_secrets`, `cp_infra`, and the
sandbox store's):

1. Before: a backup of the vault's store, and the current `okms+https://…`
   URI written down (it is the way back).
2. `VAULT <v> ROTATE KEY TO 'kms+https://…?key=cp-vaults&cert=…&cert-key=…&ca=…'`.
   It unwraps every data key with the old provider and wraps it with the
   new one, in one statement: it either all moved or nothing did.
3. Restart the store's server and read a secret: the vault must open through
   the key service alone.
4. In the service's audit: `admin audit --key cp-vaults` shows the wraps
   (and, after the restart, the unwrap) by `cp-store`.

To go back: `VAULT <v> ROTATE KEY TO '<the okms+https URI>'`. Keep the OVH
key and its client certificate until the vaults have run on the key service
for as long as your backups reach back: a backup taken before the move still
needs the OVH key to open.

The store's unit must be allowed to reach the key service: add its address
to the unit's `IPAddressAllow` (today it lists OVH's only).

## 12. Upgrading

Stop `rdb-kms`, replace `/usr/local/bin/rasterizeddb_kms` (and the store's
binary if it changed, with `rdb-kms-store` stopped too), start the store,
then the service. `admin status`, `admin audit-verify`. With a standby:
upgrade the standby first, then the active node.

A newer service reads everything an older one wrote. An older one does not
read a store after a `master-rekey` or a CA rollover: do not downgrade past
those.
