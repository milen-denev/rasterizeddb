# Running the key service

For the operator of `rasterizeddb_kms`. The security model is in
[kms-hardening.md](kms-hardening.md); this is what to type, in what order,
and what to watch. Every command is run on the service's host unless it says
otherwise. `admin` commands need root or membership of `rdb-kms-admin`.

Every procedure here was run on a real install (Ubuntu 26.10, systemd, a TPM
through tpm2-pkcs11, an S3 bucket with Object Lock) before it was written
down. Section 13 lists what those runs measured.

## 1. Before the install

Decide these first. The installer asks for each.

| Decision | Options | Notes |
|---|---|---|
| Root key (the store vault's key provider) | `pkcs11:` (an HSM, or a TPM through tpm2-pkcs11), `tpm:`, `okms+https://` | Opened by the store. `file:` is development only. |
| Master key (seals everything before the store sees it) | the same kinds | Opened by the service, never by the store. Put it on a different provider than the root key if you can: then neither alone opens a key. |
| Escrow | a key pair made offline, split among holders | Required with a TPM-bound key. Strongly advised always: it is the only way back when the root or master key is lost. |
| Administrators | two or more OS users | Two `--admin` users turn dual control on (`admin_quorum 2`). |
| Backup bucket | an S3 bucket nothing else writes | Without one, `key_durability` is `local`: a key made just before the disk dies is lost. |
| Audit anchor | an S3 Object Lock bucket, or an append-only directory | Without one, a rollback of the whole store is caught only by this host's own high-water mark. |
| Callers' addresses | each caller's address or prefix | The unit accepts no other address. |
| Listener | `[::]:8443` by default | **IPv6 only.** Callers that reach the service over IPv4 need `--listen 0.0.0.0:8443` as well. |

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

Once a year, have three holders run `escrow-check` with their shares. It
writes nothing and recovers nothing; a share that was changed or mistyped is
named ("its checksum does not match").

When a holder leaves, or a share no longer reads, split the key again from
three good shares (the key exists only in memory while this runs):

```sh
rasterizeddb_kms escrow-split --escrow-share a/share-1 --escrow-share b/share-3 --escrow-share c/share-5 \
  --shares 5 --threshold 3 --out-dir new-shares/
```

The earlier shares still open the key: collect and destroy them.

### A TPM through tpm2-pkcs11

The TPM offers no AES-GCM, so a key on it needs `;mechanism=cbc` in its URI
(the service wraps with AES-CBC over the key and a SHA-256 check of it, and
refuses a wrap that was changed). Without it the service says so at start:
"token … does not offer mechanism=gcm; it offers cbc".

Each service user has its own token store, made once before the first start.
Install with `--no-start` first (it creates the users), then:

```sh
M=/usr/lib/x86_64-linux-gnu/pkcs11/libtpm2_pkcs11.so
# the root key, the store's user
sudo -u rdb-kms-store env TPM2_PKCS11_STORE=/var/lib/rdb-kms-store/tpm2 sh -c '
  mkdir -m 700 $TPM2_PKCS11_STORE && tpm2_ptool init --path $TPM2_PKCS11_STORE &&
  tpm2_ptool addtoken --path $TPM2_PKCS11_STORE --pid 1 --label rdb-kms-root --sopin "<so pin>" --userpin "<pin>" &&
  tpm2_ptool addkey --path $TPM2_PKCS11_STORE --algorithm aes256 --label rdb-kms-root --key-label root-kek --userpin "<pin>"'
# the master key, the service's user: the same with rdb-kms,
# /var/lib/rdb-kms/tpm2, rdb-kms-master and master-kek
systemctl start rdb-kms-store rdb-kms
```

The URIs to give the installer:

```
--root-key   'pkcs11:module=$M;token=rdb-kms-root;key=root-kek;mechanism=cbc;pin-source=/etc/rdb-kms-store/root/root.pin' --root-file ./root.pin --tpm
--master-key 'pkcs11:module=$M;token=rdb-kms-master;key=master-kek;mechanism=cbc;pin-source=/etc/rdb-kms/master/master.pin' --master-file ./master.pin
```

The installer sets `TPM2_PKCS11_STORE` for both units and opens
`/dev/tpmrm0` to them. Keys made with `--backend hsm` need AES-GCM on the
token, so they are not available on a TPM.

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
  --anchor s3://<anchor-bucket>/kms \
  --kernel-hardening
```

Running it again with `--force-config` and changed options (another
`--listen`, another `--server-name`) rewrites the configuration and restarts
both services; keys and data are untouched. With `--kernel-hardening`, run
`update-grub` and reboot once: the services come back by themselves.

Then check:

```sh
systemctl status rdb-kms-store rdb-kms
rasterizeddb_kms admin status          # serving, healthy, posture, escrow, quorum
curl -s http://127.0.0.1:9464/health   # ok
curl -s http://127.0.0.1:9464/metrics | grep -E '^rdb_kms_(serving|audit_broken) '
```

`status` must show `"serving": true`, `"healthy": true`, the escrow's
fingerprint, `"key_durability": "backup"` and `"memory_locked": true` in the
posture (after the reboot also `"lockdown": "confidentiality"` and
`"init_on_free": true`). If the service refuses to start, `journalctl -u
rdb-kms` says which requirement the host does not meet. A unit that gave up
after repeated failed starts needs `systemctl reset-failed rdb-kms
rdb-kms-store` before it starts again (the installer does it).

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

With a quorum of 2, `cert issue`, `grant` and the other sensitive commands
answer a pending id instead; a second administrator runs
`rasterizeddb_kms admin approve <id>` (the one who asked cannot approve their
own request). For a certificate or a token, the result is in the approver's
answer (its `certificate` or `token` field), not in the requester's `--out`
file:

```sh
rasterizeddb_kms admin approve <id> | jq -r .certificate > cp-store.pem
```

The caller gets `cp-store.pem` and `ca.pem`, and uses

```
kms+https://kms.example.com:8443/v1?key=cp-vaults&cert=/path/cp-store.pem&cert-key=/path/cp-store.key&ca=/path/ca.pem
```

The host in the URI must be one of the service's `--server-name`s. With a
standby node, name both hosts: `kms+https://kms-a:8443,kms-b:8443/v1?…`.

A grant's `--context` limits what the key may be used for: a vault uses the
context `rasterizeddb-vault`, a database `rasterizeddb:<database>`. Grant
the narrowest that works.

## 4. What to watch

Scrape `http://127.0.0.1:9464/metrics` and alert on:

| Alert when | Meaning | What to do |
|---|---|---|
| `rdb_kms_up` absent, or `rdb_kms_serving == 0` on the active node for 1 minute | The service is down or lost its lease | `systemctl status rdb-kms rdb-kms-store`, `journalctl -u rdb-kms` |
| `rdb_kms_audit_broken == 1` | The audit cannot be written; every request gets 503 | The store: disk full, the store down |
| `increase(rdb_kms_backup_barrier_failures_total[1h]) > 0` | A new key or version was undone, or a change is not in the backup yet: S3 was unreachable | Fix the backup, repeat the operation, `admin backup` |
| `rdb_kms_credential_expiry_seconds < 14 * 86400` | A certificate or token ends in two weeks | `admin expiring`, then section 5 |
| `rdb_kms_ca_expiry_seconds < 365 * 86400` | The CA ends within a year | Section 7 |
| `increase(rdb_kms_lease_lapses_total[1h]) > 0` | The node stopped answering for a while | The store was unreachable for longer than `lease_secs` |
| `increase(rdb_kms_sweep_failures_total[1d]) > 0` | A scheduled rotation, destruction or purge failed | `admin audit --last 50`, look for `rotate` / `destroy` / `vault.purge` with outcome `error` |
| `rdb_kms_last_sweep_age_seconds > 7200` | The hourly sweep is not running | The node is not serving, or hung |
| `rate(rdb_kms_tls_handshakes_failed_total[5m])` above its usual level | Callers without a valid certificate, or an expired one | The log names the peers at debug level |
| `rate(rdb_kms_rate_limited_total[5m]) > 0` | A caller is over `rate_per_sec` (100 a second per identity) and gets 429 | A caller in a loop, or the limit is too low for it |
| `rdb_kms_pending_requests > 0` for a day | An approval nobody gave | `admin pending` |

`http://127.0.0.1:9464/health` answers 200 `ok` on a node that serves and
writes its audit, 503 otherwise: point a local probe at it. The TLS
listener's `/health` says the same, but with `require_client_cert yes` it
asks the probe for a client certificate first.

systemd watches the service too: it must report in every minute
(`WatchdogSec=60`), and a hung one is killed and restarted. When the store
is restarted, the service restarts with it.

The log (`journalctl -u rdb-kms`) has one line per request (`request_id`,
`identity`, `key`, `op`, `status`, `duration_ms`) and never a secret. The
audit has the same and is the record that counts:

```sh
rasterizeddb_kms admin audit --last 50              # the newest rows
rasterizeddb_kms admin audit --key cp-vaults --last 20
rasterizeddb_kms admin audit --after-seq 120000     # 2000 rows a call; page with the last seq
rasterizeddb_kms admin audit-verify                 # weekly
```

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

Replace the caller's certificate and key files in place (write the new ones
beside them and `mv` each over the old): the client reads them on each call,
so nothing needs restarting. If the new files have other names, point the
caller's URI at them: for a vault `VAULT <v> ROTATE KEY TO '<the URI with the
new files>'`, for a customer-controlled database `ALTER DATABASE <db>
ENCRYPTION KEY '<uri>'`.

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
  then write the URI into `root_key` in `/etc/rdb-kms/kms.conf`. Its answer
  says whether the rewrapped vault is in the backup; if not, `admin backup`.
- The master key's provider (the same key, wrapped elsewhere):
  `admin master-rotate '<uri>'`, then write the URI into `master_key`.
- The master key itself: `admin master-rekey`. A new key, everything sealed
  again into a new vault. Callers notice nothing. The earlier vault's
  secrets are deleted at once and purged by the hourly sweep when the
  vault's retention (`destroy_min_days`, 7) is over; until then `admin
  status` lists it under `retired_vaults`. Do it yearly, and at once if the
  key or a copy of the store may have leaked; in that case also rotate every
  key afterwards.

After any of these: `admin status` (the generation, the vault) and
`admin audit-verify`.

## 7. Replacing the CA

The CA lasts ten years. To replace it earlier (or at year nine):

1. `admin ca prepare`. Nothing changes for callers yet.
2. `admin ca > ca.pem` now prints both CAs. Put that file in place of every
   caller's `ca=` file. **Every** caller, before the next step: one that
   still trusts only the old CA cannot reach the service after it (its TLS
   handshake fails on the service's new certificate).
3. `admin ca activate`. The service's own certificate comes from the new CA
   at once. Callers' existing certificates keep working.
4. Issue each caller a new certificate (section 5) and swap its files.
5. `admin ca retire`. It refuses while a certificate of the old CA is still
   valid and names them; `--force` revokes those.

## 8. Backup and restore

The store backs itself up to S3: a snapshot every 6 hours, its log every
minute, 60 snapshots kept. With `key_durability backup` the service also
takes **a snapshot** before a new key or version is used, and after a master
rekey, a CA preparation, a root rotation and a recovery. A snapshot, not the
log alone: a vault keeps each secret's data key in a file beside its table,
and that file is in snapshots only. `admin backup` takes one on demand.

What a restore brings back: everything up to the last snapshot or log flush.
What it loses: audit rows of the last minute (the log's flush interval).

To restore the store (the same host after a disk loss, or a new one
installed with the same options and `--no-start`):

```sh
systemctl stop rdb-kms rdb-kms-store
# an empty /var/lib/rdb-kms-store/data; then, as the store's user, with its settings:
sudo -u rdb-kms-store bash -c 'set -a; . /etc/rdb-kms-store/kms-store.env; set +a; cd /;
  /usr/local/lib/rasterizeddb-cloud/kms-store.sh --restore-to /var/lib/rdb-kms-store/data'
```

(With a tpm2-pkcs11 root key, add `export TPM2_PKCS11_STORE=/var/lib/rdb-kms-store/tpm2;`
before the script.) It prints the snapshot it used and how much log it
replayed.

A restored store is a new database to the backup, and refuses to write into
the prefix it came from ("already holds backups for instance …"). Give it a
new one, then start:

```sh
sed -i 's/^S3_PREFIX=.*/S3_PREFIX=kms-2027-01/' /etc/rdb-kms-store/kms-store.env   # or install.sh … --s3-prefix
systemctl reset-failed rdb-kms-store rdb-kms
systemctl start rdb-kms-store rdb-kms
```

Keep the old prefix until the new one has its own snapshots.

- **On the same host**, the service then refuses: "the store is behind this
  host's high-water mark" (the last minute of audit rows is gone). Having
  understood why the store went back, accept it once, as root:

  ```sh
  touch /var/lib/rdb-kms/accept-store-rollback && systemctl start rdb-kms
  ```

  The start removes the file and records "a store rollback was ACCEPTED" in
  the audit.
- **With the root or master key gone** (the machine's TPM, a deleted OKMS
  key): recover from the escrow, section 9.

After the restore:

```sh
rasterizeddb_kms admin status
rasterizeddb_kms admin audit-verify
rasterizeddb_kms admin backup
```

`audit-verify` reports two things. `chain` and `signatures` are the
service's own (every row hashed to the one before and signed with the master
key): they must say `verified`. `ledger` is the store's second, independent
chain; after a restore it lists the rows written between the last snapshot
and the restore as "not in the chain", and the anchors past the restored
chain. That is expected, the answer's `note` says so, and it does not go
away by itself: it is the trace of the restore. Record the restore in the
store's ledger once (`ACKNOWLEDGE LEDGER ROLLBACK '<reason>'`, as the
store's role).

Restore somewhere at least twice a year. A backup that was never restored
is a hope.

## 9. Disaster recovery from the escrow

When the root key or the master key cannot be opened any more (the service
says "the master key does not unwrap"), and the store's data or its backup
survives:

1. Install on the new host with the **new** root and master keys and
   `--no-start`. Restore the store's data (section 8). Start only the store:
   `systemctl start rdb-kms-store`.
2. Three share holders bring their shares (on removable media, read on this
   host, removed after). The files must be readable by `rdb-kms`:

   ```sh
   sudo -u rdb-kms rasterizeddb_kms recover --config /etc/rdb-kms/kms.conf \
     --escrow-share /media/a/share-1 --escrow-share /media/b/share-3 --escrow-share /media/c/share-4
   ```

   (With a tpm2-pkcs11 master key: `sudo -u rdb-kms env
   TPM2_PKCS11_STORE=/var/lib/rdb-kms/tpm2 rasterizeddb_kms recover …`.)
   It prints how many key versions it restored, the new vault's name, and
   whether the recovered store is in the backup.
3. `systemctl start rdb-kms`, then `admin status`, `admin audit-verify` and
   `admin backup`. The audit has a `recover` row. Callers need nothing new:
   their certificates, grants and ciphertexts are as before.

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

A machine-bound master key (a TPM) cannot be shared by two hosts: a standby
needs a provider both can open (an HSM, `okms+https://`).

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
4. In the service's audit: `admin audit --key cp-vaults --last 20` shows the
   wraps (and, after the restart, the unwraps) by `cp-store`.

To go back: `VAULT <v> ROTATE KEY TO '<the okms+https URI>'`. Keep the OVH
key and its client certificate until the vaults have run on the key service
for as long as your backups reach back: a backup taken before the move still
needs the OVH key to open.

The store's unit must be allowed to reach the key service: add its address
to the unit's `IPAddressAllow` (today it lists OVH's only), and the store's
address to the key service's `--allow`.

What depends on the key service afterwards, as the rehearsal showed:

- Reading a vault secret (`VAULT … GET SECRET`) asks the service every time:
  while it is down, those reads fail with "the key service is unavailable"
  and work again by themselves when it is back.
- An encrypted column asks once per key after a start and keeps the key in
  memory: reads continue through an outage; a database restarted during one
  cannot read the column until the service answers.
- Neither closes the database.

## 12. Upgrading

Stop `rdb-kms`, replace `/usr/local/bin/rasterizeddb_kms` (and the store's
binary if it changed, with `rdb-kms-store` stopped too), start the store,
then the service. `admin status`, `admin audit-verify`. With a standby:
upgrade the standby first, then the active node.

A newer service reads everything an older one wrote. An older one does not
read a store after a `master-rekey` or a CA rollover: do not downgrade past
those.

## 13. What the drills measured

On a 4-core virtual machine, the store on a local disk, S3 on the same
network:

| | |
|---|---|
| Start of the service (TPM keys, 33,000 audit rows) | 0.3 s |
| Start after a reboot, both units | 1.3 s |
| `audit-verify` of 33,000 rows | 0.6 s |
| A wrap or unwrap, in the service | 5 to 8 ms |
| Sustained requests of one identity | 100 a second (the rate limit; the rest get 429) |
| A new key or version with `key_durability backup`, or `admin backup` | 0.7 to 2.4 s at 33,000 audit rows (the snapshot copies the whole store, so it grows with the audit) |
| A hung service, until systemd restarts it | 60 s |
| The store killed, until both serve again | 4 s |
