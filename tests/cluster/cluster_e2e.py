#!/usr/bin/env python3
"""A real cluster on scratch ports: three shards (`--role shard`) and one
gateway, driven through the gateway with psql and checked against what was
written (sharding-plan.md, the cluster test bar).

  cluster_e2e.py <rasterizeddb_core binary> <rasterizeddb_gateway binary> <workdir> [<rdb-shard binary>]

With rdb-shard, a fourth shard joins at the end: half of shard 1's range
moves onto it online (`rdb-shard split --online`) while a writer runs.
Build that rdb-shard with `--features fault_points`: the failed_moves phase
makes moves fail on purpose (RDB_SHARD_FAIL). The core for the shards needs
`--features sharding_raft,sharding_2pc`, as the release builds it.

Each check prints PASS or FAIL with what it saw; the exit code is the
number of failures. Every process is killed at the end, and the workdir is
left for the logs (`shard<N>.log`, `gateway.log`).
"""
import base64, hashlib, hmac, os, signal, socket, ssl, struct, subprocess, sys, time

CORE, GATEWAY, WORK = sys.argv[1], sys.argv[2], sys.argv[3]
RDB_SHARD = sys.argv[4] if len(sys.argv) > 4 else None
BASE = int(os.environ.get("CLUSTER_BASE_PORT", "57100"))
SHARDS = [0, 1, 2]
ALL = SHARDS + [3]                             # 3 joins by a split
PG = {n: BASE + n for n in ALL}                # each shard's own pgwire
RDB = {n: BASE + 10 + n for n in ALL}          # native (rdb-shard's way in)
RSHARD = {n: BASE + 20 + n for n in ALL}       # rshard (the gateway's links)
GW = BASE + 30                                 # the gateway's pgwire
GW2 = BASE + 31                                # a second gateway, two_phase off
FE_PG, FE_MY, FE_RDB, FE_MS = BASE + 40, BASE + 41, BASE + 42, BASE + 43  # the front-end node (B4.7)
CLUSTER = "0123456789abcdef0123456789abcdef"
BLOCKS = 1 << 48
ENV = dict(os.environ, PGPASSWORD="pw", PGSSLMODE="prefer")
# The gateway's rebalance logs in to the shards with this (rebalance_password_env).
os.environ["RDB_E2E_PASSWORD"] = "pw"
# Every link compressed (gateway to shards, shard to shard), with a low
# threshold so nearly every frame is.
COMPRESS = os.environ.get("CLUSTER_COMPRESSION") == "1"
# The enterprise gateway in place of the GPL one, with per-client statistics
# (and their history in an embedded RasterizedDB).
ENTERPRISE = os.environ.get("CLUSTER_ENTERPRISE")
# The enterprise server (rasterizeddb_core_enterprise) for the shards: needed
# for a customer the configuration API provisions to log in (the shard keeps
# the roles it hosts, pinned_roles_file).
ENTERPRISE_CORE = os.environ.get("CLUSTER_ENTERPRISE_CORE")
# The shards in strict tenant mode (with CLUSTER_ENTERPRISE_CORE), holding
# the operator's superuser in a tenant's database to a deny-list as a hosted
# shard does: what the tenant paths of the configuration API need
# (tenant_roles).
TENANTS = os.environ.get("CLUSTER_TENANTS") == "1"
procs = {}
failures = 0


def sh(cmd):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"{cmd}: {r.stderr}")


def certs():
    d = f"{WORK}/tls"
    os.makedirs(d, exist_ok=True)
    sh(f"openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=rdb-test-ca -keyout {d}/ca.key -out {d}/ca.pem")
    for name in [f"shard{n}" for n in ALL] + ["gateway"]:
        ext = f"{d}/{name}.ext"
        with open(ext, "w") as f:
            f.write("subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\n"
                    "keyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n")
        sh(f"openssl req -newkey rsa:2048 -nodes -subj /CN={name} -keyout {d}/{name}.key -out {d}/{name}.csr")
        sh(f"openssl x509 -req -in {d}/{name}.csr -CA {d}/ca.pem -CAkey {d}/ca.key -CAcreateserial "
           f"-days 2 -extfile {ext} -out {d}/{name}.pem")
    return d


def write_map():
    lines = ["rasterizeddb shard map", "format 1", f"cluster {CLUSTER}", "epoch 1", "route_v 1"]
    lines += [f"shard {n} 127.0.0.1:{RSHARD[n]}" for n in SHARDS]
    lines += [f"range {hex(BLOCKS * n // len(SHARDS))} {n}" for n in SHARDS]
    path = f"{WORK}/cluster.map"
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


S3_PORT = BASE + 51                            # the fake S3 the backup checks archive to
S3_SHARDS = False                              # shards started from now on archive there
S3_GEN = 1                                     # a restored cluster archives to a new generation
LOCATION = {}                                  # a shard's directory, when not s<n>


def s3_args(n, gen=None):
    if not S3_SHARDS:
        return []
    return ["--s3-bucket", "rdb", "--s3-endpoint", f"http://127.0.0.1:{S3_PORT}", "--s3-path-style", "--s3-region", "us-east-1",
            "--s3-prefix", f"cluster/shard{n}/g{gen or S3_GEN}", "--s3-access-key", "e2e", "--s3-secret-key", "e2e",
            "--s3-wal-flush-secs", "3600", "--s3-snapshot-interval-secs", "86400"]


def start_fake_s3():
    """A minimal S3 on a thread of this process, as core's fake_s3.rs: path
    style, whole-object PUT/GET (ranges), ListObjectsV2, batch delete and
    multipart. Signatures are not checked."""
    import threading, http.server, urllib.parse, re
    objects, uploads, lock = {}, {}, threading.Lock()
    esc = lambda t: t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    unesc = lambda t: t.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")

    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def reply(self, code, body=b"", headers=()):
            body = body.encode() if isinstance(body, str) else body
            self.send_response(code)
            for k, v in headers:
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def handle_any(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n) if n else b""
            path, _, q = self.path.partition("?")
            query = dict(urllib.parse.parse_qsl(q, keep_blank_values=True))
            path = urllib.parse.unquote(path.lstrip("/"))
            bucket, _, key = path.partition("/")
            full, m = f"{bucket}/{key}", self.command
            with lock:
                if m == "GET" and not key and "uploads" in query:
                    xml = "".join(f"<Upload><Key>{esc(o.split('/', 1)[1])}</Key><UploadId>{i}</UploadId></Upload>"
                                  for i, (o, _) in uploads.items() if o.startswith(bucket + "/"))
                    return self.reply(200, f"<ListMultipartUploadsResult>{xml}</ListMultipartUploadsResult>")
                if m == "GET" and not key:
                    prefix, after = query.get("prefix", ""), query.get("continuation-token")
                    names = sorted(k[len(bucket) + 1:] for k in objects if k.startswith(f"{bucket}/{prefix}"))
                    if after:
                        names = [x for x in names if x > after]
                    page, more = names[:1000], len(names) > 1000
                    xml = "".join(f"<Contents><Key>{esc(x)}</Key><Size>{len(objects[bucket + '/' + x])}</Size></Contents>" for x in page)
                    xml += f"<IsTruncated>{'true' if more else 'false'}</IsTruncated>"
                    if more:
                        xml += f"<NextContinuationToken>{esc(page[-1])}</NextContinuationToken>"
                    return self.reply(200, f"<ListBucketResult>{xml}</ListBucketResult>")
                if m == "POST" and not key and "delete" in query:
                    for k in re.findall(r"<Key>(.*?)</Key>", body.decode()):
                        objects.pop(f"{bucket}/{unesc(k)}", None)
                    return self.reply(200, "<DeleteResult></DeleteResult>")
                if m == "POST" and "uploads" in query:
                    uid = f"upload{len(uploads) + 1}-{time.time_ns()}"
                    uploads[uid] = (full, {})
                    return self.reply(200, f"<InitiateMultipartUploadResult><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>")
                if m == "PUT" and "uploadId" in query:
                    up = uploads.get(query["uploadId"])
                    if up is None:
                        return self.reply(404, "<Error><Code>NoSuchUpload</Code></Error>")
                    num = int(query.get("partNumber", "0"))
                    up[1][num] = body
                    return self.reply(200, b"", [("ETag", f'"part{num}"')])
                if m == "POST" and "uploadId" in query:
                    up = uploads.pop(query["uploadId"], None)
                    if up is None:
                        return self.reply(404, "<Error><Code>NoSuchUpload</Code></Error>")
                    objects[up[0]] = b"".join(up[1][int(x)] for x in re.findall(r"<PartNumber>(\d+)</PartNumber>", body.decode()))
                    return self.reply(200, "<CompleteMultipartUploadResult></CompleteMultipartUploadResult>")
                if m == "DELETE" and "uploadId" in query:
                    return self.reply(204 if uploads.pop(query["uploadId"], None) else 404)
                if m == "PUT":
                    objects[full] = body
                    return self.reply(200, b"", [("ETag", '"fake"')])
                if m in ("GET", "HEAD"):
                    if full not in objects:
                        return self.reply(404, f"<Error><Code>NoSuchKey</Code><Key>{esc(key)}</Key></Error>")
                    data, rng = objects[full], self.headers.get("Range")
                    if rng and rng.startswith("bytes="):
                        a, _, b = rng[6:].partition("-")
                        start = int(a or 0)
                        if start >= len(data):
                            return self.reply(416)
                        end = min(int(b) + 1, len(data)) if b else len(data)
                        return self.reply(206, data[start:end])
                    return self.reply(200, data)
                if m == "DELETE":
                    objects.pop(full, None)
                    return self.reply(204)
            return self.reply(400, f"<Error><Code>Unsupported</Code><Message>{m} {self.path}</Message></Error>")

        do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = handle_any

    server = http.server.ThreadingHTTPServer(("127.0.0.1", S3_PORT), H)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return objects


def start_shard(n, tls, cmap, extra=()):
    log = open(f"{WORK}/shard{n}.log", "ab")
    enterprise = []
    if ENTERPRISE_CORE:
        conf = f"{WORK}/enterprise{n}.conf"
        with open(conf, "w") as f:
            f.write(f"pinned_roles_file {WORK}/shard{n}.hosted_roles\n")
            if TENANTS:
                f.write(f"tenant_mode strict\noperator_database postgres\ntenants_file {WORK}/shard{n}.tenants\nfeature roles on\n"
                        + "".join(f"deny_statement {verb} {noun} * SUPERUSER\n" for verb in ("CREATE", "ALTER") for noun in ("ROLE", "USER")))
        enterprise = ["--enterprise-config", conf]
    procs[f"shard{n}"] = subprocess.Popen(
        [ENTERPRISE_CORE or CORE, *enterprise, "--location", LOCATION.get(n, f"{WORK}/s{n}"), "--protocol", "all", "--pg-port", str(PG[n]), "--pg-password", "pw", "--pg-tls", "prefer",
         "--rdb-port", str(RDB[n]), "--role", "shard", "--cluster-map", cmap, "--shard-id", str(n),
         "--cluster-id", CLUSTER, "--shard-listen", f"127.0.0.1:{RSHARD[n]}",
         "--shard-cert", f"{tls}/shard{n}.pem", "--shard-key", f"{tls}/shard{n}.key",
         "--gateway-ca", f"{tls}/ca.pem", "--peer-ca", f"{tls}/ca.pem", "--log-level", "info"]
        + (["--shard-peer-compression", "zstd:3"] if COMPRESS else []) + s3_args(n) + list(extra),
        stdout=log, stderr=log)


API = BASE + 50                                # the gateway's configuration API
API_M = BASE + 51                              # a second enterprise gateway's (database_limits)
GW_M = BASE + 33                               # and its pgwire
# rdb-cloud (rasterizeddb_cloud), for its route sync: the database_limits
# phase copies a database's limits to a second gateway with it.
RDB_CLOUD = os.environ.get("CLUSTER_RDB_CLOUD")
API_TOKEN = "e2e-" + base64.b16encode(os.urandom(16)).decode().lower()


def start_gateway(tls, cmap):
    with open(f"{WORK}/api.token", "w") as f:
        f.write(API_TOKEN + "\n")
    os.chmod(f"{WORK}/api.token", 0o600)
    conf = f"{WORK}/gateway.conf"
    with open(conf, "w") as f:
        f.write(f"""listen = 127.0.0.1:{GW}
workers = 2
map = {cmap}
home_shard = 0
shard_trust = ca:{tls}/ca.pem
shard_cert = {tls}/gateway.pem
shard_key = {tls}/gateway.key
auth = scram
unrouted = fan_out
two_phase = on
retries = 10
session_pool = 8
api_listen = 127.0.0.1:{API}
api_token_file = {WORK}/api.token
config_dir = {WORK}/gateway_config
""" + (f"""rebalance_tool = {RDB_SHARD}
rebalance_roles = rasterized
rebalance_user = rasterized
rebalance_password_env = RDB_E2E_PASSWORD
rebalance_native = {", ".join(f"{n}=127.0.0.1:{RDB[n]}" for n in ALL)}
rebalance_extra = --database postgres
""" if RDB_SHARD else "") + ("user_routing = prefer\n" if ENTERPRISE else "") + ("shard_compression = zstd:3\nshard_compression_min_bytes = 64\n" if COMPRESS else ""))
    log = open(f"{WORK}/gateway.log", "ab")
    if ENTERPRISE:
        cmd = [ENTERPRISE, "--config", conf, "--client-stats-roles", "rasterized", "--client-stats-dir", f"{WORK}/stats",
               "--client-stats-flush-secs", "2"]
    else:
        cmd = [GATEWAY, "--config", conf]
    procs["gateway"] = subprocess.Popen(cmd, stdout=log, stderr=log)


def start_gateway_plain(tls, cmap):
    """A second gateway on the same shards, without two-phase commit."""
    conf = f"{WORK}/gateway2.conf"
    with open(conf, "w") as f:
        f.write(f"""listen = 127.0.0.1:{GW2}
workers = 1
map = {cmap}
home_shard = 0
gateway_name = plain_gateway
shard_trust = ca:{tls}/ca.pem
shard_cert = {tls}/gateway.pem
shard_key = {tls}/gateway.key
auth = scram
unrouted = fan_out
broadcast_max_bytes = 1
""")
    log = open(f"{WORK}/gateway2.log", "ab")
    procs["gateway2"] = subprocess.Popen([GATEWAY, "--config", conf], stdout=log, stderr=log)


def failed_blocks(tls, cmap):
    """A statement the gateway itself refuses inside a block fails the block
    on its shards too; a prepared COMMIT ends it on every shard. Runs alone
    (CLUSTER_ONLY=failed_blocks) or in the whole test."""
    if "gateway2" not in procs:
        start_gateway_plain(tls, cmap)
        up(GW2, "the plain gateway")
    keys = list(range(7000, 7012))                 # enough to reach every shard
    insert = lambda k: f"INSERT INTO orders (id, store, v) VALUES ({k}, 1, 1);\n"
    kept = lambda: psql(GW, "SELECT count(*) FROM orders WHERE id BETWEEN 7000 AND 7011 AND v > 0")[1]
    clean = lambda: [psql(GW, f"DELETE FROM orders WHERE id = {k}") for k in keys]
    refused = "LISTEN 1x;\n"                       # no shard ever sees it

    def run(port, script):
        out, _ = psql_script_bg(port, script, "failed_block").communicate(timeout=120)
        return out

    clean()
    for port, name, ks in ((GW, "two-phase", keys), (GW2, "one shard", keys[:1])):
        writes = "".join(insert(k) for k in ks)
        for how, end in (("", ";\n"), (", prepared", " \\bind \\g\n")):
            for word in ("COMMIT", "ROLLBACK"):
                out = run(port, "BEGIN;\n" + writes + refused + word + end)
                check(f"{name}: {word}{how} after the gateway's refusal rolls back",
                      out.rstrip().endswith("ROLLBACK") and kept() == "0", f"kept {kept()}: {out}")
                clean()
        out = run(port, "BEGIN;\n" + writes + refused + insert(keys[-1]) + "SELECT count(*) FROM orders;\nCOMMIT;\n")
        check(f"{name}: nothing runs after the refusal, on any shard", out.count("aborted") == 2 and kept() == "0", f"kept {kept()}: {out}")
        clean()
        out = run(port, "BEGIN;\n" + refused + insert(keys[0]) + "COMMIT;\n")
        check(f"{name}: refused before any shard was reached", out.count("aborted") == 1 and kept() == "0", f"kept {kept()}: {out}")
        clean()
        out = run(port, "BEGIN;\n" + refused + "ROLLBACK;\n" + insert(keys[0]))
        check(f"{name}: the session goes on after ROLLBACK", kept() == "1", f"kept {kept()}: {out}")
        clean()
        out = run(port, "BEGIN;\n" + writes + "COMMIT \\bind \\g\n")
        check(f"{name}: a prepared COMMIT commits every shard", out.rstrip().endswith("COMMIT") and kept() == str(len(ks)), f"kept {kept()}: {out}")
        clean()
    out = run(GW2, "BEGIN;\n" + insert(keys[0]) + "SAVEPOINT s;\n" + refused + "ROLLBACK TO SAVEPOINT s;\n" + f"UPDATE orders SET v = 5 WHERE id = {keys[0]};\nCOMMIT;\n")
    check("one shard: ROLLBACK TO SAVEPOINT takes the block up again",
          psql(GW, f"SELECT v FROM orders WHERE id = {keys[0]}") == (0, "5"), out)
    clean()


def without_two_phase(tls, cmap):
    start_gateway_plain(tls, cmap)
    up(GW2, "the plain gateway")
    code, out = psql_script(GW2, "SET rdb.unrouted_writes = each_shard;\n"
                                 "UPDATE orders SET v = v + 0 WHERE store = $1 \\bind 4 \\g\n")
    check("without two_phase: a prepared keyless write, shard by shard", code == 0 and out.splitlines()[-1] == "UPDATE 60", out)
    code, out = psql(GW2, "SET rdb.unrouted_writes = each_shard; UPDATE orders SET v = v WHERE id > 297 RETURNING id")
    check("  ...its RETURNING rows from every shard", code == 0 and sorted(out.splitlines()[1:6]) == ["1001", "1002", "298", "299", "300"], out)
    code, out = psql(GW2, "BEGIN; SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = 'store3'; ROLLBACK")
    check("  ...a gathered join in a block", code == 0 and "60" in out.split(), out)
    # A block that wrote on some shard: the join runs on the home shard (its
    # other table is there), the block's own row counted.
    code, out = psql(GW2, "BEGIN; INSERT INTO orders (id, store, v) VALUES (6002, 3, 1); "
                          "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = 'store3'; ROLLBACK")
    check("  ...after a write in the block, its own row counted", code == 0 and "61" in out.split(), out)
    # A table that lives on the home shard, read in a block that wrote
    # elsewhere: read there, not as the empty copy on the block's shard.
    want = psql(GW2, "SELECT count(*) FROM stores")[1]
    found = None
    for k in range(6003, 6010):
        code, out = psql(GW2, f"BEGIN; INSERT INTO orders (id, store, v) VALUES ({k}, 1, 1); SELECT count(*) FROM stores; ROLLBACK")
        found = (code, out)
        if code != 0 or want not in out.split():
            break
    check("  ...a home table read in a block that wrote on any shard", found[0] == 0 and want in found[1].split(), f"{found} want {want}")
    code, out = psql(GW2, "BEGIN; INSERT INTO orders (id, store, v) VALUES (6010, 1, 1); INSERT INTO orders (id, store, v) VALUES (6011, 1, 1); "
                          "INSERT INTO orders (id, store, v) VALUES (6012, 1, 1); INSERT INTO orders (id, store, v) VALUES (6013, 1, 1); ROLLBACK")
    check("  ...a second shard's write in the block is refused by name", code != 0 and "two_phase" in out, out)
    with open(f"{WORK}/plain.tsv", "w") as f:
        f.write("".join(f"{k}\t1\t1\n" for k in range(9500, 9520)))
    code, out = psql_script(GW2, f"\\copy orders (id, store, v) FROM '{WORK}/plain.tsv'\n")
    check("  ...a COPY across shards is refused without the opt-in", code != 0 and "split_bulk_writes" in out, out)
    code, out = psql_script(GW2, f"SET rdb.split_bulk_writes = on;\n\\copy orders (id, store, v) FROM '{WORK}/plain.tsv'\n")
    check("  ...and split with SET rdb.split_bulk_writes = on", code == 0 and out.splitlines()[-1] == "COPY 20", out)
    psql(GW, "DELETE FROM orders WHERE id >= 9500")


def psql(port, sql, timeout=60):
    """`sql` in one session, each `;`-separated statement its own query:
    the gateway forwards a multi-statement query whole, to one shard."""
    args = []
    for stmt in [x.strip() for x in sql.split(";") if x.strip()]:
        args += ["-c", stmt]
    try:
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "rasterized", "-d", "postgres",
                            "-At", "-v", "ON_ERROR_STOP=1"] + args, env=ENV, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 124, f"no answer in {timeout}s: {sql}"
    return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())


def psql_script(port, script, timeout=60):
    """`script` run by psql -f in one session: for meta-commands (\\bind,
    \\parse, \\bind_named), which send the extended protocol."""
    path = f"{WORK}/script.sql"
    with open(path, "w") as f:
        f.write(script)
    r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "rasterized", "-d", "postgres",
                        "-At", "-v", "ON_ERROR_STOP=1", "-f", path], env=ENV, capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())


def psql_script_bg(port, script, name):
    """`script` started by psql -f in the background; `.communicate()` it."""
    path = f"{WORK}/{name}.sql"
    with open(path, "w") as f:
        f.write(script)
    return subprocess.Popen(["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "rasterized", "-d", "postgres",
                             "-At", "-f", path], env=ENV, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def up(port, what, secs=90):
    end = time.time() + secs
    last = ""
    while time.time() < end:
        code, out = psql(port, "SELECT 1", timeout=10)
        if code == 0 and out == "1":
            return
        last = out
        time.sleep(0.5)
    sys.exit(f"{what} did not come up ({last}); see {WORK}")


class PgClient:
    """A PostgreSQL client of just one feature psql lacks: the extended
    protocol with binary results, as Npgsql and sqlx ask for them."""

    def __init__(self, port, user, password, database):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=30)
        body = struct.pack("!I", 196608) + b"user\0" + user.encode() + b"\0database\0" + database.encode() + b"\0\0"
        self.sock.sendall(struct.pack("!I", len(body) + 4) + body)
        nonce = base64.b64encode(os.urandom(18)).decode()
        first_bare = f"n=,r={nonce}"
        salted = None
        while True:
            t, b = self.read()
            if t == b"R":
                kind = struct.unpack("!I", b[:4])[0]
                if kind == 10:      # SASL: SCRAM-SHA-256
                    init = ("n,," + first_bare).encode()
                    msg = b"SCRAM-SHA-256\0" + struct.pack("!I", len(init)) + init
                    self.send(b"p", msg)
                elif kind == 11:    # SASL continue
                    server_first = b[4:].decode()
                    f = dict(x.split("=", 1) for x in server_first.split(","))
                    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), base64.b64decode(f["s"]), int(f["i"]))
                    client_key = hmac.new(salted, b"Client Key", "sha256").digest()
                    without_proof = f"c=biws,r={f['r']}"
                    auth = f"{first_bare},{server_first},{without_proof}".encode()
                    sig = hmac.new(hashlib.sha256(client_key).digest(), auth, "sha256").digest()
                    proof = bytes(a ^ b for a, b in zip(client_key, sig))
                    self.send(b"p", f"{without_proof},p={base64.b64encode(proof).decode()}".encode())
                elif kind in (0, 12):
                    continue
                else:
                    raise RuntimeError(f"auth kind {kind}")
            elif t == b"E":
                raise RuntimeError(self.error(b))
            elif t == b"Z":
                return

    def send(self, t, body):
        self.sock.sendall(t + struct.pack("!I", len(body) + 4) + body)

    def read(self):
        h = b""
        while len(h) < 5:
            c = self.sock.recv(5 - len(h))
            if not c:
                raise RuntimeError("the connection closed")
            h += c
        n = struct.unpack("!I", h[1:5])[0] - 4
        b = b""
        while len(b) < n:
            c = self.sock.recv(n - len(b))
            if not c:
                raise RuntimeError("the connection closed")
            b += c
        return h[:1], b

    @staticmethod
    def error(b):
        fields = dict((f[:1], f[1:].decode(errors="replace")) for f in b.split(b"\0") if f)
        return f"{fields.get(b'C', '')}: {fields.get(b'M', '')}"

    def execute(self, sql, params, binary=True):
        """Parse/Bind/Describe/Execute/Sync with text parameters; rows as
        lists of raw cell bytes (None for NULL), in binary when `binary`."""
        self.send(b"P", b"\0" + sql.encode() + b"\0" + struct.pack("!h", 0))
        bind = b"\0\0" + struct.pack("!h", 0) + struct.pack("!h", len(params))
        for p in params:
            v = str(p).encode()
            bind += struct.pack("!i", len(v)) + v
        bind += struct.pack("!hh", 1, 1 if binary else 0)
        self.send(b"B", bind)
        self.send(b"D", b"P\0")
        self.send(b"E", b"\0" + struct.pack("!i", 0))
        self.send(b"S", b"")
        rows, error, described = [], None, None
        while True:
            t, b = self.read()
            if t == b"T":
                described = struct.unpack("!h", b[:2])[0]
            elif t == b"D":
                n = struct.unpack("!h", b[:2])[0]
                at, row = 2, []
                for _ in range(n):
                    ln = struct.unpack("!i", b[at:at + 4])[0]
                    at += 4
                    row.append(None if ln < 0 else b[at:at + ln])
                    at += max(ln, 0)
                rows.append(row)
            elif t == b"E":
                error = self.error(b)
            elif t == b"Z":
                break
        if error:
            raise RuntimeError(error)
        return described, rows


class TDS:
    """Just enough of SQL Server's TDS 7.4 for the front-end node: an
    unencrypted PRELOGIN, LOGIN7, SQL batches; rows as lists of ints, strs,
    bytes or None, and the last DONE's row count."""

    def __init__(self, port, user, password, database):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=30)
        # PRELOGIN: VERSION, ENCRYPTION = not supported.
        opts = bytes([0x00]) + struct.pack(">HH", 11, 6) + bytes([0x01]) + struct.pack(">HH", 17, 1) + b"\xff"
        self.send(0x12, opts + bytes([16, 0, 0, 0, 0, 0]) + b"\x02")
        self.recv()
        u = lambda t: t.encode("utf-16-le")
        obfuscated = bytes(((b << 4 | b >> 4) & 0xFF) ^ 0xA5 for b in u(password))
        fields = [u("rdb-test"), u(user), obfuscated, u("cluster_e2e"), u("127.0.0.1"), b"", u("python"), b"", u(database)]
        off, data, table = 94, b"", b""
        for i, f in enumerate(fields):
            table += struct.pack("<HH", off + len(data), len(f) // 2)
            data += f
        table += b"\0" * 6 + struct.pack("<HHHHHHI", off + len(data), 0, off + len(data), 0, off + len(data), 0, 0)
        head = struct.pack("<IIIIII", 0, 0x74000004, 4096, 7, os.getpid(), 0) + bytes([0xE0, 0x03, 0, 0]) + struct.pack("<iI", 0, 0x0409)
        login = head + table + data
        login = struct.pack("<I", len(login)) + login[4:]
        self.send(0x10, login)
        _, _, error = self.tokens(self.recv())
        if error:
            raise RuntimeError(f"login refused: {error}")

    def send(self, kind, payload):
        self.sock.sendall(struct.pack(">BBHHBB", kind, 1, len(payload) + 8, 0, 1, 0) + payload)

    def recv(self):
        out = b""
        while True:
            h = self.exact(8)
            out += self.exact(struct.unpack(">H", h[2:4])[0] - 8)
            if h[1] & 1:
                return out

    def exact(self, n):
        b = b""
        while len(b) < n:
            c = self.sock.recv(n - len(b))
            if not c:
                raise RuntimeError("the connection closed")
            b += c
        return b

    def tokens(self, b):
        at, cols, rows, count, error = 0, [], [], None, None
        while at < len(b):
            t = b[at]
            at += 1
            if t == 0x81:                       # COLMETADATA
                n = struct.unpack("<H", b[at:at + 2])[0]
                at += 2
                cols = []
                for _ in range(0 if n == 0xFFFF else n):
                    at += 6
                    ty = b[at]
                    at += 1
                    size = None
                    if ty in (0x68, 0x26, 0x6d, 0x24, 0x2a, 0x2b, 0x29):
                        size = b[at]
                        at += 1
                    elif ty in (0x6a, 0x6c):
                        size = b[at]
                        at += 3
                    elif ty == 0xe7:
                        size = struct.unpack("<H", b[at:at + 2])[0]
                        at += 7
                    elif ty == 0xa5:
                        size = struct.unpack("<H", b[at:at + 2])[0]
                        at += 2
                    elif ty != 0x28:
                        raise RuntimeError(f"TDS type {ty:#x} is not read by this client")
                    nl = b[at]
                    at += 1 + 2 * nl
                    cols.append((ty, size))
            elif t == 0xD1:                     # ROW
                row = []
                for ty, size in cols:
                    if ty in (0xe7, 0xa5) and size == 0xFFFF:   # PLP
                        total = struct.unpack("<Q", b[at:at + 8])[0]
                        at += 8
                        if total == 0xFFFFFFFFFFFFFFFF:
                            row.append(None)
                            continue
                        v = b""
                        while True:
                            cl = struct.unpack("<I", b[at:at + 4])[0]
                            at += 4
                            if cl == 0:
                                break
                            v += b[at:at + cl]
                            at += cl
                    elif ty in (0xe7, 0xa5):
                        ln = struct.unpack("<H", b[at:at + 2])[0]
                        at += 2
                        if ln == 0xFFFF:
                            row.append(None)
                            continue
                        v = b[at:at + ln]
                        at += ln
                    else:
                        ln = b[at]
                        at += 1
                        if ln == 0:
                            row.append(None)
                            continue
                        v = b[at:at + ln]
                        at += ln
                    if ty == 0x26:
                        row.append(int.from_bytes(v, "little", signed=True))
                    elif ty == 0xe7:
                        row.append(v.decode("utf-16-le"))
                    else:
                        row.append(v)
                rows.append(row)
            elif t in (0xFD, 0xFE, 0xFF):       # DONE, DONEPROC, DONEINPROC
                status = struct.unpack("<H", b[at:at + 2])[0]
                if status & 0x10:
                    count = struct.unpack("<Q", b[at + 4:at + 12])[0]
                at += 12
            elif t == 0xAA:                     # ERROR
                ln = struct.unpack("<H", b[at:at + 2])[0]
                ml = struct.unpack("<H", b[at + 8:at + 10])[0]
                error = b[at + 10:at + 10 + 2 * ml].decode("utf-16-le")
                at += 2 + ln
            elif t in (0xAB, 0xAD, 0xE3, 0xA9):  # INFO, LOGINACK, ENVCHANGE, ORDER
                at += 2 + struct.unpack("<H", b[at:at + 2])[0]
            elif t == 0x79:                     # RETURNSTATUS
                at += 4
            else:
                raise RuntimeError(f"TDS token {t:#x} is not read by this client")
        return rows, count, error

    def query(self, sql):
        headers = struct.pack("<IIHQI", 22, 18, 2, 0, 1)
        self.send(0x01, headers + sql.encode("utf-16-le"))
        rows, count, error = self.tokens(self.recv())
        if error:
            raise RuntimeError(error)
        return rows if rows else ("ok", count)


class MySQL:
    """Just enough of the MySQL client protocol for the front-end node:
    TLS, caching_sha2_password full authentication, COM_QUERY with text
    results (rows as tuples of str/None, or the affected-row count)."""

    def __init__(self, port, user, password, database):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=30)
        self.seq = 0
        greeting = self.read()
        if greeting[0] != 10:
            raise RuntimeError(f"not a MySQL greeting: {greeting[:16]!r}")
        CLIENT_LONG_PASSWORD, CONNECT_WITH_DB, PROTOCOL_41, SSL = 1, 8, 0x200, 0x800
        TRANSACTIONS, SECURE, PLUGIN_AUTH = 0x2000, 0x8000, 0x80000
        caps = CLIENT_LONG_PASSWORD | CONNECT_WITH_DB | PROTOCOL_41 | SSL | TRANSACTIONS | SECURE | PLUGIN_AUTH
        head = struct.pack("<IIB", caps, 1 << 24, 33) + b"\0" * 23
        self.write(head)
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        self.sock = ctx.wrap_socket(self.sock)
        self.write(head + user.encode() + b"\0" + b"\0" + database.encode() + b"\0" + b"caching_sha2_password\0")
        while True:
            p = self.read()
            if p[:2] == b"\x01\x04":          # perform full authentication
                self.write(password.encode() + b"\0")
            elif p[:2] == b"\x01\x03":        # fast auth done; OK follows
                continue
            elif p[0] == 0x00:
                return
            elif p[0] == 0xff:
                raise RuntimeError(f"login refused: {p[9:].decode(errors='replace')}")
            else:
                raise RuntimeError(f"unexpected login packet {p[:16]!r}")

    def read(self):
        h = self.recv(4)
        n = h[0] | h[1] << 8 | h[2] << 16
        self.seq = (h[3] + 1) & 0xff
        return self.recv(n)

    def recv(self, n):
        b = b""
        while len(b) < n:
            c = self.sock.recv(n - len(b))
            if not c:
                raise RuntimeError("the connection closed")
            b += c
        return b

    def write(self, payload):
        self.sock.sendall(struct.pack("<I", len(payload))[:3] + bytes([self.seq]) + payload)
        self.seq = (self.seq + 1) & 0xff

    @staticmethod
    def lenenc(b, at):
        f = b[at]
        if f < 0xfb:
            return f, at + 1
        if f == 0xfb:
            return None, at + 1
        n = {0xfc: 2, 0xfd: 3, 0xfe: 8}[f]
        return int.from_bytes(b[at + 1:at + 1 + n], "little"), at + 1 + n

    def query(self, sql):
        """Rows, or ("ok", affected); raises on an error packet."""
        self.seq = 0
        self.write(b"\x03" + sql.encode())
        p = self.read()
        if p[0] == 0x00:
            return ("ok", self.lenenc(p, 1)[0])
        if p[0] == 0xff:
            raise RuntimeError(p[9:].decode(errors="replace"))
        ncols, _ = self.lenenc(p, 0)
        for _ in range(ncols):
            self.read()
        if self.read()[0] != 0xfe:
            raise RuntimeError("no EOF after the columns")
        rows = []
        while True:
            p = self.read()
            if p[0] == 0xfe and len(p) < 9:
                return rows
            if p[0] == 0xff:
                raise RuntimeError(p[9:].decode(errors="replace"))
            at, row = 0, []
            for _ in range(ncols):
                n, at = self.lenenc(p, at)
                if n is None:
                    row.append(None)
                else:
                    row.append(p[at:at + n].decode())
                    at += n
            rows.append(tuple(row))


def check(name, ok, detail=""):
    global failures
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"), flush=True)
    if not ok:
        failures += 1


def on_every_shard(sql):
    for n in SHARDS:
        code, out = psql(PG[n], sql)
        if code != 0 and "already exists" not in out:
            sys.exit(f"shard {n}: {sql}: {out}")


def main():
    os.makedirs(WORK, exist_ok=True)
    tls = certs()
    cmap = write_map()
    for n in SHARDS:
        start_shard(n, tls, cmap)
    for n in SHARDS:
        up(PG[n], f"shard {n}")
    # The schema on every shard, as rdb-shard ddl would apply it.
    on_every_shard("CREATE TABLE orders (id INT PRIMARY KEY, store INT NOT NULL, v INT NOT NULL) PARTITION BY HASH (id)")
    on_every_shard("CREATE TABLE stores (id INT PRIMARY KEY, name TEXT NOT NULL)")
    start_gateway(tls, cmap)
    up(GW, "the gateway")
    if os.environ.get("CLUSTER_ONLY"):
        # Only the named phases (ones that need nothing but the running
        # cluster, comma-separated), e.g. CLUSTER_ONLY=stale_templates.
        import inspect
        for name in os.environ["CLUSTER_ONLY"].split(","):
            phase = globals()[name.strip()]
            phase(*((tls, cmap) if len(inspect.signature(phase).parameters) == 2 else ()))
        return
    if os.environ.get("CLUSTER_SERVE") == "1":
        # Up and left running for poking at by hand, until killed.
        print(f"serving: gateway {GW}, shards {PG}", flush=True)
        while True:
            time.sleep(3600)

    # 1. Writes routed by key: every row lands once, on its owner.
    rows = 300
    for i in range(1, rows + 1, 50):
        values = ", ".join(f"({k}, {k % 5}, {k})" for k in range(i, min(i + 50, rows + 1)))
        # One statement per key: a multi-row INSERT spans shards.
        for k in range(i, min(i + 50, rows + 1)):
            code, out = psql(GW, f"INSERT INTO orders (id, store, v) VALUES ({k}, {k % 5}, {k})")
            if code != 0:
                check(f"insert {k}", False, out)
                break
    counts = []
    for n in SHARDS:
        code, out = psql(PG[n], "SET rdb.shard_part = on; SELECT count(*) FROM orders")
        counts.append(int(out.splitlines()[-1]) if code == 0 else -1)
    check("every row is on exactly one shard", sum(counts) == rows and all(c > 0 for c in counts), f"per shard {counts}")

    # 2. Reads through the gateway.
    check("a keyed read", psql(GW, "SELECT v FROM orders WHERE id = 137") == (0, "137"), psql(GW, "SELECT v FROM orders WHERE id = 137"))
    check("count(*) fans out", psql(GW, "SELECT count(*) FROM orders") == (0, str(rows)), psql(GW, "SELECT count(*) FROM orders"))
    want_sum = rows * (rows + 1) // 2
    check("sum on the coordinator", psql(GW, "SELECT sum(v) FROM orders") == (0, str(want_sum)), psql(GW, "SELECT sum(v) FROM orders"))
    code, out = psql(GW, "SELECT id FROM orders ORDER BY id DESC LIMIT 3")
    check("top-N across shards", (code, out.split()) == (0, ["300", "299", "298"]), out)
    code, out = psql(GW, "SELECT DISTINCT store FROM orders ORDER BY store")
    check("DISTINCT across shards", (code, out.split()) == (0, ["0", "1", "2", "3", "4"]), out)

    # 3. A join with an unsharded table: gathered onto the home shard.
    for s in range(5):
        psql(GW, f"INSERT INTO stores (id, name) VALUES ({s}, 'store{s}')")
    code, out = psql(GW, "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = 'store3'")
    check("a gathered join", (code, out) == (0, str(rows // 5)), out)
    code, out = psql_script(GW, "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = $1 \\bind store3 \\g\n")
    check("a gathered join, prepared", (code, out) == (0, str(rows // 5)), out)
    code, out = psql(GW, "BEGIN; INSERT INTO orders (id, store, v) VALUES (6001, 3, 1); "
                         "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = 'store3'; ROLLBACK")
    check("a gathered join in a transaction sees its own write", code == 0 and str(rows // 5 + 1) in out.split(), out)
    check("  ...and the rollback undid it", psql(GW, "SELECT count(*) FROM orders WHERE id = 6001") == (0, "0"),
          psql(GW, "SELECT count(*) FROM orders WHERE id = 6001"))
    code, out = psql(GW, "SELECT max(r) FROM (SELECT row_number() OVER (ORDER BY id) AS r FROM orders) w")
    check("a window over a sharded table", (code, out) == (0, str(rows)), out)

    # 3b. The node's SHOWs about tables and storage, for the whole cluster.
    code, out = psql(GW, "SHOW TABLES")
    slots = [int(l.split("|")[2]) for l in out.splitlines() if l.split("|")[0] == "orders"] if code == 0 else []
    check("SHOW TABLES counts a partitioned table's rows on every shard", slots and slots[0] >= rows, out)
    code, out = psql(GW, "SHOW STORAGE LOCATIONS")
    shards_seen = sorted({l.split("|")[-1] for l in out.splitlines()}) if code == 0 else []
    want_shards = sorted(psql(GW, "SELECT 1")[0] == 0 and [l.split("|")[0] for l in psql(GW, "SHOW SHARDS")[1].splitlines()] or [])
    check("SHOW STORAGE LOCATIONS lists every shard's", shards_seen == want_shards, f"{out} want {want_shards}")
    code, out = psql(GW, "SHOW STORAGE STATS")
    check("SHOW STORAGE STATS answers for the cluster", code == 0 and f"shards|{len(want_shards)}" in out, out)

    # 3c. A join with a small global table: the table copied to every shard,
    # the join fanned out; an outer join gathered (a copy on every shard
    # would bring its unmatched rows once per shard).
    before = int(gateway_value("broadcasts") or 0)
    code, out = psql(GW, "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = 'store3'")
    check("a join with a small global table, broadcast", (code, out) == (0, str(rows // 5)) and counter_above("broadcasts", before),
          (out, before, gateway_value("broadcasts")))
    code, out = psql(GW, "SELECT s.name, sum(o.v) FROM orders o JOIN stores s ON s.id = o.store GROUP BY s.name ORDER BY s.name")
    want = "\n".join(f"store{k}|{sum(v for v in range(1, rows + 1) if v % 5 == k)}" for k in range(5))
    check("  ...grouped and ordered across the shards", (code, out) == (0, want), (out, want))
    b2 = int(gateway_value("broadcasts") or 0)
    code, out = psql_script(GW, "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = $1 \\bind store2 \\g\n")
    check("  ...prepared", (code, out) == (0, str(rows // 5)) and counter_above("broadcasts", b2), (out, gateway_value("broadcasts")))
    code, out = psql(GW, "SELECT s.name, count(o.id) FROM stores s LEFT JOIN orders o ON o.store = s.id GROUP BY s.name ORDER BY s.name")
    want = "\n".join(f"store{k}|{rows // 5}" for k in range(5))
    check("  ...an outer join is gathered, every store once", (code, out) == (0, want), (out, want))

    # 4. Two-phase commit across shards: both or neither.
    # Keys 1001 and 1002 land on different shards in this map; the
    # check below holds whether they do or not.
    a, b = 1001, 1002
    code, out = psql(GW, f"BEGIN; INSERT INTO orders (id, store, v) VALUES ({a}, 1, 1); "
                         f"INSERT INTO orders (id, store, v) VALUES ({b}, 1, 1); COMMIT")
    got = psql(GW, f"SELECT count(*) FROM orders WHERE id IN ({a}, {b})")
    check("a two-shard transaction commits both", code == 0 and got == (0, "2"), f"{out} / {got}")
    code, out = psql(GW, f"BEGIN; UPDATE orders SET v = -7 WHERE id = {a}; UPDATE orders SET v = -7 WHERE id = {b}; ROLLBACK")
    got = psql(GW, f"SELECT count(*) FROM orders WHERE v = -7")
    per = [psql(PG[n], "SET rdb.shard_part = on; SELECT id, v FROM orders WHERE v = -7") for n in SHARDS]
    check("a two-shard rollback changes neither", got == (0, "0"), f"{out} / {got} / per shard {per}")

    # 4a. A part that only read ends at the prepare, and is in neither the
    # decision nor the second phase; the anchor drops a decision once every
    # part has been told it.
    code, out = psql(GW, f"BEGIN; UPDATE orders SET v = 2 WHERE id = {a}; SELECT v FROM orders WHERE id = {b}; COMMIT")
    got = psql(GW, f"SELECT v FROM orders WHERE id = {a}")
    check("a transaction that wrote on one shard and read on another commits",
          code == 0 and out.splitlines()[-1] == "COMMIT" and got == (0, "2"), f"{out} / {got}")
    psql(GW, f"UPDATE orders SET v = 1 WHERE id = {a}")
    code, out = psql(GW, f"BEGIN; SELECT v FROM orders WHERE id = {a}; SELECT v FROM orders WHERE id = {b}; COMMIT")
    check("a transaction that only read on two shards commits", code == 0 and out.splitlines()[-1] == "COMMIT", out)
    code, out = psql(GW, f"BEGIN; UPDATE orders SET v = 3 WHERE id = {a}; SELECT v FROM orders WHERE id = {b}; ROLLBACK")
    check("  ...and one rolled back changes nothing", psql(GW, f"SELECT v FROM orders WHERE id = {a}") == (0, "1"), out)
    time.sleep(1)
    import glob
    logs = glob.glob(f"{LOCATION.get(0, WORK + '/s0')}/**/rdb_2pc_decisions", recursive=True)
    lines = open(logs[0]).read().splitlines() if logs else []
    decided = {l.split(" ", 1)[1] for l in lines if l.startswith(("commit ", "abort "))}
    forgotten = {l.split(" ", 1)[1] for l in lines if l.startswith("forget ")}
    check("the anchor forgets a decision every part was told", len(decided) >= 1 and decided <= forgotten, lines[-6:])

    # 4b. Statements without a route key under two-phase commit.
    check("a keyed IN list across shards", psql(GW, f"SELECT count(*) FROM orders WHERE id IN ({a}, {b}, 7)") == (0, "3"),
          psql(GW, f"SELECT count(*) FROM orders WHERE id IN ({a}, {b}, 7)"))
    code, out = psql(GW, f"UPDATE orders SET v = v + 1000 WHERE id >= {a}")
    check("a keyless UPDATE on every shard", (code, out) == (0, "UPDATE 2"), out)
    check("  ...changed both rows", psql(GW, "SELECT sum(v) FROM orders WHERE id >= 1001") == (0, "2002"),
          psql(GW, "SELECT sum(v) FROM orders WHERE id >= 1001"))
    code, out = psql(GW, "BEGIN; UPDATE orders SET v = 0 WHERE id >= 1001; ROLLBACK")
    check("a keyless UPDATE rolled back", psql(GW, "SELECT sum(v) FROM orders WHERE id >= 1001") == (0, "2002"), out)
    code, out = psql(GW, "BEGIN; SELECT count(*) FROM orders; COMMIT")
    check("a coordinated count inside a transaction", code == 0 and out.splitlines()[1] == str(rows + 2), out)
    code, out = psql(GW, "BEGIN; INSERT INTO orders (id, store, v) VALUES (2000, 1, 1); "
                         "SELECT id FROM orders WHERE id >= 1001 ORDER BY id; ROLLBACK")
    check("a fan-out read in a transaction sees its own write", code == 0 and "2000" in out.split(), out)
    check("  ...and the rollback undid it", psql(GW, "SELECT count(*) FROM orders WHERE id = 2000") == (0, "0"),
          psql(GW, "SELECT count(*) FROM orders WHERE id = 2000"))
    code, out = psql(GW, f"DELETE FROM orders WHERE id >= {a}")
    check("a keyless DELETE on every shard", (code, out) == (0, "DELETE 2"), out)
    for k in (a, b):
        psql(GW, f"INSERT INTO orders (id, store, v) VALUES ({k}, 1, 1)")

    # 4c. A multi-row INSERT across shards: split by row, all or nothing.
    code, out = psql(GW, "INSERT INTO orders (id, store, v) VALUES (3001, 1, 1), (3002, 2, 2), (3003, 3, 3), (3004, 4, 4)")
    check("a multi-row INSERT across shards", (code, out) == (0, "INSERT 0 4"), out)
    code, out = psql(GW, "INSERT INTO orders (id, store, v) VALUES (3005, 1, 5), (3006, 2, 6) RETURNING id")
    check("  ...with RETURNING", code == 0 and sorted(out.split()[:2]) == ["3005", "3006"], out)
    code, out = psql(GW, "INSERT INTO orders (id, store, v) VALUES (3007, 1, 7), (3008, 2, 8), (3001, 9, 9)")
    got = psql(GW, "SELECT count(*) FROM orders WHERE id IN (3007, 3008)")
    check("  ...a duplicate in one row inserts none", code != 0 and got == (0, "0"), f"{out} / {got}")
    psql(GW, "DELETE FROM orders WHERE id >= 3001")

    # 4d. The same, prepared: parameters bound, each row routed by its own.
    code, out = psql_script(GW, "INSERT INTO orders (id, store, v) VALUES ($1, $2, $3), ($4, $5, $6), ($7, $8, $9) RETURNING id, v "
                                "\\bind 4001 1 11 4002 2 12 4003 3 13 \\g\n")
    check("a prepared multi-row INSERT across shards", code == 0 and sorted(l for l in out.split("\n") if "|" in l) == ["4001|11", "4002|12", "4003|13"]
          and out.split("\n")[-1] == "INSERT 0 3", out)
    code, out = psql_script(GW, "INSERT INTO orders (id, store, v) VALUES ($1, 1, $2), ($3, 2, $4) \\parse ins2\n"
                                "\\bind_named ins2 4004 14 4005 15 \\g\n"
                                "\\bind_named ins2 4006 16 4007 17 \\g\n")
    got = psql(GW, "SELECT count(*) FROM orders WHERE id BETWEEN 4004 AND 4007")
    check("  ...a named one, run twice", code == 0 and got == (0, "4"), f"{out} / {got}")
    code, out = psql_script(GW, "INSERT INTO orders (id, store, v) VALUES ($1, 1, 1), ($2, 1, 1), ($3, 1, 1) \\bind 4008 4009 4001 \\g\n")
    got = psql(GW, "SELECT count(*) FROM orders WHERE id IN (4008, 4009)")
    check("  ...a duplicate in one row inserts none", code != 0 and got == (0, "0"), f"{out} / {got}")
    psql(GW, "DELETE FROM orders WHERE id >= 4001")

    # 4f. Keyless statements over the extended protocol, as drivers send them.
    code, out = psql_script(GW, "SELECT count(*) FROM orders \\bind \\g\n"
                                "SELECT sum(v) FROM orders WHERE store = $1 \\bind 3 \\g\n"
                                "SELECT store, count(*) FROM orders GROUP BY store ORDER BY store \\bind \\g\n"
                                "SELECT id FROM orders WHERE v > $1 \\parse big\n"
                                "\\bind_named big 297 \\g\n")
    lines = [l for l in out.split("\n") if l]
    want_sum = sum(k for k in range(1, rows + 1) if k % 5 == 3)
    ok = (code == 0 and lines[0] == str(rows + 2) and lines[1] == str(want_sum) and lines[2:7] == [f"{s}|{rows // 5 + (2 if s == 1 else 0)}" for s in range(5)]
          and sorted(lines[7:]) == ["298", "299", "300"])
    check("keyless reads over the extended protocol", ok, out)
    code, out = psql_script(GW, "UPDATE orders SET v = v + 0 WHERE store = $1 \\bind 4 \\g\n")
    check("a keyless write over the extended protocol", (code, out) == (0, f"UPDATE {rows // 5}"), out)
    check("a plain DISTINCT across shards", sorted(psql(GW, "SELECT DISTINCT store FROM orders")[1].split()) == ["0", "1", "2", "3", "4"],
          psql(GW, "SELECT DISTINCT store FROM orders"))

    # 4i. A prepared top-N and DISTINCT over every shard: text and binary.
    code, out = psql_script(GW, "SELECT id, v FROM orders WHERE v > $1 ORDER BY v DESC, id LIMIT $2 OFFSET $3 \\bind 0 3 1 \\g\n"
                                "SELECT DISTINCT store FROM orders WHERE id < $1 \\bind 1000 \\g\n")
    lines = [l for l in out.split("\n") if l]
    check("a prepared top-N across shards (text)", code == 0 and lines[:3] == ["299|299", "298|298", "297|297"], out)
    code, out = psql(GW, "SELECT id FROM orders ORDER BY v DESC, id LIMIT 2")
    check("a top-N by a column the select list does not show", (code, out.split()) == (0, ["300", "299"]), out)
    check("a prepared DISTINCT across shards (text)", code == 0 and sorted(lines[3:]) == ["0", "1", "2", "3", "4"], out)
    try:
        pg = PgClient(GW, "rasterized", "pw", "postgres")
        cols, got = pg.execute("SELECT id, v FROM orders ORDER BY id DESC LIMIT $1", [2])
        ok = cols == 2 and [[struct.unpack("!i", c)[0] for c in r] for r in got] == [[b, 1], [a, 1]]
        check("a prepared top-N across shards (binary results)", ok, f"{cols} {got}")
        cols, got = pg.execute("SELECT DISTINCT store FROM orders", [], binary=True)
        check("a prepared DISTINCT across shards (binary results)",
              sorted(struct.unpack("!i", r[0])[0] for r in got) == [0, 1, 2, 3, 4], got)
        cols, got = pg.execute("SELECT count(*) FROM orders", [], binary=True)
        check("a prepared count across shards (binary results)", struct.unpack("!q", got[0][0])[0] == rows + 2, got)
    except Exception as e:
        check("prepared statements with binary results", False, repr(e))
    code, out = psql_script(GW, "BEGIN;\nINSERT INTO orders (id, store, v) VALUES (5001, 1, 100000);\n"
                                "INSERT INTO orders (id, store, v) VALUES (5002, 2, 99999);\n"
                                "SELECT id FROM orders ORDER BY v DESC LIMIT $1 \\bind 2 \\g\nROLLBACK;\n")
    check("a prepared top-N in a transaction that wrote on two shards", code == 0 and "5001\n5002" in out, out)

    # 4e. An aggregate in a transaction that already wrote on other shards
    # sees those writes.
    code, out = psql(GW, "BEGIN; INSERT INTO orders (id, store, v) VALUES (5001, 1, 100000); "
                         "INSERT INTO orders (id, store, v) VALUES (5002, 2, 100000); "
                         "SELECT count(*), max(v) FROM orders; ROLLBACK")
    want = f"{rows + 4}|100000"
    check("an aggregate in a transaction sees its own writes on every shard", code == 0 and want in out.split(), out)
    check("  ...and the rollback undid them", psql(GW, "SELECT count(*) FROM orders WHERE id > 5000") == (0, "0"),
          psql(GW, "SELECT count(*) FROM orders WHERE id > 5000"))

    # 4j. COPY: into the unsharded table (one shard), and into the sharded
    # one, split by row, all or nothing.
    with open(f"{WORK}/stores.tsv", "w") as f:
        f.write("10\tten\n11\televen\n")
    code, out = psql_script(GW, f"\\copy stores (id, name) FROM '{WORK}/stores.tsv'\n")
    check("a COPY into an unsharded table", (code, out) == (0, "COPY 2"), out)
    with open(f"{WORK}/orders.tsv", "w") as f:
        f.write("".join(f"{k}\t{k % 5}\t{k}\n" for k in range(8001, 9001)))
    code, out = psql_script(GW, f"\\copy orders (id, store, v) FROM '{WORK}/orders.tsv'\n")
    per = [int(psql(PG[n], "SET rdb.shard_part = on; SELECT count(*) FROM orders WHERE id > 8000")[1].splitlines()[-1]) for n in SHARDS]
    check("a COPY into a sharded table, split by row", (code, out) == (0, "COPY 1000") and sum(per) == 1000 and all(per), f"{out} {per}")
    with open(f"{WORK}/orders.csv", "w") as f:
        f.write('id,store,v\n9001,1,"7"\n9002,2,"8"\n9003,"3",9\n')
    code, out = psql_script(GW, f"\\copy orders (id, store, v) FROM '{WORK}/orders.csv' WITH (FORMAT csv, HEADER true)\n")
    got = psql(GW, "SELECT sum(v) FROM orders WHERE id > 9000")
    check("  ...CSV with a header and quoted fields", (code, out) == (0, "COPY 3") and got == (0, "24"), f"{out} / {got}")
    with open(f"{WORK}/dup.tsv", "w") as f:
        f.write("".join(f"{k}\t1\t1\n" for k in range(9100, 9150)) + "8001\t1\t1\n")
    code, out = psql_script(GW, f"\\copy orders (id, store, v) FROM '{WORK}/dup.tsv'\n")
    got = psql(GW, "SELECT count(*) FROM orders WHERE id BETWEEN 9100 AND 9149")
    check("  ...a duplicate key in one row loads nothing", code != 0 and got == (0, "0"), f"{out} / {got}")
    psql(GW, "DELETE FROM orders WHERE id > 8000")
    psql(GW, "DELETE FROM stores WHERE id >= 10")
    # A reference table: every shard's copy takes every row.
    on_every_shard("CREATE TABLE ref_copy (id INT PRIMARY KEY, name TEXT NOT NULL)")
    on_every_shard("SHARD REFERENCE TABLE ref_copy")
    with open(f"{WORK}/ref.tsv", "w") as f:
        f.write("".join(f"{k}\tr{k}\n" for k in range(1, 41)))
    code, out = psql_script(GW, f"\\copy ref_copy (id, name) FROM '{WORK}/ref.tsv'\n")
    per = [psql(PG[n], "SELECT count(*) FROM ref_copy")[1] for n in SHARDS]
    check("a COPY into a reference table loads every shard's copy", (code, out) == (0, "COPY 40") and all(p == "40" for p in per), f"{out} {per}")

    # 4g. LISTEN on one session, NOTIFY from another: the gateway's hub
    # carries it whatever shard the NOTIFY ran on.
    listener = psql_script_bg(GW, "LISTEN jobs;\n\\! sleep 3\nSELECT 1;\n", "listen")
    time.sleep(1)
    psql(GW, "NOTIFY jobs, 'hello'")
    psql(GW, f"BEGIN; UPDATE orders SET v = v WHERE id = {b}; NOTIFY jobs, 'at commit'; COMMIT")
    out, _ = listener.communicate(timeout=60)
    check("LISTEN/NOTIFY through the gateway", '"hello"' in out and '"at commit"' in out, out)

    # 4h. Two transactions locking two shards' rows in opposite orders: the
    # cluster's deadlock detector picks one, the other finishes.
    s1 = psql_script_bg(GW, f"BEGIN;\nUPDATE orders SET v = v WHERE id = {a};\n\\! sleep 2\n"
                            f"UPDATE orders SET v = v WHERE id = {b};\nCOMMIT;\n", "dl1")
    s2 = psql_script_bg(GW, f"BEGIN;\nUPDATE orders SET v = v WHERE id = {b};\n\\! sleep 2\n"
                            f"UPDATE orders SET v = v WHERE id = {a};\nCOMMIT;\n", "dl2")
    started = time.time()
    o1, _ = s1.communicate(timeout=120)
    o2, _ = s2.communicate(timeout=120)
    took = time.time() - started
    victims = [o for o in (o1, o2) if "40P01" in o or "deadlock" in o]
    winners = [o for o in (o1, o2) if o.strip().endswith("COMMIT") and "ERROR" not in o]
    check("a cross-shard deadlock is broken", len(victims) == 1 and len(winners) == 1 and took < 60,
          f"{took:.1f}s\n--- 1:\n{o1}\n--- 2:\n{o2}")

    # 4k. The same cluster through a gateway without two-phase commit.
    without_two_phase(tls, cmap)
    failed_blocks(tls, cmap)

    # 5. The DDL fence: a fenced table refuses with a retryable 40001.
    on_every_shard("SET CONFIG shard.ddl_fence = 'orders'")
    code, out = psql(GW, "SELECT v FROM orders WHERE id = 5")
    check("a fenced table refuses retryably", code != 0 and "schema changed" in out, out)
    on_every_shard("SET CONFIG shard.ddl_fence = ''")
    check("the fence lifts", psql(GW, "SELECT v FROM orders WHERE id = 5") == (0, "5"), psql(GW, "SELECT v FROM orders WHERE id = 5"))

    # 6. A consistent fan-out.
    code, out = psql(GW, "SET rdb.consistent_fanout = on; SELECT count(*) FROM orders")
    check("a consistent fan-out", code == 0 and out.splitlines()[-1] == str(rows + 2), out)

    # 7. A shard killed and back: its keys fail cleanly, then work again.
    victim = 1
    procs[f"shard{victim}"].send_signal(signal.SIGKILL)
    procs[f"shard{victim}"].wait()
    failed = [k for k in range(1, 40) if psql(GW, f"SELECT v FROM orders WHERE id = {k}", timeout=20)[0] != 0]
    check("a dead shard's keys fail, the others still answer", 0 < len(failed) < 39, f"{len(failed)} of 39 failed")
    start_shard(victim, tls, cmap)
    up(PG[victim], f"shard {victim} again")
    time.sleep(2)
    check("after the restart every row is there", psql(GW, "SELECT count(*) FROM orders") == (0, str(rows + 2)),
          psql(GW, "SELECT count(*) FROM orders"))

    # 7b. A prepared transaction's NOTIFY survives its shard's restart and is
    # sent at COMMIT PREPARED.
    code, out = psql(PG[2], "BEGIN; NOTIFY jobs, 'survived'; PREPARE TRANSACTION 'rdbtest:notify:1'")
    if code != 0:
        check("a prepared NOTIFY across a restart", False, out)
    else:
        procs["shard2"].send_signal(signal.SIGKILL)
        procs["shard2"].wait()
        start_shard(2, tls, cmap)
        up(PG[2], "shard 2 again")
        listener = psql_script_bg(PG[2], "LISTEN jobs;\n\\! sleep 3\nSELECT 1;\n", "listen2")
        time.sleep(1)
        done = psql(PG[2], "COMMIT PREPARED 'rdbtest:notify:1'")
        out, _ = listener.communicate(timeout=60)
        check("a prepared NOTIFY across a restart", done[0] == 0 and '"survived"' in out, f"{done} / {out}")

    rows_ = dict(l.split("|", 1) for l in psql(GW, "SHOW GATEWAY")[1].splitlines() if "|" in l)
    check("shard sessions are reused between clients (session_pool)",
          int(rows_.get("virtual_sessions_reused", "0")) > 0, {k: v for k, v in rows_.items() if "virtual" in k})
    if COMPRESS:
        rows_ = dict(l.split("|", 1) for l in psql(GW, "SHOW GATEWAY")[1].splitlines() if "|" in l)
        check("the links to the shards are compressed",
              int(rows_.get("shard_frames_compressed_in", "0")) > 0 and int(rows_.get("shard_compression_saved_bytes", "0")) > 0,
              {k: v for k, v in rows_.items() if "compress" in k})
    if ENTERPRISE:
        client_stats()
    config_api(tls, cmap)
    database_limits(tls, cmap)
    if TENANTS:
        tenant_roles()
    cluster_roles()
    broadcast_limits()
    stale_templates()
    frontend(tls)
    if RDB_SHARD:
        cluster_backup(tls, cmap)
        split_online(tls, cmap)
        cluster_rebalance()
        failed_moves()
        hand_off()
    if os.environ.get("CLUSTER_SERVE") == "after":
        print(f"serving after the checks: gateway {GW}, shards {PG}", flush=True)
        while True:
            time.sleep(3600)


def api(method, path, body=None, token=None):
    """One request to the configuration API: (status, JSON body)."""
    import json, urllib.request, urllib.error
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{API}{path}", data=data, method=method)
    if token is not False:
        req.add_header("Authorization", f"Bearer {token or API_TOKEN}")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw or b"null")
        except ValueError:
            return e.code, raw.decode(errors="replace")
    except Exception as e:  # refused, reset: the API is not up
        return 0, str(e)


def restart_gateway(tls, cmap):
    procs["gateway"].terminate()
    try:
        procs["gateway"].wait(timeout=30)
    except subprocess.TimeoutExpired:
        procs["gateway"].kill()
        procs["gateway"].wait()
    start_gateway(tls, cmap)
    up(GW, "the gateway after a restart")
    end = time.time() + 30
    while time.time() < end and api("GET", "/v1/health")[0] != 200:
        time.sleep(0.3)


def as_role(port, role, password, sql):
    r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(port), "-U", role, "-d", "postgres", "-At", "-v", "ON_ERROR_STOP=1",
                        "-c", sql], env=dict(ENV, PGPASSWORD=password), capture_output=True, text=True, timeout=60)
    return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())


def cluster_roles():
    """Roles and privileges through the gateway land on every shard: a role
    granted SELECT reads a sharded table (each shard checks it), and an
    ungranted write is refused."""
    on_shards = lambda name: [psql(PG[n], f"SELECT count(*) FROM rdb_roles WHERE name = '{name}'")[1] for n in SHARDS]
    code, out = psql(GW, "CREATE ROLE e2e_app LOGIN PASSWORD 'app-pass-123'")
    check("roles: CREATE ROLE through the gateway", code == 0, out)
    check("  ...on every shard", on_shards("e2e_app") == ["1"] * len(SHARDS), on_shards("e2e_app"))
    code, out = psql(GW, "GRANT SELECT ON orders TO e2e_app")
    check("  ...GRANT through the gateway", code == 0, out)
    code, out = as_role(GW, "e2e_app", "app-pass-123", "SELECT count(*) FROM orders")
    want = psql(GW, "SELECT count(*) FROM orders")[1]
    check("  ...the role reads a sharded table on every shard", (code, out) == (0, want), (out, want))
    code, out = as_role(GW, "e2e_app", "app-pass-123", "INSERT INTO orders (id, store, v) VALUES (7999, 1, 1)")
    check("  ...an ungranted write is refused", code != 0 and ("permission" in out or "42501" in out), out)
    code, out = psql(GW, "ALTER ROLE e2e_app PASSWORD 'new-pass-456'")
    check("  ...ALTER ROLE through the gateway", code == 0, out)
    check("  ...the old password is refused at once", as_role(GW, "e2e_app", "app-pass-123", "SELECT 1")[0] != 0,
          as_role(GW, "e2e_app", "app-pass-123", "SELECT 1"))
    check("  ...the new one logs in", as_role(GW, "e2e_app", "new-pass-456", "SELECT 1") == (0, "1"),
          as_role(GW, "e2e_app", "new-pass-456", "SELECT 1"))
    code, out = psql(GW, "BEGIN; CREATE ROLE e2e_in_block; COMMIT")
    check("  ...refused inside a transaction block", code != 0 and "transaction block" in out, out)
    # A shard that has the role already: the others took it, and the error says so.
    psql(PG[2], "CREATE ROLE e2e_dup")
    code, out = psql(GW, "CREATE ROLE e2e_dup")
    check("  ...a shard refusing after others took it is named", code != 0 and "took effect on shards" in out, out)
    check("  ...the others have it", on_shards("e2e_dup") == ["1"] * len(SHARDS), on_shards("e2e_dup"))
    code, out = psql(GW, "DROP ROLE e2e_dup")
    check("  ...DROP ROLE through the gateway", code == 0 and on_shards("e2e_dup") == ["0"] * len(SHARDS), (out, on_shards("e2e_dup")))
    code, out = psql(GW, "REVOKE SELECT ON orders FROM e2e_app")
    check("  ...REVOKE through the gateway", code == 0, out)
    code, out = as_role(GW, "e2e_app", "new-pass-456", "SELECT count(*) FROM orders")
    check("  ...and the read is refused after it", code != 0, out)
    code, out = psql(GW, "DROP ROLE e2e_app")
    check("  ...the role dropped everywhere", code == 0 and on_shards("e2e_app") == ["0"] * len(SHARDS), (out, on_shards("e2e_app")))


def stale_templates():
    """Statements sent through the gateway before their table exists leave
    templates (Home: no sharded table named) that nothing drops when the
    table is then created on the shards directly, since that moves no schema
    epoch. A shape sent before failed afterwards with RDB02 once on each
    gateway core holding it (an INSERT whose row the home shard does not own,
    a count(*) the home shard cannot answer alone); the gateway now drops the
    template and sends the statement again.
    The report's own schema: BIGINT keys, a composite primary key, a
    partition column that is not the whole key."""
    t = "stale_orders"
    inserts = [f"INSERT INTO {t} VALUES ({s}, 1, {s * 10})" for s in range(1, 31)]
    reads = {f"SELECT count(*) FROM {t}": "30", f"SELECT sum(total) FROM {t}": "4650",
             f"SELECT total FROM {t} WHERE store_id = 7": "70"}
    prepared = f"SELECT total FROM {t} WHERE store_id = $1 \\bind 11 \\g\n"
    ddl = (f"CREATE TABLE {t} (store_id BIGINT NOT NULL, id BIGINT NOT NULL, total BIGINT, "
           f"PRIMARY KEY (store_id, id)) PARTITION BY HASH (store_id)")
    # Before the table exists: every text classified once, and failing.
    before = [psql(GW, q)[0] for q in inserts + list(reads)] + [psql_script(GW, prepared)[0]]
    check("stale templates: statements before the table exists fail", all(c != 0 for c in before), before)
    on_every_shard(ddl)
    failed = []
    for q in inserts:
        code, out = psql(GW, q)
        if code != 0:
            failed.append((q, out))
    check("stale templates: every INSERT sent before the CREATE lands after it", not failed, failed[:3])
    counts = []
    for n in SHARDS:
        code, out = psql(PG[n], f"SET rdb.shard_part = on; SELECT count(*) FROM {t}")
        counts.append(int(out.splitlines()[-1]) if code == 0 else -1)
    check("stale templates: each row on one shard, the shards together hold all 30", sum(counts) == 30 and min(counts) > 0, counts)
    for q, want in reads.items():
        got = psql(GW, q)
        check(f"stale templates: {q}", got == (0, want), got)
    got = psql_script(GW, prepared)
    check("stale templates: a prepared keyed read", got == (0, "110"), got)
    # The texts are routed right from now on, not refused and sent again.
    # Once more: a core that still holds its own stale copy (the per-core
    # level) refutes it there and sends again, unseen by the client.
    again = [psql(GW, q) == (0, want) for q, want in reads.items()] + [psql_script(GW, prepared) == (0, "110")]
    check("stale templates: the reads again", all(again), again)
    # Gone again: shard 3 joins later with only orders and stores, and a
    # rebalance moving this table's blocks onto it would find no table there.
    for n in SHARDS:
        code, out = psql(PG[n], f"DROP TABLE {t}")
        if code != 0:
            sys.exit(f"shard {n}: DROP TABLE {t}: {out}")


def hand_off():
    """The hand-off of a tenant move from shard 0 to shard 3: the new map
    goes on the destination, then the source, then the rest. Between the
    first two the shards disagree on who owns the tenant; a fan-out
    answered there would count its rows twice or not at all. A read hammered
    through that window (held open 300 ms) answers every time, exactly. A
    tool killed in it leaves the hand-off recorded (status handing-off):
    reads meanwhile are exact or a retryable refusal, never wrong, and the
    same command run again finishes it."""
    tables = ("ghost_a", "ghost_b", "ghost_r", "orders")
    want = {"SELECT count(*) FROM orders": psql(GW, "SELECT count(*) FROM orders"),
            "SELECT count(*), sum(v) FROM orders": psql(GW, "SELECT count(*), sum(v) FROM orders")}
    if any(code != 0 for code, _ in want.values()):
        check("hand-off: the reads to compare with", False, want)
        return
    code, out = psql(PG[0], "SET rdb.shard_part = on; SELECT id FROM ghost_a ORDER BY id LIMIT 2")
    keys = out.splitlines()[-2:] if code == 0 else []
    if len(keys) != 2:
        check("hand-off: two tenants on shard 0", False, out)
        return
    for key in keys:
        for t in tables:
            code, out = psql(PG[0], f"ALTER TABLE {t} ISOLATE KEY (id = {key})")
            if code != 0:
                check(f"hand-off: ISOLATE KEY on shard 0 for {t}", False, out)
                return

    def move(key, map_in, n, fail=None):
        args = [RDB_SHARD, "move-tenant", "--map", map_in, "--key", key, "--key-type", "int", "--to", "3", "--online",
                "--out", f"{WORK}/handoff{n}.map", "--state", f"{WORK}/handoff{n}.state", "--user", "rasterized",
                "--database", "postgres"]
        for t in tables:
            args += ["--table", f"{t}:id"]
        for i in ALL:
            args += ["--native", f"{i}=127.0.0.1:{RDB[i]}"]
        env = dict(ENV, RDB_PASSWORD="pw")
        if fail:
            env["RDB_SHARD_FAIL"] = fail
        return subprocess.run(args, env=env, capture_output=True, text=True, timeout=600)

    def hammer(name, n=600):
        qs = list(want)
        return psql_script_bg(GW, "".join(f"{qs[i % len(qs)]};\n" for i in range(n)), name), [want[qs[i % len(qs)]][1] for i in range(n)]

    def wrong(proc, expected):
        out, _ = proc.communicate(timeout=600)
        lines = out.splitlines()
        answers = [l for l in lines if "ERROR" not in l and not l.startswith("psql:")]
        errors = [l for l in lines if "ERROR" in l]
        allowed = set(expected)
        return [a for a in answers if a not in allowed], errors, len(answers)

    # 1. The window held open: every answer exact, none refused. Meanwhile
    # the moving tenant's row is updated over and over: an update in flight
    # when the source was fenced must not be lost behind the move.
    v_before = int(psql(GW, f"SELECT v FROM ghost_a WHERE id = {keys[0]}")[1])
    writer = psql_script_bg(GW, "".join(f"UPDATE ghost_a SET v = v + 1 WHERE id = {keys[0]};\n" for _ in range(1500)), "updater")
    proc, expected = hammer("hammer1", 6000)
    time.sleep(0.3)
    r = move(keys[0], f"{WORK}/tenant.map", 1, "after-install:destination:sleep300")
    # Started before the move and still going after it: it read through it.
    overlapped = proc.poll() is None and writer.poll() is None
    bad, errors, answered = wrong(proc, expected)
    wout, _ = writer.communicate(timeout=600)
    updated = wout.count("UPDATE 1")
    v_after = psql(GW, f"SELECT v FROM ghost_a WHERE id = {keys[0]}")
    check("  ...the hammer and the writer ran through the whole move", overlapped, (answered, updated))
    check("  ...every update of the moving tenant kept, none twice", "UPDATE 0" not in wout and v_after == (0, str(v_before + updated)),
          (v_before, updated, v_after, [l for l in wout.splitlines() if "ERROR" in l][:3]))
    check("hand-off: a tenant move with the destination a map ahead for 300 ms", r.returncode == 0 and "moved to shard 3" in r.stdout,
          r.stdout + r.stderr)
    check("  ...a count and a sum hammered through it: every answer exact", not bad and answered > 0, (bad[:5], answered))
    check("  ...and none refused", not errors, errors[:3])

    # 2. The tool killed between the destination's install and the source's.
    r = move(keys[1], f"{WORK}/handoff1.map", 2, "after-install:destination:exit")
    check("hand-off: the tool dying after the destination's install", r.returncode == 9, r.stdout + r.stderr)
    state = open(f"{WORK}/handoff2.state").read() if os.path.exists(f"{WORK}/handoff2.state") else ""
    check("  ...leaves the hand-off recorded", "status handing-off" in state, state)
    proc, expected = hammer("hammer2", 40)
    bad, errors, answered = wrong(proc, expected)
    check("  ...meanwhile every read is exact, or refused for the moving map", not bad
          and all("57P03" in e or "moving" in e or "map epoch" in e for e in errors), (bad[:5], errors[:3]))

    # 3. The same command again finishes it.
    r = move(keys[1], f"{WORK}/handoff1.map", 2)
    check("hand-off: run again, it finishes the hand-off", r.returncode == 0 and "finished the hand-off" in r.stdout, r.stdout + r.stderr)
    state = open(f"{WORK}/handoff2.state").read()
    check("  ...recorded as moved", "status moved" in state, state)
    epochs = []
    for i in ALL:
        code, out = psql(PG[i], "SHOW SHARDS")
        mine = [l.split("|") for l in out.splitlines() if l.split("|")[1:2] == ["t"]] if code == 0 else []
        epochs.append(mine[0][6] if mine else out)
    check("  ...every shard at one map epoch", len(set(epochs)) == 1, epochs)
    got = {q: psql(GW, q) for q in want}
    check("  ...every row once, through the gateway", got == want, (want, got))
    code, out = psql(GW, f"UPDATE ghost_a SET v = v + 1 WHERE id = {keys[1]}")
    check("  ...the source unfenced: the moved tenant takes writes", code == 0, out)
    got = psql(GW, f"SELECT v FROM ghost_a WHERE id = {keys[1]}")
    check("  ...on shard 3", got == (0, str(int(keys[1]) + 1)), got)


def search():
    """A search over a sharded table: every shard ranks its own rows, and the
    gateway merges them by search_score(), which the select list need not
    show."""
    on_every_shard("CREATE TABLE notes (id INT PRIMARY KEY, kind INT NOT NULL, body search_text NOT NULL) PARTITION BY HASH (id)")
    filler = ["the ferry left late", "a quiet morning in town", "rain over the hills all day", "the market opened early"]
    for k in range(1, 81):
        if k % 8 == 0:
            body = "harbour " * (1 + k % 3) + filler[k % 4]
        elif k % 8 == 3:
            body = filler[k % 4] + " and the old harbour wall and nothing else of note happened that long day"
        else:
            body = filler[k % 4] + f" number {k}"
        code, out = psql(GW, f"INSERT INTO notes (id, kind, body) VALUES ({k}, {k % 2}, '{body}')")
        if code != 0:
            check(f"search: insert {k}", False, out)
            return
    where = "WHERE search(body, 'harbour')"
    check("search: the matches are counted across shards", psql(GW, f"SELECT count(*) FROM notes {where}") == (0, "20"),
          psql(GW, f"SELECT count(*) FROM notes {where}"))
    code, out = psql(GW, f"SELECT id, search_score() FROM notes {where}")
    scored = [(-float(l.split("|")[1]), int(l.split("|")[0])) for l in out.splitlines()] if code == 0 else []
    check("search: every match comes back with its score", len(scored) == 20 and all(-s > 0 for s, _ in scored), out)
    best = [str(i) for _, i in sorted(scored)[:5]]
    code, out = psql(GW, f"SELECT id FROM notes {where} ORDER BY search_score() DESC, id LIMIT 5")
    check("search: the best rows across shards, the score not in the list", (code, out.split()) == (0, best), (out, best))
    code, out = psql(GW, f"SELECT id, search_score() FROM notes {where} ORDER BY search_score() DESC, id LIMIT 5")
    check("  ...and with the score in the list", code == 0 and [l.split("|")[0] for l in out.splitlines()] == best, (out, best))
    code, out = psql_script(GW, "SELECT id FROM notes WHERE search(body, $1) ORDER BY search_score() DESC, id LIMIT $2 \\bind harbour 5 \\g\n")
    check("  ...and prepared", (code, out.split()) == (0, best), (out, best))
    odd = [str(i) for _, i in sorted(x for x in scored if x[1] % 2 == 1)[:3]]
    code, out = psql(GW, f"SELECT id FROM notes {where} AND kind = 1 ORDER BY search_score() DESC, id LIMIT 3")
    check("  ...and with a filter beside the search", (code, out.split()) == (0, odd), (out, odd))
    code, out = psql(GW, f"SELECT search_highlight(body) FROM notes {where} ORDER BY search_score() DESC, id LIMIT 1")
    check("search: the highlight of the best row", code == 0 and "<mark>harbour</mark>" in out, out)
    code, out = psql(GW, "SELECT id FROM notes WHERE search(body, 'harbur wall') ORDER BY search_score() DESC, id LIMIT 3")
    check("search: a typo still finds its rows on every shard", code == 0 and len(out.split()) == 3 and all(int(i) % 8 == 3 for i in out.split()), out)


def broadcast_limits():
    """A gateway that copies nothing (broadcast_max_bytes = 1) gathers the
    same join instead, with the same answer; an outer join with a reference
    table answers each of its rows once."""
    before = int(gateway_value("broadcasts_too_large", GW2) or 0)
    code, out = psql(GW2, "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = 'store3'")
    want = psql(GW, "SELECT count(*) FROM orders o JOIN stores s ON s.id = o.store WHERE s.name = 'store3'")
    check("broadcast: too large to copy, gathered instead", (code, out) == want and counter_above("broadcasts_too_large", before, GW2),
          (out, want, gateway_value("broadcasts_too_large", GW2)))
    code, out = psql(GW, "SELECT count(*) FROM ref_copy r LEFT JOIN orders o ON o.id = r.id + 100000")
    check("  ...an outer join with a reference table counts each of its rows once", (code, out) == (0, "40"), out)


def config_api(tls, cmap):
    """The configuration API end to end: the token, every read, a setting
    stored, applied at the next start and kept across it, its removal, the
    audit log; with the enterprise gateway, a customer's hosting and route
    under its shard, and a pause that holds only that customer."""
    # The token: none, a wrong one, and nothing changes without it.
    code, _ = api("GET", "/v1/health", token=False)
    check("config API: no token is refused", code == 401, code)
    code, _ = api("PUT", "/v1/settings/unrouted", {"value": "refuse"}, token="not-the-token")
    check("  ...a wrong token is refused", code == 401, code)
    code, body = api("GET", "/v1/settings")
    check("  ...and changed nothing", code == 200 and not any(x["name"] == "unrouted" for x in body["settings"]), body)
    # Reads.
    check("  ...health", api("GET", "/v1/health") == (200, {"ok": True}), api("GET", "/v1/health"))
    code, body = api("GET", "/v1/shards")
    check("  ...the map: its shards and epoch", code == 200 and sorted(s["id"] for s in body["shards"]) == sorted(SHARDS) and body["epoch"] >= 1, body)
    code, body = api("GET", "/v1/gateway")
    check("  ...SHOW GATEWAY as an object", code == 200 and isinstance(body, dict) and len(body) > 5, body)
    code, body = api("GET", "/v1/no/such/path")
    check("  ...an unknown path is 404", code == 404, (code, body))
    # A setting that does not read as a config line is refused, not stored.
    code, body = api("PUT", "/v1/settings/unrouted", {"value": "sideways"})
    check("  ...a bad value is refused", code == 400, (code, body))
    code, body = api("PUT", "/v1/settings/no_such_setting", {"value": "1"})
    check("  ...an unknown setting is refused", code == 400, (code, body))
    # Stored, then applied at the next start, and kept.
    check("  ...the session default before", psql(GW, "SHOW rdb.unrouted") == (0, "fan_out"), psql(GW, "SHOW rdb.unrouted"))
    code, body = api("PUT", "/v1/settings/unrouted", {"value": "refuse"})
    check("  ...a setting is stored", code == 200 and body.get("value") == "refuse", (code, body))
    check("  ...but not applied before a restart", psql(GW, "SHOW rdb.unrouted") == (0, "fan_out"), psql(GW, "SHOW rdb.unrouted"))
    restart_gateway(tls, cmap)
    check("  ...applied after a restart, over the config file", psql(GW, "SHOW rdb.unrouted") == (0, "refuse"), psql(GW, "SHOW rdb.unrouted"))
    code, out = psql(GW, "SELECT count(*) FROM orders")
    check("  ...and acted on: a keyless read is refused", code != 0, out)
    code, body = api("GET", "/v1/settings")
    check("  ...kept in the local store across the restart",
          code == 200 and {"name": "unrouted", "value": "refuse"} in body["settings"], body)
    code, body = api("DELETE", "/v1/settings/unrouted")
    check("  ...forgotten on DELETE", code == 200, (code, body))
    code, body = api("DELETE", "/v1/settings/unrouted")
    check("  ...a second DELETE is 404", code == 404, (code, body))
    restart_gateway(tls, cmap)
    check("  ...and the config file's value is back", psql(GW, "SHOW rdb.unrouted") == (0, "fan_out"), psql(GW, "SHOW rdb.unrouted"))
    # The audit log: each change, newest first; refused requests too.
    code, body = api("GET", "/v1/audit?limit=50")
    seen = [(a["method"], a["path"], a["status"]) for a in body.get("audit", [])] if code == 200 else []
    check("  ...the audit log has the PUT and the DELETE",
          ("PUT", "/v1/settings/unrouted", 200) in seen and ("DELETE", "/v1/settings/unrouted", 200) in seen, seen)
    check("  ...and the refused change", ("PUT", "/v1/settings/unrouted", 400) in seen, seen)
    if not ENTERPRISE:
        return
    # Routes live under their shard, and act at the role's next login.
    code, body = api("PUT", "/v1/shards/99/routes/postgres/nobody_yet", {"state": "open"})
    check("enterprise API: a route to a shard not in the map is refused", code == 404, (code, body))
    code, body = api("PUT", "/v1/shards/1/routes/acme/acme_app", {"state": "sideways"})
    check("  ...a state other than open or paused is refused", code == 400, (code, body))
    if not ENTERPRISE_CORE:
        print("SKIP   ...a customer's hosting and logins: set CLUSTER_ENTERPRISE_CORE to the enterprise server binary", flush=True)
        return
    # A customer as a provisioning service makes one on a shard that is not
    # in strict tenant mode: its database and role there, then hosted and
    # routed through the API.
    def on(n, db, sql):
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(PG[n]), "-U", "rasterized", "-d", db, "-At", "-v", "ON_ERROR_STOP=1",
                            "-c", sql], env=ENV, capture_output=True, text=True, timeout=30)
        return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())
    made = [on(1, "postgres", "CREATE DATABASE acme"),
            on(1, "acme", "CREATE ROLE acme_app LOGIN PASSWORD 'acme-password-123'"),
            on(1, "acme", "GRANT ALL ON DATABASE acme TO acme_app"),
            on(1, "acme", "GRANT CREATE ON SCHEMA public TO acme_app")]
    check("  ...a customer's database and role made on shard 1", all(c == 0 for c, _ in made), made)
    code, body = api("PUT", "/v1/shards/1/hosted/acme/acme_app")
    check("  ...hosted there", code == 200 and body.get("hosted") is True, (code, body))
    code, body = api("PUT", "/v1/shards/1/routes/acme/acme_app", {"state": "open"})
    check("  ...and routed", code == 200 and body.get("state") == "open" and body.get("shard") == 1, (code, body))
    code, body = api("GET", "/v1/shards/1/routes")
    check("  ...the route is listed under shard 1",
          code == 200 and any(r["database"] == "acme" and r["role"] == "acme_app" and r["state"] == "open" for r in body["routes"]), body)
    code, body = api("GET", "/v1/shards/2/routes")
    check("  ...and not under shard 2", code == 200 and not any(r["database"] == "acme" for r in body["routes"]), body)
    env = dict(ENV, PGPASSWORD="acme-password-123")
    def as_customer(sql, timeout=60):
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(GW), "-U", "acme_app", "-d", "acme", "-At", "-v", "ON_ERROR_STOP=1",
                            "-c", sql], env=env, capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())
    code, out = as_customer("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT NOT NULL)")
    check("  ...the customer logs in through the gateway and makes a table", code == 0, out)
    as_customer("INSERT INTO notes (id, body) VALUES (1, 'hello')")
    check("  ...reads its own row back", as_customer("SELECT body FROM notes WHERE id = 1") == (0, "hello"), as_customer("SELECT body FROM notes"))
    on_shard = {n: subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(PG[n]), "-U", "rasterized", "-d", "acme", "-At", "-c",
                                   "SELECT count(*) FROM notes"], env=ENV, capture_output=True, text=True, timeout=30) for n in SHARDS}
    check("  ...and the table is on shard 1 only",
          on_shard[1].returncode == 0 and on_shard[1].stdout.strip() == "1" and all(on_shard[n].returncode != 0 for n in SHARDS if n != 1),
          {n: (r.returncode, (r.stdout or r.stderr).strip()[:80]) for n, r in on_shard.items()})
    # Paused: this route's logins wait, everyone else's do not.
    code, body = api("PUT", "/v1/shards/1/routes/acme/acme_app", {"state": "paused", "drain_secs": 5})
    check("  ...a route paused, its sessions drained", code == 200 and body.get("state") == "paused" and body.get("drained") is True, (code, body))
    t0 = time.time()
    check("  ...the operator's own login does not wait on it", psql(GW, "SELECT 1") == (0, "1") and time.time() - t0 < 2, time.time() - t0)
    restart_gateway(tls, cmap)
    code, body = api("GET", "/v1/shards/1/routes")
    check("  ...still paused after a restart (kept in the store)",
          code == 200 and any(r["database"] == "acme" and r["state"] == "paused" for r in body["routes"]), body)
    import threading
    threading.Timer(2.0, lambda: api("PUT", "/v1/shards/1/routes/acme/acme_app", {"state": "open"})).start()
    t0 = time.time()
    code, out = as_customer("SELECT body FROM notes WHERE id = 1", timeout=60)
    waited = time.time() - t0
    check("  ...a login while paused waits, then gets in once it opens", (code, out) == (0, "hello") and waited >= 1.5, (code, out, waited))
    code, body = api("DELETE", "/v1/shards/2/routes/acme/acme_app")
    check("  ...a route is removed only under its own shard", code == 404, (code, body))
    code, body = api("DELETE", "/v1/shards/1/routes/acme/acme_app")
    check("  ...a route removed", code == 200, (code, body))
    code, body = api("DELETE", "/v1/shards/1/hosted/acme/acme_app")
    check("  ...no longer hosted", code == 200 and body.get("hosted") is False, (code, body))


def database_limits(tls, cmap):
    """Per-database fair use (the gateway's limits.rs): a database's session
    cap refuses its next login and no other database's; its statement cap
    makes statements wait their turn, and refuses one that waited too long
    (53400) while another database goes on; and the limits reach a second
    gateway through the route sync (rdb-cloud sync-routes)."""
    if not (ENTERPRISE and ENTERPRISE_CORE):
        print("SKIP  database limits: set CLUSTER_ENTERPRISE and CLUSTER_ENTERPRISE_CORE", flush=True)
        return
    import json, select, threading
    def on(n, db, sql):
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(PG[n]), "-U", "rasterized", "-d", db, "-At", "-v", "ON_ERROR_STOP=1",
                            "-c", sql], env=ENV, capture_output=True, text=True, timeout=30)
        return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())
    pw = {"quota": "quota-password-123", "other": "other-password-123"}
    for db in pw:
        made = [on(1, "postgres", f"CREATE DATABASE {db}"),
                on(1, db, f"CREATE ROLE {db}_app LOGIN PASSWORD '{pw[db]}'"),
                on(1, db, f"GRANT ALL ON DATABASE {db} TO {db}_app")]
        hosted = api("PUT", f"/v1/shards/1/hosted/{db}/{db}_app")
        routed = api("PUT", f"/v1/shards/1/routes/{db}/{db}_app", {"state": "open"})
        check(f"database limits: customer {db} made, hosted and routed", all(c == 0 for c, _ in made) and hosted[0] == 200 and routed[0] == 200, (made, hosted, routed))
    def run(db, sql, port=GW, timeout=60):
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(port), "-U", f"{db}_app", "-d", db, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql],
                           env=dict(ENV, PGPASSWORD=pw[db]), capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())
    def hold(db):
        """A session of db kept open (psql reading its stdin): the process, once it answered."""
        p = subprocess.Popen(["psql", "-h", "127.0.0.1", "-p", str(GW), "-U", f"{db}_app", "-d", db, "-At"], env=dict(ENV, PGPASSWORD=pw[db]),
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        p.stdin.write("SELECT 41 + 1;\n")
        p.stdin.flush()
        ready, _, _ = select.select([p.stdout], [], [], 20)
        return p, (p.stdout.readline().strip() if ready else None)
    def release(ps):
        for p in ps:
            try:
                p.stdin.close()
                p.wait(timeout=10)
            except Exception:
                p.kill()
    def limits(db, port=API):
        global API
        saved, API = API, port
        try:
            return api("GET", f"/v1/databases/{db}/limits")
        finally:
            API = saved

    # The API: defaults (unlimited), a body checked, a value kept.
    code, body = limits("quota")
    check("  ...with no limits of its own, the defaults: unlimited", code == 200 and body["max_sessions"] == 0 and body["max_in_flight"] == 0 and body["own"] is None, (code, body))
    code, body = api("PUT", "/v1/databases/quota/limits", {"max_sessions": "two"})
    check("  ...a limit that is not a number is refused", code == 400, (code, body))
    code, body = api("PUT", "/v1/databases/quota/limits", {"sessions": 2})
    check("  ...an unknown limit is refused", code == 400, (code, body))
    code, body = api("PUT", "/v1/databases/quota/limits", {"max_sessions": 2})
    check("  ...two sessions for quota", code == 200 and body["max_sessions"] == 2 and body["own"]["max_sessions"] == 2, (code, body))

    # Sessions: the third login of quota is refused, other's is not.
    held = [hold("quota"), hold("quota")]
    check("  ...two quota sessions open", all(a == "42" for _, a in held), [a for _, a in held])
    code, out = run("quota", "SELECT 1")
    check("  ...a third is refused: too many connections for database", code != 0 and "too many connections for database" in out, (code, out))
    check("  ...another database logs in meanwhile", run("other", "SELECT 1") == (0, "1"), run("other", "SELECT 1"))
    code, body = limits("quota")
    check("  ...the API counts 2 sessions and the refused login", code == 200 and body["sessions"] == 2 and body["refused_logins"] >= 1, body)
    release([p for p, _ in held[:1]])
    end = time.time() + 10
    while time.time() < end and limits("quota")[1]["sessions"] != 1:
        time.sleep(0.2)
    check("  ...one closed: a login gets in again", run("quota", "SELECT 1") == (0, "1"), run("quota", "SELECT 1"))
    release([p for p, _ in held[1:]])

    # Statements: under a cap of 1, four half-second statements take their
    # turns; with the cap off they run together.
    def together(db, n, sql):
        outs = [None] * n
        def one(i):
            outs[i] = run(db, sql)
        threads = [threading.Thread(target=one, args=(i,)) for i in range(n)]
        t0 = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return time.time() - t0, outs
    api("PUT", "/v1/databases/quota/limits", {"max_sessions": 20, "max_in_flight": 0})
    free, outs = together("quota", 4, "SELECT pg_sleep(0.5)")
    check("  ...with no statement cap, four half-second statements run together", all(c == 0 for c, _ in outs) and free < 1.5, (free, outs))
    api("PUT", "/v1/databases/quota/limits", {"max_sessions": 20, "max_in_flight": 1, "wait_ms": 10000})
    before = limits("quota")[1]["waited"]
    capped, outs = together("quota", 4, "SELECT pg_sleep(0.5)")
    waited = limits("quota")[1]["waited"] - before
    check("  ...under a cap of 1 they take turns, none refused", all(c == 0 for c, _ in outs) and capped >= 1.9 and waited >= 3, (capped, waited, outs))

    # A statement that waits longer than its database's wait is refused
    # (53400) and had no effect; another database is not held up.
    api("PUT", "/v1/databases/quota/limits", {"max_sessions": 20, "max_in_flight": 1, "wait_ms": 300})
    long = threading.Thread(target=lambda: run("quota", "SELECT pg_sleep(2)"))
    long.start()
    time.sleep(0.5)
    t0 = time.time()
    code, out = run("quota", "SELECT 7")
    took = time.time() - t0
    check("  ...a statement that waited past wait_ms is refused: too many statements in flight", code != 0 and "too many statements in flight" in out and took < 1.8, (code, out, took))
    t0 = time.time()
    other = run("other", "SELECT 8")
    check("  ...while quota is at its cap, another database answers at once", other == (0, "8") and time.time() - t0 < 1.5, (other, time.time() - t0))
    long.join()
    code, body = limits("quota")
    check("  ...the API counts the refused statement", code == 200 and body["refused_statements"] >= 1 and body["in_flight"] == 0, body)

    # Kept in the store: back after a restart.
    restart_gateway(tls, cmap)
    code, body = limits("quota")
    check("  ...kept across a restart", code == 200 and body["own"] == {"max_sessions": 20, "max_in_flight": 1, "wait_ms": 300}, (code, body))
    code, body = api("GET", "/v1/databases/limits")
    check("  ...and listed", code == 200 and any(d["database"] == "quota" and d["max_in_flight"] == 1 for d in body["databases"]), body)

    # A second gateway: the route sync copies quota's limits there.
    if not RDB_CLOUD:
        print("SKIP  database limits on a second gateway: set CLUSTER_RDB_CLOUD to rdb-cloud", flush=True)
    else:
        conf = f"{WORK}/gateway_m.conf"
        with open(conf, "w") as f:
            f.write(f"""listen = 127.0.0.1:{GW_M}
workers = 2
map = {cmap}
home_shard = 0
shard_trust = ca:{tls}/ca.pem
shard_cert = {tls}/gateway.pem
shard_key = {tls}/gateway.key
auth = scram
unrouted = fan_out
two_phase = on
api_listen = 127.0.0.1:{API_M}
api_token_file = {WORK}/api.token
config_dir = {WORK}/gateway_m_config
user_routing = prefer
""")
        procs["gateway_m"] = subprocess.Popen([ENTERPRISE, "--config", conf], stdout=open(f"{WORK}/gateway_m.log", "ab"), stderr=subprocess.STDOUT)
        up(GW_M, "the second gateway")
        end = time.time() + 30
        while time.time() < end and limits("quota", API_M)[0] != 200:
            time.sleep(0.3)
        code, body = limits("quota", API_M)
        check("database limits: the second gateway starts with quota at the defaults", code == 200 and body["own"] is None, (code, body))
        def sync():
            r = subprocess.run([RDB_CLOUD, "--api", f"http://127.0.0.1:{API}", "sync-routes", f"http://127.0.0.1:{API_M}"],
                               env=dict(os.environ, RDB_CLOUD_TOKEN=API_TOKEN), capture_output=True, text=True, timeout=120)
            try:
                return r.returncode, json.loads(r.stdout)
            except ValueError:
                return r.returncode, (r.stdout + r.stderr).strip()
        code, out = sync()
        check("  ...the route sync puts quota's limits there", code == 0 and "quota" in out.get("limits_put", []), (code, out))
        code, body = limits("quota", API_M)
        check("  ...the same limits on the second gateway", code == 200 and body["own"] == {"max_sessions": 20, "max_in_flight": 1, "wait_ms": 300}, (code, body))
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(GW_M), "-U", "quota_app", "-d", "quota", "-At", "-c", "SELECT 9"],
                           env=dict(ENV, PGPASSWORD=pw["quota"]), capture_output=True, text=True, timeout=60)
        check("  ...quota logs in through it (its route came too)", r.returncode == 0 and r.stdout.strip() == "9", (r.returncode, r.stdout, r.stderr))
        api("DELETE", "/v1/databases/quota/limits")
        code, out = sync()
        check("  ...a removal reaches it at the next sync", code == 0 and "quota" in out.get("limits_deleted", []) and limits("quota", API_M)[1]["own"] is None, (code, out, limits("quota", API_M)))
        procs["gateway_m"].terminate()
        try:
            procs["gateway_m"].wait(timeout=30)
        except subprocess.TimeoutExpired:
            procs["gateway_m"].kill()
    # Back to the defaults; the customers' routes go.
    code, body = api("DELETE", "/v1/databases/quota/limits")
    check("database limits: DELETE puts quota back on the defaults", code == 200 and body["own"] is None and body["max_in_flight"] == 0, (code, body))
    for db in pw:
        api("DELETE", f"/v1/shards/1/routes/{db}/{db}_app")
        api("DELETE", f"/v1/shards/1/hosted/{db}/{db}_app")


def tenant_roles():
    """A tenant's managed roles through the configuration API (the enterprise
    gateway's roles module): made with grants on named tables, listed, held
    to exactly those grants at the shard, narrowed, widened to every table
    (and the owner's later ones), dropped; what the API refuses; and that no
    password reaches a log. Needs CLUSTER_TENANTS=1 with the enterprise
    gateway and server."""
    if not (ENTERPRISE and ENTERPRISE_CORE and TENANTS):
        print("SKIP  tenant roles: set CLUSTER_TENANTS=1, CLUSTER_ENTERPRISE and CLUSTER_ENTERPRISE_CORE", flush=True)
        return
    def sql_as(db, role, password, sql, timeout=60):
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(GW), "-U", role, "-d", db, "-At", "-v", "ON_ERROR_STOP=1", "-c", sql],
                           env=dict(ENV, PGPASSWORD=password), capture_output=True, text=True, timeout=timeout)
        return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())
    OWNER_PW, APP_PW, APP_PW2 = "owner-Password-e2e-1", "app-Password-e2e-1", "app-Password-e2e-2"
    T = "/v1/shards/1/tenants"
    code, body = api("POST", T, {"name": "rolesco", "owner": "rolesco_owner", "password": OWNER_PW})
    check("tenant roles: a tenant made on shard 1", code == 201 and body.get("owner") == "rolesco_owner", (code, body))
    made = [api("PUT", "/v1/shards/1/hosted/rolesco/*")[0], api("PUT", "/v1/shards/1/routes/rolesco/*", {"state": "open"})[0]]
    check("  ...hosted and routed as a database (*)", made == [200, 200], made)
    owner = lambda sql: sql_as("rolesco", "rolesco_owner", OWNER_PW, sql)
    made = [owner("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT NOT NULL)"), owner("CREATE TABLE orders (id INT PRIMARY KEY, v INT NOT NULL)"),
            owner("CREATE TABLE \"Items\" (id SERIAL PRIMARY KEY, name TEXT NOT NULL)"), owner("CREATE VIEW notes_v AS SELECT id FROM notes"),
            owner("INSERT INTO notes (id, body) VALUES (1, 'hello')"), owner("INSERT INTO orders (id, v) VALUES (1, 10)")]
    check("  ...its owner makes tables through the gateway", all(c == 0 for c, _ in made), made)

    R = f"{T}/rolesco/roles"
    grants = lambda *pairs: [{"table": t, "privileges": list(p)} for t, p in pairs]
    # What is refused, before anything is made.
    new = {"password": APP_PW, "grants": grants(("notes", ["SELECT"]))}
    for name, path, body, want in [
        ("the owner", f"{R}/rolesco_owner", new, 403),
        ("the operator's role", f"{R}/rasterized", new, 403),
        ("a name that is not plain", f"{R}/app-1", new, 400),
        ("a reserved name", f"{R}/public", new, 400),
        ("a body that asks for superuser", f"{R}/app", dict(new, superuser=True), 400),
        ("a new role without a password", f"{R}/app", {"grants": []}, 400),
        ("a short password", f"{R}/app", {"password": "short", "grants": []}, 400),
        ("a table the database does not have", f"{R}/app", dict(new, grants=grants(("nosuch", ["SELECT"]))), 400),
        ("an engine catalogue as a table", f"{R}/app", dict(new, grants=grants(("rdb_roles", ["SELECT"]))), 400),
        ("an unknown privilege", f"{R}/app", dict(new, grants=grants(("notes", ["OWNER"]))), 400),
        ("more than 200 grants", f"{R}/app", dict(new, grants=grants(*[("notes", ["SELECT"])] * 201)), 400),
        ("a tenant the shard does not have", f"{T}/nosuchco/roles/app", new, 404),
        ("the operator's database", f"{T}/postgres/roles/app", new, 400),
    ]:
        code, out = api("PUT", path, body)
        check(f"  ...refused: {name}", code == want and "error" in out, (code, out))
    code, body = api("GET", R)
    check("  ...and none of it made a role", code == 200 and sorted(r["name"] for r in body["roles"]) == ["rasterized", "rolesco_owner"], (code, body))
    check("  ...GET: the tables, the views, the privileges, the owner",
          code == 200 and body["tables"] == ["Items", "notes", "orders"] and body["views"] == ["notes_v"] and body["owner"] == "rolesco_owner"
          and body["privileges"] == ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"], (code, body))

    # Made, with grants on one table.
    code, body = api("PUT", f"{R}/app", {"password": APP_PW, "grants": grants(("notes", ["SELECT", "INSERT"])),
                                         "connection_limit": 5, "valid_until": "2099-01-01T00:00:00Z"})
    check("tenant roles: a role made with SELECT, INSERT on one table",
          code == 200 and body.get("created") is True and body.get("grants") == grants(("notes", ["SELECT", "INSERT"]))
          and body.get("superuser") is False and body.get("create_role") is False and body.get("owner") is False and body.get("login") is True
          and body.get("connection_limit") == 5 and body.get("valid_until") == "2099-01-01T00:00:00Z" and body.get("hosted") is True, (code, body))
    check("  ...routed by the database's * route, none of its own", code == 200 and body.get("route") == {"shard": 1, "state": "open", "via": "*"}, body)
    code, body = api("GET", R)
    listed = {r["name"]: r for r in body["roles"]} if code == 200 else {}
    check("  ...GET shows it and its grants", listed.get("app", {}).get("grants") == grants(("notes", ["SELECT", "INSERT"])), (code, body))
    check("  ...and the owner as the owner, the operator as a superuser",
          listed.get("rolesco_owner", {}).get("owner") is True and listed.get("rasterized", {}).get("superuser") is True
          and listed.get("rolesco_owner", {}).get("owns") == ["Items", "notes", "notes_v", "orders"], listed)
    app = lambda sql, pw=APP_PW: sql_as("rolesco", "app", pw, sql)
    denied = lambda r: r[0] != 0 and "permission denied" in r[1]
    check("  ...it reads the table it was granted", app("SELECT body FROM notes WHERE id = 1") == (0, "hello"), app("SELECT body FROM notes WHERE id = 1"))
    check("  ...and inserts into it", app("INSERT INTO notes (id, body) VALUES (2, 'from app')")[0] == 0, app("SELECT count(*) FROM notes"))
    for what, sql in [("UPDATE it", "UPDATE notes SET body = 'x' WHERE id = 1"), ("DELETE from it", "DELETE FROM notes WHERE id = 1"),
                      ("TRUNCATE it", "TRUNCATE notes"), ("read another table", "SELECT v FROM orders"), ("write another table", "INSERT INTO orders (id, v) VALUES (9, 9)"),
                      ("read a view over its own table", "SELECT id FROM notes_v"), ("read a third table", "SELECT name FROM \"Items\""),
                      ("drop a table", "DROP TABLE orders"), ("alter its table", "ALTER TABLE notes ADD COLUMN extra INT"),
                      ("make a role", "CREATE ROLE sidekick LOGIN PASSWORD 'sidekick-password-1'"), ("make itself a superuser", "ALTER ROLE app SUPERUSER"),
                      ("grant itself more", "GRANT ALL ON orders TO app"), ("read the role catalogue", "SELECT * FROM rdb_roles"),
                      ("read the privilege catalogue", "SELECT * FROM __rdb_acl"), ("make a database", "CREATE DATABASE elsewhere"),
                      ("drop its tenant", "DROP TENANT rolesco"), ("set a server setting", "SET CONFIG roles.create_database_roles = all")]:
        r = app(sql)
        check(f"  ...refused to {what}", r[0] != 0, r)
    check("  ...the refusals are privilege refusals", denied(app("SELECT v FROM orders")) and denied(app("UPDATE notes SET body = 'x'")), app("SELECT v FROM orders"))
    check("  ...the owner's rows are as they were", owner("SELECT body FROM notes WHERE id = 1") == (0, "hello") and owner("SELECT count(*) FROM orders") == (0, "1"), owner("SELECT count(*) FROM orders"))
    r = sql_as("postgres", "app", APP_PW, "SELECT 1")
    check("  ...it has no login in the operator's database", r[0] != 0, r)
    r = sql_as("rolesco", "app", "not-the-password-1", "SELECT 1")
    check("  ...a wrong password is refused", r[0] != 0, r)

    # Narrowed: exactly the new set, with no password in the call.
    code, body = api("PUT", f"{R}/app", {"grants": grants(("orders", ["SELECT"]))})
    check("tenant roles: grants narrowed to another table, no password sent",
          code == 200 and body.get("created") is False and body.get("grants") == grants(("orders", ["SELECT"])) and body.get("connection_limit") == 5, (code, body))
    check("  ...the table it lost is refused", denied(app("SELECT body FROM notes")) and denied(app("INSERT INTO notes (id, body) VALUES (3, 'no')")), app("SELECT body FROM notes"))
    check("  ...the table it gained is read", app("SELECT v FROM orders WHERE id = 1") == (0, "10"), app("SELECT v FROM orders WHERE id = 1"))
    check("  ...and only read", denied(app("UPDATE orders SET v = 0")), app("UPDATE orders SET v = 0"))
    code, again = api("PUT", f"{R}/app", {"grants": grants(("orders", ["SELECT"]))})
    check("  ...the same call again (another gateway's) changes nothing", code == 200 and again.get("grants") == body.get("grants") and again.get("created") is False, (code, again))

    # "*": every table and view now, and the owner's later ones.
    code, body = api("PUT", f"{R}/app", {"grants": grants(("*", ["SELECT"]), ("notes", ["UPDATE"]))})
    want = grants(("Items", ["SELECT"]), ("notes", ["SELECT", "UPDATE"]), ("notes_v", ["SELECT"]), ("orders", ["SELECT"]), ("*", ["SELECT"]))
    check("tenant roles: * grants every table and view", code == 200 and body.get("grants") == want, (code, body))
    check("  ...all of them read", app("SELECT count(*) FROM notes")[0] == 0 and app("SELECT count(*) FROM \"Items\"") == (0, "0") and app("SELECT id FROM notes_v WHERE id = 1") == (0, "1"),
          (app("SELECT count(*) FROM \"Items\""), app("SELECT id FROM notes_v WHERE id = 1")))
    check("  ...the one named with more takes it", app("UPDATE notes SET body = 'updated' WHERE id = 2")[0] == 0 and denied(app("UPDATE orders SET v = 0")), app("UPDATE notes SET body = 'updated' WHERE id = 2"))
    made = owner("CREATE TABLE later_t (id INT PRIMARY KEY)")
    check("  ...a table the owner makes afterwards is read too", made[0] == 0 and app("SELECT count(*) FROM later_t") == (0, "0") and denied(app("INSERT INTO later_t (id) VALUES (1)")),
          (made, app("SELECT count(*) FROM later_t")))
    code, body = api("PUT", f"{R}/app", {"grants": grants(("orders", ["SELECT"]))})
    check("  ...taken back: one table again", code == 200 and body.get("grants") == grants(("orders", ["SELECT"])) and denied(app("SELECT count(*) FROM later_t")), (code, body))
    made = owner("CREATE TABLE later_u (id INT PRIMARY KEY)")
    check("  ...and the owner's next table is closed to it", made[0] == 0 and denied(app("SELECT count(*) FROM later_u")), app("SELECT count(*) FROM later_u"))

    # A new password, the limits changed, the login switched off and on.
    code, body = api("PUT", f"{R}/app", {"password": APP_PW2, "grants": grants(("orders", ["SELECT"])), "connection_limit": None, "valid_until": None})
    check("tenant roles: a new password, the limit and the expiry lifted",
          code == 200 and body.get("connection_limit") is None and body.get("valid_until") is None, (code, body))
    check("  ...the old password is refused, the new one gets in", app("SELECT 1")[0] != 0 and app("SELECT 1", APP_PW2) == (0, "1"), (app("SELECT 1"), app("SELECT 1", APP_PW2)))
    code, body = api("PUT", f"{R}/app", {"login": False, "grants": grants(("orders", ["SELECT"]))})
    check("  ...login off: it cannot log in", code == 200 and body.get("login") is False and app("SELECT 1", APP_PW2)[0] != 0, (code, body, app("SELECT 1", APP_PW2)))
    code, body = api("PUT", f"{R}/app", {"login": True, "grants": grants(("orders", ["SELECT"])), "valid_until": "2001-01-01T00:00:00Z"})
    direct = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(PG[1]), "-U", "app", "-d", "rolesco", "-At", "-c", "SELECT 1"],
                            env=dict(ENV, PGPASSWORD=APP_PW2), capture_output=True, text=True, timeout=30)
    check("  ...an expiry in the past: the shard refuses its password", code == 200 and direct.returncode != 0 and "password authentication failed" in direct.stderr,
          (code, body, direct.stdout, direct.stderr))
    # The shard checks an expiry when a session is opened on it; this
    # gateway keeps idle shard sessions (session_pool = 8) and hands the role
    # one of its own back until they idle out (30 s).
    end, r = time.time() + 45, (0, "")
    while time.time() < end:
        r = app("SELECT 1", APP_PW2)
        if r[0] != 0:
            break
        time.sleep(31)
    check("  ...and so does the gateway, once its pooled sessions of the role idled out", r[0] != 0, r)
    code, body = api("PUT", f"{R}/app", {"grants": grants(("orders", ["SELECT"])), "valid_until": None})
    check("  ...lifted: it is back", code == 200 and app("SELECT v FROM orders WHERE id = 1", APP_PW2) == (0, "10"), (code, body, app("SELECT 1", APP_PW2)))

    # A role the customer made with CREATEROLE is not one this API takes over.
    made = owner("CREATE ROLE helper LOGIN CREATEROLE PASSWORD 'helper-Password-e2e-1'")
    code, body = api("PUT", f"{R}/helper", {"grants": []})
    code2, body2 = api("DELETE", f"{R}/helper")
    check("tenant roles: a role that may create roles is left alone", made[0] == 0 and code == 409 and code2 == 409, (made, code, body, code2, body2))
    r = owner("CREATE ROLE boss SUPERUSER LOGIN PASSWORD 'boss-Password-e2e-1'")
    check("  ...and the owner cannot make a superuser", r[0] != 0, r)

    # No password in any log: the shard's, the gateway's.
    leaked = []
    for log in [f"{WORK}/shard{n}.log" for n in SHARDS] + [f"{WORK}/gateway.log"]:
        text = open(log, errors="replace").read()
        leaked += [(log, pw) for pw in (OWNER_PW, APP_PW, APP_PW2) if pw in text]
    check("tenant roles: no password in the shards' or the gateway's log", not leaked, leaked)
    code, out = psql(PG[1], "SHOW QUERIES 500")
    check("  ...nor in the shard's SHOW QUERIES", code == 0 and "ROLE \"app\"" in out and not any(pw in out for pw in (OWNER_PW, APP_PW, APP_PW2)),
          [l for l in out.splitlines() if "app-Password" in l][:3] if code == 0 else out)
    code, body = api("GET", "/v1/audit?limit=200")
    check("  ...nor in the API's audit log", code == 200 and not any(pw in str(body) for pw in (OWNER_PW, APP_PW, APP_PW2)), code)

    # Dropped: what it made goes to the owner, its login ends.
    # A new database's public schema lets no role create in it until granted.
    r = app("CREATE TABLE scratch (id INT PRIMARY KEY)", APP_PW2)
    check("tenant roles: a role not granted CREATE makes no table", r[0] != 0 and "permission denied for schema public" in r[1], r)
    r = owner("GRANT CREATE ON SCHEMA public TO app")
    check("  ...the owner grants it", r[0] == 0, r)
    r = app("CREATE TABLE scratch (id INT PRIMARY KEY)", APP_PW2)
    check("  ...and then it makes its own", r[0] == 0, r)
    code, body = api("DELETE", f"{R}/rolesco_owner")
    check("  ...DELETE refuses the owner", code == 403, (code, body))
    code, body = api("PUT", f"{R}/app", {"grants": grants(("orders", ["SELECT"]))})
    held = PgClient(GW, "app", APP_PW2, "rolesco")
    before = held.execute("SELECT v FROM orders WHERE id = 1", [], binary=False)[1]
    code, body = api("DELETE", f"{R}/app")
    try:
        after = held.execute("SELECT v FROM orders WHERE id = 1", [], binary=False)[1]
    except Exception as e:  # refused, or the connection ended
        after = str(e)
    check("  ...a connection it had open reads nothing it was granted", before == [[b"10"]] and isinstance(after, str), (before, after))
    held.sock.close()
    check("  ...the role dropped, its table given to the owner",
          code == 200 and body.get("removed") is True and body.get("existed") is True and body.get("reassigned_to_owner") == ["scratch"], (code, body))
    check("  ...its login is refused", app("SELECT 1", APP_PW2)[0] != 0, app("SELECT 1", APP_PW2))
    code, body = api("GET", R)
    listed = {r["name"]: r for r in body["roles"]} if code == 200 else {}
    check("  ...GET no longer lists it, and the owner owns its table", "app" not in listed and "scratch" in listed.get("rolesco_owner", {}).get("owns", []), (code, body))
    code, body = api("DELETE", f"{R}/app")
    check("  ...a second DELETE (another gateway's) is 200", code == 200 and body.get("existed") is False, (code, body))

    # A tenant routed by its owner's own route, not *: the role gets its own.
    code, body = api("POST", T, {"name": "rolesco2", "owner": "rolesco2_owner", "password": OWNER_PW})
    made = [code, api("PUT", "/v1/shards/1/hosted/rolesco2/rolesco2_owner")[0], api("PUT", "/v1/shards/1/routes/rolesco2/rolesco2_owner", {"state": "open"})[0]]
    check("tenant roles: a tenant routed by its owner's own route", made == [201, 200, 200], (made, body))
    made = sql_as("rolesco2", "rolesco2_owner", OWNER_PW, "CREATE TABLE t (id INT PRIMARY KEY)")
    code, body = api("PUT", f"{T}/rolesco2/roles/Reader", {"password": APP_PW, "grants": grants(("t", ["SELECT"]))})
    check("  ...a role there is hosted and gets a route of its own", made[0] == 0 and code == 200 and body.get("route") == {"shard": 1, "state": "open", "via": "role"}, (made, code, body))
    code, body = api("GET", "/v1/shards/1/routes")
    check("  ...listed under the shard", code == 200 and any(r["database"] == "rolesco2" and r["role"] == "Reader" and r["state"] == "open" for r in body["routes"]), body)
    r = sql_as("rolesco2", "Reader", APP_PW, "SELECT count(*) FROM t")
    check("  ...and it logs in through the gateway (a name kept as written)", r == (0, "0"), r)
    code, body = api("PUT", f"{T}/rolesco2/roles/reader", {"password": APP_PW, "grants": []})
    check("  ...a second role one letter case away is refused", code == 409, (code, body))
    code, body = api("DELETE", f"{T}/rolesco2/roles/Reader")
    check("  ...dropped: its route removed", code == 200 and body.get("route_removed") is True, (code, body))
    code, body = api("GET", "/v1/shards/1/routes")
    check("  ...no route left for it, the owner's kept",
          code == 200 and not any(r["role"] == "Reader" for r in body["routes"]) and any(r["role"] == "rolesco2_owner" for r in body["routes"]), body)
    r = sql_as("rolesco2", "Reader", APP_PW, "SELECT 1")
    check("  ...its login is refused", r[0] != 0, r)

    # Out again: each database drained first (a session left open, or kept
    # in the gateway's pool, holds it).
    drained = [api("PUT", "/v1/shards/1/routes/rolesco/*", {"state": "paused", "drain_secs": 20})[1].get("drained"),
               api("PUT", "/v1/shards/1/routes/rolesco2/rolesco2_owner", {"state": "paused", "drain_secs": 20})[1].get("drained")]
    check("tenant roles: both databases drained", drained == [True, True], drained)
    gone = [api("DELETE", "/v1/shards/1/routes/rolesco/*")[0], api("DELETE", "/v1/shards/1/hosted/rolesco/*")[0], api("DELETE", f"{T}/rolesco")[0],
            api("DELETE", "/v1/shards/1/routes/rolesco2/rolesco2_owner")[0], api("DELETE", "/v1/shards/1/hosted/rolesco2/rolesco2_owner")[0], api("DELETE", f"{T}/rolesco2")[0]]
    check("tenant roles: the tenants removed", gone == [200] * 6, gone)


def stop(name):
    p = procs[name]
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def rdb_shard(*args, timeout=600):
    full = [RDB_SHARD, *args, "--user", "rasterized", "--database", "postgres"]
    for n in SHARDS:
        full += ["--native", f"{n}=127.0.0.1:{RDB[n]}"]
    return subprocess.run(full, env=dict(ENV, RDB_PASSWORD="pw"), capture_output=True, text=True, timeout=timeout)


def cluster_backup(tls, cmap):
    """A consistent backup of the whole cluster, then an in-place restore of
    every shard to its point: the cluster comes back exactly as it was at the
    cut, a two-phase transaction on both sides or on neither."""
    global S3_SHARDS, S3_GEN
    start_fake_s3()
    S3_SHARDS = True
    stop("gateway")
    for n in SHARDS:
        stop(f"shard{n}")
        start_shard(n, tls, cmap)
    for n in SHARDS:
        up(PG[n], f"shard {n} with backups")
    start_gateway(tls, cmap)
    up(GW, "the gateway")
    keys = [k for k in range(7000, 7400)]
    psql(GW, "DELETE FROM orders WHERE id >= 7000 AND id < 7400")
    # Before the cut: rows on every shard, and one two-phase transaction.
    psql_script(GW, "".join(f"INSERT INTO orders (id, store, v) VALUES ({k}, 2, {k});\n" for k in range(7000, 7100)))
    code, out = psql(GW, "BEGIN; INSERT INTO orders (id, store, v) VALUES (7100, 1, 1); INSERT INTO orders (id, store, v) VALUES (7101, 1, 1); "
                         "INSERT INTO orders (id, store, v) VALUES (7102, 1, 1); INSERT INTO orders (id, store, v) VALUES (7103, 1, 1); COMMIT")
    check("cluster backup: a two-phase transaction before the cut", code == 0, out)
    want = psql(GW, "SELECT count(*), sum(v) FROM orders")
    r = rdb_shard("backup", "--map", cmap, "--out", f"{WORK}/backup.manifest", "--snapshot")
    check("  ...rdb-shard backup --snapshot", r.returncode == 0, r.stdout + r.stderr)
    manifest = open(f"{WORK}/backup.manifest").read() if r.returncode == 0 else ""
    check("  ...a manifest with every shard's point",
          all(f"shard {n} = " in manifest for n in SHARDS) and "format = rdb-cluster-backup 1" in manifest, manifest)
    # After the cut: writes, deletes, updates, another two-phase transaction.
    psql_script(GW, "".join(f"INSERT INTO orders (id, store, v) VALUES ({k}, 3, {k});\n" for k in range(7200, 7300)))
    psql(GW, "DELETE FROM orders WHERE id >= 7000 AND id < 7010")
    psql(GW, "UPDATE orders SET v = v + 1000 WHERE id >= 7010 AND id < 7020")
    psql(GW, "BEGIN; INSERT INTO orders (id, store, v) VALUES (7300, 1, 1); INSERT INTO orders (id, store, v) VALUES (7301, 1, 1); "
             "INSERT INTO orders (id, store, v) VALUES (7302, 1, 1); INSERT INTO orders (id, store, v) VALUES (7303, 1, 1); COMMIT")
    changed = psql(GW, "SELECT count(*), sum(v) FROM orders")
    check("  ...the cluster changed after the cut", changed != want, (want, changed))
    r = rdb_shard("restore", "--manifest", f"{WORK}/backup.manifest")
    check("  ...rdb-shard restore finds every point in the archives", r.returncode == 0, r.stdout + r.stderr)
    import re as _re
    points = {int(n): at for n, at in _re.findall(r"shard (\d+): --restore-to <new dir> --restore-at-time '([^']+)'", r.stdout)}
    check("  ...and names each shard's restore point", sorted(points) == sorted(SHARDS), r.stdout)
    if sorted(points) != sorted(SHARDS):
        return
    # The restore, as printed: everything stopped, each shard started once
    # with its point.
    stop("gateway")
    for n in SHARDS:
        stop(f"shard{n}")
    for n in SHARDS:
        target = f"{WORK}/s{n}.restored"
        r = subprocess.run([CORE, *s3_args(n), "--restore-to", target, "--restore-at-time", points[n]],
                           capture_output=True, text=True, timeout=600)
        check(f"  ...shard {n} restored to {points[n]}", r.returncode == 0 and os.path.isdir(target), (r.stdout + r.stderr)[-600:])
        LOCATION[n] = target
    S3_GEN += 1
    for n in SHARDS:
        start_shard(n, tls, cmap)
    for n in SHARDS:
        up(PG[n], f"shard {n} restored", secs=180)
    r = rdb_shard("resolve", "--map", cmap, "--grace", "0")
    check("  ...rdb-shard resolve after the restore", r.returncode == 0, r.stdout + r.stderr)
    start_gateway(tls, cmap)
    up(GW, "the gateway after the restore")
    got = psql(GW, "SELECT count(*), sum(v) FROM orders")
    check("  ...the cluster is as it was at the cut", got == want, (got, want))
    check("  ...rows deleted after the cut are back", psql(GW, "SELECT count(*) FROM orders WHERE id >= 7000 AND id < 7010") == (0, "10"),
          psql(GW, "SELECT count(*) FROM orders WHERE id >= 7000 AND id < 7010"))
    check("  ...rows written after it are gone", psql(GW, "SELECT count(*) FROM orders WHERE id >= 7200 AND id < 7400") == (0, "0"),
          psql(GW, "SELECT count(*) FROM orders WHERE id >= 7200 AND id < 7400"))
    per = [psql(PG[n], "SET rdb.shard_part = on; SELECT count(*) FROM orders WHERE id >= 7100 AND id < 7104")[1].splitlines()[-1] for n in SHARDS]
    check("  ...the two-phase transaction before the cut is whole, on more than one shard",
          sum(int(x) for x in per) == 4 and sum(1 for x in per if x != "0") >= 2, per)
    psql(GW, "DELETE FROM orders WHERE id >= 7000 AND id < 7400")


def gateway_value(name, port=None):
    rows = dict(l.split("|", 1) for l in psql(port or GW, "SHOW GATEWAY")[1].splitlines() if "|" in l)
    return rows.get(name)


def counter_above(name, before, port=None, secs=10):
    """Whether a SHOW GATEWAY counter passes `before` within `secs` (the
    gateway publishes its cores' counters every so often)."""
    end = time.time() + secs
    while time.time() < end:
        if int(gateway_value(name, port) or 0) > before:
            return True
        time.sleep(0.25)
    return False


def cluster_rebalance():
    """The gateway's rebalance (the studio's Shards tab): after the split
    shard 3 and shard 1 hold a sixth of the blocks each and the others a
    third, so the planner moves ranges; a run moves them online and loses
    nothing."""
    code, out = psql(GW2, "SHOW REBALANCE STATUS")
    check("rebalance: refused where rebalance_roles does not name the role", code != 0 and "rebalance_roles" in out, out)
    check("  ...idle before any run", psql(GW, "SHOW REBALANCE STATUS") == (0, "state|idle"), psql(GW, "SHOW REBALANCE STATUS"))
    before = psql(GW, "SELECT count(*), sum(v) FROM orders")
    epoch_before = int(gateway_value("map_epoch") or 0)
    # A sharded table shard 3 (joined later) does not have: the move onto it
    # is refused before anything is copied, not found mid-move with the
    # tables before it already on shard 3, where reads counted them twice.
    ghost = "CREATE TABLE ghost_r (id INT PRIMARY KEY, v INT NOT NULL) PARTITION BY HASH (id)"
    on_every_shard(ghost)
    # Keys on shard 3 are refused (no table there); the rest land.
    for k in range(1, 41):
        psql(GW, f"INSERT INTO ghost_r VALUES ({k}, {k})")
    def ghost_on(shards):
        rows, total = 0, 0
        for n in shards:
            code, out = psql(PG[n], "SET rdb.shard_part = on; SELECT count(*), coalesce(sum(v), 0) FROM ghost_r")
            c, v = out.splitlines()[-1].split("|") if code == 0 else ("-1", "0")
            rows, total = rows + int(c), total + int(v)
        return (0, f"{rows}|{total}")
    # Read on each shard that has it: a fan-out also reaches shard 3.
    ghost_before = ghost_on(SHARDS)
    code, out = psql(GW, "REBALANCE CLUSTER MAX MOVES 1")
    state, out = "running", ""
    end = time.time() + 120
    while time.time() < end:
        out = psql(GW, "SHOW REBALANCE STATUS")[1]
        state = dict(l.split("|", 1) for l in out.splitlines() if l.startswith("state|")).get("state", "?")
        if state != "running":
            break
        time.sleep(0.5)
    check("rebalance: a table missing on the destination is refused before the move", state == "failed"
          and "ghost_r on shard 3" in out and "nothing was moved" in out and "rows copied" not in out, out[-2000:])
    check("  ...nothing counted twice", psql(GW, "SELECT count(*), sum(v) FROM orders") == before and ghost_on(SHARDS) == ghost_before,
          (before, psql(GW, "SELECT count(*), sum(v) FROM orders"), ghost_before, ghost_on(SHARDS)))
    check("  ...the map did not move", int(gateway_value("map_epoch") or 0) == epoch_before, (epoch_before, gateway_value("map_epoch")))
    on_every_shard_of([3], ghost)
    code, out = psql(GW, "SHOW REBALANCE PLAN")
    moves = [l for l in out.splitlines() if l.startswith("move|")]
    loads = [l for l in out.splitlines() if l.startswith("load|")]
    check("  ...a plan: every shard's load and the moves", code == 0 and len(loads) == len(ALL) and moves, out)
    code, out = psql(GW, "REBALANCE CLUSTER MAX MOVES 1")
    check("  ...a run starts", code == 0, out)
    status = dict(l.split("|", 1) for l in psql(GW, "SHOW REBALANCE STATUS")[1].splitlines() if l.startswith("state|"))
    if status.get("state") == "running":
        code, out = psql(GW, "REBALANCE CLUSTER")
        check("  ...a second run is refused while one runs", code != 0 and "still running" in out, out)
    state, out = "running", ""
    end = time.time() + 600
    while time.time() < end:
        out = psql(GW, "SHOW REBALANCE STATUS")[1]
        state = dict(l.split("|", 1) for l in out.splitlines() if l.startswith("state|")).get("state", "?")
        if state != "running":
            break
        time.sleep(1)
    check("  ...the run finishes", state == "done", out[-3000:])
    end = time.time() + 30
    while time.time() < end and int(gateway_value("map_epoch") or 0) <= epoch_before:
        psql(GW, "SELECT count(*) FROM orders")
        time.sleep(0.5)
    check("  ...the gateway follows the moved map", int(gateway_value("map_epoch") or 0) > epoch_before,
          (epoch_before, gateway_value("map_epoch")))
    after = psql(GW, "SELECT count(*), sum(v) FROM orders")
    check("  ...every row once, through the gateway", after == before, (before, after))
    check("  ...keyed reads after the move", all(psql(GW, f"SELECT count(*) FROM orders WHERE id = {k}") == (0, "1") for k in (1, 150, 300)),
          [psql(GW, f"SELECT count(*) FROM orders WHERE id = {k}") for k in (1, 150, 300)])
    check("  ...the table that was missing, every row once", psql(GW, "SELECT count(*), sum(v) FROM ghost_r") == ghost_before,
          (ghost_before, psql(GW, "SELECT count(*), sum(v) FROM ghost_r")))


def failed_moves():
    """A move that fails between two tables, and one whose tool dies there
    (RDB_SHARD_FAIL), of one tenant from shard 0 to shard 3: the first table
    is already copied when it stops. Nothing is counted twice (a fan-out's
    part reads only what the map gives its shard, so an incoming copy is not
    read), a failed move gives its copy back, and the next run, starting
    clean, moves it. Needs rdb-shard built with `--features fault_points`
    (cargo build -p rasterizeddb_client --bin rdb-shard --features
    fault_points), which no release build has."""
    probe = subprocess.run([RDB_SHARD, "fault-points"], capture_output=True, text=True, timeout=30)
    if probe.stdout.strip() != "on":
        check("failed moves: rdb-shard injects failures (build it with --features fault_points)", False,
              (probe.stdout + probe.stderr).strip()[-300:])
        return
    for t in ("ghost_a", "ghost_b"):
        on_every_shard_of(ALL, f"CREATE TABLE {t} (id INT PRIMARY KEY, v INT NOT NULL) PARTITION BY HASH (id)")
        for k in range(1, 61):
            psql(GW, f"INSERT INTO {t} VALUES ({k}, {k})")
    # Every partitioned table: the hand-off gives the tenant's block up in
    # each, so the move names them all.
    moved = ("ghost_a", "ghost_b", "ghost_r", "orders")
    sums = lambda: [psql(GW, f"SELECT count(*), sum(v) FROM {t}") for t in moved]
    want = sums()
    code, out = psql(PG[0], "SET rdb.shard_part = on; SELECT id FROM ghost_a ORDER BY id LIMIT 1")
    if code != 0:
        check("failed moves: a key on shard 0", False, out)
        return
    key = out.splitlines()[-1]
    def move(fail=None, tables=moved):
        args = [RDB_SHARD, "move-tenant", "--map", f"{WORK}/cluster.map", "--key", key, "--key-type", "int", "--to", "3",
                "--online", "--out", f"{WORK}/tenant.map", "--state", f"{WORK}/tenant.state", "--user", "rasterized",
                "--database", "postgres"]
        for t in tables:
            args += ["--table", f"{t}:id"]
        for n in ALL:
            args += ["--native", f"{n}=127.0.0.1:{RDB[n]}"]
        env = dict(ENV, RDB_PASSWORD="pw")
        if fail:
            env["RDB_SHARD_FAIL"] = fail
        return subprocess.run(args, env=env, capture_output=True, text=True, timeout=600)
    on3 = lambda t: psql(PG[3], f"SELECT count(*) FROM {t} WHERE id = {key}")

    # Naming only some tables: the others' rows in the block would be left
    # unread, so the move is refused before anything changes.
    r = move(tables=("ghost_a", "ghost_b"))
    out = r.stdout + r.stderr
    check("failed moves: a move leaving a partitioned table out is refused before the move", r.returncode != 0
          and "move it as well (--table)" in out and "nothing was moved" in out and "rows copied" not in out, out)
    # The tenant's block shares a partition on shard 0: the hand-off could
    # not give it away, so the move is refused before anything changes.
    r = move()
    out = r.stdout + r.stderr
    check("failed moves: a tenant sharing a partition is refused before the move", r.returncode != 0
          and "ISOLATE KEY (id = " in out and "nothing was moved" in out and "rows copied" not in out, out)
    check("  ...nothing counted twice", sums() == want, (want, sums()))
    for t in moved:
        code, out = psql(PG[0], f"ALTER TABLE {t} ISOLATE KEY (id = {key})")
        if code != 0:
            check(f"failed moves: ISOLATE KEY on shard 0 for {t}", False, out)
            return

    r = move("after-table:ghost_a")
    out = r.stdout + r.stderr
    check("failed moves: a move failing after its first table", r.returncode != 0 and "ghost_a: 1 rows copied" in out
          and "The move was undone:" in out, out)
    check("  ...nothing counted twice", sums() == want, (want, sums()))
    # Given back, the span is another shard's again: read there directly,
    # it is refused (or holds nothing).
    gone = on3("ghost_a")
    check("  ...the copy is given back", gone == (0, "0") or (gone[0] != 0 and "FOREIGN" in gone[1]), gone)

    r = move("after-table:ghost_a:exit")
    out = r.stdout + r.stderr
    check("failed moves: the tool dying after the first table", r.returncode == 9 and "ghost_a: 1 rows copied" in out, out)
    check("  ...its copy left on shard 3 is not read by a fan-out", sums() == want, (want, sums()))
    check("  ...though shard 3 holds it", on3("ghost_a") == (0, "1"), on3("ghost_a"))

    r = move()
    out = r.stdout + r.stderr
    check("failed moves: the next run starts clean and moves the tenant", r.returncode == 0 and "moved to shard 3" in out, out)
    end = time.time() + 30
    while time.time() < end and sums() != want:
        time.sleep(0.5)
    check("  ...every row once, through the gateway", sums() == want, (want, sums()))
    # Read as a fan-out's part (only what the map gives the shard): shard 3
    # answers for the tenant now, and shard 0 no longer does.
    owned = lambda n, t: psql(PG[n], f"SET rdb.shard_part = on; SELECT count(*) FROM {t} WHERE id = {key}")[1].splitlines()[-1:]
    got = [owned(n, t) for n in (3, 0) for t in moved]
    check("  ...the hand-off: shard 3 answers for the tenant, shard 0 not", got == [["1"]] * len(moved) + [["0"]] * len(moved), got)
    got = [psql(GW, f"SELECT v FROM {t} WHERE id = {key}") for t in ("ghost_a", "ghost_b")]
    check("  ...keyed reads of the moved tenant", got == [(0, key), (0, key)], got)


def split_online(tls, cmap):
    """Shard 3 joins; the upper half of shard 1's range moves to it online
    while a writer keeps inserting through the gateway."""
    start_shard(3, tls, cmap)
    up(PG[3], "shard 3")
    on_every_shard_of([3], "CREATE TABLE orders (id INT PRIMARY KEY, store INT NOT NULL, v INT NOT NULL) PARTITION BY HASH (id)")
    on_every_shard_of([3], "CREATE TABLE stores (id INT PRIMARY KEY, name TEXT NOT NULL)")
    before = int(psql(GW, "SELECT count(*) FROM orders")[1])
    writer = psql_script_bg(GW, "".join(f"INSERT INTO orders (id, store, v) VALUES ({k}, 1, 1);\n" for k in range(6000, 6200)), "writer")
    args = [RDB_SHARD, "split", "--map", cmap, "--shard", "1", "--new-id", "3", "--new-addr", f"127.0.0.1:{RSHARD[3]}",
            "--new-native", f"127.0.0.1:{RDB[3]}", "--online", "--out", f"{WORK}/split.map", "--state-dir", f"{WORK}/split",
            "--table", "orders:id:int", "--user", "rasterized", "--database", "postgres"]
    for n in SHARDS:
        args += ["--native", f"{n}=127.0.0.1:{RDB[n]}"]
    r = subprocess.run(args, env=dict(ENV, RDB_PASSWORD="pw"), capture_output=True, text=True, timeout=600)
    check("rdb-shard split --online", r.returncode == 0, r.stdout + r.stderr)
    wout, _ = writer.communicate(timeout=300)
    with open(f"{WORK}/writer.out", "w") as f:
        f.write(wout)
    failed = [l for l in wout.splitlines() if "ERROR" in l]
    # A writer may see a retryable refusal at the hand-off; every other
    # insert lands.
    got = psql(GW, "SELECT count(*) FROM orders WHERE id >= 6000")
    landed = int(got[1]) if got[0] == 0 else -1
    if landed < 0:
        check("  ...a count after the split", False, got)
    detail = f"{landed} landed, {failed[:3]}"
    if landed + len(failed) != 200:
        # Which ids are missing, and what the writer was told for each.
        code, out = psql(GW, "SELECT id FROM orders WHERE id >= 6000")
        have = {int(x) for x in out.split()} if code == 0 else set()
        missing = sorted(set(range(6000, 6200)) - have)
        tags = [l for l in wout.splitlines() if l.strip()]
        odd = [l for l in tags if l != "INSERT 0 1"]
        on = {}
        for n in ALL:
            c, o = psql(PG[n], "SET rdb.shard_part = on; SELECT id FROM orders WHERE id >= 6000")
            on[n] = sorted(set(int(x) for x in o.split()[1:]) & set(missing)) if c == 0 else o[-200:]
        detail += f"; missing {missing[:10]}; {len(tags)} replies, unusual {odd[:5]}; read directly per shard {on}"
        # Keyed, not as a part: a live span answers (incoming or not), a
        # FOREIGN one refuses.
        for k in missing[:3]:
            detail += f"; id {k}: " + ", ".join(f"{n}={psql(PG[n], f'SELECT id FROM orders WHERE id = {k}')}" for n in ALL)
        detail += "; epochs " + ", ".join(f"{n}={[l.split('|')[6] for l in psql(PG[n], 'SHOW SHARDS')[1].splitlines() if l.split('|')[1:2] == ['t']]}" for n in ALL)
        with open(f"{WORK}/split.out", "w") as f:
            f.write(r.stdout + r.stderr)
    check("  ...the writer kept writing", landed + len(failed) == 200 and len(failed) <= 5, detail)
    code, out = psql(PG[3], "SET rdb.shard_part = on; SELECT count(*) FROM orders")
    on3 = int(out.splitlines()[-1]) if code == 0 else -1
    check("  ...shard 3 holds rows", on3 > 0, out)
    total = psql(GW, "SELECT count(*) FROM orders")
    check("  ...every row once, through the gateway", total == (0, str(before + landed)), f"{total}, want {before + landed}")
    keyed = [k for k in range(1, 300, 7) if psql(GW, f"SELECT v FROM orders WHERE id = {k}") != (0, str(k))]
    check("  ...keyed reads after the split", not keyed, f"wrong for {keyed[:5]}")


def frontend(tls):
    """A front-end node (B4.7): MySQL clients on it, their statements run on
    the cluster behind the gateway, logged in as their own role."""
    log = open(f"{WORK}/frontend.log", "ab")
    procs["frontend"] = subprocess.Popen(
        [CORE, "--location", f"{WORK}/fe", "--protocol", "pgwire", "--pg-port", str(FE_PG), "--pg-password", "pw",
         "--pg-tls", "prefer", "--pg-cert", f"{tls}/gateway.pem", "--pg-key", f"{tls}/gateway.key",
         "--rdb-port", str(FE_RDB), "--mysql-port", str(FE_MY), "--mysql-tls", "prefer",
         "--mssql-port", str(FE_MS), "--mssql-tls", "prefer",
         "--frontend-upstream", f"127.0.0.1:{GW}", "--log-level", "info"],
        stdout=log, stderr=log)
    up(FE_PG, "the front-end node")
    # Its copy of the schema, as `rdb-shard ddl --frontend` keeps it.
    for ddl in ["CREATE TABLE orders (id INT PRIMARY KEY, store INT NOT NULL, v INT NOT NULL)",
                "CREATE TABLE stores (id INT PRIMARY KEY, name TEXT NOT NULL)"]:
        psql(FE_PG, ddl)
    try:
        my = MySQL(FE_MY, "rasterized", "pw", "postgres")
    except Exception as e:
        check("a MySQL login on the front-end node", False, repr(e))
        return
    check("a MySQL login on the front-end node", True)
    try:
        got = my.query("SELECT v FROM orders WHERE id = 42")
        check("  ...a keyed read reaches the cluster", got == [("42",)], got)
        got = my.query("SELECT count(*) FROM orders")
        want = psql(GW, "SELECT count(*) FROM orders")[1]
        check("  ...a count over every shard", got == [(want,)], f"{got} vs {want}")
        got = my.query("INSERT INTO orders (id, store, v) VALUES (7001, 1, 1), (7002, 2, 2), (7003, 3, 3)")
        check("  ...a multi-row INSERT across shards", got == ("ok", 3), got)
        check("  ...seen through the gateway", psql(GW, "SELECT count(*) FROM orders WHERE id > 7000") == (0, "3"),
              psql(GW, "SELECT count(*) FROM orders WHERE id > 7000"))
        my.query("DELETE FROM orders WHERE id > 7000")
    except Exception as e:
        check("  ...statements through the front-end node", False, repr(e))
    try:
        MySQL(FE_MY, "rasterized", "wrong", "postgres")
        check("  ...a wrong password is refused", False, "it logged in")
    except Exception as e:
        check("  ...a wrong password is refused", "refused" in str(e) or "password" in str(e).lower(), repr(e))
    frontend_tds()


def frontend_tds():
    """The same front-end node, as SQL Server clients reach it."""
    try:
        ms = TDS(FE_MS, "rasterized", "pw", "postgres")
    except Exception as e:
        check("a SQL Server login on the front-end node", False, repr(e))
        return
    check("a SQL Server login on the front-end node", True)
    try:
        got = ms.query("SELECT v FROM orders WHERE id = 42")
        check("  ...a keyed read reaches the cluster (TDS)", got == [[42]], got)
        got = ms.query("SELECT TOP 3 id FROM orders ORDER BY id DESC")
        want = [[int(x)] for x in psql(GW, "SELECT id FROM orders ORDER BY id DESC LIMIT 3")[1].split()]
        check("  ...a TOP across shards (TDS)", got == want, f"{got} vs {want}")
        got = ms.query("INSERT INTO orders (id, store, v) VALUES (7101, 1, 1), (7102, 2, 2), (7103, 3, 3)")
        check("  ...a multi-row INSERT across shards (TDS)", got == ("ok", 3), got)
        check("  ...seen through the gateway (TDS)", psql(GW, "SELECT count(*) FROM orders WHERE id > 7100") == (0, "3"),
              psql(GW, "SELECT count(*) FROM orders WHERE id > 7100"))
        ms.query("DELETE FROM orders WHERE id > 7100")
    except Exception as e:
        check("  ...statements through the front-end node (TDS)", False, repr(e))
    try:
        TDS(FE_MS, "rasterized", "wrong", "postgres")
        check("  ...a wrong password is refused (TDS)", False, "it logged in")
    except Exception as e:
        check("  ...a wrong password is refused (TDS)", "refused" in str(e) or "failed" in str(e).lower(), repr(e))


def client_stats():
    """The enterprise gateway's per-client statistics, live and kept."""
    code, out = psql(GW, "SHOW CLIENT STATS")
    rows = [l.split("|") for l in out.splitlines()] if code == 0 else []
    mine = [r for r in rows if r[1] == "rasterized" and r[2] == "127.0.0.1"]
    ok = code == 0 and len(mine) >= 1 and sum(int(r[6]) for r in mine) > 300 and sum(int(r[15]) for r in mine) > 0
    check("SHOW CLIENT STATS counts this client's statements and shard calls", ok, out[:600])
    if ok and COMPRESS:
        plain = sum(int(r[16]) + int(r[18]) for r in mine)
        wire = sum(int(r[17]) + int(r[19]) for r in mine)
        check("  ...shard traffic after compression is smaller", 0 < wire < plain, f"plain {plain}, wire {wire}")
    if ok:
        errors = sum(int(r[7]) for r in mine)
        check("  ...and its errors", errors > 0, f"{errors} errors")
    time.sleep(5)
    code, out = psql(GW, "SHOW CLIENT STATS HISTORY 10")
    check("SHOW CLIENT STATS HISTORY reads the embedded store", code == 0 and len(out.splitlines()) >= 1, out[:400])
    # A role not listed may not read them.
    # Roles are made on every shard (the gateway runs no role statement).
    on_every_shard_of(SHARDS, "CREATE ROLE peeker LOGIN PASSWORD 'pw'")
    r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(GW), "-U", "peeker", "-d", "postgres", "-At", "-c", "SHOW CLIENT STATS"],
                       env=ENV, capture_output=True, text=True, timeout=30)
    check("  ...not for a role --client-stats-roles does not list", r.returncode != 0 and "client-stats-roles" in r.stderr, r.stderr[:300])


def on_every_shard_of(ids, sql):
    for n in ids:
        code, out = psql(PG[n], sql)
        if code != 0 and "already exists" not in out:
            sys.exit(f"shard {n}: {sql}: {out}")


try:
    main()
except SystemExit as e:
    print(f"stopped: {e}", flush=True)
    failures += 1
except Exception:
    import traceback
    traceback.print_exc()
    failures += 1
finally:
    for p in procs.values():
        if p.poll() is None:
            p.send_signal(signal.SIGKILL)
            p.wait()
    print(f"{failures} failure(s); logs in {WORK}")
    sys.exit(min(failures, 100))
