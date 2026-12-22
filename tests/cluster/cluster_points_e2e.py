#!/usr/bin/env python3
"""A whole cluster at one point, on scratch ports, with real servers:

- `snapshots`: fan-outs at one point (`rdb.consistent_fanout = barrier` and
  `= hlc`) while two-phase transfers run: a sum over every shard never
  changes;
- `marks`: `rdb-shard backup --mark` under the same transfers, then every
  shard restored with `--restore-at-mark`: the sum holds, a transaction is
  on both sides or on neither, and a shard refuses a map other than the
  mark's;
- `clone`: `rdb-shard split --clone` of a Raft shard while a writer runs:
  every acknowledged row is there once, both sides survive a restart, and
  the lease answers reads.

  cluster_points_e2e.py <rasterizeddb_core> <rasterizeddb_gateway> <rdb-shard> <workdir> [phase …]

The core needs `--features sharding_raft,sharding_2pc`. Ports start at
CLUSTER_BASE_PORT (15500) and stay below 40 above it. Each check prints PASS
or FAIL with what it saw; the exit code is the number of failures. Every
process is killed at the end, and the workdir is left for the logs.
"""
import os, re, shutil, signal, subprocess, sys, threading, time, urllib.request
from fake_s3 import start_fake_s3

CORE, GATEWAY, RDB_SHARD, WORK = sys.argv[1:5]
PHASES = sys.argv[5:] or ["snapshots", "marks", "clone"]
BASE = int(os.environ.get("CLUSTER_BASE_PORT", "15500"))
PG, RDB, RSHARD = ({n: BASE + at + n for n in range(4)} for at in (0, 4, 8))
RAFT, OPS = ({n: BASE + at + n for n in range(4)} for at in (12, 16))
GW, S3 = BASE + 20, BASE + 21
CLUSTER = "0123456789abcdef0123456789abcdef"
BLOCKS = 1 << 48
ENV = dict(os.environ, PGPASSWORD="pw", PGSSLMODE="prefer", RDB_PASSWORD="pw")
procs = {}
failures = 0


def check(name, ok, detail=""):
    global failures
    if not ok:
        failures += 1
    print(f"{'PASS' if ok else 'FAIL'} {name}" + ("" if ok else f": {detail}"), flush=True)
    return ok


def sh(cmd):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"{cmd}: {r.stderr}")


def certs():
    d = f"{WORK}/tls"
    os.makedirs(d, exist_ok=True)
    sh(f"openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=rdb-test-ca -keyout {d}/ca.key -out {d}/ca.pem")
    with open(f"{d}/ext", "w") as f:
        f.write("subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\n"
                "keyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n")
    sh(f"openssl req -newkey rsa:2048 -nodes -subj /CN=node -keyout {d}/node.key -out {d}/node.csr")
    sh(f"openssl x509 -req -in {d}/node.csr -CA {d}/ca.pem -CAkey {d}/ca.key -CAcreateserial -days 2 -extfile {d}/ext -out {d}/node.pem")
    return d


def write_map(path, shards):
    lines = ["rasterizeddb shard map", "format 1", f"cluster {CLUSTER}", "epoch 1", "route_v 1"]
    lines += [f"shard {n} 127.0.0.1:{RSHARD[n]}" for n in shards]
    lines += [f"range {hex(BLOCKS * i // len(shards))} {n}" for i, n in enumerate(shards)]
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


def s3_args(prefix):
    return ["--s3-bucket", "rdb", "--s3-endpoint", f"http://127.0.0.1:{S3}", "--s3-path-style", "--s3-region", "us-east-1",
            "--s3-prefix", prefix, "--s3-access-key", "e2e", "--s3-secret-key", "e2e",
            "--s3-wal-flush-secs", "3600", "--s3-snapshot-interval-secs", "86400"]


def start_shard(n, tls, cmap, where, extra=()):
    log = open(f"{WORK}/shard{n}.log", "ab")
    procs[f"shard{n}"] = subprocess.Popen(
        [CORE, "--location", where, "--protocol", "all", "--pg-port", str(PG[n]), "--pg-password", "pw", "--pg-tls", "prefer",
         "--rdb-port", str(RDB[n]), "--role", "shard", "--cluster-map", cmap, "--shard-id", str(n), "--cluster-id", CLUSTER,
         "--shard-listen", f"127.0.0.1:{RSHARD[n]}", "--shard-cert", f"{tls}/node.pem", "--shard-key", f"{tls}/node.key",
         "--gateway-ca", f"{tls}/ca.pem", "--peer-ca", f"{tls}/ca.pem", "--ops-listen", f"127.0.0.1:{OPS[n]}",
         "--log-level", "info", *extra], stdout=log, stderr=log)


def start_gateway(tls, cmap, extra=""):
    conf = f"{WORK}/gateway.conf"
    with open(conf, "w") as f:
        f.write(f"""listen = 127.0.0.1:{GW}
workers = 2
map = {cmap}
home_shard = 0
shard_trust = ca:{tls}/ca.pem
shard_cert = {tls}/node.pem
shard_key = {tls}/node.key
auth = scram
unrouted = fan_out
two_phase = on
retries = 10
session_pool = 8
{extra}""")
    log = open(f"{WORK}/gateway.log", "ab")
    procs["gateway"] = subprocess.Popen([GATEWAY, "--config", conf], stdout=log, stderr=log)


def stop(name):
    p = procs.pop(name, None)
    if p and p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def stop_all():
    stop("gateway")
    for name in list(procs):
        stop(name)


def psql(port, sql, timeout=60, db="postgres"):
    """`sql` in one session, each `;`-separated statement its own query."""
    args = [a for s in sql.split(";") if s.strip() for a in ("-c", s.strip())]
    try:
        r = subprocess.run(["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "rasterized", "-d", db, "-At", "-v", "ON_ERROR_STOP=1"] + args,
                           env=ENV, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 124, f"no answer in {timeout}s: {sql}"
    return r.returncode, (r.stdout.strip() if r.returncode == 0 else r.stderr.strip())


def script(port, text, name):
    """`text` run by psql -f in the background, going on after an error."""
    path = f"{WORK}/{name}.sql"
    with open(path, "w") as f:
        f.write(text)
    out = open(f"{WORK}/{name}.out", "w")
    return subprocess.Popen(["psql", "-h", "127.0.0.1", "-p", str(port), "-U", "rasterized", "-d", "postgres", "-At", "-f", path],
                            env=ENV, stdout=out, stderr=subprocess.STDOUT, text=True)


def output(name):
    with open(f"{WORK}/{name}.out") as f:
        return f.read()


def up(port, what, secs=120):
    end, last = time.time() + secs, ""
    while time.time() < end:
        code, last = psql(port, "SELECT 1", timeout=10)
        if code == 0 and last == "1":
            return
        time.sleep(0.3)
    sys.exit(f"{what} did not come up ({last}); see {WORK}")


def tool(*args, natives=(), timeout=600):
    full = [RDB_SHARD, *args, "--user", "rasterized", "--database", "postgres"]
    for n in natives:
        full += ["--native", f"{n}=127.0.0.1:{RDB[n]}"]
    r = subprocess.run(full, env=ENV, capture_output=True, text=True, timeout=timeout)
    return r.returncode, r.stdout + r.stderr


def metric(n, name):
    with urllib.request.urlopen(f"http://127.0.0.1:{OPS[n]}/metrics", timeout=10) as r:
        for line in r.read().decode().splitlines():
            if re.match(re.escape(name) + r"[ {]", line):
                return float(line.rsplit(None, 1)[1])
    return None


ACCOUNTS, EACH = 40, 1000


def transfers(rounds, seed):
    """Transfers between accounts on (mostly) both shards; each also adds one
    row to `log` on either side, under one number."""
    out = []
    for i in range(rounds):
        a, b = 1 + (i * 7 + seed) % ACCOUNTS, 1 + (i * 11 + seed * 3 + 5) % ACCOUNTS
        if a == b:
            continue
        x = seed * 1_000_000 + i * 2
        out.append(f"BEGIN;\nUPDATE acc SET v = v - 1 WHERE id = {a};\nUPDATE acc SET v = v + 1 WHERE id = {b};\n"
                   f"INSERT INTO log (id, tx) VALUES ({x}, {x // 2});\nINSERT INTO log (id, tx) VALUES ({x + 1}, {x // 2});\nCOMMIT;\n")
    return "".join(out)


def two_shards(tls, cmap, where, prefix):
    for n in (0, 1):
        start_shard(n, tls, cmap, where[n], s3_args(prefix[n]))
    for n in (0, 1):
        up(PG[n], f"shard {n}")


def bank(tls):
    """Two shards with archives, a gateway, and the accounts."""
    cmap = write_map(f"{WORK}/two.map", [0, 1])
    two_shards(tls, cmap, [f"{WORK}/b0", f"{WORK}/b1"], ["bank/s0/g1", "bank/s1/g1"])
    for n in (0, 1):
        for ddl in ("CREATE TABLE acc (id INT PRIMARY KEY, v INT NOT NULL) PARTITION BY HASH (id)",
                    "CREATE TABLE log (id INT PRIMARY KEY, tx INT NOT NULL) PARTITION BY HASH (id)"):
            code, out = psql(PG[n], ddl)
            if code != 0:
                sys.exit(f"shard {n}: {ddl}: {out}")
    start_gateway(tls, cmap)
    up(GW, "the gateway")
    for k in range(1, ACCOUNTS + 1):
        code, out = psql(GW, f"INSERT INTO acc (id, v) VALUES ({k}, {EACH})")
        if code != 0:
            sys.exit(f"account {k}: {out}")
    return cmap


def snapshots():
    code, out = psql(PG[0], "SHOW SHARD CLOCK")
    check("snapshots: a shard stamps its commits", code == 0 and out, out)
    for mode in ("barrier", "hlc"):
        seed = 1 if mode == "barrier" else 2
        writers = [script(GW, transfers(400, seed * 10 + w), f"transfers-{mode}-{w}") for w in range(3)]
        reads = script(GW, f"SET rdb.consistent_fanout = {mode};\n" + "SELECT 'sum ' || sum(v) FROM acc;\n" * 400
                       + "SELECT 'odd ' || count(*) % 2 FROM log;\n" * 200, f"reads-{mode}")
        busy = sum(w.poll() is None for w in writers)
        reads.wait(timeout=600)
        during = sum(w.poll() is None for w in writers)
        for w in writers:
            w.wait(timeout=600)
        got = output(f"reads-{mode}")
        sums = re.findall(r"^sum (\d+)$", got, re.M)
        odd = re.findall(r"^odd (\d+)$", got, re.M)
        errors = [l for l in got.splitlines() if "ERROR" in l]
        commits = sum(output(f"transfers-{mode}-{w}").splitlines().count("COMMIT") for w in range(3))
        check(f"snapshots: {mode}: every sum is of one point", len(sums) > 300 and set(sums) == {str(ACCOUNTS * EACH)},
              f"{len(sums)} sums: {sorted(set(sums))[:6]}; {errors[:3]}")
        check(f"snapshots: {mode}: no transaction seen in half", len(odd) > 150 and set(odd) == {"0"}, f"{len(odd)}: {set(odd)}; {errors[:3]}")
        check(f"snapshots: {mode}: refusals are retryable ones", all("40001" in e or "try again" in e or "retry" in e for e in errors), errors[:5])
        check(f"snapshots: {mode}: transfers ran beside them", busy > 0 and commits > 300, f"{busy} started, {during} at the end, {commits} commits")
    # A block that asks for one point holds it for all its statements.
    code, out = psql(GW, "SET rdb.consistent_fanout = hlc; BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT sum(v) FROM acc; "
                         "SELECT count(*) FROM log; SELECT sum(v) FROM acc; COMMIT")
    rows = [l for l in out.splitlines() if l.isdigit()]
    check("snapshots: a read-only block at one timestamp", code == 0 and len(rows) == 3 and rows[0] == rows[2] == str(ACCOUNTS * EACH), out)


def pairs(port):
    """Transactions of `log` that have one of their two rows only."""
    return psql(port, "SELECT count(*) FROM (SELECT tx FROM log GROUP BY tx HAVING count(*) <> 2) h")


def marks(tls, cmap):
    writers = [script(GW, transfers(1500, 30 + w), f"transfers-mark-{w}") for w in range(3)]
    time.sleep(1.5)
    code, out = tool("backup", "--map", cmap, "--mark", "before lunch", "--snapshot", natives=(0, 1))
    during = sum(w.poll() is None for w in writers)
    check("marks: rdb-shard backup --mark", code == 0 and "archived on every shard" in out, out)
    held = re.search(r"held for (\d+) ms", out)
    check("marks: decisions held briefly, under load", held and int(held[1]) < 5000 and during > 0, f"{during} writers running; {out}")
    for w in writers:
        w.wait(timeout=900)
    code, out = psql(PG[1], "SHOW CLUSTER MARKS")
    check("marks: SHOW CLUSTER MARKS", code == 0 and out.startswith("before lunch|"), out[:300])
    code, out = tool("backup", "--map", cmap, "--mark", "before lunch", natives=(0, 1))
    check("marks: a name is used once", code != 0 and "already has a mark" in out, out)
    code, out = tool("marks", "--map", cmap, natives=(0, 1))
    check("marks: rdb-shard marks", code == 0 and "before lunch" in out and "NOT restorable" not in out, out)
    # The cluster moves on: writes, a table dropped, a table made.
    now = psql(GW, "SELECT count(*) FROM log")
    psql(GW, "DELETE FROM acc WHERE id <= 20")
    for n in (0, 1):
        psql(PG[n], "CREATE TABLE later (id INT PRIMARY KEY) PARTITION BY HASH (id)")
    code, out = tool("restore", "--map", cmap, "--mark", "before lunch", "--out", f"{WORK}/mark.map", natives=(0, 1))
    if not check("marks: rdb-shard restore --mark", code == 0 and out.count("--restore-at-mark") >= 2, out):
        return
    stop_all()
    where = [f"{WORK}/b{n}.restored" for n in (0, 1)]
    for n in (0, 1):
        r = subprocess.run([CORE, *s3_args(f"bank/s{n}/g1"), "--restore-to", where[n], "--restore-at-mark", "before lunch"],
                           capture_output=True, text=True, timeout=600)
        check(f"marks: shard {n} restored at the mark", r.returncode == 0 and os.path.isdir(where[n]), (r.stdout + r.stderr)[-800:])
    # The rows lie where the mark's map says; another map is refused.
    other = write_map(f"{WORK}/other.map", [1, 0])
    start_shard(0, tls, other, where[0], s3_args("bank/s0/g2"))
    try:
        code = procs["shard0"].wait(timeout=90)
    except subprocess.TimeoutExpired:
        code = None
    check("marks: a restored shard refuses a map other than the mark's", code not in (None, 0), code)
    stop("shard0")
    mark_map = f"{WORK}/mark.map"
    two_shards(tls, mark_map, where, ["bank/s0/g2", "bank/s1/g2"])
    code, out = tool("resolve", "--map", mark_map, "--grace", "0", natives=(0, 1))
    check("marks: rdb-shard resolve", code == 0, out)
    start_gateway(tls, mark_map)
    up(GW, "the gateway")
    check("marks: the accounts add up at the mark", psql(GW, "SELECT count(*), sum(v) FROM acc") == (0, f"{ACCOUNTS}|{ACCOUNTS * EACH}"),
          psql(GW, "SELECT count(*), sum(v) FROM acc"))
    check("marks: every transaction whole or absent", pairs(GW) == (0, "0"), pairs(GW))
    then = psql(GW, "SELECT count(*) FROM log")
    check("marks: before what came after", then[0] == 0 and 0 < int(then[1]) < int(now[1]), (then, now))
    code, out = psql(GW, "SELECT count(*) FROM later")
    check("marks: without a table made after it", code != 0, out)
    code, out = psql(GW, "BEGIN; UPDATE acc SET v = v - 5 WHERE id = 1; UPDATE acc SET v = v + 5 WHERE id = 2; "
                         "UPDATE acc SET v = v + 0 WHERE id = 3; COMMIT")
    check("marks: the restored cluster takes writes", code == 0 and psql(GW, "SELECT sum(v) FROM acc") == (0, str(ACCOUNTS * EACH)), out)


def part_rows(n, table):
    code, out = psql(PG[n], f"SET rdb.shard_part = on; SELECT count(*) FROM {table}")
    return int(out.splitlines()[-1]) if code == 0 else out


def files(where):
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(where) for f in fs if os.path.exists(os.path.join(d, f)))


def clone(tls):
    cmap = write_map(f"{WORK}/one.map", [0])
    s0, s1 = f"{WORK}/c0", f"{WORK}/c1"
    raft = lambda n: ["--raft-id", str(n + 1), f"--raft-listen=127.0.0.1:{RAFT[n]}"]
    start_shard(0, tls, cmap, s0, raft(0))
    up(PG[0], "shard 0")
    end = time.time() + 60
    ddl = ["CREATE TABLE orders (id INT PRIMARY KEY, store INT NOT NULL, note TEXT NOT NULL) PARTITION BY HASH (id)",
           "CREATE INDEX orders_store ON orders (store)", "CREATE TABLE stores (id INT PRIMARY KEY, name TEXT NOT NULL)",
           "SHARD REFERENCE TABLE stores"]
    for sql in ddl:
        code, out = psql(PG[0], sql)
        while code != 0 and time.time() < end and "leader" in out:   # its first election
            time.sleep(0.3)
            code, out = psql(PG[0], sql)
        if code != 0:
            sys.exit(f"shard 0: {sql}: {out}")
    start_gateway(tls, cmap)
    up(GW, "the gateway")
    psql(GW, "INSERT INTO stores (id, name) VALUES (1, 'one'), (2, 'two')")
    first = 6000
    for at in range(0, first, 500):
        code, out = psql(GW, "INSERT INTO orders (id, store, note) SELECT g, g % 10, repeat('x', 200) FROM "
                             f"generate_series({at + 1}, {at + 500}) g")
        if code != 0:
            code, out = psql(GW, "INSERT INTO orders (id, store, note) VALUES "
                             + ", ".join(f"({g}, {g % 10}, '{'x' * 200}')" for g in range(at + 1, at + 501)))
        if code != 0:
            sys.exit(f"loading orders: {out}")
    psql(GW, "DELETE FROM orders WHERE id % 100 = 0")
    base = int(psql(GW, "SELECT count(*) FROM orders")[1])
    check("clone: the hot shard is loaded", base == first - first // 100, base)
    lease = metric(0, "rdb_raft_lease_reads_total")
    check("clone: reads under the lease", (lease or 0) > 0, lease)

    # A node that is no clone is refused before anything is fenced.
    start_shard(1, tls, cmap, s1, [*raft(1), f"--raft-join=1=127.0.0.1:{RAFT[0]}", "--raft-clone"])
    halt, landed = threading.Event(), []
    refused = []

    def write():
        k = 10_000
        while not halt.is_set():
            k += 1
            code, out = psql(GW, f"INSERT INTO orders (id, store, note) VALUES ({k}, 1, 'w')", timeout=60)
            (landed if code == 0 else refused).append((k, out, time.time()))

    writer = threading.Thread(target=write)
    writer.start()
    try:
        end = time.time() + 120
        code, out = 1, ""
        while time.time() < end:                  # its native listener, before it holds a database
            code, out = tool("split", "--map", cmap, "--shard", "0", "--new-id", "1", "--new-addr", f"127.0.0.1:{RSHARD[1]}",
                             "--new-native", f"127.0.0.1:{RDB[1]}", "--clone", "--new-raft", f"127.0.0.1:{RAFT[1]}",
                             "--out", f"{WORK}/clone.map", "--state-dir", f"{WORK}/clone.state", "--wait", "120", natives=(0,))
            if code == 0 or "Connection refused" not in out:
                break
            time.sleep(1)
        took = re.search(r"were fenced for (\d+) ms", out)
        if not check("clone: rdb-shard split --clone", code == 0 and took, out[-1500:]):
            return
        print(f"     the moved blocks were fenced for {took[1]} ms; {len(refused)} of {len(landed) + len(refused)} writes refused", flush=True)
        time.sleep(2)
    finally:
        halt.set()
        writer.join()

    def whole(when):
        total = psql(GW, "SELECT count(*), count(DISTINCT id) FROM orders")
        want = base + len(landed)
        check(f"clone: {when}: every acknowledged row, once", total == (0, f"{want}|{want}"), f"{total}, want {want}; {refused[:3]}")
        ids = set(psql(GW, "SELECT id FROM orders WHERE id > 10000")[1].split())
        check(f"clone: {when}: no refused row", ids == {str(k) for k, _, _ in landed}, sorted(ids ^ {str(k) for k, _, _ in landed})[:10])
        parts = [part_rows(n, "orders") for n in (0, 1)]
        check(f"clone: {when}: each side has its half", all(isinstance(p, int) and p > want // 4 for p in parts) and sum(parts) == want, parts)
        wrong = [k for k in range(1, 900, 37) if psql(GW, f"SELECT store FROM orders WHERE id = {k}") != (0, str(k % 10))]
        check(f"clone: {when}: keyed reads", not wrong, wrong[:5])
        check(f"clone: {when}: by the index", psql(GW, "SELECT count(*) FROM orders WHERE store = 3 AND id <= 6000") == (0, "600"),
              psql(GW, "SELECT count(*) FROM orders WHERE store = 3 AND id <= 6000"))
        check(f"clone: {when}: the reference table on both", all(psql(PG[n], "SELECT count(*) FROM stores") == (0, "2") for n in (0, 1)),
              [psql(PG[n], "SELECT count(*) FROM stores") for n in (0, 1)])

    whole("after the split")
    code, out = psql(GW, "INSERT INTO stores (id, name) VALUES (3, 'three')")
    check("clone: the reference table takes writes again", code == 0, out)
    psql(GW, "DELETE FROM stores WHERE id = 3")
    members = [psql(PG[n], "SHOW SHARD MEMBERS") for n in (0, 1)]
    check("clone: two groups of one", all(c == 0 and len(o.splitlines()) == 1 and "leader" in o for c, o in members), members)
    before = files(s0), files(s1)
    for n in (0, 1):
        stop(f"shard{n}")
    start_shard(0, tls, f"{WORK}/clone.map", s0, raft(0))
    start_shard(1, tls, f"{WORK}/clone.map", s1, raft(1))
    for n in (0, 1):
        up(PG[n], f"shard {n} again")
    time.sleep(3)
    whole("after a restart of both")
    print(f"     data directories: {before} bytes, then {(files(s0), files(s1))} after the restart", flush=True)
    code, out = psql(GW, "BEGIN; " + "; ".join(f"INSERT INTO orders (id, store, note) VALUES ({k}, 1, 'both')" for k in range(90001, 90009)) + "; COMMIT")
    check("clone: a transaction over both sides", code == 0 and psql(GW, "SELECT count(*) FROM orders WHERE id > 90000") == (0, "8"), out)


def main():
    if os.path.isdir(WORK):
        shutil.rmtree(WORK)
    os.makedirs(WORK)
    tls = certs()
    if {"snapshots", "marks"} & set(PHASES):
        start_fake_s3(S3)
        cmap = bank(tls)
        if "snapshots" in PHASES:
            snapshots()
        if "marks" in PHASES:
            marks(tls, cmap)
        stop_all()
    if "clone" in PHASES:
        clone(tls)


if __name__ == "__main__":
    try:
        main()
    except SystemExit as e:
        check("the run", False, f"stopped: {e}")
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
