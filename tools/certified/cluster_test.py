#!/usr/bin/env python3
"""Certified multi-primary replication, end to end
(docs/certified-replication.md): three servers of one build on this host, a
Raft cluster over mTLS, every node taking writes.

    tools/certified/cluster_test.py --bin target/release/rasterizeddb_core [--work DIR] [--only NAME]

Scenarios (one cluster per scenario, every server killed when it ends):

  converge       DDL and disjoint writes on every node reach every node.
  overlap        two transactions on two nodes update the same row: one
                 commits, the other fails with 40001; every node agrees.
  no-lost-update 3 nodes x N clients increment one counter, retrying on
                 40001: the counter equals the number of commits.
  doomed         a transaction holding a row while another node commits a
                 write to it fails at COMMIT with 40001.
  parent-child   a parent deleted on one node while a child is inserted
                 under it on another: one fails; no orphan anywhere.
  serial         concurrent SERIAL inserts on every node: no collision,
                 no 40001, every row on every node.
  sequence       concurrent nextval on every node, then every node killed:
                 no value is given twice, and every reservation is written.
  restart        a follower restarts and catches up; then the leader is
                 killed, a new one is elected, and writes go on.
  crash-under-load  writers on every node while a random node is SIGKILLed
                 and restarted every few seconds: every acknowledged insert
                 is on every node exactly once, and the nodes agree.
  planned-stop   writers on every node while each node in turn, the Raft
                 leader first, is stopped with SIGTERM and started again:
                 the writers on the other nodes see no error at all.

Leader mode (a shard's Raft group, only the leader serving):

  leader-replicates  writes on the leader reach every replica; followers
                 refuse writes and serve linearizable reads.
  leader-columnar  a column-only table's loads, .crdb export and import,
                 UPDATE, DELETE and TRUNCATE, a drain, an added column and
                 its change to a row table reach every replica, and survive
                 a failover and a full restart.
  leader-columnar-crash  the followers are SIGKILLed in turn while the
                 leader changes a column-only table: each comes back to
                 the leader's rows.
  leader-failover  the leader is killed, another takes over; a full restart
                 applies nothing twice.
  leader-sequence  the leader is killed: the next one gives no value of a
                 sequence again.
  leader-sequence-again  a leader stands still while another leads, takes
                 values, and alters, makes, renames and drops sequences; it
                 follows and leads again: no value is given twice, SERIAL ids
                 included, and the sequences are what the other left.
  leader-serial-moved  values a client took with nextval of a SERIAL
                 column's sequence, and setval of one, or of a sequence back
                 to a value that is reserved: the next leader knows of them.
                 Also in a block that started the counter again, and when the
                 table was renamed since.
  leader-serial-prepared  a transaction with SERIAL ids is prepared, another
                 member leads and gives ids, and it is committed: no id
                 twice.
  leader-serial-followed  ids a member only applied, their rows deleted:
                 those of a partition attached without a default of its own,
                 when it leads again, and of a hash-partitioned table, when
                 it was started again and leads for the first time.
  leader-block   a block that took SERIAL ids before another member led does
                 not commit them once that one has given the same.
  leader-cut-off  a leader without its followers gives a client no value of
                 a sequence that the next leader would give again.
  sequence-altered  a sequence altered, made, moved by setval or dropped on
                 one node is so on the others.
  leader-names   what the leader made last (a partitioned table, a view, a
                 trigger) is known to the member that takes over from its
                 first write.
  leader-prepared  transactions prepared on a leader that is then replaced:
                 one whose rows the next leader writes gives way and does not
                 halt the old leader; one apart commits when it leads again.
  leader-refused  a commit the leader refuses (strict statement replication
                 with no peer up) reaches no member, and its later commits
                 stay after a restart.
  witness-failover  primary + standby + witness: the preferred primary
                 leads and alone is ready (/readyz), the witness takes no
                 session; the primary dies, the standby takes over; the
                 primary returns, catches up and leads again.
  leader-snapshot  a follower down while the log is cut far past it
                 (--raft-log-keep 50) catches up from the leader's
                 snapshot, installed by a restart of its own.

  certified-snapshot  the same, in certified mode.
  certified-columnar  a column-only table written on every node: changes
                 of different rows pass, of the same row one fails with
                 40001, and so does an ALTER beside another node's rows;
                 a node is killed in between; every node agrees.
  certified-altered  the same with an ordinary table.

Needs psql, pg_isready and openssl.
"""

import argparse
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

USER = "rasterized"


GIVEN = set()


def free_port():
    """A port below the range the system gives to outgoing connections (32768 and up on Linux): a node that is
    stopped and started again must find its ports free, and a connection made meanwhile could have taken one."""
    for _ in range(1000):
        port = random.randrange(20000, 32000)
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                continue
            if port not in GIVEN:
                GIVEN.add(port)
                return port
    raise RuntimeError("no free port between 20000 and 32000")


def certificates(d):
    """A CA, and one certificate every node uses as client and server."""
    os.makedirs(d, exist_ok=True)
    run = lambda *a: subprocess.run(a, cwd=d, check=True, capture_output=True)
    run("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
        "-keyout", "ca.key", "-out", "ca.pem", "-days", "2", "-subj", "/CN=certified-test-ca")
    with open(os.path.join(d, "ext.cnf"), "w") as f:
        f.write("subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth\n"
                "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\n")
    run("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
        "-keyout", "node.key", "-out", "node.csr", "-subj", "/CN=node")
    run("openssl", "x509", "-req", "-in", "node.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
        "-out", "node.pem", "-days", "2", "-extfile", "ext.cnf")
    # PKCS#8, which every loader reads.
    run("openssl", "pkcs8", "-topk8", "-nocrypt", "-in", "node.key", "-out", "node8.key")
    return os.path.join(d, "node.pem"), os.path.join(d, "node8.key"), os.path.join(d, "ca.pem")


class Node:
    def __init__(self, binary, work, nid, raft_ports, certs, log, mode="certified", cluster_map=None,
                 witnesses=(), preferred=None, extra=()):
        self.binary, self.nid, self.log = binary, nid, log
        self.witness = nid in witnesses
        self.ops_port = free_port()
        self.location = os.path.join(work, f"n{nid}")
        self.port = free_port()
        cert, key, ca = certs
        peers = [f"--raft-peer={i}=127.0.0.1:{p}" for i, p in raft_ports.items() if i != nid]
        role = (["--profile", "multi-primary"] if mode == "certified"
                else ["--role", "shard", "--cluster-map", cluster_map, "--shard-id", "0", "--synchronous-commit", "on"])
        self.args = [binary, "--location", self.location, "--protocol", "pgwire", "--pg-addr", "127.0.0.1",
                     "--pg-port", str(self.port), "--pg-auth", "trust", "--pg-user", USER, "--log-level", os.environ.get("RDB_LOG", "warn"),
                     "--raft-id", str(nid), f"--raft-listen=127.0.0.1:{raft_ports[nid]}",
                     "--shard-cert", cert, "--shard-key", key, "--peer-ca", ca,
                     "--ops-listen", f"127.0.0.1:{self.ops_port}"] + role + peers
        self.args += [f"--raft-witness={w}" for w in witnesses]
        if preferred:
            self.args += [f"--raft-preferred-leader={preferred}"]
        self.args += list(extra)
        self.proc = None

    def start(self, timeout=60):
        os.makedirs(self.location, exist_ok=True)
        out = open(self.log, "ab")
        out.write(("\n=== node %d: %s\n" % (self.nid, " ".join(self.args))).encode())
        out.flush()
        self.proc = subprocess.Popen(self.args, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"node {self.nid} exited ({self.proc.returncode}); see {self.log}")
            rc = subprocess.run(["pg_isready", "-q", "-h", "127.0.0.1", "-p", str(self.port)]).returncode
            # A witness refuses every session (pg_isready: 1, rejecting):
            # answering at all is up.
            if rc == 0 or (self.witness and rc == 1):
                return
            time.sleep(0.2)
        raise RuntimeError(f"node {self.nid} did not start; see {self.log}")

    def stop(self, sig=signal.SIGTERM):
        if self.proc and self.proc.poll() is None:
            os.killpg(self.proc.pid, sig)
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(10)

    def sql(self, text, check=True, timeout=60):
        r = subprocess.run(["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", str(self.port),
                            "-U", USER, "-d", "postgres", "-f", "-"], input=text, capture_output=True, text=True, timeout=timeout)
        if check and r.returncode != 0:
            raise RuntimeError(f"node {self.nid}: {r.stderr.strip()[:1500]}")
        return r.stdout if r.returncode == 0 else ("ERROR " + r.stderr)

    def session(self):
        return Session(self)

    def metric(self, name):
        """A gauge from /metrics, or None."""
        import urllib.request
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.ops_port}/metrics", timeout=3) as r:
                for line in r.read().decode().splitlines():
                    if line.startswith(name + " "):
                        return int(float(line.split()[1]))
        except Exception:
            return None
        return None

    def ready(self):
        """The /readyz status code (0 when the endpoint does not answer)."""
        import urllib.request
        import urllib.error
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.ops_port}/readyz", timeout=3) as r:
                return r.status
        except urllib.error.HTTPError as e:
            return e.code
        except Exception:
            return 0


class Session:
    """One psql connection kept open, a statement at a time."""

    def __init__(self, node):
        self.node = node
        self.p = subprocess.Popen(["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=0", "-h", "127.0.0.1", "-p", str(node.port),
                                   "-U", USER, "-d", "postgres"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.n = 0

    def run(self, sql, timeout=60):
        """Rows (lines) and the error text, if the statement failed."""
        self.n += 1
        marker = f"__done_{self.n}__"
        self.p.stdin.write(sql.rstrip().rstrip(";") + ";\n\\echo " + marker + "\n")
        self.p.stdin.flush()
        lines, deadline = [], time.time() + timeout
        while True:
            if time.time() > deadline:
                raise RuntimeError(f"session on node {self.node.nid} timed out on: {sql}")
            line = self.p.stdout.readline()
            if not line:
                raise RuntimeError(f"session on node {self.node.nid} closed during: {sql}")
            line = line.rstrip("\n")
            if line == marker:
                break
            lines.append(line)
        errors = [l for l in lines if "ERROR:" in l]
        rows = [l for l in lines if "ERROR:" not in l and not l.startswith(("NOTICE:", "WARNING:", "HINT:", "DETAIL:", "LINE ", "  "))]
        return rows, (errors[0] if errors else None)

    def close(self):
        try:
            self.p.stdin.write("\\q\n")
            self.p.stdin.flush()
            self.p.wait(5)
        except Exception:
            self.p.kill()
        # A session to a node that died: its pipes are broken, and closing
        # them at exit only prints noise.
        for f in (self.p.stdin, self.p.stdout):
            try:
                f.close()
            except Exception:
                pass


class Cluster:
    def __init__(self, binary, work, n=3, mode="certified", witnesses=(), preferred=None, extra=()):
        self.work = work
        self.mode = mode
        self.log = os.path.join(work, "server.log")
        certs = certificates(os.path.join(work, "pki"))
        raft_ports = {i: free_port() for i in range(1, n + 1)}
        cluster_map = None
        if mode == "leader":
            # One shard owning every range, its three replicas a Raft group.
            cluster_map = os.path.join(work, "cluster.map")
            with open(cluster_map, "w") as f:
                f.write("rasterizeddb shard map\nformat 1\ncluster 0000000000000000000000000000c0de\n"
                        "epoch 1\nroute_v 1\nshard 0\nrange 0x0 0\n")
        # One log per node (RDB_SPLIT_LOGS=1), so a line can be told by node.
        logs = [os.path.join(work, f"n{i}.log") if os.environ.get("RDB_SPLIT_LOGS") else self.log for i in range(1, n + 1)]
        self.nodes = [Node(binary, work, i, raft_ports, certs, logs[i - 1], mode, cluster_map, witnesses, preferred, extra)
                      for i in range(1, n + 1)]

    def start(self):
        for node in self.nodes:
            node.start()
        if self.mode == "leader":
            # Only the leader takes writes: wait until one does.
            wait_for(lambda: self.leader() is not None, 60)
            return
        # A leader, and every node able to commit through it.
        wait_for(lambda: all(n.sql("SELECT 1;", check=False).strip() == "1" for n in self.nodes), 30)
        wait_for(lambda: self.nodes[0].sql("CREATE TABLE IF NOT EXISTS __probe (id INT PRIMARY KEY);", check=False).startswith("ERROR") is False, 30)

    def stop(self):
        for node in self.nodes:
            node.stop(signal.SIGKILL)

    def leader(self):
        """The node that takes a write now (leader mode), or None."""
        for n in self.nodes:
            if n.proc and n.proc.poll() is None and not n.sql("CREATE TABLE IF NOT EXISTS __probe (id INT PRIMARY KEY);", check=False).startswith("ERROR"):
                return n
        return None

    def same(self, query, timeout=60):
        """Waits until every node answers `query` the same; returns that."""
        last = None

        def agree():
            nonlocal last
            last = [n.sql(query, check=False) for n in self.nodes if n.proc and n.proc.poll() is None]
            return all(a == last[0] for a in last) and not last[0].startswith("ERROR")

        if not wait_for(agree, timeout):
            raise AssertionError("nodes disagree on %r:\n%s" % (query, "\n---\n".join(last or [])))
        return last[0]


def wait_for(cond, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if cond():
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def serialization_failure(err):
    return err is not None and ("40001" in err or "could not serialize" in err)


# ----------------------------------------------------------------- scenarios

def converge(c):
    a, b, d = c.nodes
    a.sql("CREATE TABLE acct (id BIGINT PRIMARY KEY, owner TEXT NOT NULL, balance NUMERIC(12,2));")
    c.same("SELECT count(*) FROM acct;")
    a.sql("INSERT INTO acct VALUES " + ",".join(f"({i}, 'a{i}', {i}.50)" for i in range(1, 101)) + ";")
    b.sql("INSERT INTO acct VALUES " + ",".join(f"({i}, 'b{i}', {i}.25)" for i in range(101, 201)) + ";")
    d.sql("UPDATE acct SET balance = balance + 1 WHERE id <= 10;")
    b.sql("DELETE FROM acct WHERE id > 190;")
    got = c.same("SELECT count(*), sum(balance), min(owner), max(owner) FROM acct;")
    assert got.startswith("190|"), got
    c.same("SELECT * FROM acct ORDER BY id;")


def overlap(c):
    a, b, _ = c.nodes
    a.sql("CREATE TABLE item (id INT PRIMARY KEY, v INT NOT NULL);")
    c.same("SELECT count(*) FROM item;")
    a.sql("INSERT INTO item VALUES (1, 0);")
    c.same("SELECT v FROM item WHERE id = 1;")
    s1, s2 = a.session(), b.session()
    for s in (s1, s2):
        _, e = s.run("BEGIN")
        assert e is None, e
    _, e1 = s1.run("UPDATE item SET v = 10 WHERE id = 1")
    _, e2 = s2.run("UPDATE item SET v = 20 WHERE id = 1")
    results = {}

    def commit(name, s):
        results[name] = s.run("COMMIT")[1]

    t = [threading.Thread(target=commit, args=(n, s)) for n, s in (("a", s1), ("b", s2))]
    for x in t:
        x.start()
    for x in t:
        x.join(60)
    errors = [e1, e2, results.get("a"), results.get("b")]
    failed = [x for x in errors if x]
    assert len(failed) == 1 and serialization_failure(failed[0]), f"expected exactly one 40001, got {errors}"
    v = c.same("SELECT v FROM item WHERE id = 1;").strip()
    assert v in ("10", "20"), v
    s1.close()
    s2.close()


def no_lost_update(c, clients=4, rounds=15):
    a = c.nodes[0]
    a.sql("CREATE TABLE counter (id INT PRIMARY KEY, n BIGINT NOT NULL);")
    c.same("SELECT count(*) FROM counter;")
    a.sql("INSERT INTO counter VALUES (1, 0);")
    c.same("SELECT n FROM counter;")
    commits, retries, errors, empty = [0], [0], [], [0]
    seen = []
    lock = threading.Lock()

    def client(node):
        s = node.session()
        for _ in range(rounds):
            for _attempt in range(50):
                s.run("BEGIN")
                rows, e = s.run("UPDATE counter SET n = n + 1 WHERE id = 1 RETURNING n")
                if e is None and not rows:
                    # The row was not there to update: a statement that
                    # silently did nothing, not an increment.
                    with lock:
                        empty[0] += 1
                    s.run("ROLLBACK")
                    continue
                if e is None:
                    _, e = s.run("COMMIT")
                else:
                    s.run("ROLLBACK")
                if e is None:
                    with lock:
                        commits[0] += 1
                        seen.append((int(rows[0]), node.nid, time.time()))
                    break
                if not serialization_failure(e):
                    with lock:
                        errors.append(e)
                    break
                with lock:
                    retries[0] += 1
                time.sleep(random.random() * 0.02)
        s.close()

    threads = [threading.Thread(target=client, args=(n,)) for n in c.nodes for _ in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(600)
    assert not errors, errors[:3]
    assert empty[0] == 0, f"{empty[0]} UPDATEs of the one row found no row to update (a concurrent foreign write hid it)"
    n = int(c.same("SELECT n FROM counter;").strip())
    values = [v for v, _, _ in seen]
    dupes = sorted({v for v in values if values.count(v) > 1})
    detail = "; ".join(f"value {v} committed by nodes {[x[1] for x in seen if x[0] == v]}" for v in dupes[:5])
    assert n == commits[0], f"counter {n} != {commits[0]} commits ({retries[0]} retries): an update was lost. {detail}"
    print(f"     {commits[0]} commits, {retries[0]} retried on 40001")


def doomed(c):
    a, b, _ = c.nodes
    a.sql("CREATE TABLE d (id INT PRIMARY KEY, v TEXT);")
    c.same("SELECT count(*) FROM d;")
    a.sql("INSERT INTO d VALUES (1, 'x'), (2, 'y');")
    c.same("SELECT count(*) FROM d;")
    s = b.session()
    s.run("BEGIN")
    _, e = s.run("UPDATE d SET v = 'b' WHERE id = 1")
    assert e is None, e
    # Node a commits a write to the same row while b holds it.
    a.sql("UPDATE d SET v = 'a' WHERE id = 1;")
    c.same("SELECT v FROM d WHERE id = 1;")
    _, e = s.run("COMMIT")
    assert serialization_failure(e), f"the held transaction committed over a foreign write: {e}"
    assert c.same("SELECT v FROM d WHERE id = 1;").strip() == "a"
    # The session goes on.
    s.run("ROLLBACK")
    rows, e = s.run("SELECT v FROM d WHERE id = 2")
    assert e is None and rows == ["y"], (rows, e)
    s.close()


def parent_child(c):
    a, b, _ = c.nodes
    a.sql("CREATE TABLE p (id INT PRIMARY KEY); CREATE TABLE ch (id INT PRIMARY KEY, pid INT REFERENCES p(id));")
    c.same("SELECT count(*) FROM ch;")
    a.sql("INSERT INTO p VALUES (1), (2);")
    c.same("SELECT count(*) FROM p;")
    s1, s2 = a.session(), b.session()
    s1.run("BEGIN")
    s2.run("BEGIN")
    _, e1 = s1.run("DELETE FROM p WHERE id = 1")
    _, e2 = s2.run("INSERT INTO ch VALUES (10, 1)")
    out = {}
    t = [threading.Thread(target=lambda n=n, s=s: out.__setitem__(n, s.run("COMMIT")[1])) for n, s in (("a", s1), ("b", s2))]
    for x in t:
        x.start()
    for x in t:
        x.join(60)
    errs = [x for x in (e1, e2, out.get("a"), out.get("b")) if x]
    assert len(errs) == 1, f"expected one failure, got {errs}"
    orphans = c.same("SELECT count(*) FROM ch WHERE pid NOT IN (SELECT id FROM p);").strip()
    assert orphans == "0", f"{orphans} orphan rows"
    s1.close()
    s2.close()


def serial(c, per_node=60):
    a = c.nodes[0]
    a.sql("CREATE TABLE ev (id SERIAL PRIMARY KEY, node INT NOT NULL);")
    c.same("SELECT count(*) FROM ev;")
    errors = []

    def writer(node):
        s = node.session()
        for _ in range(per_node):
            _, e = s.run(f"INSERT INTO ev (node) VALUES ({node.nid})")
            if e:
                errors.append(e)
        s.close()

    threads = [threading.Thread(target=writer, args=(n,)) for n in c.nodes]
    for t in threads:
        t.start()
    for t in threads:
        t.join(300)
    assert not errors, f"{len(errors)} failed inserts, e.g. {errors[:2]}"
    got = c.same("SELECT count(*), count(DISTINCT id) FROM ev;").strip()
    assert got == f"{per_node * 3}|{per_node * 3}", got


def sequence(c, per_node=300):
    a = c.nodes[0]
    assert wait_for(lambda: not a.sql("CREATE SEQUENCE IF NOT EXISTS sq;", check=False).startswith("ERROR"), 30)
    for n in c.nodes:
        assert wait_for(lambda: not n.sql("SELECT nextval('sq');", check=False).startswith("ERROR"), 30), f"node {n.nid} has no sequence"
    given = [[] for _ in c.nodes]

    def take(i, count):
        given[i] += c.nodes[i].sql("SELECT nextval('sq');" * count, timeout=300).split()

    threads = [threading.Thread(target=take, args=(i, per_node)) for i in range(len(c.nodes))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(300)
    for n in c.nodes:
        n.stop(signal.SIGKILL)
    for n in c.nodes:
        n.start()
    assert wait_for(lambda: all(not n.sql("CREATE TABLE IF NOT EXISTS sq_up (id INT PRIMARY KEY);", check=False).startswith("ERROR")
                                for n in c.nodes), 60), "no writes after the restart"
    for i in range(len(c.nodes)):
        take(i, 20)
    every = [v for g in given for v in g]
    assert len(every) == (per_node + 20) * len(c.nodes), f"{len(every)} values"
    assert len(every) == len(set(every)), f"{len(every) - len(set(every))} values given twice"
    late = sum("reservation could not be written ahead" in line and "committed on another node" in line
               for log in {n.log for n in c.nodes} for line in open(log, errors="replace"))
    assert late == 0, f"{late} reservations given up for another node's"


def leader_sequence(c):
    lead = c.leader()
    lead.sql("CREATE SEQUENCE sq;")
    last = int(lead.sql("SELECT nextval('sq');" * 100).split()[-1])
    lead.stop(signal.SIGKILL)
    assert wait_for(lambda: c.leader() is not None, 60), "no new leader"
    got = int(c.leader().sql("SELECT nextval('sq');"))
    assert got > last, f"{got} after {last} on the leader before"


def another_leads(c, node):
    """Another member leads while `node` stands still, which it still does
    when this returns; that member."""
    os.killpg(node.proc.pid, signal.SIGSTOP)
    found = []

    def led():
        for n in c.nodes:
            if n is not node and not n.sql("CREATE TABLE IF NOT EXISTS __probe (id INT PRIMARY KEY);", check=False).startswith("ERROR"):
                found.append(n)
                return True
        return False

    assert wait_for(led, 60), f"no new leader while node {node.nid} stood still"
    return found[0]


def leader_sequence_again(c):
    """A leader that has counted stands still while another leads and goes
    on; back, it follows, and leads again. It went on from its own counters,
    and gave out again what the leader between had."""
    old = c.leader()
    old.sql("CREATE SEQUENCE sq; CREATE SEQUENCE sa; CREATE SEQUENCE sr; CREATE SEQUENCE sd; CREATE SEQUENCE st;"
            "CREATE TABLE plain (id BIGSERIAL, k INT PRIMARY KEY);"
            "CREATE TABLE hashed (id BIGSERIAL, k INT PRIMARY KEY) PARTITION BY HASH (k);"
            "CREATE TABLE ranged (id BIGSERIAL, k INT NOT NULL) PARTITION BY RANGE (k);"
            "CREATE TABLE ranged_1 PARTITION OF ranged FOR VALUES FROM (0) TO (15);"
            "CREATE TABLE ranged_2 PARTITION OF ranged FOR VALUES FROM (15) TO (1000);")
    old.sql("SELECT nextval('sq'), nextval('sa'), nextval('sr'), nextval('sd');" * 5)
    # Restarted by the next leader, whose values then reach as far.
    old.sql("SELECT nextval('st');" * 20)
    tables = ("plain", "hashed", "ranged")
    for t in tables:
        old.sql(f"INSERT INTO {t} (k) SELECT g FROM generate_series(1, 5) g;")
    try:
        new = another_leads(c, old)
        last = int(new.sql("SELECT nextval('sq');" * 60).split()[-1])
        restarted = int(new.sql("ALTER SEQUENCE st RESTART;" + "SELECT nextval('st');" * 30).split()[-1])
        new.sql("ALTER SEQUENCE sa RESTART WITH 1000 INCREMENT BY 10; ALTER SEQUENCE sr RENAME TO renamed; DROP SEQUENCE sd;"
                "CREATE SEQUENCE made START WITH 500;")
        for t in tables:
            new.sql(f"INSERT INTO {t} (k) SELECT g FROM generate_series(11, 30) g;")
        # The ids of rows that are gone are not given again either.
        top = {t: int(new.sql(f"SELECT max(id) FROM {t};")) for t in tables}
        for t in tables:
            new.sql(f"DELETE FROM {t} WHERE k > 25;")
    finally:
        os.killpg(old.proc.pid, signal.SIGCONT)
    assert wait_for(lambda: old.sql("SELECT count(*) FROM ranged;", check=False) == "20\n", 60), "the old leader does not follow"
    # A follower takes no value, and shows the leader's.
    said = old.sql("SELECT nextval('sq');", check=False)
    assert said.startswith("ERROR") and "follower" in said, f"nextval on a follower: {said!r}"
    assert int(old.sql("SELECT last_value FROM sq;")) >= last, "a follower shows an old last_value"
    leads_again(c, old, new)
    got = int(old.sql("SELECT nextval('st');"))
    assert got > restarted, f"{got} after {restarted} since the restart on the leader between"
    got = int(old.sql("SELECT nextval('sq');"))
    assert got > last, f"{got} after {last} on the leader between"
    assert old.sql("SELECT nextval('sa'); SELECT nextval('sa'); SELECT nextval('made');").split() == ["1000", "1010", "500"]
    assert int(old.sql("SELECT nextval('renamed');")) > 5
    for name in ("sr", "sd"):
        said = old.sql(f"SELECT nextval('{name}');", check=False)
        assert "does not exist" in said, f"{name}: {said!r}"
    for t in tables:
        got = int(old.sql(f"INSERT INTO {t} (k) VALUES (100) RETURNING id;"))
        assert got > top[t], f"{t}: id {got} after {top[t]} on the leader between"


def leads_again(c, old, lead):
    """`old` leads once more, after `lead`."""
    for _ in range(25):
        if lead is old:
            return
        stopped, lead = lead, another_leads(c, lead)
        os.killpg(stopped.proc.pid, signal.SIGCONT)
    assert lead is old, "the old leader was not elected again"


def leader_serial_moved(c):
    """No row held them, and the next leader gave the first again and went on
    from before the others."""
    old = c.leader()
    old.sql("CREATE TABLE taken (id BIGSERIAL, k INT); CREATE TABLE ident (id BIGINT GENERATED ALWAYS AS IDENTITY, k INT);"
            "CREATE TABLE hashed (id BIGSERIAL, k INT PRIMARY KEY) PARTITION BY HASH (k);"
            "CREATE TABLE back (id BIGSERIAL, k INT); CREATE SEQUENCE sq; CREATE SEQUENCE sf;")
    last = int(old.sql("SELECT nextval('taken_id_seq');" * 40).split()[-1])
    old.sql("SELECT setval('hashed_id_seq', 500); SELECT setval('ident_id_seq', 700, false);")
    old.sql("INSERT INTO back (k) SELECT g FROM generate_series(1, 60) g; DELETE FROM back; SELECT setval('back_id_seq', 5);")
    old.sql("SELECT nextval('sq'), nextval('sf') FROM generate_series(1, 9); SELECT setval('sq', 3); SELECT setval('sf', 4, false);")
    # Taken of a counter the block itself had started again, with no record
    # of it from before.
    old.sql("CREATE TABLE again (id BIGSERIAL, k INT); CREATE TABLE again_set (id BIGSERIAL, k INT);"
            "INSERT INTO again (k) VALUES (1), (2); INSERT INTO again_set (k) VALUES (1), (2);")
    again = int(old.sql("BEGIN; TRUNCATE again RESTART IDENTITY; SELECT nextval('again_id_seq'); COMMIT;").split()[-1])
    assert again == 1, f"{again} after the restart"
    old.sql("BEGIN; TRUNCATE again_set RESTART IDENTITY; SELECT setval('again_set_id_seq', 1000); COMMIT;")
    old.sql("CREATE TABLE named (id BIGSERIAL, k INT);")
    named = int(old.sql("SELECT nextval('named_id_seq');" * 40).split()[-1])
    old.sql("BEGIN; ALTER TABLE named RENAME TO renamed; COMMIT;")
    c.same("SELECT count(*) FROM renamed;")
    c.same("SELECT count(*) FROM back;")
    old.stop(signal.SIGKILL)
    assert wait_for(lambda: c.leader() is not None, 60), "no new leader"
    new = c.leader()

    def given(table):
        return int(new.sql(f"INSERT INTO {table} (k) VALUES (1000) RETURNING id;"))

    got = given("taken")
    assert got > last, f"id {got}, and a client was given {last}"
    got = given("hashed")
    assert got > 500, f"id {got} after setval 500"
    got = given("ident")
    assert got >= 700, f"id {got} after setval 700, false"
    got = given("back")
    assert 5 < got < 60, f"id {got} after setval 5"
    got = given("again")
    assert got > again, f"id {got}, and a client was given {again} since the restart"
    got = given("again_set")
    assert got > 1000, f"id {got} after setval 1000 in the block of a restart"
    got = given("renamed")
    assert got > named, f"id {got} after the rename, and a client was given {named}"
    got = new.sql("SELECT nextval('sq'); SELECT nextval('sf');").split()
    assert got == ["4", "4"], f"{got} after setval 3, and 4, false"
    # A counter that starts again leaves what was recorded of it.
    new.sql("SELECT nextval('taken_id_seq'); TRUNCATE taken RESTART IDENTITY;")
    assert given("taken") == 1
    old.start()
    leads_again(c, old, new)
    got = int(old.sql("INSERT INTO taken (k) VALUES (1) RETURNING id;"))
    assert 1 < got < last, f"id {got} after 1 since the restart"


def leader_serial_prepared(c):
    """The next leader knew nothing of the ids a prepared transaction holds."""
    old = c.leader()
    old.sql("CREATE TABLE t (id BIGSERIAL, k TEXT); INSERT INTO t (k) SELECT 'first' FROM generate_series(1, 5) g;")
    old.sql("BEGIN; INSERT INTO t (k) SELECT 'prepared' FROM generate_series(1, 50) g; PREPARE TRANSACTION 'ids';")
    try:
        new = another_leads(c, old)
        new.sql("INSERT INTO t (k) SELECT 'new' FROM generate_series(1, 80) g;")
    finally:
        os.killpg(old.proc.pid, signal.SIGCONT)
    assert wait_for(lambda: old.sql("SELECT count(*) FROM t;", check=False) == "85\n", 60), "the old leader does not follow"
    leads_again(c, old, new)
    old.sql("COMMIT PREPARED 'ids';")
    twice = "SELECT count(*), count(DISTINCT id) FROM t;"
    assert old.sql(twice) == "135|135\n", old.sql(twice)
    c.same(twice)


def leader_serial_followed(c):
    old = c.leader()
    old.sql("CREATE TABLE ranged (id BIGSERIAL, k INT NOT NULL) PARTITION BY RANGE (k);"
            "CREATE TABLE apart (id BIGINT NOT NULL, k INT NOT NULL);"
            "ALTER TABLE ranged ATTACH PARTITION apart FOR VALUES FROM (0) TO (1000);"
            "INSERT INTO ranged (k) SELECT g FROM generate_series(1, 5) g;")
    try:
        new = another_leads(c, old)
        new.sql("INSERT INTO ranged (k) SELECT g FROM generate_series(11, 30) g;")
        top = int(new.sql("SELECT max(id) FROM ranged;"))
        new.sql("DELETE FROM ranged WHERE k > 25;")
    finally:
        os.killpg(old.proc.pid, signal.SIGCONT)
    assert wait_for(lambda: old.sql("SELECT count(*) FROM ranged;", check=False) == "20\n", 60), "the old leader does not follow"
    leads_again(c, old, new)
    got = int(old.sql("INSERT INTO ranged (k) VALUES (100) RETURNING id;"))
    assert got > top, f"id {got} after {top} on the leader between"
    # No other member has led since this table is there.
    old.sql("CREATE TABLE hashed (id BIGSERIAL, k INT PRIMARY KEY) PARTITION BY HASH (k);"
            "INSERT INTO hashed (k) SELECT g FROM generate_series(1, 40) g;")
    top = int(old.sql("SELECT max(id) FROM hashed;"))
    old.sql(f"DELETE FROM hashed WHERE id > {top - 10};")
    c.same("SELECT count(*) FROM hashed;")
    for n in c.nodes:
        if n is not old:
            n.stop(signal.SIGKILL)
            n.start()
            c.same("SELECT count(*) FROM hashed;")
    old.stop(signal.SIGKILL)
    assert wait_for(lambda: c.leader() is not None, 60), "no new leader"
    got = int(c.leader().sql("INSERT INTO hashed (k) VALUES (1000) RETURNING id;"))
    assert got > top, f"id {got} after {top}, whose row was deleted"


def leader_block(c):
    """The ids of an open block are known to nobody. It stays open while its
    node follows, and committed when that led again, beside the rows another
    leader had given the same ids."""
    old = c.leader()
    old.sql("CREATE TABLE t (id BIGSERIAL, k TEXT); CREATE TABLE u (id INT PRIMARY KEY);"
            "INSERT INTO t (k) SELECT 'first' FROM generate_series(1, 5) g;")
    block, other = old.session(), old.session()
    block.run("BEGIN")
    block.run("INSERT INTO t (k) VALUES ('block')")
    # One that took no id commits all the same.
    other.run("BEGIN")
    other.run("INSERT INTO u VALUES (1)")
    try:
        new = another_leads(c, old)
        new.sql("INSERT INTO t (k) VALUES ('new');")
    finally:
        os.killpg(old.proc.pid, signal.SIGCONT)
    assert wait_for(lambda: old.sql("SELECT count(*) FROM t;", check=False) == "6\n", 60), "the old leader does not follow"
    leads_again(c, old, new)
    said = block.run("COMMIT")
    twice = old.sql("SELECT id, count(*) FROM t GROUP BY id HAVING count(*) > 1;")
    assert twice == "", f"ids given twice: {twice!r}; COMMIT said {said!r}"
    assert "could not serialize access" in str(said), f"COMMIT said {said!r}"
    said = other.run("COMMIT")
    assert old.sql("SELECT count(*) FROM u;") == "1\n", f"a block without ids was refused: {said!r}"
    old.sql("INSERT INTO t (k) VALUES ('after');")


def leader_cut_off(c):
    """More values than are reserved, taken where no quorum hears of it: the
    statement answered them, and the next leader gave them again."""
    old = c.leader()
    old.sql("CREATE SEQUENCE sq;")
    given = [int(old.sql("SELECT nextval('sq');"))]
    others = [n for n in c.nodes if n is not old]
    for n in others:
        os.killpg(n.proc.pid, signal.SIGSTOP)
    said = old.sql("SELECT nextval('sq') FROM generate_series(1, 100);", check=False, timeout=120)
    if not said.startswith("ERROR"):
        given += [int(v) for v in said.split()]
    os.killpg(old.proc.pid, signal.SIGSTOP)
    for n in others:
        os.killpg(n.proc.pid, signal.SIGCONT)
    try:
        new = another_leads(c, old)
        got = int(new.sql("SELECT nextval('sq');"))
    finally:
        os.killpg(old.proc.pid, signal.SIGCONT)
    assert got > max(given), f"{got} after {max(given)}, which the leader before gave a client"
    assert said.startswith("ERROR"), f"no error: {said[:200]!r}"


def sequence_altered(c):
    a, b, d = c.nodes

    def run(node, sql):
        """A schema change may give way to another node's; it is run again."""
        assert wait_for(lambda: not node.sql(sql, check=False).startswith("ERROR"), 30), f"node {node.nid}: {sql}"

    for name in ("sa", "sv", "sd"):
        run(a, f"CREATE SEQUENCE {name};")
    # Every node counts on its own from here on.
    for n in c.nodes:
        run(n, "SELECT nextval('sa'), nextval('sv'), nextval('sd');")
    run(a, "ALTER SEQUENCE sa RESTART WITH 1000 INCREMENT BY 10;")
    run(a, "CREATE SEQUENCE made START WITH 500;")
    run(a, "SELECT setval('sv', 300);")
    run(a, "DROP SEQUENCE sd;")
    run(a, "CREATE TABLE after (id INT PRIMARY KEY);")
    c.same("SELECT count(*) FROM after;")

    def value(node, name):
        said = node.sql(f"SELECT nextval('{name}');", check=False)
        return None if said.startswith("ERROR") else int(said)

    got = {name: [] for name in ("sa", "sv", "made")}
    for n in (b, d):
        assert wait_for(lambda: (value(n, "sa") or 0) >= 1000, 30), f"node {n.nid} goes on with the sequence as it was"
        assert wait_for(lambda: (value(n, "sv") or 0) > 300, 30), f"node {n.nid} has not heard of the setval"
        assert wait_for(lambda: value(n, "sd") is None, 30), f"node {n.nid} counts a dropped sequence"
    for n in c.nodes:
        for name in got:
            got[name] += [value(n, name) for _ in range(20)]
    for name, least in (("sa", 1000), ("sv", 300), ("made", 500)):
        values = got[name]
        assert None not in values and len(set(values)) == len(values), f"{name}: {sorted(map(str, values))}"
        assert min(values) >= least, f"{name}: {min(values)}"
    assert all(v % 10 == 0 for v in got["sa"]), f"sa counts by 10: {got['sa']}"


def restart(c):
    a, b, d = c.nodes
    a.sql("CREATE TABLE r (id INT PRIMARY KEY, v INT);")
    c.same("SELECT count(*) FROM r;")
    a.sql("INSERT INTO r SELECT g, g FROM generate_series(1, 200) g;")
    c.same("SELECT count(*), sum(v) FROM r;")
    # A follower (or the leader; any one node) stops and misses writes.
    d.stop()
    a.sql("INSERT INTO r SELECT g, g FROM generate_series(201, 400) g;")
    b.sql("UPDATE r SET v = v * 2 WHERE id <= 100;")
    d.start()
    c.same("SELECT count(*), sum(v) FROM r;")
    # Every node killed in turn (one of them is the leader): the others go on.
    for victim in c.nodes:
        victim.stop(signal.SIGKILL)
        live = [n for n in c.nodes if n is not victim]
        ok = wait_for(lambda: live[0].sql(f"INSERT INTO r VALUES ({1000 + victim.nid}, 1);", check=False).startswith("ERROR") is False, 30)
        assert ok, f"no write committed with node {victim.nid} down"
        victim.start()
        c.same("SELECT count(*), sum(v) FROM r;")


def crash_under_load(c, seconds=60, writers_per_node=2):
    """Writers on every node insert unique rows while a random node is
    SIGKILLed and restarted every few seconds. Every acknowledged insert
    must be on every node exactly once; one whose outcome was unknown
    (08007, or the connection lost) may be there or not; and the nodes
    must hold the same rows."""
    a = c.nodes[0]
    a.sql("CREATE TABLE crash (id BIGINT PRIMARY KEY, node INT NOT NULL, payload TEXT);")
    c.same("SELECT count(*) FROM crash;")
    acked, unknown, refused = set(), set(), [0]
    lock = threading.Lock()
    stop = time.time() + seconds
    next_id = [0]

    def writer(node, w):
        s = None
        while time.time() < stop:
            with lock:
                next_id[0] += 1
                i = next_id[0]
            try:
                if s is None:
                    if not node.proc or node.proc.poll() is not None:
                        time.sleep(0.2)
                        continue
                    s = node.session()
                _, e = s.run(f"INSERT INTO crash VALUES ({i}, {node.nid}, 'w{w}-{i}')", timeout=20)
            except Exception:
                # The node died under the statement: its outcome is unknown.
                with lock:
                    unknown.add(i)
                try:
                    s.close()
                except Exception:
                    pass
                s = None
                time.sleep(0.2)
                continue
            with lock:
                if e is None:
                    acked.add(i)
                elif "08007" in e or "57P" in e or "terminat" in e or "connection" in e.lower():
                    unknown.add(i)
                else:
                    refused[0] += 1
        if s:
            s.close()

    def chaos():
        rng = random.Random(7)
        while time.time() < stop - 5:
            time.sleep(rng.uniform(3, 6))
            victim = rng.choice(c.nodes)
            victim.stop(signal.SIGKILL)
            time.sleep(rng.uniform(0.5, 2))
            try:
                victim.start()
            except Exception as e:
                print(f"     restart of node {victim.nid} failed: {e}")

    threads = [threading.Thread(target=writer, args=(n, w)) for n in c.nodes for w in range(writers_per_node)]
    threads.append(threading.Thread(target=chaos))
    for t in threads:
        t.start()
    for t in threads:
        t.join(seconds + 120)
    for n in c.nodes:
        if not n.proc or n.proc.poll() is not None:
            n.start()
    rows = c.same("SELECT id FROM crash ORDER BY id;", timeout=120)
    present = [int(x) for x in rows.split()]
    assert len(present) == len(set(present)), "a row appears twice"
    present = set(present)
    lost = acked - present
    assert not lost, f"{len(lost)} acknowledged inserts are missing, e.g. {sorted(lost)[:5]}"
    extra = present - acked - unknown
    assert not extra, f"{len(extra)} rows were never acknowledged nor in doubt, e.g. {sorted(extra)[:5]}"
    print(f"     {len(acked)} acknowledged, {len(unknown)} in doubt ({len(present & unknown)} of them committed), {refused[0]} refused")


def planned_stop(c):
    """Every node restarted once, the Raft leader first each time. A writer
    on a node that stays up must see no error: the leader hands over before
    it stops, and a commit that finds no leader waits for one."""
    a = c.nodes[0]
    a.sql("CREATE TABLE planned (id BIGINT PRIMARY KEY, node INT NOT NULL);")
    c.same("SELECT count(*) FROM planned;")
    lock = threading.Lock()
    done = threading.Event()
    down = set()          # nodes being restarted: their writers stand aside
    busy = {n.nid: 0 for n in c.nodes}
    next_id, acked, errors, slowest = [0], set(), [], [0.0]

    def writer(node):
        s = None
        while not done.is_set():
            with lock:
                off = node.nid in down
                if not off:
                    next_id[0] += 1
                    i = next_id[0]
                    busy[node.nid] += 1
            if off:
                if s:
                    s.close()
                    s = None
                time.sleep(0.05)
                continue
            try:
                s = s or node.session()
                t = time.time()
                _, e = s.run(f"INSERT INTO planned VALUES ({i}, {node.nid})", timeout=30)
                with lock:
                    slowest[0] = max(slowest[0], time.time() - t)
                    if e is None:
                        acked.add(i)
                    else:
                        errors.append(f"node {node.nid}: {e}")
            except Exception as e:
                with lock:
                    errors.append(f"node {node.nid}: {e}")
                s = None
            finally:
                with lock:
                    busy[node.nid] -= 1
            time.sleep(0.01)
        if s:
            s.close()

    threads = [threading.Thread(target=writer, args=(n,)) for n in c.nodes for _ in range(2)]
    for t in threads:
        t.start()
    try:
        left = list(c.nodes)
        while left:
            time.sleep(2)
            leading = [n for n in left if n.metric("rdb_raft_leader") == 1]
            victim = (leading or left)[0]
            left.remove(victim)
            with lock:
                down.add(victim.nid)
            assert wait_for(lambda: busy[victim.nid] == 0, 30), f"node {victim.nid}'s writers did not stop"
            victim.stop()
            time.sleep(2)
            victim.start()
            assert wait_for(lambda: victim.ready() == 200, 60), f"node {victim.nid} is not ready"
            with lock:
                down.discard(victim.nid)
        time.sleep(2)
    finally:
        done.set()
        for t in threads:
            t.join(60)
    assert not errors, f"{len(errors)} errors, e.g. {errors[:3]}"
    present = {int(x) for x in c.same("SELECT id FROM planned ORDER BY id;", timeout=60).split()}
    assert present == acked, f"{len(acked - present)} lost, {len(present - acked)} never acknowledged"
    print(f"     {len(acked)} commits, the slowest took {slowest[0]:.2f} s")


def leader_replicates(c):
    """Leader mode (a shard's Raft group): writes on the leader reach every
    replica; a follower refuses a write (25006) and serves a read after the
    leader's read point."""
    lead = c.leader()
    assert lead, "no leader"
    lead.sql("CREATE TABLE lr (id BIGINT PRIMARY KEY, v TEXT);")
    lead.sql("INSERT INTO lr VALUES " + ",".join(f"({i}, 'v{i}')" for i in range(1, 301)) + ";")
    lead.sql("UPDATE lr SET v = 'u' WHERE id <= 50; DELETE FROM lr WHERE id > 290;")
    want = lead.sql("SELECT count(*), min(v), max(v) FROM lr;")
    assert want.startswith("290|"), want
    for f in [n for n in c.nodes if n is not lead]:
        got = f.sql("SELECT count(*), min(v), max(v) FROM lr;", check=False)
        assert got == want, f"follower {f.nid} answered {got!r}, the leader {want!r}"
        err = f.sql("INSERT INTO lr VALUES (999, 'x');", check=False)
        assert err.startswith("ERROR") and "25006" in err or "follower" in err, f"a follower took a write: {err!r}"


def leader_columnar(c):
    """Leader mode: a column-only table's loads, an added column, UPDATE,
    DELETE and TRUNCATE, a .crdb export, import and drain and its change to a
    row table reach every replica; after the leader is killed the next one has
    the same rows, and after a full restart every node does."""
    lead = c.leader()
    assert lead, "no leader"
    check = "SELECT count(*), sum(n), min(v), max(v), count(z) FROM {};"
    changes_columnar(lead)
    lead.sql("CREATE TABLE lc (id BIGINT NOT NULL, v TEXT, n INT) USING column_only;")
    lead.sql("INSERT INTO lc SELECT g, CASE WHEN g % 7 = 0 THEN NULL ELSE 'v' || g END, g % 1000 FROM generate_series(1, 20000) g;")
    lead.sql("ALTER TABLE lc ADD COLUMN z INT;")
    lead.sql("INSERT INTO lc SELECT g, 'late' || g, g % 1000, g FROM generate_series(20001, 21000) g;")
    lead.sql("CREATE TABLE lc2 (id BIGINT NOT NULL, v TEXT, n INT, z INT) USING column_only;")
    lead.sql("CREATE TABLE lc3 (id BIGINT NOT NULL, v TEXT, n INT, z INT, tenant INT);")
    lead.sql("EXPORT CRDB FROM lc INTO lcp;")
    lead.sql("IMPORT CRDB INTO lc2 FROM lcp;")
    lead.sql("IMPORT CRDB INTO lc3 FROM lcp SET (tenant = 4);")
    lead.sql("CREATE TABLE lc4 (id BIGINT NOT NULL, v TEXT, n INT, z INT) USING column_only;")
    lead.sql("INSERT INTO lc4 SELECT * FROM lc;")
    lead.sql("EXPORT CRDB FROM lc4 INTO lcq DRAIN;")
    lead.sql("CREATE TABLE lc5 (id BIGINT NOT NULL, v TEXT, n INT, z INT) USING column_only;")
    lead.sql("INSERT INTO lc5 SELECT * FROM lc;")
    lead.sql("TRUNCATE lc5;")
    lead.sql("CREATE TABLE lc7 (id BIGINT NOT NULL, v TEXT, n INT, z INT) USING column_only;")
    lead.sql("INSERT INTO lc7 SELECT * FROM lc;")
    lead.sql("UPDATE lc7 SET n = n + 1, v = 'changed' WHERE id % 10 = 0;")
    lead.sql("BEGIN; DELETE FROM lc7 WHERE id % 3 = 0; SAVEPOINT s; DELETE FROM lc7; ROLLBACK TO SAVEPOINT s; COMMIT;")
    lead.sql("CREATE TABLE lc6 (id BIGINT NOT NULL, v TEXT, n INT, z INT) USING column_only;")
    lead.sql("INSERT INTO lc6 SELECT * FROM lc;")
    lead.sql("ALTER TABLE lc6 SET ACCESS METHOD heap;")
    lead.sql("UPDATE lc6 SET n = n + 1 WHERE id = 5;")
    want = {t: lead.sql(check.format(t)) for t in ("lc", "lc2", "lc3", "lc4", "lc5", "lc6", "lc7")}
    assert want["lc"].startswith("21000|"), want
    assert want["lc2"] == want["lc"] and want["lc3"] == want["lc"], want
    assert want["lc4"].startswith("0|") and want["lc5"].startswith("0|"), want
    assert want["lc7"].startswith("14000|"), want
    assert want["lc6"].startswith("21000|") and want["lc6"] != want["lc"], want
    stage = "SELECT count(*) FROM pg_class WHERE relname LIKE 'crdb_stage_%';"

    def agree(nodes, why):
        for n in nodes:
            for t, w in want.items():
                assert wait_for(lambda: n.sql(check.format(t), check=False) == w, 60), \
                    f"{why}: node {n.nid} answers {n.sql(check.format(t), check=False)!r} for {t}, the leader {w!r}"
            assert n.sql(stage, check=False).strip() == "0", f"{why}: node {n.nid} kept a statement's own table: {n.sql(stage, check=False)!r}"

    agree(c.nodes, "after the writes")
    lead.stop(signal.SIGKILL)
    new = None
    deadline = time.time() + 60
    while time.time() < deadline and new is None:
        for n in c.nodes:
            if n is not lead and not n.sql("CREATE TABLE IF NOT EXISTS lc_new (id INT PRIMARY KEY);", check=False).startswith("ERROR"):
                new = n
                break
        time.sleep(0.5)
    assert new, "no new leader took a write after the leader was killed"
    agree([new], "the new leader")
    new.sql("INSERT INTO lc SELECT g, 'more' || g, g % 1000, g FROM generate_series(21001, 22000) g;")
    changes_columnar(new)
    new.sql("DELETE FROM lc7 WHERE n < 100;")
    want["lc7"] = new.sql(check.format("lc7"))
    want["lc"] = new.sql(check.format("lc"))
    assert want["lc"].startswith("22000|"), want
    lead.start()
    for n in c.nodes:
        n.stop(signal.SIGKILL)
    for n in c.nodes:
        n.start()
    assert wait_for(lambda: c.leader() is not None, 60), "no leader after a full restart"
    agree(c.nodes, "after a full restart")


def changes_columnar(node):
    """Waits until `node` takes an UPDATE of a column-only table: it asks the
    other members first whether they can read it."""
    node.sql("CREATE TABLE IF NOT EXISTS lc_may (a INT) USING column_only;")
    assert wait_for(lambda: not node.sql("INSERT INTO lc_may VALUES (1); UPDATE lc_may SET a = 2;", check=False).startswith("ERROR"), 60), \
        f"node {node.nid} refuses an UPDATE of a column-only table: {node.sql('UPDATE lc_may SET a = 3;', check=False)!r}"


def leader_columnar_crash(c, rounds=8):
    """The leader inserts, updates and deletes rows of a column-only table
    without a pause while its followers are SIGKILLed in turn, one at a time:
    whatever an entry had written when a follower died, it has the entry's
    rows once."""
    lead = c.leader()
    assert lead, "no leader"
    changes_columnar(lead)
    lead.sql("CREATE TABLE cc (id BIGINT, k INT, v TEXT) USING column_only;")
    lead.sql("INSERT INTO cc SELECT g, g % 50, 'x' FROM generate_series(1, 20000) g;")
    stop, failed = threading.Event(), []

    def write():
        i = 0
        while not stop.is_set():
            i += 1
            for sql in (f"INSERT INTO cc SELECT g, g % 50, 'n{i}' FROM generate_series(1, 3000) g;",
                        f"UPDATE cc SET v = v || 'u' WHERE k = {i % 50};",
                        f"DELETE FROM cc WHERE k = {(i * 7) % 50} AND id % 2 = 0;"):
                got = lead.sql(sql, check=False)
                if got.startswith("ERROR"):
                    failed.append(got)

    writer = threading.Thread(target=write)
    writer.start()
    try:
        followers = [n for n in c.nodes if n is not lead]
        for i in range(rounds):
            f = followers[i % 2]
            time.sleep(random.uniform(0.5, 2.0))
            f.stop(signal.SIGKILL)
            time.sleep(0.5)
            f.start()
    finally:
        stop.set()
        writer.join()
    assert not failed, f"{len(failed)} writes failed on the leader, the first: {failed[0]}"
    c.same("SELECT count(*), sum(id), sum(k), sum(length(v)), min(v), max(v) FROM cc;", timeout=180)
    c.same("SELECT k, v, count(*) FROM cc GROUP BY k, v ORDER BY k, v;", timeout=60)


def certified_altered(c):
    """[`certified_columnar`] with an ordinary table: a member whose ALTER gives
    way to another member's row writes that row to the table as it was before."""
    certified_columnar(c, "CREATE TABLE cv (id INT PRIMARY KEY, v INT);")


def certified_columnar(c, table="CREATE TABLE cv (id INT, v INT) USING column_only;"):
    """A column-only table under certified replication, written on every node:
    changes of different rows on two nodes pass, of the same row one of the
    two fails with 40001; an ALTER beside another node's rows fails or the
    rows do, and every node has the same columns; a node killed in between
    comes back to the same rows."""
    a, b, x = c.nodes
    for n in c.nodes:
        changes_columnar(n)
    a.sql(table)
    assert wait_for(lambda: all(not n.sql("SELECT 1 FROM cv;", check=False).startswith("ERROR") for n in c.nodes), 30), "cv is not everywhere"
    for i, n in enumerate(c.nodes):
        n.sql(f"INSERT INTO cv SELECT g, 0 FROM generate_series({i * 5000 + 1}, {i * 5000 + 5000}) g;")
    assert wait_for(lambda: c.same("SELECT count(*), sum(v) FROM cv;").strip() == "15000|0", 60), "rows are missing"
    # Different rows.
    s, t = Session(a), Session(b)
    try:
        for sql in ("BEGIN", "UPDATE cv SET v = 1 WHERE id <= 100"):
            assert s.run(sql)[1] is None
        for sql in ("BEGIN", "DELETE FROM cv WHERE id BETWEEN 101 AND 200", "COMMIT"):
            err = t.run(sql)[1]
            assert err is None, f"{sql}: {err}"
        err = s.run("COMMIT")[1]
        assert err is None, f"changes of different rows clash: {err}"
        # The same row.
        for one in (s, t):
            one.run("BEGIN")
        assert s.run("UPDATE cv SET v = v + 1 WHERE id = 300")[1] is None
        assert t.run("UPDATE cv SET v = v + 10 WHERE id = 300")[1] is None
        errors = [t.run("COMMIT")[1], s.run("COMMIT")[1]]
        assert sum(e is None for e in errors) == 1 and any(serialization_failure(e) for e in errors), errors
        # A row that is locked here gives way to a write that is committed.
        s.run("BEGIN")
        assert s.run("SELECT * FROM cv WHERE id = 400 FOR UPDATE")[1] is None
        b.sql("UPDATE cv SET v = 7 WHERE id = 400;")
        assert wait_for(lambda: a.sql("SELECT v FROM cv WHERE id = 400;").strip() == "7", 30), "a row lock holds the group up"
        # (Told at its next statement, which fails the block, or at COMMIT.)
        errors = [s.run("UPDATE cv SET v = 8 WHERE id = 401")[1], s.run("COMMIT")[1]]
        assert any(serialization_failure(e) for e in errors if e), errors
        assert a.sql("SELECT v FROM cv WHERE id = 401;").strip() != "8", "a transaction that lost its row committed"
    finally:
        s.close()
        t.close()
    # A column added while the other nodes write.
    stop = threading.Event()

    def write(n):
        i = 0
        while not stop.is_set():
            i += 1
            n.sql(f"INSERT INTO cv (id, v) VALUES ({100000 * n.nid + i}, 1); DELETE FROM cv WHERE id = {100000 * n.nid + i - 3};", check=False)

    writers = [threading.Thread(target=write, args=(n,)) for n in (b, x)]
    for w in writers:
        w.start()
    try:
        added = 0
        for i in range(40):
            got = a.sql(f"ALTER TABLE cv ADD COLUMN c{i} INT;", check=False)
            # (08007: the entry was lost with the leader of the moment.)
            assert not got.startswith("ERROR") or serialization_failure(got) or "08007" in got, got
            added += not got.startswith("ERROR")
    finally:
        stop.set()
        for w in writers:
            w.join()
    print(f"     {added} of 40 columns added beside two writers, the others failed with 40001")
    columns = "SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = 'cv';"
    c.same(columns, timeout=60)
    rows = "SELECT id, v, count(*) FROM cv GROUP BY id, v ORDER BY id, v;"
    c.same(rows, timeout=60)
    x.stop(signal.SIGKILL)
    # (The one killed may have ordered the commits, and the second meets rows
    # of the first: both may be told to try again.)
    for n, sql in ((a, "UPDATE cv SET v = v + 1 WHERE id % 3 = 0;"), (b, "DELETE FROM cv WHERE id % 5 = 0;")):
        said = []
        assert wait_for(lambda: said.append(n.sql(sql, check=False)) or not said[-1].startswith("ERROR"), 60), said[-1]
        assert all(serialization_failure(one) or "08007" in one or "no leader" in one for one in said[:-1]), said
    x.start()
    c.same(rows, timeout=90)


def leader_failover(c):
    """The leader is killed: another is elected and takes writes; the old
    one rejoins as a follower and catches up; a restart duplicates nothing
    (its own committed entries are skipped on replay)."""
    lead = c.leader()
    lead.sql("CREATE TABLE lf (id BIGINT PRIMARY KEY, n INT);")
    lead.sql("INSERT INTO lf SELECT g, g FROM generate_series(1, 200) g;")
    lead.stop(signal.SIGKILL)
    new = None
    deadline = time.time() + 60
    while time.time() < deadline and new is None:
        for n in c.nodes:
            if n is not lead and not n.sql("INSERT INTO lf VALUES (1000, 1);", check=False).startswith("ERROR"):
                new = n
                break
        time.sleep(0.5)
    assert new, "no new leader took a write after the leader was killed"
    new.sql("INSERT INTO lf SELECT g, g FROM generate_series(201, 300) g;")
    lead.start()
    want = new.sql("SELECT count(*), sum(n) FROM lf;")
    assert want.startswith("301|"), want
    assert wait_for(lambda: lead.sql("SELECT count(*), sum(n) FROM lf;", check=False) == want, 60), \
        f"the old leader did not catch up: {lead.sql('SELECT count(*), sum(n) FROM lf;', check=False)!r} vs {want!r}"
    # Every node restarted: nothing applied twice.
    for n in c.nodes:
        n.stop(signal.SIGKILL)
    for n in c.nodes:
        n.start()
    assert wait_for(lambda: c.leader() is not None, 60), "no leader after a full restart"
    for n in c.nodes:
        assert wait_for(lambda: n.sql("SELECT count(*), sum(n) FROM lf;", check=False) == want, 60), \
            f"node {n.nid} after a full restart: {n.sql('SELECT count(*), sum(n) FROM lf;', check=False)!r}"


def leader_names(c):
    """A partitioned table, a view, a function and a trigger made on the
    leader are known to the member that takes over from its first write: the
    names were read again every two seconds, and a row it took before that
    went into the parent itself, where no query found it."""
    lead = c.leader()
    others = [n for n in c.nodes if n is not lead]
    # Every member has read its names once: there is a first of each.
    lead.sql("CREATE TABLE n0 (ts DATE NOT NULL, n INT) PARTITION BY RANGE (ts);")
    lead.sql("CREATE TABLE n0_1 PARTITION OF n0 FOR VALUES FROM ('2020-05-01') TO ('2020-06-01');")
    lead.sql("CREATE TABLE g0 (n INT);")
    lead.sql("CREATE FUNCTION seven() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.n := 7; RETURN NEW; END $$;")
    lead.sql("CREATE TRIGGER t0 BEFORE INSERT ON g0 FOR EACH ROW EXECUTE FUNCTION seven();")
    lead.sql("CREATE VIEW v0 AS SELECT n FROM g0;")
    lead.sql("INSERT INTO n0 VALUES ('2020-05-05', 1);")
    lead.sql("INSERT INTO g0 VALUES (1);")
    for n in others:
        assert wait_for(lambda: n.sql("SELECT count(*) FROM v0, n0;", check=False).strip() == "1", 30), f"node {n.nid} has not the first tables"
    time.sleep(2.5)
    for sql in (
        "CREATE TABLE n1 (ts DATE NOT NULL, n INT) PARTITION BY RANGE (ts);",
        "CREATE TABLE n1_1 PARTITION OF n1 FOR VALUES FROM ('2020-05-01') TO ('2020-06-01');",
        "CREATE TABLE g1 (n INT);",
        "CREATE TRIGGER t1 BEFORE INSERT ON g1 FOR EACH ROW EXECUTE FUNCTION seven();",
        "CREATE VIEW v1 AS SELECT n + 1 AS m FROM g1;",
    ):
        lead.sql(sql)
    lead.stop(signal.SIGKILL)
    new, deadline = None, time.time() + 60
    while time.time() < deadline and new is None:
        for n in others:
            if not n.sql("INSERT INTO n1 VALUES ('2020-05-05', 2);", check=False).startswith("ERROR"):
                new = n
                break
        time.sleep(0.02)
    assert new, "no new leader took a write after the leader was killed"
    new.sql("INSERT INTO g1 VALUES (1);")
    assert new.sql("SELECT m FROM v1;").strip() == "8", "the trigger did not fire on the new leader"
    time.sleep(2.5)
    lead.start()
    for n in c.nodes:
        for table in ("n1", "n1_1"):
            assert wait_for(lambda: n.sql(f"SELECT count(*) FROM {table} WHERE n = 2;", check=False).strip() == "1", 60), \
                f"node {n.nid}: {table} has {n.sql(f'SELECT count(*) FROM {table};', check=False)!r}"


def leader_prepared(c):
    """Transactions are prepared on the leader, which then stands still while
    another is elected and writes the rows they wrote or locked. Back, the
    old leader applies those writes: the prepared ones in their way are
    rolled back, where they halted it for good (a restart met the same entry
    again), and the one apart can still be committed there."""
    old = c.leader()
    old.sql("CREATE TABLE lp (id INT PRIMARY KEY, n INT NOT NULL);")
    old.sql("INSERT INTO lp VALUES (1, 0), (2, 0), (4, 0);")
    for gid, work in (("wrote", "UPDATE lp SET n = 10 WHERE id = 1"), ("locked", "SELECT n FROM lp WHERE id = 2 FOR UPDATE"),
                      ("key", "INSERT INTO lp VALUES (3, 10)"), ("apart", "UPDATE lp SET n = 10 WHERE id = 4")):
        old.sql(f"BEGIN; {work}; PREPARE TRANSACTION '{gid}';")

    def replace(node):
        """Another member leads while `node` stands still; that member."""
        os.killpg(node.proc.pid, signal.SIGSTOP)
        try:
            found = []

            def led():
                for n in c.nodes:
                    if n is not node and not n.sql("CREATE TABLE IF NOT EXISTS __probe (id INT PRIMARY KEY);", check=False).startswith("ERROR"):
                        found.append(n)
                        return True
                return False

            assert wait_for(led, 60), f"no new leader while node {node.nid} stood still"
            return found[0]
        finally:
            if node is not old:
                os.killpg(node.proc.pid, signal.SIGCONT)

    try:
        new = replace(old)
        new.sql("UPDATE lp SET n = 20 WHERE id = 1; UPDATE lp SET n = 20 WHERE id = 2; INSERT INTO lp VALUES (3, 20);")
    finally:
        os.killpg(old.proc.pid, signal.SIGCONT)
    want = "1|20\n2|20\n3|20\n4|0\n"
    query = "SELECT id, n FROM lp ORDER BY id;"
    assert wait_for(lambda: old.sql(query, check=False) == want, 60), f"the old leader: {old.sql(query, check=False)!r}"
    # It leads again, sooner or later, and answers for what it prepared.
    lead = new
    for _ in range(20):
        if lead is old:
            break
        lead = replace(lead)
    assert lead is old, "the old leader was not elected again"
    for gid in ("wrote", "locked", "key"):
        said = old.sql(f"COMMIT PREPARED '{gid}';", check=False)
        assert "was rolled back" in said, f"{gid}: {said!r}"
        old.sql(f"ROLLBACK PREPARED '{gid}';")
    old.sql("COMMIT PREPARED 'apart';")
    assert c.same(query) == want.replace("4|0", "4|10")


def witness_failover(c):
    """Primary + standby + witness (leader mode): node 1 preferred, node 3
    a witness. The primary leads and alone reports ready; the witness takes
    no session. The primary is killed: the standby takes over and reports
    ready. The primary returns: it catches up, leadership goes back to it,
    and nothing written on the standby is lost."""
    primary, standby, witness = c.nodes
    assert wait_for(lambda: c.leader() is primary, 60), f"the preferred node does not lead: {c.leader() and c.leader().nid}"
    assert wait_for(lambda: [n.ready() for n in c.nodes] == [200, 503, 503], 30), \
        f"/readyz on primary, standby, witness: {[n.ready() for n in c.nodes]}"
    err = witness.sql("SELECT 1;", check=False)
    assert err.startswith("ERROR") and "witness" in err, f"the witness took a session: {err!r}"
    primary.sql("CREATE TABLE wf (id BIGINT PRIMARY KEY, n INT);")
    primary.sql("INSERT INTO wf SELECT g, g FROM generate_series(1, 200) g;")
    primary.stop(signal.SIGKILL)
    t = time.time()
    assert wait_for(lambda: not standby.sql("INSERT INTO wf VALUES (1000, 1);", check=False).startswith("ERROR"), 60), \
        "the standby never took a write after the primary died"
    print(f"     standby took writes {time.time() - t:.1f}s after the primary died")
    assert wait_for(lambda: standby.ready() == 200, 10), f"standby /readyz {standby.ready()} while it leads"
    standby.sql("INSERT INTO wf SELECT g, g FROM generate_series(201, 300) g;")
    want = standby.sql("SELECT count(*), sum(n) FROM wf;")
    assert want.startswith("301|"), want
    primary.start()
    t = time.time()
    assert wait_for(lambda: c.leader() is primary, 90), "leadership did not go back to the recovered primary"
    print(f"     primary led again {time.time() - t:.1f}s after it restarted")
    assert wait_for(lambda: [n.ready() for n in c.nodes] == [200, 503, 503], 30), \
        f"/readyz after the handback: {[n.ready() for n in c.nodes]}"
    assert primary.sql("SELECT count(*), sum(n) FROM wf;") == want, "the primary lost the standby's writes"
    primary.sql("INSERT INTO wf VALUES (2000, 2);")
    want = primary.sql("SELECT count(*), sum(n) FROM wf;")
    assert wait_for(lambda: standby.sql("SELECT count(*), sum(n) FROM wf;", check=False) == want, 30), \
        "the standby does not follow the primary after the handback"


def snapshot_catch_up(c):
    """A follower is down while the others write far past what the log
    keeps (--raft-log-keep 50): the log is cut, so the follower can only
    catch up from a snapshot. Restarted, it fetches the leader's, restarts
    itself to install it, and ends up with exactly the others' rows; a full
    restart afterwards applies nothing twice."""
    if c.mode == "leader":
        writer = c.leader()
        assert writer, "no leader"
    else:
        # Every member writes. The one that orders the commits stays: with it
        # go the commits under way, and its log is the one the others are sent.
        leads = lambda: next((n for n in c.nodes if n.metric("rdb_raft_leader") == 1), None)
        assert wait_for(lambda: leads() is not None, 30), "no member orders the commits"
        writer = leads()
    lagging = next(n for n in c.nodes if n is not writer)
    writer.sql("CREATE TABLE sc (id BIGINT PRIMARY KEY, n INT, pad TEXT);")
    writer.sql("INSERT INTO sc SELECT g, g, 'early' FROM generate_series(1, 100) g;")
    assert wait_for(lambda: lagging.sql("SELECT count(*) FROM sc;", check=False).strip() == "100", 30), "the follower never had the early rows"
    lagging.stop(signal.SIGKILL)
    # One entry per statement: far past 10 x keep, so the stopped follower
    # is not waited for and the log is cut past it.
    batch = "".join(f"INSERT INTO sc VALUES ({i}, {i}, 'late');\n" for i in range(1001, 1801))
    batch += "UPDATE sc SET n = n + 1 WHERE id <= 50;\nDELETE FROM sc WHERE id BETWEEN 60 AND 69;\n"
    writer.sql(batch, timeout=300)
    assert wait_for(lambda: (writer.metric("rdb_raft_snapshot_index") or 0) > 200, 60), \
        f"the log was never compacted (snapshot index {writer.metric('rdb_raft_snapshot_index')})"
    want = writer.sql("SELECT count(*), sum(n), min(pad), max(pad) FROM sc;")
    assert want.startswith("890|"), want
    t = time.time()
    lagging.start(timeout=120)

    def caught_up():
        # The node restarts itself once to install: answers in between fail.
        return lagging.sql("SELECT count(*), sum(n), min(pad), max(pad) FROM sc;", check=False) == want

    assert wait_for(caught_up, 180), \
        f"the follower did not catch up from a snapshot: {lagging.sql('SELECT count(*), sum(n), min(pad), max(pad) FROM sc;', check=False)!r} vs {want!r}"
    print(f"     follower caught up from a snapshot {time.time() - t:.1f}s after it started")
    log = open(lagging.log, errors="replace").read()
    assert "Installed the raft snapshot" in log, "the follower caught up without installing a snapshot (was the log cut?)"
    # Writes go on, and reach it.
    writer.sql("INSERT INTO sc VALUES (5000, 1, 'after');")
    want = writer.sql("SELECT count(*), sum(n) FROM sc;")
    assert wait_for(lambda: lagging.sql("SELECT count(*), sum(n) FROM sc;", check=False) == want, 60), "no write after the install reached it"
    # A full restart: nothing applied twice anywhere.
    for n in c.nodes:
        n.stop(signal.SIGKILL)
    for n in c.nodes:
        n.start(timeout=120)
    if c.mode == "leader":
        assert wait_for(lambda: c.leader() is not None, 60), "no leader after a full restart"
    for n in c.nodes:
        assert wait_for(lambda: n.sql("SELECT count(*), sum(n) FROM sc;", check=False) == want, 90), \
            f"node {n.nid} after a full restart: {n.sql('SELECT count(*), sum(n) FROM sc;', check=False)!r} vs {want!r}"


def leader_refused(c):
    """Strict statement replication, with no peer up, refuses the leader's
    commits. The group took their entries before: the followers had rows the
    leader answered an error for, and its restart wrote them over what it
    had committed since."""
    lead = c.nodes[0]
    lead.stop()
    lead.args += ["--replication", "--node-id", "1", "--replication-cluster", "x", "--replication-token", "t",
                  "--replication-port", str(free_port()), "--replication-mode", "sync", "--peer", f"p@127.0.0.1:{free_port()}"]
    lead.start()
    assert wait_for(lambda: c.leader() is lead, 60), "the preferred leader does not lead"
    lead.sql("CREATE TABLE rf (id INT PRIMARY KEY, v TEXT);")
    lead.sql("INSERT INTO rf VALUES (1, 'one');")
    lead.sql("REPLICATION SET strict = on;")
    for write in ("INSERT INTO rf VALUES (2, 'two');", "UPDATE rf SET v = 'refused' WHERE id = 1;"):
        got = lead.sql(write, check=False)
        assert got.startswith("ERROR"), f"strict replication with no peer took {write} {got!r}"
    lead.sql("REPLICATION SET strict = off;")
    rows = "SELECT id, v FROM rf ORDER BY id;"
    assert lead.sql(rows) == "1|one\n", lead.sql(rows)
    assert c.same(rows) == "1|one\n"
    lead.sql("UPDATE rf SET v = v || '+later' WHERE id = 1;")
    lead.stop()
    lead.start()
    assert wait_for(lambda: c.leader() is lead, 60), "the preferred leader does not lead again"
    assert c.same(rows) == "1|one+later\n", c.same(rows)


LEADER_SCENARIOS = {"leader-replicates", "leader-columnar", "leader-columnar-crash", "leader-failover", "leader-sequence", "leader-sequence-again", "leader-serial-moved", "leader-serial-prepared", "leader-serial-followed", "leader-block", "leader-cut-off", "leader-names", "leader-prepared", "leader-refused", "witness-failover", "leader-snapshot"}
CLUSTER_OPTIONS = {
    "leader-refused": {"preferred": 1},
    "witness-failover": {"witnesses": (3,), "preferred": 1},
    "leader-snapshot": {"extra": ("--raft-log-keep", "50")},
    "certified-snapshot": {"extra": ("--raft-log-keep", "50")},
}

SCENARIOS = [("converge", converge), ("overlap", overlap), ("no-lost-update", no_lost_update), ("doomed", doomed),
             ("parent-child", parent_child), ("serial", serial), ("sequence", sequence), ("sequence-altered", sequence_altered), ("restart", restart),
             ("crash-under-load", crash_under_load), ("planned-stop", planned_stop),
             ("leader-replicates", leader_replicates), ("leader-columnar", leader_columnar),
             ("leader-columnar-crash", leader_columnar_crash),
             ("leader-failover", leader_failover), ("leader-sequence", leader_sequence), ("leader-sequence-again", leader_sequence_again),
             ("leader-serial-moved", leader_serial_moved), ("leader-serial-prepared", leader_serial_prepared),
             ("leader-serial-followed", leader_serial_followed),
             ("leader-block", leader_block), ("leader-cut-off", leader_cut_off),
             ("leader-names", leader_names),
             ("leader-prepared", leader_prepared), ("leader-refused", leader_refused),
             ("witness-failover", witness_failover),
             ("leader-snapshot", snapshot_catch_up), ("certified-snapshot", snapshot_catch_up),
             ("certified-columnar", certified_columnar),
             ("certified-altered", certified_altered)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--work", default=None)
    ap.add_argument("--only", action="append")
    o = ap.parse_args()
    root = o.work or tempfile.mkdtemp(prefix="rdb-certified-")
    os.makedirs(root, exist_ok=True)
    failed = 0
    for name, run in SCENARIOS:
        if o.only and name not in o.only:
            continue
        work = os.path.join(root, name)
        shutil.rmtree(work, ignore_errors=True)
        os.makedirs(work)
        t = time.time()
        c = None
        try:
            c = Cluster(os.path.abspath(o.bin), work, mode="leader" if name in LEADER_SCENARIOS else "certified",
                        **CLUSTER_OPTIONS.get(name, {}))
            c.start()
            run(c)
            problem = None
        except Exception as e:
            import traceback
            problem = f"{type(e).__name__}: {e}\n" + "".join(f for f in traceback.format_tb(e.__traceback__) if "cluster_test" in f)
        finally:
            if c:
                c.stop()
            subprocess.run(["pkill", "-KILL", "-f", "--", f"--location {work}/n"], capture_output=True)
        if problem:
            failed += 1
            print(f"FAIL {name} ({time.time() - t:.0f}s): {problem}\n     kept: {work}")
        else:
            print(f"ok   {name} ({time.time() - t:.0f}s)")
            shutil.rmtree(work, ignore_errors=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
