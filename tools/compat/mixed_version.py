#!/usr/bin/env python3
"""Mixed-version checks: a data directory and a replication link shared by
two server builds (an older release and the build under test).

    tools/compat/mixed_version.py --old OLD_BINARY --new NEW_BINARY [--work DIR] [--only NAME]

Scenarios (each in its own directory, each bounded):

  upgrade        old writes, stops cleanly; new opens it, reads exactly what old
                 answered, writes, restarts, and reads its own writes back.
  crash-upgrade  old is SIGKILLed after acknowledged commits; new replays old's
                 log and every acknowledged row is there.
  downgrade      new writes (with --data-checksums on); old opens it. Old may
                 refuse to start (that is a loud failure, allowed), but if it
                 starts it must answer exactly what new answered.
  replication    a rolling upgrade of a two-node cluster: both old, then one
                 new, then both new; writes on both sides converge each time.
  fresh-cluster  two empty nodes of the new build started together as a
                 cluster replicate (their first-start catalogues do not
                 stall each other).

Exit 0 when every scenario passes. The answer files of a failure are kept in
the work directory.
"""

import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

USER = "rasterized"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, binary, location, log, extra=()):
        self.binary, self.location, self.log = binary, location, log
        self.port = free_port()
        self.extra = list(extra)
        self.proc = None

    def start(self, timeout=90):
        os.makedirs(self.location, exist_ok=True)
        args = [self.binary, "--location", self.location, "--protocol", "pgwire",
                "--pg-addr", "127.0.0.1", "--pg-port", str(self.port), "--pg-auth", "trust",
                "--pg-user", USER, "--log-level", "warn"] + self.extra
        out = open(self.log, "ab")
        out.write(("\n=== " + " ".join(args) + "\n").encode())
        out.flush()
        self.proc = subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                return False
            r = subprocess.run(["pg_isready", "-q", "-h", "127.0.0.1", "-p", str(self.port)], capture_output=True)
            if r.returncode == 0:
                # The port answered: make sure it is this server (not another
                # test's that took the port meanwhile).
                if self.proc.poll() is None:
                    return True
            time.sleep(0.2)
        raise RuntimeError(f"{self.binary} did not start in {timeout}s; see {self.log}")

    def sql(self, text, timeout=120, check=True):
        r = subprocess.run(["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", str(self.port),
                            "-U", USER, "-d", "postgres", "-f", "-"],
                           input=text, capture_output=True, text=True, timeout=timeout)
        if check and r.returncode != 0:
            raise RuntimeError(f"psql failed ({r.returncode}): {r.stderr.strip()[:2000]}")
        return r.stdout

    def stop(self, sig=signal.SIGTERM, timeout=60):
        if not self.proc or self.proc.poll() is not None:
            return
        os.killpg(self.proc.pid, sig)
        try:
            self.proc.wait(timeout)
        except subprocess.TimeoutExpired:
            os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait(10)
            raise RuntimeError(f"{self.binary} did not stop in {timeout}s")


# The schema: one of each kind of column and object a release should carry
# forward. Data is deterministic, so answers are comparable byte for byte.
SCHEMA = """
CREATE TABLE accounts (id BIGINT PRIMARY KEY, name TEXT NOT NULL, balance NUMERIC(14,3), rate DOUBLE PRECISION,
  active BOOLEAN, opened DATE, seen TIMESTAMP, doc JSONB, raw BYTEA, small SMALLINT, code INT);
CREATE UNIQUE INDEX accounts_name ON accounts (name);
CREATE INDEX accounts_code ON accounts (code);
CREATE TABLE events (tenant INT NOT NULL, id BIGINT NOT NULL, kind TEXT, amount NUMERIC(10,2), PRIMARY KEY (tenant, id))
  PARTITION BY HASH (tenant);
CREATE VIEW rich AS SELECT id, name, balance FROM accounts WHERE balance > 5000;
CREATE SEQUENCE ticket START 100;
"""


def rows_accounts(lo, hi):
    out = []
    for i in range(lo, hi):
        doc = "'{\"k\": %d, \"tags\": [\"a%d\", \"b\"], \"nested\": {\"x\": %s}}'" % (i, i % 7, "null" if i % 5 == 0 else str(i * 3))
        raw = "'\\x%02x%02x00ff'" % (i % 256, (i * 7) % 256)
        out.append("(%d, 'acct-%05d', %s, %s, %s, DATE '2024-01-01' + %d, TIMESTAMP '2025-03-04 05:06:07' + INTERVAL '%d seconds', %s, %s, %d, %s)" % (
            i, i, "NULL" if i % 11 == 0 else "%d.%03d" % (i * 13 % 10000, i % 1000), "%.6f" % (i / 7.0), "TRUE" if i % 2 else "FALSE",
            i % 400, i * 37, doc, raw, i % 300 - 150, "NULL" if i % 13 == 0 else str(i % 50)))
    stmts = []
    for k in range(0, len(out), 200):
        stmts.append("INSERT INTO accounts VALUES " + ",\n".join(out[k:k + 200]) + ";")
    return "\n".join(stmts)


def rows_events(lo, hi):
    vals = ["(%d, %d, 'k%d', %d.%02d)" % (i % 17, i, i % 4, i % 900, i % 100) for i in range(lo, hi)]
    return "\n".join("INSERT INTO events VALUES " + ",".join(vals[k:k + 500]) + ";" for k in range(0, len(vals), 500))


# Each answer is ordered, so two servers holding the same data print the same.
PROBES = """
SELECT count(*), sum(balance), sum(code), count(doc), count(raw) FROM accounts;
SELECT id, name, balance, rate, active, opened, seen, doc, raw, small, code FROM accounts ORDER BY id;
SELECT id FROM accounts WHERE name = 'acct-00042';
SELECT count(*) FROM accounts WHERE code = 7;
SELECT id, doc->>'k', doc->'nested'->>'x' FROM accounts WHERE doc->'nested'->>'x' IS NOT NULL ORDER BY id LIMIT 50;
SELECT tenant, count(*), sum(amount) FROM events GROUP BY tenant ORDER BY tenant;
SELECT * FROM events WHERE tenant = 3 ORDER BY id LIMIT 20;
SELECT count(*) FROM rich;
"""


def answers(server):
    return server.sql(PROBES)


def write_file(path, text):
    with open(path, "w") as f:
        f.write(text)


def same(a, b, work, label):
    if a == b:
        return True
    write_file(os.path.join(work, label + ".expected"), a)
    write_file(os.path.join(work, label + ".got"), b)
    return False


def scenario_upgrade(o, work):
    loc, log = os.path.join(work, "data"), os.path.join(work, "server.log")
    old = Server(o.old, loc, log)
    old.start()
    old.sql(SCHEMA + rows_accounts(1, 3001) + rows_events(1, 5001)
            + "UPDATE accounts SET balance = balance + 1 WHERE id % 10 = 0; DELETE FROM accounts WHERE id % 97 = 0;"
            + "SELECT nextval('ticket'); SELECT nextval('ticket');")
    before = answers(old)
    old.stop()
    new = Server(o.new, loc, log)
    if not new.start():
        return "the new build would not open the old build's directory (see server.log)"
    after = answers(new)
    if not same(before, after, work, "upgrade-open"):
        return "the new build answers differently from the old one over the same data"
    # A sequence may skip a preallocated block across a restart (PostgreSQL's
    # may too); it must never hand out a value again.
    seq = int(new.sql("SELECT nextval('ticket');").strip())
    if seq <= 101:
        return f"the sequence went backwards across the upgrade: nextval gave {seq} after 101"
    new.sql(rows_accounts(3001, 3501) + rows_events(5001, 6001)
            + "UPDATE accounts SET name = name || '-x' WHERE id % 50 = 1; DELETE FROM events WHERE id % 3 = 0; VACUUM accounts;")
    mid = answers(new)
    new.stop()
    new.start()
    if not same(mid, answers(new), work, "upgrade-reopen"):
        return "the new build's own writes over an upgraded directory changed across a restart"
    new.stop()
    return None


def scenario_crash_upgrade(o, work):
    loc, log = os.path.join(work, "data"), os.path.join(work, "server.log")
    old = Server(o.old, loc, log, ["--synchronous-commit", "on"])
    old.start()
    old.sql(SCHEMA + rows_accounts(1, 2001) + rows_events(1, 3001))
    old.sql("UPDATE accounts SET balance = 1 WHERE id < 100; DELETE FROM events WHERE id % 5 = 0;")
    before = answers(old)
    old.stop(signal.SIGKILL)
    new = Server(o.new, loc, log)
    if not new.start():
        return "the new build would not recover the old build's crashed directory (see server.log)"
    if not same(before, answers(new), work, "crash-upgrade"):
        return "acknowledged commits of the old build differ after the new build's recovery"
    new.stop()
    return None


def scenario_downgrade(o, work):
    loc, log = os.path.join(work, "data"), os.path.join(work, "server.log")
    new = Server(o.new, loc, log, ["--data-checksums", "on"])
    if not new.start():
        return "the build under test did not start with --data-checksums on (see server.log)"
    new.sql(SCHEMA + rows_accounts(1, 1501) + rows_events(1, 2001) + "DELETE FROM accounts WHERE id % 9 = 0;")
    before = answers(new)
    new.stop()
    old = Server(o.old, loc, log)
    started = old.start()
    if not started:
        print("    (the old build refused the new build's directory: a loud failure, allowed)")
        return None
    after = answers(old)
    if not same(before, after, work, "downgrade"):
        old.stop()
        return "the old build opened the new build's directory and answers differently (a silent downgrade)"
    # And back: the new build reopens what the old one touched.
    old.sql(rows_accounts(1501, 1601))
    mid = answers(old)
    old.stop()
    new.start()
    if not same(mid, answers(new), work, "downgrade-back"):
        return "after a downgrade and back, the new build answers differently"
    new.stop()
    return None


def pair(o, work, bin_a, bin_b, ports):
    """Two replicating nodes in `work`/a and `work`/b, on fixed ports."""
    log = os.path.join(work, "server.log")
    pa, pb, sa, sb = ports
    common = ["--replication", "--replication-cluster", "compat", "--replication-token", "compat-token",
              "--replication-addr", "127.0.0.1"]
    a = Server(bin_a, os.path.join(work, "a"), log,
               common + ["--node-id", "1", "--replication-port", str(pa), "--peer", f"b@127.0.0.1:{pb}"])
    b = Server(bin_b, os.path.join(work, "b"), log,
               common + ["--node-id", "2", "--replication-port", str(pb), "--peer", f"a@127.0.0.1:{pa}"])
    a.port, b.port = sa, sb
    return a, b


def converged(a, b, work, label):
    probe = "SELECT count(*), sum(balance), sum(code) FROM accounts; SELECT count(*), sum(amount) FROM events;"
    if not wait_for(lambda: a.sql(probe, check=False) == b.sql(probe, check=False) != "", 90):
        write_file(os.path.join(work, label + ".a"), a.sql(PROBES, check=False))
        write_file(os.path.join(work, label + ".b"), b.sql(PROBES, check=False))
        return False
    # A view made on the other node is noticed within 2 s
    # (views.rs RELOAD_AFTER_MS): the whole probe set may lag the rows.
    wait_for(lambda: a.sql(PROBES, check=False) == b.sql(PROBES, check=False), 10)
    return same(a.sql(PROBES), b.sql(PROBES), work, label)


def scenario_fresh_cluster(o, work):
    """Two empty nodes of the build under test started together as a cluster:
    their first-start catalogues must not stall each other's streams."""
    ports = (free_port(), free_port(), free_port(), free_port())
    a, b = pair(o, work, o.new, o.new, ports)
    a.start()
    b.start()
    a.sql(SCHEMA)
    if not wait_for(lambda: b.sql("SELECT count(*) FROM accounts;", check=False).strip() == "0", 60):
        return "a fresh cluster's first CREATE TABLE never reached the other node (see server.log)"
    a.sql(rows_accounts(1, 501))
    b.sql(rows_accounts(501, 1001) + rows_events(1, 501))
    if not converged(a, b, work, "fresh"):
        return "a fresh cluster did not converge"
    a.stop()
    b.stop()
    return None


def scenario_replication(o, work):
    """A rolling upgrade of a two-node cluster: both old, then one new, then
    both new, writing on both sides at every step."""
    ports = (free_port(), free_port(), free_port(), free_port())
    # Each node's first start alone, so its own catalogues are made before it
    # joins: an empty two-node cluster of a release that replicated them
    # stalls at once (fixed in the build under test; scenario fresh-cluster).
    for side, port in (("a", ports[2]), ("b", ports[3])):
        s = Server(o.old, os.path.join(work, side), os.path.join(work, "server.log"))
        s.port = port
        s.start()
        s.stop()
    a, b = pair(o, work, o.old, o.old, ports)
    a.start()
    b.start()
    a.sql(SCHEMA)
    if not wait_for(lambda: b.sql("SELECT count(*) FROM accounts;", check=False).strip() == "0", 60):
        return "two old nodes did not replicate a CREATE TABLE (the harness, or the old release)"
    a.sql(rows_accounts(1, 801))
    b.sql(rows_accounts(801, 1601) + rows_events(1, 801))
    if not converged(a, b, work, "old-old"):
        return "two old nodes did not converge"

    # b is upgraded first.
    b.stop()
    b.binary = o.new
    if not b.start():
        return "the new build would not open an old replicating node's directory"
    # Concurrent writes on two primaries touch disjoint rows: statement-based
    # multi-primary does not serialise overlapping ones (replication.md
    # §9.4), and that is not what this checks.
    a.sql("UPDATE accounts SET balance = 7 WHERE id % 100 = 0 AND id <= 1600;" + rows_events(801, 1201))
    b.sql(rows_accounts(1601, 2001) + "DELETE FROM accounts WHERE id % 333 = 0 AND id <= 1600;")
    if not converged(a, b, work, "old-new"):
        return "an old node and a new node did not converge"

    # Then a.
    a.stop()
    a.binary = o.new
    if not a.start():
        return "the new build would not open the other old node's directory"
    a.sql(rows_accounts(2001, 2201))
    b.sql("UPDATE events SET amount = amount + 1 WHERE tenant = 4 AND id <= 1200;")
    if not converged(a, b, work, "new-new"):
        return "after the rolling upgrade the nodes did not converge"
    a.stop()
    b.stop()
    return None


def wait_for(cond, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if cond():
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


SCENARIOS = [("upgrade", scenario_upgrade), ("crash-upgrade", scenario_crash_upgrade),
             ("downgrade", scenario_downgrade), ("replication", scenario_replication),
             ("fresh-cluster", scenario_fresh_cluster)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--old", required=True)
    ap.add_argument("--new", required=True)
    ap.add_argument("--work", default=None, help="kept after a failure (default: a temporary directory)")
    ap.add_argument("--only", action="append")
    o = ap.parse_args()
    root = o.work or tempfile.mkdtemp(prefix="rdb-compat-")
    os.makedirs(root, exist_ok=True)
    failed = 0
    for name, run in SCENARIOS:
        if o.only and name not in o.only:
            continue
        work = os.path.join(root, name)
        shutil.rmtree(work, ignore_errors=True)
        os.makedirs(work)
        t = time.time()
        try:
            problem = run(o, work)
        except Exception as e:  # a hang, a refused statement, a crash
            problem = f"error: {e}"
        finally:
            # Nothing outlives its scenario.
            # By the location in each server's command line ("--" ends pkill's
            # options: the pattern starts with a dash).
            subprocess.run(["pkill", "-KILL", "-f", "--", f"--location {work}/"], capture_output=True)
        if problem:
            failed += 1
            print(f"FAIL {name} ({time.time() - t:.0f}s): {problem}\n     kept: {work}")
        else:
            print(f"ok   {name} ({time.time() - t:.0f}s)")
            shutil.rmtree(work, ignore_errors=True)
    if not failed and not o.work:
        shutil.rmtree(root, ignore_errors=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
