#!/usr/bin/env python3
"""What certified multi-primary costs per commit: pgbench against one plain
node, then against a three-node certified cluster (one writer node, then
every node writing). Same host, synchronous commit on everywhere.

    tools/certified/bench.py --bin target/release/rasterizeddb_core [--seconds 20] [--clients 8]
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cluster_test as ct  # noqa: E402

SCRIPT = "\\set k random(1, 10000)\nUPDATE acct SET bal = bal + 1 WHERE id = :k;\n"


def setup(node):
    node.sql("CREATE TABLE acct (id INT PRIMARY KEY, bal BIGINT NOT NULL);")
    node.sql("INSERT INTO acct SELECT g, 0 FROM generate_series(1, 10000) g;")


def pgbench_command():
    """A working pgbench: the host's, or the postgres:17 image's (a Debian
    host without a client package has only the version wrapper)."""
    probe = subprocess.run(["pgbench", "--version"], capture_output=True, text=True)
    if probe.returncode == 0:
        return lambda script_dir: ["pgbench"]
    return lambda script_dir: ["docker", "run", "--rm", "--network", "host", "-v", f"{script_dir}:{script_dir}:ro",
                               "postgres:17", "pgbench"]


PGBENCH = pgbench_command()


def pgbench(node, script_path, clients, seconds):
    r = subprocess.run(PGBENCH(os.path.dirname(script_path)) + ["-n", "-M", "simple", "-f", script_path, "-c", str(clients), "-j", str(min(clients, 4)),
                        "-T", str(seconds), "-h", "127.0.0.1", "-p", str(node.port), "-U", ct.USER, "postgres"],
                       capture_output=True, text=True, timeout=seconds + 120)
    out = r.stdout + r.stderr
    tps = re.search(r"tps = ([0-9.]+)", out)
    lat = re.search(r"latency average = ([0-9.]+) ms", out)
    failed = re.search(r"number of failed transactions: ([0-9]+)", out)
    return (float(tps.group(1)) if tps else 0.0, float(lat.group(1)) if lat else 0.0, int(failed.group(1)) if failed else 0, out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--seconds", type=int, default=20)
    ap.add_argument("--clients", type=int, default=8)
    o = ap.parse_args()
    binary = os.path.abspath(o.bin)
    root = tempfile.mkdtemp(prefix="rdb-certbench-", dir="/mnt/Volume4/rdb-compat" if os.path.isdir("/mnt/Volume4/rdb-compat") else None)
    script = os.path.join(root, "update.sql")
    with open(script, "w") as f:
        f.write(SCRIPT)
    results = []
    try:
        # One plain node.
        work = os.path.join(root, "plain")
        os.makedirs(work)
        node = ct.Node(binary, work, 1, {1: ct.free_port()}, ("", "", ""), os.path.join(work, "server.log"))
        node.args = [binary, "--location", node.location, "--protocol", "pgwire", "--pg-addr", "127.0.0.1",
                     "--pg-port", str(node.port), "--pg-auth", "trust", "--pg-user", ct.USER, "--log-level", "warn",
                     "--synchronous-commit", "on"]
        node.start()
        setup(node)
        tps, lat, failed, _ = pgbench(node, script, o.clients, o.seconds)
        results.append(("one node, no replication", tps, lat, failed))
        node.stop()

        # Three certified nodes.
        work = os.path.join(root, "certified")
        os.makedirs(work)
        c = ct.Cluster(binary, work)
        c.start()
        setup(c.nodes[0])
        c.same("SELECT count(*) FROM acct;")
        tps, lat, failed, _ = pgbench(c.nodes[0], script, o.clients, o.seconds)
        results.append(("certified, 3 nodes, writes on one", tps, lat, failed))
        c.same("SELECT sum(bal) FROM acct;", timeout=120)

        per = max(1, o.clients // 3)
        outs = [None] * 3

        def run(i):
            outs[i] = pgbench(c.nodes[i], script, per, o.seconds)

        threads = [threading.Thread(target=run, args=(i,)) for i in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        tps = sum(x[0] for x in outs)
        lat = sum(x[1] for x in outs) / 3
        failed = sum(x[2] for x in outs)
        results.append((f"certified, 3 nodes, writes on all ({per} clients each)", tps, lat, failed))
        c.same("SELECT sum(bal) FROM acct;", timeout=120)
        c.stop()
    finally:
        subprocess.run(["pkill", "-KILL", "-f", "--", f"--location {root}/"], capture_output=True)
    print(f"{'setup':55} {'tps':>9} {'latency ms':>11} {'failed':>7}")
    for name, tps, lat, failed in results:
        print(f"{name:55} {tps:9.0f} {lat:11.2f} {failed:7}")
    shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
