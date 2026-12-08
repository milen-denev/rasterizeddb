#!/usr/bin/env python3
"""Wire fuzzer for RasterizedDB's four front ends (stdlib only).

  wirefuzz.py record REAL_DIR PROXY_DIR CORPUS.json PGPORT
      Proxies the four sockets of REAL_DIR (.s.PGSQL.<port>, rdb.sock, my.sock,
      tds.sock) at PROXY_DIR and records what each client sends. Run real
      clients against PROXY_DIR (e.g. `protocheck sql --sock-dir PROXY_DIR …`),
      then stop the proxy with Ctrl-C / SIGTERM to write CORPUS.json.

  wirefuzz.py fuzz REAL_DIR CORPUS.json PGPORT SERVER_PID ITERATIONS SEED [LOG]
      Replays recorded client sessions with one or more mutations each: bit
      flips, length fields made huge or negative, truncation, duplication,
      splices, random inserts. After every case the server must be alive; every
      25 cases a clean replay of each protocol must still be answered, and the
      server's RSS must stay bounded. Prints FAIL lines and exits 1 on failure.
"""
import json, os, random, select, signal, socket, struct, sys, time

SOCKS = {"pg": None, "native": "rdb.sock", "mysql": "my.sock", "tds": "tds.sock"}


def sock_name(proto, pgport):
    return f".s.PGSQL.{pgport}" if proto == "pg" else SOCKS[proto]


def record(real_dir, proxy_dir, out, pgport):
    os.makedirs(proxy_dir, exist_ok=True)
    listeners = {}
    for p in SOCKS:
        path = os.path.join(proxy_dir, sock_name(p, pgport))
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        l = socket.socket(socket.AF_UNIX)
        l.bind(path)
        l.listen(64)
        listeners[l] = p
    sessions = []
    pairs = {}  # fd -> (peer socket, session dict, from_client)
    stop = [False]
    signal.signal(signal.SIGTERM, lambda *a: stop.__setitem__(0, True))
    try:
        while not stop[0]:
            rs = list(listeners) + [s for s in pairs]
            r, _, _ = select.select(rs, [], [], 0.5)
            for s in r:
                if s in listeners:
                    c, _ = s.accept()
                    proto = listeners[s]
                    u = socket.socket(socket.AF_UNIX)
                    u.connect(os.path.join(real_dir, sock_name(proto, pgport)))
                    sess = {"proto": proto, "chunks": []}
                    sessions.append(sess)
                    pairs[c] = (u, sess, True)
                    pairs[u] = (c, sess, False)
                    continue
                if s not in pairs:
                    continue
                peer, sess, from_client = pairs[s]
                try:
                    data = s.recv(65536)
                except OSError:
                    data = b""
                if not data:
                    for x in (s, peer):
                        pairs.pop(x, None)
                        x.close()
                    continue
                if from_client:
                    sess["chunks"].append(data.hex())
                try:
                    peer.sendall(data)
                except OSError:
                    pass
    except KeyboardInterrupt:
        pass
    sessions = [s for s in sessions if s["chunks"]]
    json.dump(sessions, open(out, "w"))
    print(f"recorded {len(sessions)} sessions:", {p: sum(1 for s in sessions if s['proto'] == p) for p in SOCKS})


def rss_kb(pid):
    try:
        for line in open(f"/proc/{pid}/status"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except FileNotFoundError:
        return None
    return 0


def mutate(rng, chunks):
    chunks = [bytearray(c) for c in chunks]
    n = rng.randint(1, 3)
    for _ in range(n):
        if not chunks:
            break
        i = rng.randrange(len(chunks))
        c = chunks[i]
        m = rng.randrange(10)
        if m == 0 and c:  # bit flip
            j = rng.randrange(len(c))
            c[j] ^= 1 << rng.randrange(8)
        elif m == 1 and c:  # byte to an edge value
            j = rng.randrange(len(c))
            c[j] = rng.choice([0, 0xFF, 0x7F, 0x80, 0x01])
        elif m == 2 and len(c) >= 4:  # a 32-bit field made huge, zero or negative
            j = rng.randrange(len(c) - 3)
            v = rng.choice([0, 0xFFFFFFFF, 0x7FFFFFFF, 0x80000000, 0x40000000, 5, len(c) + 1])
            fmt = rng.choice([">I", "<I"])
            c[j:j + 4] = struct.pack(fmt, v)
        elif m == 3 and len(c) >= 2:  # a 16-bit field
            j = rng.randrange(len(c) - 1)
            c[j:j + 2] = struct.pack(rng.choice([">H", "<H"]), rng.choice([0, 0xFFFF, 0x8000, 1]))
        elif m == 4 and c:  # truncate
            chunks[i] = c[: rng.randrange(len(c))]
        elif m == 5:  # duplicate a chunk
            chunks.insert(i, bytearray(c))
        elif m == 6:  # drop the rest of the session
            del chunks[i + 1:]
        elif m == 7:  # random bytes inserted
            j = rng.randrange(len(c) + 1)
            c[j:j] = bytes(rng.randrange(256) for _ in range(rng.randint(1, 16)))
        elif m == 8 and len(chunks) > 1:  # splice: swap two chunks
            k = rng.randrange(len(chunks))
            chunks[i], chunks[k] = chunks[k], chunks[i]
        else:  # a long run of one byte (an endless string)
            j = rng.randrange(len(c) + 1)
            c[j:j] = bytes([rng.choice([0x41, 0x00, 0xFF])]) * rng.choice([100, 5000, 70000])
    return [bytes(c) for c in chunks]


def replay(path, chunks, wait=0.15):
    """Sends chunks, reading what comes back; returns bytes received."""
    got = 0
    s = socket.socket(socket.AF_UNIX)
    s.settimeout(5)
    try:
        s.connect(path)
        for c in chunks:
            try:
                s.sendall(c)
            except OSError:
                break
            end = time.time() + wait
            while time.time() < end:
                r, _, _ = select.select([s], [], [], max(0, end - time.time()))
                if not r:
                    break
                try:
                    d = s.recv(65536)
                except OSError:
                    d = b""
                if not d:
                    return got
                got += len(d)
    except OSError:
        pass
    finally:
        s.close()
    return got


def fuzz(real_dir, corpus, pgport, pid, iterations, seed, logpath=None):
    rng = random.Random(seed)
    sessions = json.load(open(corpus))
    by_proto = {}
    for s in sessions:
        by_proto.setdefault(s["proto"], []).append([bytes.fromhex(c) for c in s["chunks"]])
    clean = {}
    for p, ss in by_proto.items():
        # The longest session of each protocol is the health probe.
        clean[p] = max(ss, key=lambda x: sum(len(c) for c in x))
    base = {p: replay(os.path.join(real_dir, sock_name(p, pgport)), clean[p], 0.4) for p in clean}
    print("clean replay bytes:", base)
    rss0 = rss_kb(pid)
    peak = rss0
    fails = []
    logpos = os.path.getsize(logpath) if logpath and os.path.exists(logpath) else 0
    for it in range(iterations):
        p = rng.choice(list(by_proto))
        sess = rng.choice(by_proto[p])
        m = mutate(rng, sess)
        replay(os.path.join(real_dir, sock_name(p, pgport)), m, 0.05)
        r = rss_kb(pid)
        if r is None:
            fails.append(f"case {it} ({p}): SERVER DIED")
            open(f"crash-{seed}-{it}.json", "w").write(json.dumps({"proto": p, "chunks": [c.hex() for c in m]}))
            break
        peak = max(peak, r)
        if r > rss0 + 2_000_000:
            fails.append(f"case {it} ({p}): RSS {r} kB from {rss0} kB")
            open(f"rss-{seed}-{it}.json", "w").write(json.dumps({"proto": p, "chunks": [c.hex() for c in m]}))
        if it % 25 == 24:
            for q, ch in clean.items():
                got = replay(os.path.join(real_dir, sock_name(q, pgport)), ch, 0.4)
                if got < base[q] // 2:
                    fails.append(f"after case {it}: clean {q} replay answered {got} bytes (was {base[q]})")
            if logpath and os.path.exists(logpath):
                with open(logpath, "rb") as f:
                    f.seek(logpos)
                    new = f.read()
                    logpos += len(new)
                if b"panicked" in new:
                    line = [l for l in new.split(b"\n") if b"panicked" in l][0][:300]
                    fails.append(f"near case {it} ({p}): panic: {line.decode(errors='replace')}")
                    open(f"panic-{seed}-{it}.json", "w").write(json.dumps({"proto": p, "chunks": [c.hex() for c in m]}))
        if it % 500 == 0:
            print(f"case {it}: rss {r} kB (start {rss0}, peak {peak})", flush=True)
    print(f"fuzz seed {seed}: {iterations} cases, peak RSS {peak} kB (start {rss0}), {len(fails)} failure(s)")
    for f in fails:
        print("FAIL", f)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    a = sys.argv[1:]
    if a and a[0] == "record":
        record(a[1], a[2], a[3], a[4])
    elif a and a[0] == "fuzz":
        fuzz(a[1], a[2], a[3], int(a[4]), int(a[5]), int(a[6]), a[7] if len(a) > 7 else None)
    else:
        print(__doc__)
        sys.exit(2)
