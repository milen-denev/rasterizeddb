#!/usr/bin/env python3
"""End to end: the real shard.sh (enterprise server) with pki.sh's
certificates behind gateway forwards in terminate mode.

  forward_tls_e2e.py <worktree> <workdir>

Needs target/debug/rasterizeddb_core_enterprise (features
rasterizeddb_server/sharding_2pc) and rasterizeddb_gateway_enterprise, and
openssl. The shard listens on a 127.84.x.y address of its own, on the real
ports (6379, 3306, ...), which a forward's target must name.
"""
import json, os, shutil, socket, ssl, struct, subprocess, sys, time, urllib.request, urllib.error

TREE, WORK = sys.argv[1], sys.argv[2]
BIN = f"{TREE}/target/debug"
PID = os.getpid()
IP = f"127.84.{PID % 250 + 1}.{PID // 250 % 250 + 1}"      # the shard's own loopback address
BASE = 41000 + PID % 500 * 10
RSHARD, PG, NATIVE, GW, API = BASE, BASE + 1, BASE + 2, BASE + 3, BASE + 4
FWD = 24000 + PID % 1000 * 10                               # the gateway's forwarded ports
NAME = "fra.db.test"
procs, failures = {}, 0


def sh(cmd, **kw):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, **kw)
    if r.returncode != 0:
        sys.exit(f"{cmd}: {r.stdout}{r.stderr}")
    return r.stdout


def check(name, ok, detail=""):
    global failures
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f"\n     {detail}"), flush=True)
    failures += 0 if ok else 1


def api(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{API}{path}", data=data, method=method)
    req.add_header("Authorization", "Bearer " + open(f"{WORK}/gw/api.token").read().strip())
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")
    except Exception as e:
        return 0, str(e)


def up(addr, port, secs=120):
    end = time.time() + secs
    while time.time() < end:
        try:
            socket.create_connection((addr, port), timeout=1).close()
            return True
        except OSError:
            time.sleep(0.3)
    return False


def start_shard(script):
    env = dict(os.environ, PATH=f"{BIN}:{os.environ['PATH']}", SHARD_ID="0", RDB_STATE=f"{WORK}/state", RDB_DATA=f"{WORK}/data",
               SHARD_LISTEN_ADDR=IP, SHARD_LOCAL_ADDR="127.0.0.1", SHARD_PORT=str(RSHARD), SHARD_PG_PORT=str(PG),
               SHARD_NATIVE_PORT=str(NATIVE), ENTERPRISE_CONFIG=f"{WORK}/shard.conf", SHARD_THREADS="4", SHARD_MALLOC_ARENAS="4",
               KV_MAX_MEMORY="64mb", KAFKA_ADVERTISED_HOST=NAME, KAFKA_ADVERTISED_PORT=str(FWD + 3), LOG_LEVEL="info", LEDGER_ANCHORS="0")
    env.pop("S3_BUCKET", None)
    log = open(f"{WORK}/shard.log", "ab")
    procs["shard"] = subprocess.Popen(["bash", script], env=env, stdout=log, stderr=log)
    ok = up(IP, RSHARD) and up(IP, 6379) and up(IP, 3306) and up(IP, 5672) and up(IP, 1883) and up(IP, 9092) and up(IP, 7171)
    if not ok:
        sys.exit("the shard did not come up:\n" + open(f"{WORK}/shard.log").read()[-3000:])


def start_gateway(public=True):
    with open(f"{WORK}/gw/gateway.conf", "w") as f:
        f.write(f"""listen = 127.0.0.1:{GW}
workers = 2
map = {WORK}/gw/cluster.map
home_shard = 0
""" + (f"tls_cert = {WORK}/public/public.pem\ntls_key = {WORK}/public/public.key\n" if public else "") + f"""auth = scram
shard_trust = ca:{WORK}/state/tls/ca.pem
shard_cert = {WORK}/gw/gateway.pem
shard_key = {WORK}/gw/gateway.key
user_routing = require
unrouted = refuse
api_listen = 127.0.0.1:{API}
api_token_file = {WORK}/gw/api.token
config_dir = {WORK}/gw/config
""")
    log = open(f"{WORK}/gateway.log", "ab")
    procs["gateway"] = subprocess.Popen([f"{BIN}/rasterizeddb_gateway_enterprise", "--config", f"{WORK}/gw/gateway.conf",
                                         "--api-operator-database", "postgres", "--api-shard-role", "rasterized", "--client-stats", "off"],
                                        env=dict(os.environ, RUST_LOG="info"), stdout=log, stderr=log)
    if not up("127.0.0.1", API):
        sys.exit("the gateway did not come up:\n" + open(f"{WORK}/gateway.log").read()[-3000:])


def stop(name):
    p = procs.pop(name, None)
    if p:
        p.terminate()
        try:
            p.wait(30)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def s_client(addr, port, cafile, verify, say=b"", extra="", wait=3):
    """openssl s_client, verifying: (its whole output, exit code)."""
    cmd = f"openssl s_client -connect {addr}:{port} -CAfile {cafile} -verify_return_error {verify} {extra}"
    p = subprocess.Popen(cmd, shell=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        time.sleep(1.0)
        if say:
            p.stdin.write(say)
            p.stdin.flush()
        time.sleep(wait)
        p.stdin.close()
        out = p.stdout.read().decode(errors="replace")
        p.wait(10)
    except (BrokenPipeError, subprocess.TimeoutExpired):
        p.kill()
        out = p.stdout.read().decode(errors="replace")
    return out, p.returncode


def public_tls(port, say, want, secs=6):
    """A verifying client (the public CA, the gateway's name): what comes
    back for `say`, at least `want` bytes, or b"" when it is closed."""
    ctx = ssl.create_default_context(cafile=f"{WORK}/public/ca.pem")
    ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT   # the test CA is a bare openssl one
    with socket.create_connection(("127.0.0.1", port), timeout=secs) as raw:
        with ctx.wrap_socket(raw, server_hostname=NAME) as s:
            s.settimeout(secs)
            s.sendall(say)
            got = b""
            try:
                while len(got) < want:
                    b = s.recv(4096)
                    if not b:
                        break
                    got += b
            except (socket.timeout, ssl.SSLError, OSError) as e:
                return got, f"{type(e).__name__}: {e}"
            return got, "eof" if len(got) < want else "ok"


def main():
    shutil.rmtree(WORK, ignore_errors=True)
    os.makedirs(WORK)
    # The cluster's PKI as an operator makes it, and the bundles laid out as
    # install.sh lays them out (certificates under tls/).
    sh(f"bash {TREE}/deploy/cloud/pki.sh --out {WORK}/cluster --shard 0={IP}:{RSHARD} --gateway 127.0.0.1")
    b = f"{WORK}/cluster/shard0"
    os.makedirs(f"{WORK}/state/tls"); os.makedirs(f"{WORK}/state/secrets"); os.makedirs(f"{WORK}/data")
    for f in ("ca.pem", "shard0.pem", "shard0.key"):
        shutil.copy(f"{b}/{f}", f"{WORK}/state/tls/{f}")
    for f in ("cluster.map", "cluster.id"):
        shutil.copy(f"{b}/{f}", f"{WORK}/state/{f}")
    shutil.copy(f"{b}/secrets/operator_password", f"{WORK}/state/secrets/operator_password")
    password = open(f"{b}/secrets/operator_password").read().strip()
    g = f"{WORK}/cluster/gateway-127.0.0.1"
    os.makedirs(f"{WORK}/gw")
    for f in ("gateway.pem", "gateway.key", "cluster.map"):
        shutil.copy(f"{g}/{f}", f"{WORK}/gw/{f}")
    shutil.copy(f"{g}/secrets/api.token", f"{WORK}/gw/api.token")
    with open(f"{WORK}/shard.conf", "w") as f:
        f.write(f"pinned_roles_file {WORK}/data/hosted_roles\n")
    # A "public" CA and the gateway's certificate for its public name.
    p = f"{WORK}/public"
    os.makedirs(p)
    sh(f"openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=a public test CA' -keyout {p}/ca.key -out {p}/ca.pem")
    open(f"{p}/ext", "w").write(f"subjectAltName=DNS:{NAME}\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n")
    sh(f"openssl req -newkey rsa:2048 -nodes -subj /CN={NAME} -keyout {p}/public.key -out {p}/public.csr")
    sh(f"openssl x509 -req -in {p}/public.csr -CA {p}/ca.pem -CAkey {p}/ca.key -CAcreateserial -days 2 -extfile {p}/ext -out {p}/public.pem")

    print("pki.sh's shard certificate:")
    print(sh(f"openssl x509 -in {WORK}/state/tls/shard0.pem -noout -subject -issuer -ext subjectAltName,keyUsage,extendedKeyUsage"))

    start_shard(f"{TREE}/docker/cloud/scripts/shard.sh")
    start_gateway()
    cluster_ca = f"{WORK}/state/tls/ca.pem"
    public_ca = f"{p}/ca.pem"

    # 1. What each shard listener presents, asked directly.
    for port, what, extra in [(6379, "Redis", ""), (7171, "broker", ""), (5672, "AMQP", ""), (1883, "MQTT", ""), (9092, "Kafka", ""),
                              (PG, "PostgreSQL (loopback)", "-starttls postgres"), (3306, "MySQL", "-starttls mysql")]:
        addr = "127.0.0.1" if port == PG else IP
        out, _ = s_client(addr, port, cluster_ca, f"-verify_ip {addr}", extra=extra, wait=1)
        subject = next((l.strip() for l in out.splitlines() if l.startswith("subject=")), "no certificate")
        ok = "Verify return code: 0 (ok)" in out and "CN=shard0" in subject.replace(" ", "")
        check(f"the shard's {what} listener presents the cluster certificate, verified against the cluster CA by address ({subject})", ok, out[-1500:])

    # 2. The API.
    target = lambda port: f"{IP}:{port}"
    for tport in (3306, 1433):
        s, v = api("PUT", f"/v1/forwards/{FWD + 8}", {"target": target(tport), "tls": "terminate"})
        check(f"PUT terminate on {tport} is refused (400)", s == 400, f"{s} {v}")
    forwards = {6379: FWD, 7171: FWD + 1, 5672: FWD + 2, 9092: FWD + 3, 1883: FWD + 4}
    for tport, port in forwards.items():
        s, v = api("PUT", f"/v1/forwards/{port}", {"target": target(tport), "label": "", "tls": "terminate"})
        check(f"PUT terminate {port} -> {tport}", s == 200 and v.get("tls") == "terminate", f"{s} {v}")
    s, v = api("PUT", f"/v1/forwards/{FWD + 5}", {"target": target(3306)})
    check("PUT pass-through to MySQL (the default)", s == 200 and v.get("tls") == "passthrough", f"{s} {v}")
    s, v = api("PUT", f"/v1/forwards/{FWD + 6}", {"target": target(6379), "tls": "passthrough"})
    check("PUT pass-through to Redis", s == 200, f"{s} {v}")
    s, v = api("GET", "/v1/forwards")
    listed = {f["port"]: f["tls"] for f in v.get("forwards", [])} if s == 200 else {}
    check("GET lists each with its mode", all(listed.get(q) == "terminate" for q in forwards.values()) and listed.get(FWD + 5) == "passthrough", f"{s} {v}")

    # 3. Redis through the terminate forward, verified by openssl.
    say = f"AUTH rasterized {password}\r\nPING\r\nSET fwd:k v1\r\nGET fwd:k\r\n".encode()
    out, code = s_client("127.0.0.1", FWD, public_ca, f"-verify_hostname {NAME}", say=say, extra=f"-servername {NAME}")
    print("--- openssl s_client (Redis, terminate) ---\n" + "\n".join(l for l in out.splitlines() if l.startswith(("subject=", "issuer=", "Verif", "    Verify", "+", "-", "$", "v1", "New,"))))
    check("Redis via terminate: the public certificate verifies by name", "Verification: OK" in out and "Verify return code: 0 (ok)" in out and f"CN={NAME}" in out.replace(" ", ""), out[-2000:])
    check("Redis via terminate: AUTH, PING, SET, GET answered by the shard", "+OK" in out and "+PONG" in out and "v1" in out, out[-800:])
    out, _ = s_client("127.0.0.1", FWD, cluster_ca, f"-verify_hostname {NAME}", extra=f"-servername {NAME}", wait=1)
    check("the forward does not present the cluster's certificate", "Verify return code: 0 (ok)" not in out, out[-600:])
    out, _ = s_client("127.0.0.1", FWD, public_ca, "-verify_hostname other.db.test", extra="-servername other.db.test", wait=1)
    check("another host name does not verify", "Verify return code: 0 (ok)" not in out, out[-600:])
    # 4. The other TLS-from-start protocols: a first exchange through each.
    got, how = public_tls(forwards[5672], b"AMQP\x00\x00\x09\x01", 12)
    check("AMQP via terminate: the protocol header gets Connection.Start", got[:1] == b"\x01" and got[7:11] == b"\x00\x0a\x00\x0a", f"{how} {got[:80]!r}")
    connect = b"\x00\x04MQTT\x04\xc2\x00\x3c" + b"\x00\x03e2e" + b"\x00\x04nobo" + b"\x00\x05wrong"
    got, how = public_tls(forwards[1883], b"\x10" + bytes([len(connect)]) + connect, 4)
    check("MQTT via terminate: CONNECT gets a CONNACK (bad login refused by the shard)", got[:2] == b"\x20\x02" and got[3] != 0, f"{how} {got!r}")
    req = struct.pack(">hhih", 18, 0, 4242, 3) + b"e2e"
    got, how = public_tls(forwards[9092], struct.pack(">i", len(req)) + req, 8)
    check("Kafka via terminate: ApiVersions answered with its correlation id", len(got) >= 8 and struct.unpack(">i", got[4:8])[0] == 4242, f"{how} {got[:40]!r}")
    got, how = public_tls(forwards[7171], b"", 1, secs=3)
    check("broker via terminate: the session to the shard stands (open, not closed)", how.startswith("TimeoutError") or how == "ok" or "timed out" in how, f"{how} {got!r}")

    # 5. Pass-through: the shard's own certificate, as before.
    out, _ = s_client("127.0.0.1", FWD + 6, cluster_ca, f"-verify_ip {IP}", say=say, wait=2)
    check("Redis via pass-through: the shard's cluster certificate, and it answers", "CN=shard0" in out.replace(" ", "") and "+PONG" in out, out[-800:])
    out, _ = s_client("127.0.0.1", FWD + 6, public_ca, f"-verify_hostname {NAME}", extra=f"-servername {NAME}", wait=1)
    check("Redis via pass-through does not verify as the gateway", "Verify return code: 0 (ok)" not in out, out[-600:])
    out, _ = s_client("127.0.0.1", FWD + 5, cluster_ca, f"-verify_ip {IP}", extra="-starttls mysql", wait=1)
    subject = next((l.strip() for l in out.splitlines() if l.startswith("subject=")), "no certificate")
    check(f"MySQL via pass-through: TLS inside the protocol completes ({subject})", "CN=shard0" in subject.replace(" ", "") and "Verify return code: 0 (ok)" in out, out[-1200:])

    # 6. A gateway restart: the stored modes again.
    stop("gateway")
    start_gateway()
    s, v = api("GET", "/v1/forwards")
    listed = {f["port"]: f["tls"] for f in v.get("forwards", [])} if s == 200 else {}
    check("after a restart every forward is open in its stored mode", all(listed.get(q) == "terminate" for q in forwards.values()) and listed.get(FWD + 5) == "passthrough" and listed.get(FWD + 6) == "passthrough", f"{s} {v}")
    got, how = public_tls(FWD, b"PING\r\n", 4)
    check("Redis via terminate after the restart", got.startswith(b"-NOAUTH") or got.startswith(b"+PONG") or got.startswith(b"-"), f"{how} {got!r}")

    # 7. No public certificate: restored terminate forwards are not opened,
    #    a PUT is refused; pass-through ones are as they were.
    stop("gateway")
    start_gateway(public=False)
    s, v = api("GET", "/v1/forwards")
    listed = {f["port"]: f["tls"] for f in v.get("forwards", [])} if s == 200 else {}
    check("without a public certificate no terminate forward is opened, in any mode", not any(q in listed for q in forwards.values()) and listed.get(FWD + 5) == "passthrough", f"{s} {v}")
    try:
        socket.create_connection(("127.0.0.1", FWD), timeout=2).close()
        check("its port is closed", False, "it accepts connections")
    except OSError:
        check("its port is closed", True)
    s, v = api("PUT", f"/v1/forwards/{FWD + 7}", {"target": target(6379), "tls": "terminate"})
    check("PUT terminate without a public certificate is refused (409)", s == 409 and "tls_cert" in str(v), f"{s} {v}")
    log = open(f"{WORK}/gateway.log").read()
    check("the gateway said why at warn", "not opened" in log and "tls_cert" in log, log[-1500:])
    stop("gateway")
    start_gateway()

    # 8. A shard as the old shard.sh ran it (self-signed listeners): the
    #    terminate forward closes the client, nothing relayed.
    stop("shard")
    old = f"{WORK}/shard-old.sh"
    text = open(f"{TREE}/docker/cloud/scripts/shard.sh").read()
    line = '  "${front_cert[@]}" \
'
    assert line in text, "shard.sh no longer passes front_cert on a line of its own"
    open(old, "w").write(text.replace(line, ""))
    start_shard(old)
    mark = len(open(f"{WORK}/gateway.log").read())
    try:
        got, how = public_tls(FWD, say, 4)
    except (ssl.SSLError, OSError) as e:
        got, how = b"", f"{type(e).__name__}: {e}"
    check("a shard with a self-signed listener: the client is closed with no answer", got == b"" and how != "ok", f"{how} {got!r}")
    time.sleep(0.5)
    new = open(f"{WORK}/gateway.log").read()[mark:]
    line = next((l for l in new.splitlines() if "nothing was relayed" in l), "")
    check("and the gateway warns why: " + line[-220:], "WARN" in line and ("UnknownIssuer" in line or "invalid peer certificate" in line), new[-1500:])
    out, _ = s_client("127.0.0.1", FWD + 6, cluster_ca, f"-verify_ip {IP}", say=say, wait=2)
    check("while its pass-through forward still carries it (the self-signed certificate, unverifiable)", "self-signed" in out and "Verify return code: 0 (ok)" not in out, out[-800:])

    print(f"\n{'ALL PASS' if failures == 0 else f'{failures} FAILED'}")
    return 1 if failures else 0


if __name__ == "__main__":
    code = 1
    try:
        code = main()
    finally:
        for n in list(procs):
            stop(n)
    sys.exit(code)
