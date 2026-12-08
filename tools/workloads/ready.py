#!/usr/bin/env python3
"""Exits 0 once the server answers `SELECT 1` over its unix socket (trust auth).

usage: ready.py SOCKET_PATH USER
A plain-socket pgwire client, so a restart is timed without starting a client
process from a container on every try.
"""
import socket, struct, sys

def main(path, user):
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(2)
    s.connect(path)
    body = struct.pack("!I", 196608) + b"user\0" + user.encode() + b"\0database\0postgres\0\0"
    s.sendall(struct.pack("!I", len(body) + 4) + body)
    def until_ready():
        buf = b""
        while True:
            while len(buf) < 5:
                chunk = s.recv(65536)
                if not chunk:
                    raise ConnectionError
                buf += chunk
            kind, length = buf[0:1], struct.unpack("!I", buf[1:5])[0]
            while len(buf) < 1 + length:
                chunk = s.recv(65536)
                if not chunk:
                    raise ConnectionError
                buf += chunk
            if kind == b"E":
                raise ConnectionError(buf[5:1 + length])
            if kind == b"R" and struct.unpack("!I", buf[5:9])[0] != 0:
                raise ConnectionError("authentication asked for")
            if kind == b"Z":
                return
            buf = buf[1 + length:]
    until_ready()
    q = b"SELECT 1\0"
    s.sendall(b"Q" + struct.pack("!I", len(q) + 4) + q)
    until_ready()

try:
    main(sys.argv[1], sys.argv[2])
except Exception:
    sys.exit(1)
