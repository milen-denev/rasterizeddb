#!/usr/bin/env python3
"""Makes an empty directory encrypted with fscrypt v2 (AES-256-XTS contents,
AES-256-CTS names, the policy core::tde sets) under a fresh random 64-byte
master key added for the calling user: the benchmark's stand-in for a
customer-controlled database's directory. Usage: fscrypt_dir.py <dir>"""
import fcntl, os, struct, sys

d = sys.argv[1]
os.makedirs(d, exist_ok=False)
key = os.urandom(64)
fd = os.open(os.path.dirname(os.path.abspath(d)), os.O_RDONLY)
arg = bytearray(struct.pack("<II32sII32s", 2, 0, b"\0" * 32, 64, 0, b"\0" * 32) + key)
fcntl.ioctl(fd, 0xC0506617, arg)  # FS_IOC_ADD_ENCRYPTION_KEY
ident = bytes(arg[8:24])
dd = os.open(d, os.O_RDONLY)
fcntl.ioctl(dd, 0x800C6613, struct.pack("<BBBBB3s16s", 2, 1, 4, 3, 0, b"\0" * 3, ident))  # SET_POLICY v2, PAD_32
print(ident.hex())
