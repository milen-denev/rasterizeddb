#!/usr/bin/env python3
"""Checks datacheck.py on small data directories this script writes itself:
one whole, and one for each kind of damage. Needs no server.

    python3 tools/datacheck/selftest.py
"""
import contextlib
import io
import os
import struct
import sys
import tempfile
import zlib

sys.dont_write_bytecode = True  # leave no __pycache__ in the source tree
import datacheck as dc

INT, TEXT, BOOL = 3, 14, 16
DONE, UNDONE = 5, 6  # a transaction that committed, and one that rolled back


def row(key, label):
    """A row of `t (id INT PRIMARY KEY, label TEXT)`: the fixed part with the
    text's place in it, then the text."""
    text = label.encode()
    return struct.pack('<iQIB', key, 17, len(text), 0) + text


def field(name, kind, size, offset, order):
    return name.encode().ljust(128, b'\0') + bytes([0, kind, 0]) + struct.pack('<IQQ', size, offset, order)[:20] + b'\0\0'


def pointer(slot, data_at, length, creator=DONE, deleter=0, deleted=0, row_id=None):
    return [slot + 1 if row_id is None else row_id, length, data_at, deleted, creator, deleter]


class Directory:
    """Ten rows, whole. Each case changes what it needs before it is written."""

    def __init__(self, key=True):
        self.rows = [row(i, 'label %03d' % i) for i in range(10)]
        self.key = 'id' if key else ''
        self.data, self.pointers, self.checksums, self.log = b'', [], None, b''
        for slot, r in enumerate(self.rows):
            self.pointers.append(pointer(slot, len(self.data), len(r)))
            self.data += r
        self.size = len(self.rows[0])

    def write(self, root):
        def put(name, data):
            with open(os.path.join(root, name), 'wb') as f:
                f.write(data)

        outcomes = bytearray(4)
        for tx, outcome in ((DONE, 1), (UNDONE, 2)):
            outcomes[tx >> 2] |= outcome << ((tx & 3) * 2)
        put('db_transactions.status', outcomes)
        put('t.db', self.data)
        put('t_pointers.db', b''.join(dc.POINTER.pack(*p) for p in self.pointers))
        fields = [field('id', INT, 4, 0, 0), field('label', TEXT, 12, 4, 1), field('__null__label', BOOL, 1, 16, 2)]
        put('t_schema_FIELDS.db', b''.join(fields))
        put('t_schema.db', b't'.ljust(129, b'\0') + self.key.encode().ljust(129, b'\0') + b'\0')
        if self.checksums is not None:
            put('t_crc.db', self.checksums)
        if self.log:
            put('rasterized.wal', self.log)


def log_record(flags, tx, name, offset, data):
    head = struct.pack('<IBBHQQQI', dc.WAL_MAGIC, 1, flags, 0, tx, dc.file_id(name), offset, len(data))
    return head + struct.pack('<I', zlib.crc32(data, zlib.crc32(head))) + data


def whole(d):
    pass


def deleted_and_rolled_back(d):
    d.pointers[3][5] = DONE  # deleted
    d.pointers[4][5] = UNDONE  # a delete that did not happen
    d.pointers[5][4] = UNDONE  # an insert that did not happen, at a place that is not in the file
    d.pointers[5][2] = 10 ** 6


def outside(d):
    d.pointers[9][2] += 5


def overlap(d):
    d.pointers[6][2] = d.pointers[5][2] + 3


def misread(d):
    at = d.pointers[2][2] + 4  # the place of its text
    d.data = d.data[:at] + struct.pack('<Q', 10 ** 9) + d.data[at + 8:]


def checksum(d):
    d.checksums = b''.join(struct.pack('<QII', p[2], p[1], zlib.crc32(r)) for p, r in zip(d.pointers, d.rows))
    at = d.pointers[7][2] + d.size - 1
    d.data = d.data[:at] + b'!' + d.data[at + 1:]


def key_twice(d):
    d.pointers[8][2] = len(d.data)
    d.data += d.rows[2]


def equal_rows(d):
    key_twice(d)


def emptied(d):
    d.pointers.append(pointer(10, d.pointers[1][2], d.size, deleter=UNDONE, deleted=1, row_id=2))


def recorded_short(d):
    """Room for an emptied slot past the end, and three rows recorded a row's
    length before where their bytes went, the first of them on that room."""
    d.pointers.append(pointer(10, len(d.data), d.size, deleter=UNDONE, deleted=1, row_id=2))
    d.data += row(77, 'label 077')
    for i in range(3):
        r = row(20 + i, 'label %03d' % (20 + i))
        d.pointers.append(pointer(11 + i, len(d.data) - d.size, d.size))
        d.data += r


def log_holds_it(d):
    misread(d)
    d.log = log_record(0, 9, 't.db', d.pointers[2][2], d.rows[2]) + log_record(1, 9, 't.db', 0, b'')


CASES = [
    # (what, key, exit status, the findings that must be there)
    (whole, True, 0, {}),
    (deleted_and_rolled_back, True, 0, {}),
    (emptied, True, 1, {dc.EMPTIED: 1, dc.UNDECIDED: 1}),
    (outside, True, 2, {dc.OUTSIDE: 1}),
    (overlap, True, 2, {dc.OVERLAP: 2}),
    (misread, True, 2, {dc.MISREAD: 1}),
    (checksum, True, 2, {dc.CHECKSUM: 1}),
    (key_twice, True, 2, {dc.KEY_TWICE: 1, dc.EQUAL: 1}),
    (equal_rows, False, 3, {dc.EQUAL: 1}),
    (recorded_short, True, 2, {dc.DISPLACED: 1, dc.OVER: 1, dc.ELSEWHERE: 3}),
    (log_holds_it, True, 2, {dc.MISREAD: 1, dc.IN_LOG: 1}),
]


def contents(root):
    out = {}
    for name in sorted(os.listdir(root)):
        with open(os.path.join(root, name), 'rb') as f:
            out[name] = f.read()
    return out


def main():
    failed = 0
    for damage, key, status, expected in CASES:
        with tempfile.TemporaryDirectory() as root:
            d = Directory(key)
            damage(d)
            d.write(root)
            before = contents(root)
            printed = io.StringIO()
            with contextlib.redirect_stdout(printed):
                got = dc.main(['--names', '--rows', '3', root])
            table = dc.Table(os.path.join(root, 't'), os.path.join(root, 't.db'), dc.Outcomes(root), dc.Log(root))
            found = {kind: len(slots) for kind, slots in table.found.items() if slots}
            right = got == status and all(found.get(k) == n for k, n in expected.items())
            right = right and (bool(expected) or not found) and contents(root) == before
            print('%-4s %s' % ('ok' if right else 'FAIL', damage.__name__))
            if not right:
                failed += 1
                print('     exit %s, expected %s; found %s, expected %s\n%s' % (got, status, found, expected, printed.getvalue()))
    with tempfile.TemporaryDirectory() as root, contextlib.redirect_stdout(io.StringIO()):
        nothing = dc.main([root])
    print('%-4s an empty directory is not called whole' % ('ok' if nothing == 3 else 'FAIL'))
    return 1 if failed or nothing != 3 else 0


if __name__ == '__main__':
    sys.exit(main())
