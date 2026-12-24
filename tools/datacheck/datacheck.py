#!/usr/bin/env python3
"""Checks the files of a RasterizedDB data directory for damaged rows.

    datacheck.py [--names] [--rows N] [--no-log] DIR [DIR ...]

It opens every file for reading only, takes no lock and connects to nothing.
It prints counts: --names adds a line for each table with a finding, --rows N
also the first N slot numbers of each finding. It never prints a value.

Findings, over all tables (a partition counts as a table):

  emptied slots       slots a compaction moved a row out of that still carry
                      a deleter. No row is harmed.
  emptied, undecided  of those, the ones whose deleter did not commit.
  emptied, displaced  of the emptied slots, the ones that name other bytes
                      than the row they held.
  outside the file    a committed row whose bytes are not all in the rows file
  overlap             committed rows that share bytes with another one
  over emptied        a committed row on the bytes of a displaced emptied slot
  misread             a committed row whose bytes cannot be a row of its table
  checksum            a committed row that does not match its stored checksum
  key twice           committed rows with the primary key of another one
  equal, suspect      equal rows in a table that has emptied slots of both the
                      undecided and the displaced kind
  equal rows          rows with the same bytes as another row of the table
  in the log          of the harmed rows, those the write-ahead log still
                      holds whole
  found elsewhere     harmed rows whose bytes lie in the rows file a fixed
                      distance from where they should be

Exit status:
  0  no trace of damage in the files. This does not prove that no row was ever
     lost: see README.md
  1  emptied slots with an undecided deleter, and no harmed row
  2  harmed rows
  3  nothing harmed was found, but some table could not be checked, or has
     equal rows and no key to tell by, or no table was found
"""
import argparse
import bisect
import collections
import mmap
import os
import struct
import sys
import time
import zlib

EMPTIED, UNDECIDED, DISPLACED = 'emptied slots', 'emptied, undecided', 'emptied, displaced'
OUTSIDE, OVERLAP, OVER = 'outside the file', 'overlap', 'over emptied'
MISREAD, CHECKSUM, KEY_TWICE = 'misread', 'checksum', 'key twice'
SUSPECT, EQUAL, IN_LOG, ELSEWHERE = 'equal, suspect', 'equal rows', 'in the log', 'found elsewhere'
HARM = (OUTSIDE, OVERLAP, OVER, MISREAD, CHECKSUM, KEY_TWICE, SUSPECT)
ORDER = (EMPTIED, UNDECIDED, DISPLACED) + HARM + (EQUAL, IN_LOG, ELSEWHERE)

# A pointer record: row id, length, position, deleted, creator, deleter.
POINTER = struct.Struct('<QIQBQQ')
# A field of <table>_schema_FIELDS.db.
FIELD_LEN = 153
# Column types stored as (position in the row, length) in a 12-byte field.
TEXT_LIKE = {14, 20, 21, 22, 28} | set(range(36, 38)) | set(range(39, 46))
# Column types whose bytes can be compared as a key, with their length.
FIXED_KEYS = {1: 1, 2: 2, 3: 4, 4: 8, 6: 1, 7: 2, 8: 4, 9: 8, 15: 8, 17: 16, 29: 4}
BOOLEAN, STRING = 16, 14
WAL_MAGIC = 0x5244574C
COMMITTED = 1

Row = collections.namedtuple('Row', 'position length slot id')
Emptied = collections.namedtuple('Emptied', 'slot id position length undecided')


def read(path):
    try:
        with open(path, 'rb') as f:
            return f.read()
    except OSError:
        return None


def map_file(path):
    """The file's bytes, mapped for reading (an empty file cannot be)."""
    with open(path, 'rb') as f:
        size = os.fstat(f.fileno()).st_size
        return mmap.mmap(f.fileno(), size, access=mmap.ACCESS_READ) if size else b''


def file_id(name):
    """The id the write-ahead log knows a file by: FNV-1a of its name."""
    h = 0xCBF29CE484222325
    for b in name.encode():
        h = ((h ^ b) * 0x1000000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


class Outcomes:
    """How each transaction ended, two bits each: 0 unfinished, 1 committed,
    2 rolled back, 3 prepared. Kept in the database's root, which may be above
    the directory of the table."""

    def __init__(self, directory):
        self.bits = None
        while self.bits is None and len(directory) > 1:
            self.bits = read(os.path.join(directory, 'db_transactions.status'))
            parent = os.path.dirname(directory)
            if parent == directory:
                break
            directory = parent
        self.known = self.bits is not None and self.bits[:8] != b'RDBSTAT2'

    def of(self, tx):
        if tx == 1:  # written before versions were kept
            return COMMITTED
        i = tx >> 2
        if not self.known or i >= len(self.bits):
            return 0
        return self.bits[i] >> ((tx & 3) * 2) & 3


class Log:
    """The committed records of the write-ahead log, by file, in order."""

    HEADER = struct.Struct('<IBBHQQQII')
    WRITE, COMMIT, TRUNCATE = 0, 1, 4

    def __init__(self, directory):
        self.records = collections.defaultdict(list)
        self.data = b''
        try:
            self.data = map_file(os.path.join(directory, 'rasterized.wal'))
        except OSError:
            return
        written, done, at = [], set(), 0
        while at + 40 <= len(self.data):
            magic, version, flags, _, tx, file, offset, length, crc = self.HEADER.unpack(self.data[at:at + 40])
            end = at + 40 + length
            if magic != WAL_MAGIC or version != 1 or end > len(self.data):
                break
            if zlib.crc32(self.data[at + 40:end], zlib.crc32(self.data[at:at + 36])) != crc:
                break
            if flags & self.COMMIT:
                done.add(tx)
            if flags in (self.WRITE, self.COMMIT) and length:
                written.append((tx, file, offset, length, at + 40))
            elif flags == self.TRUNCATE:
                written.append((tx, file, offset, None, 0))
            at = end
        for tx, file, offset, length, start in written:
            if tx in done:
                self.records[file].append((offset, length, start))

    def replayed(self, file, data):
        """A copy in memory of `data` with the log's records written into it,
        or None when the log holds none for the file."""
        if file not in self.records:
            return None
        out = bytearray(data)
        for offset, length, start in self.records[file]:
            if length is None:
                del out[offset:]
                continue
            if len(out) < offset + length:
                out.extend(bytes(offset + length - len(out)))
            out[offset:offset + length] = self.data[start:start + length]
        return out


class Shape:
    """What every row of a table must look like, from its schema files."""

    def __init__(self, stem):
        raw = read(stem + '_schema_FIELDS.db') or b''
        fields = []  # (offset in the row, name, type, size, dropped)
        for at in range(0, len(raw) - FIELD_LEN + 1, FIELD_LEN):
            r = raw[at:at + FIELD_LEN]
            size, offset, _order = struct.unpack('<IQQ', r[131:151])
            fields.append((offset, r[:128].split(b'\0')[0].decode('utf8', 'replace'), r[129], size, r[152]))
        fields.sort()
        self.known = bool(fields)
        self.texts = [offset for offset, _, kind, size, _ in fields if kind in TEXT_LIKE and size == 12]
        live = [f for f in fields if not f[4]]
        self.null_flags = [f[0] for f in live if f[2] == BOOLEAN and f[1].startswith('__null__')]
        header = read(stem + '_schema.db') or b''
        key = header[129:258].split(b'\0')[0].decode('utf8', 'replace') if len(header) >= 259 else ''
        self.key = None  # (offset, length), length 0 for a text
        for offset, name, kind, _, _ in live:
            if key and name == key and (kind in FIXED_KEYS or kind == STRING):
                self.key = (offset, FIXED_KEYS.get(kind, 0))
                break

    def fits(self, row):
        """Whether `row` can be a row of the table."""
        fixed = len(row)
        if self.texts:
            at = self.texts[0]
            if at + 12 > len(row):
                return False
            # The first text begins where the fixed part of the row ends.
            fixed, length = struct.unpack_from('<QI', row, at)
            if fixed + length > len(row) or fixed < at + 12:
                return False
            for at in self.texts[1:]:
                if at + 12 > fixed:  # a column added after the row was written
                    continue
                start, length = struct.unpack_from('<QI', row, at)
                if start + length > len(row) or (length and start < fixed):
                    return False
        return all(at >= fixed or row[at] < 2 for at in self.null_flags)

    def key_of(self, row):
        if not self.key:
            return None
        at, length = self.key
        if not length:
            if at + 12 > len(row):
                return None
            at, length = struct.unpack_from('<QI', row, at)
        return bytes(row[at:at + length]) if at + length <= len(row) else None


class Table:
    """The findings of one table: slots by kind, and the pointer record of each
    slot found, to see whether it stands still."""

    def __init__(self, stem, rows_path, outcomes, log):
        self.found = collections.defaultdict(list)
        pointers = read(stem + '_pointers.db')
        # After the pointers: a row's bytes are written before its pointer.
        rows = map_file(rows_path)
        self.shape = Shape(stem)
        live, emptied = self._pointers(pointers, outcomes)
        self.committed = len(live)
        self._rows(live, emptied, rows, read(stem + '_crc.db'))
        if self.harmed:
            self._elsewhere(live, rows, log.replayed(file_id(os.path.basename(rows_path)), rows) if log else None)
        if self.found[EQUAL] and self.found[UNDECIDED] and self.found[DISPLACED]:
            self.found[SUSPECT] = list(self.found[EQUAL])
        slots = {slot for found in self.found.values() for slot in found}
        self.records = {k: pointers[k * POINTER.size:(k + 1) * POINTER.size] for k in slots}

    def _pointers(self, pointers, outcomes):
        """The committed rows by position, and the emptied slots."""
        live, emptied = [], []
        for slot in range(len(pointers) // POINTER.size):
            row_id, length, position, deleted, creator, deleter = POINTER.unpack_from(pointers, slot * POINTER.size)
            deleter_committed = deleter and outcomes.of(deleter) == COMMITTED
            if deleted:
                if deleter and length:
                    emptied.append(Emptied(slot, row_id, position, length, not deleter_committed))
            elif length and not deleter_committed and outcomes.of(creator) == COMMITTED:
                live.append(Row(position, length, slot, row_id))
        live.sort()
        where = {r.id: r.position for r in live}
        self.found[EMPTIED] = [e.slot for e in emptied]
        self.found[UNDECIDED] = [e.slot for e in emptied if e.undecided]
        displaced = [e for e in emptied if where.get(e.id, e.position) != e.position]
        self.found[DISPLACED] = [e.slot for e in displaced]
        return live, sorted((e.position, e.length, e.slot) for e in displaced if e.undecided)

    def _harm(self, kind, row):
        self.found[kind].append(row.slot)
        self.harmed[row.slot] = row

    def _rows(self, live, displaced, rows, checksums):
        self.harmed = {}
        self.late = []  # (slot, position) of rows put over bytes in use
        reach, last = 0, None  # how far the rows seen so far go, and the one that does
        equal, keys = set(), {}
        for row in live:
            end = row.position + row.length
            if end > len(rows):
                self._harm(OUTSIDE, row)
                continue
            if row.position < reach:
                self._harm(OVERLAP, row)
                self.late.append(max((row.slot, row.position), (last.slot, last.position)))
                if last.slot not in self.harmed:
                    self._harm(OVERLAP, last)
            if end > reach:
                reach, last = end, row
            data = rows[row.position:end]
            if self.shape.known and not self.shape.fits(data):
                self._harm(MISREAD, row)
                continue
            if checksums and len(checksums) >= (row.slot + 1) * 16:
                position, length, crc = struct.unpack_from('<QII', checksums, row.slot * 16)
                if (position, length) == (row.position, row.length) and zlib.crc32(data) != crc:
                    self._harm(CHECKSUM, row)
            near = max(bisect.bisect_right(displaced, (row.position, 1 << 62, 0)) - 1, 0)
            for position, length, slot in displaced[near:near + 2]:
                if position < end and position + length > row.position and slot < row.slot:
                    self._harm(OVER, row)
                    self.late.append((row.slot, row.position))
                    break
            mark = hash(bytes(data))
            if mark in equal:
                self.found[EQUAL].append(row.slot)
            equal.add(mark)
            key = self.shape.key_of(data)
            if key is not None:
                if key in keys:
                    self._harm(KEY_TWICE, row)
                keys[key] = row.slot

    def _elsewhere(self, live, rows, replayed):
        """Looks for the bytes of the harmed rows, in the log and further on in
        the file. Rows recorded at a length that was too short lie a fixed
        distance after their place, the last of them at the end of the file,
        from the first row that was put over bytes in use."""
        if replayed:
            for row in self.harmed.values():
                span = slice(row.position, row.position + row.length)
                if replayed[span] != rows[span] and self.shape.fits(replayed[span]):
                    self.found[IN_LOG].append(row.slot)
        tail = []
        if self.late:
            slot, position = min(self.late)
            tail = [r for r in live if r.slot >= slot and r.position >= position]
        known = {r.slot for r in tail}
        tail += [self.harmed[s] for s in self.found[MISREAD] if s not in known]
        distance = len(rows) - max((r.position + r.length for r in tail), default=len(rows))
        if distance <= 0:
            return
        for row in tail:
            here = rows[row.position:row.position + row.length]
            there = rows[row.position + distance:row.position + distance + row.length]
            if here != there and self.shape.fits(there):
                self.found[ELSEWHERE].append(row.slot)

    def undecided_twins(self):
        """Equal rows with no key that tells whether they were stored so."""
        return bool(self.found[EQUAL]) and self.shape.key is None

    def keep_what_stands(self, later):
        """Leaves the findings a second look a moment later has too."""
        for kind, slots in self.found.items():
            again = set(later.found.get(kind, ()))
            self.found[kind] = [s for s in slots if s in again and self.records[s] == later.records[s]]

    def any(self):
        return any(self.found.values())


def server_runs_on(directory):
    """Whether the directory's lock file is locked, from /proc/locks, so that
    nothing is taken."""
    try:
        s = os.stat(os.path.join(directory, 'rasterizeddb.lock'))
        name = '%02x:%02x:%d' % (os.major(s.st_dev), os.minor(s.st_dev), s.st_ino)
        with open('/proc/locks') as locks:
            return any(name in line for line in locks)
    except OSError:
        return False


def look(stem, rows, outcomes, log):
    try:
        return Table(stem, rows, outcomes, log)
    except (OSError, ValueError, TypeError, struct.error):
        return None


def check_directory(directory, pointer_files, running, use_log):
    """One (stem, Table or None) for each table whose files are in it."""
    outcomes = Outcomes(directory)
    stems = [os.path.join(directory, name[:-len('_pointers.db')]) for name in sorted(pointer_files)]
    if not outcomes.known:
        return [(stem, None) for stem in stems]

    def rows_of(stem):
        return stem + '.db' if os.path.exists(stem + '.db') else stem + '_rows.db'

    log = Log(directory) if use_log else None
    tables = [(stem, look(stem, rows_of(stem), outcomes, log)) for stem in stems]
    if not running or not any(t and t.any() for _, t in tables):
        return tables
    # A write or a compaction may have been under way: what still stands a
    # moment later counts.
    time.sleep(1)
    outcomes, log = Outcomes(directory), Log(directory) if use_log else None
    out = []
    for stem, table in tables:
        if table and table.any():
            later = look(stem, rows_of(stem), outcomes, log)
            if later:
                table.keep_what_stands(later)
            else:
                table = None
        out.append((stem, table))
    return out


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('dir', nargs='+')
    parser.add_argument('--names', action='store_true', help='a line for each table with a finding')
    parser.add_argument('--rows', type=int, default=0, metavar='N', help='with --names: the first N slots of each finding')
    parser.add_argument('--no-log', action='store_true', help='do not read the write-ahead log')
    args = parser.parse_args(arguments)

    looked = unchecked = committed = undecided = 0
    total, in_tables, lines = collections.Counter(), collections.Counter(), []
    for top in args.dir:
        for directory, _, files in os.walk(os.path.abspath(top)):
            pointer_files = [f for f in files if f.endswith('_pointers.db')]
            if not pointer_files:
                continue
            running = server_runs_on(directory) or server_runs_on(top)
            for stem, table in check_directory(directory, pointer_files, running, not args.no_log):
                looked += 1
                name = os.path.relpath(stem, os.path.abspath(top))
                if table is None:
                    unchecked += 1
                    lines.append(name + ': not checked')
                    continue
                committed += table.committed
                undecided += table.undecided_twins()
                for kind, slots in table.found.items():
                    total[kind] += len(slots)
                    in_tables[kind] += bool(slots)
                if table.any():
                    parts = []
                    for kind in ORDER:
                        slots = table.found.get(kind)
                        if slots:
                            first = ' (slots %s)' % ' '.join(map(str, slots[:args.rows])) if args.rows else ''
                            parts.append('%s %d%s' % (kind, len(slots), first))
                    lines.append('%s: %s, of %d rows' % (name, ', '.join(parts), table.committed))

    print('tables %d, not checked %d, committed rows %d' % (looked, unchecked, committed))
    for kind in ORDER:
        print('  %-19s %8d in %d tables' % (kind, total[kind], in_tables[kind]))
    if undecided:
        print('%d tables have equal rows and no one-column key: whether they were stored so cannot be told' % undecided)
    if args.names:
        print('\n'.join(lines))
    if any(total[kind] for kind in HARM):
        return 2
    if total[UNDECIDED]:
        return 1
    return 3 if unchecked or undecided or not looked else 0


if __name__ == '__main__':
    sys.exit(main())
