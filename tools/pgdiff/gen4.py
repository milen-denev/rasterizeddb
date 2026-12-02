#!/usr/bin/env python3
"""Differential generator, round 4: writes. Constraints (CHECK, UNIQUE,
NOT NULL, FOREIGN KEY ... ON DELETE CASCADE, DEFAULT, a generated column,
varchar(n)), ON CONFLICT on either key with WHERE, UPDATE ... FROM, DELETE
... USING, subqueries in SET, row SET, data-modifying CTEs, multi-row
INSERTs that fail part-way. Each case is one block from the same base state:
BEGIN; <write>; <every table, whole>; ROLLBACK. A wrong answer here is a
wrong row stored, so the dump is the full rows, not an aggregate.
usage: gen4.py SEED NQUERIES OUTDIR
"""
import os
import random
import sys

seed, nq, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
R = random.Random(seed * 11 + 5)
NP, NC, NG, NU = 30, 60, 15, 12
CODES = ['a', 'b', 'ab', 'A', 'x1', 'x2', 'zz', 'é', 'k-1', 'k_2']


def q(s):
    return "'" + s.replace("'", "''") + "'"


def maybe(v, p=0.15):
    return 'NULL' if R.random() < p else v


def setup():
    L = ["DROP TABLE IF EXISTS c", "DROP TABLE IF EXISTS p", "DROP TABLE IF EXISTS g", "DROP TABLE IF EXISTS u",
         "CREATE TABLE p (id INT PRIMARY KEY, code TEXT UNIQUE, qty INT NOT NULL DEFAULT 0 CHECK (qty >= 0), "
         "price NUMERIC(8,2), note VARCHAR(10), made DATE DEFAULT '2024-01-01', live BOOLEAN NOT NULL DEFAULT true)",
         "CREATE TABLE c (id INT PRIMARY KEY, p_id INT REFERENCES p (id) ON DELETE CASCADE, amt NUMERIC(8,2), "
         "flag BOOLEAN DEFAULT false, tag TEXT)",
         "CREATE TABLE g (id INT PRIMARY KEY, a INT, b INT, total INT GENERATED ALWAYS AS (a + b) STORED)",
         "CREATE TABLE u (k TEXT PRIMARY KEY, n INT NOT NULL, m BIGINT)"]
    used = set()
    rows = []
    for i in range(1, NP + 1):
        code = 'NULL'
        if R.random() < 0.8:
            c = R.choice(CODES) + str(R.randint(0, 9))
            if c not in used:
                used.add(c)
                code = q(c)
        rows.append("(%d, %s, %d, %s, %s, %s, %s)" % (
            i, code, R.choice([0, 1, 2, 5, 10, 50]),
            maybe('%d.%02d' % (R.randint(0, 900), R.randint(0, 99))),
            maybe(q(R.choice(['', 'n', 'note', 'abcdefghij', 'x y']))),
            maybe(q('2024-%02d-%02d' % (R.randint(1, 12), R.randint(1, 28)))),
            R.choice(['true', 'false'])))
    L.append("INSERT INTO p (id, code, qty, price, note, made, live) VALUES " + ", ".join(rows))
    rows = []
    for i in range(1, NC + 1):
        rows.append("(%d, %s, %s, %s, %s)" % (
            i, maybe(str(R.randint(1, NP)), 0.1), maybe('%d.%02d' % (R.randint(-50, 500), R.randint(0, 99))),
            maybe(R.choice(['true', 'false'])), maybe(q(R.choice(['r', 'g', 'b', 'R', ''])))))
    L.append("INSERT INTO c (id, p_id, amt, flag, tag) VALUES " + ", ".join(rows))
    rows = ["(%d, %s, %s)" % (i, maybe(str(R.randint(-10, 10))), maybe(str(R.randint(-10, 10))))
            for i in range(1, NG + 1)]
    L.append("INSERT INTO g (id, a, b) VALUES " + ", ".join(rows))
    rows = ["(%s, %d, %s)" % (q('k%d' % i), R.randint(-5, 5), maybe(str(R.choice([0, 1, 9007199254740993]))))
            for i in range(1, NU + 1)]
    L.append("INSERT INTO u (k, n, m) VALUES " + ", ".join(rows))
    return L


def pid():
    return str(R.randint(1, NP + 3))


def p_where():
    return R.choice([
        f"id = {pid()}", f"id <= {R.randint(1, NP)}", f"qty > {R.choice([0, 1, 5])}", "price IS NULL",
        f"price > {R.randint(0, 900)}", "NOT live", "code LIKE 'a%'", "note IS NOT NULL",
        f"id IN (SELECT p_id FROM c WHERE amt > {R.randint(0, 400)})",
        "EXISTS (SELECT 1 FROM c WHERE c.p_id = p.id AND c.flag)",
        f"made < DATE '2024-0{R.randint(1, 9)}-01'", "code IS NULL", f"qty BETWEEN 1 AND {R.choice([2, 10])}",
    ])


def p_set():
    return R.choice([
        f"qty = qty - {R.choice([1, 2, 5, 60])}", f"qty = qty + {R.randint(1, 5)}", "price = price * 1.10",
        "price = round(price / 3, 2)", "note = note || 'xx'", f"note = {q(R.choice(['', 'short', 'elevenchars']))}",
        "code = upper(code)", "code = NULL", "live = NOT live", "made = made + 30", "price = NULL",
        "price = (SELECT max(amt) FROM c WHERE c.p_id = p.id)",
        "qty = (SELECT count(*) FROM c WHERE c.p_id = p.id)",
        "(qty, price) = (SELECT count(*), sum(amt) FROM c WHERE c.p_id = p.id)",
        "qty = DEFAULT", "made = DEFAULT", "note = code", "code = 'a0'",
        "price = price + 9999999", "qty = CASE WHEN live THEN qty ELSE 0 END",
    ])


def c_where():
    return R.choice([
        f"p_id = {pid()}", "p_id IS NULL", f"amt < {R.randint(0, 200)}", "flag", "NOT flag", "flag IS NULL",
        "tag = 'r'", f"id % {R.choice([2, 3, 7])} = 0", "amt IS NULL",
    ])


K = [0]


def stmt():
    k = R.randint(0, 22)
    K[0] = k
    if k == 0:
        return f"UPDATE p SET {p_set()} WHERE {p_where()} RETURNING id, code, qty, price, note, made, live"
    if k == 1:
        return f"UPDATE p SET {p_set()}, {p_set()} WHERE {p_where()} RETURNING *"
    if k == 2:
        return f"DELETE FROM p WHERE {p_where()} RETURNING id, code"
    if k == 3:
        return f"DELETE FROM c WHERE {c_where()} RETURNING id, p_id, amt"
    if k == 4:
        n = NP + R.randint(1, 5)
        cols = R.choice(["(id)", "(id, code)", "(id, code, qty)", "(id, qty, price, note)", "(id, live, made)"])
        vals = {"(id)": f"({n})", "(id, code)": f"({n}, {q(R.choice(CODES))})",
                "(id, code, qty)": f"({n}, {q(R.choice(CODES) + '9')}, {R.choice([0, 3, -1])})",
                "(id, qty, price, note)": f"({n}, DEFAULT, {R.choice(['1.005', '2.5', '-0.01', '123456.789'])}, {q(R.choice(['n', 'twelve chars']))})",
                "(id, live, made)": f"({n}, {R.choice(['false', 'NULL', 'DEFAULT'])}, {R.choice(['DEFAULT', 'NULL', chr(39) + '2025-02-28' + chr(39)])})"}[cols]
        return f"INSERT INTO p {cols} VALUES {vals} RETURNING *"
    if k == 5:
        a, b = NP + 1, R.choice([NP + 2, R.randint(1, NP)])
        return f"INSERT INTO p (id, code, qty) VALUES ({a}, 'new1', 1), ({b}, 'new2', {R.choice([2, -2])}) RETURNING id, code, qty"
    if k == 6:
        i = R.randint(1, NP + 3)
        tail = R.choice(["DO NOTHING", "DO UPDATE SET qty = p.qty + excluded.qty",
                         "DO UPDATE SET qty = excluded.qty, note = 'upd' WHERE p.live",
                         "DO UPDATE SET code = excluded.code || '!' WHERE p.qty > 1",
                         "DO UPDATE SET price = coalesce(p.price, 0) + 1"])
        return f"INSERT INTO p (id, code, qty) VALUES ({i}, 'zz{i}', {R.randint(0, 3)}) ON CONFLICT (id) {tail} RETURNING id, code, qty, price, note"
    if k == 7:
        code = R.choice(CODES) + str(R.randint(0, 9))
        tail = R.choice(["DO NOTHING", "DO UPDATE SET qty = p.qty + 100", "DO UPDATE SET note = excluded.code WHERE NOT p.live"])
        return f"INSERT INTO p (id, code) VALUES ({NP + 7}, {q(code)}) ON CONFLICT (code) {tail} RETURNING id, code, qty, note"
    if k == 8:
        return (f"UPDATE c SET amt = amt * 2, tag = p.code FROM p WHERE c.p_id = p.id AND {p_where().replace('id', 'p.id') if R.random() < 0.3 else 'p.live'} "
                "RETURNING c.id, c.amt, c.tag")
    if k == 9:
        return f"DELETE FROM c USING p WHERE c.p_id = p.id AND p.{R.choice(['live', 'qty > 2', 'price < 300', 'code IS NULL'])} RETURNING c.id, p.code"
    if k == 10:
        return f"WITH d AS (DELETE FROM c WHERE {c_where()} RETURNING p_id, amt) SELECT p_id, count(*), sum(amt) FROM d GROUP BY p_id ORDER BY p_id"
    if k == 11:
        return f"WITH x AS (UPDATE p SET qty = qty + 1 WHERE {p_where()} RETURNING id, qty) SELECT count(*), sum(qty) FROM x"
    if k == 12:
        i = R.randint(1, NG + 2)
        return R.choice([
            f"INSERT INTO g (id, a, b) VALUES ({NG + 1}, {R.randint(-3, 3)}, {maybe(str(R.randint(-3, 3)))}) RETURNING *",
            f"UPDATE g SET a = a + 1 WHERE id <= {i} RETURNING id, total",
            f"UPDATE g SET b = NULL WHERE id = {i} RETURNING *",
            f"INSERT INTO g (id, a, b, total) VALUES ({NG + 1}, 1, 2, 3)",
            f"UPDATE g SET total = 1 WHERE id = {i}",
            f"INSERT INTO g (id, a, b) VALUES ({i}, 7, 7) ON CONFLICT (id) DO UPDATE SET a = excluded.a + g.total RETURNING *",
        ])
    if k == 13:
        k2 = 'k%d' % R.randint(1, NU + 2)
        return R.choice([
            f"INSERT INTO u VALUES ({q(k2)}, 1, 2) ON CONFLICT (k) DO UPDATE SET n = u.n + excluded.n, m = u.m * 2 RETURNING *",
            f"UPDATE u SET m = m + 1 WHERE n > {R.randint(-3, 3)} RETURNING k, m",
            f"UPDATE u SET (n, m) = (m, n) WHERE k = {q(k2)} RETURNING *",
            f"UPDATE u SET n = NULL WHERE k = {q(k2)}",
            f"DELETE FROM u WHERE k > {q(k2)} RETURNING k",
            f"INSERT INTO u (k, n) SELECT 'k' || id, qty FROM p WHERE id <= {R.randint(1, 20)} ON CONFLICT (k) DO NOTHING RETURNING k, n",
        ])
    if k == 14:
        return f"INSERT INTO c (id, p_id, amt) VALUES ({NC + 1}, {R.choice([R.randint(1, NP), NP + 9, 'NULL'])}, {R.choice(['1.234', '1.235', '-0.005', '999999.99', '1000000'])}) RETURNING *"
    if k == 15:
        return f"UPDATE c SET p_id = {R.choice([R.randint(1, NP), NP + 9, 'NULL'])} WHERE {c_where()} RETURNING id, p_id"
    if k == 16:
        return f"UPDATE p SET id = id + 1000 WHERE {p_where()} RETURNING id"
    if k == 17:
        return f"INSERT INTO p (id, code, qty, price) SELECT id + 100, code || '_c', qty * 2, price / 3 FROM p WHERE {p_where()} RETURNING id, code, qty, price"
    if k == 18:
        return f"INSERT INTO c (id, p_id, amt, tag) SELECT id + 100, p_id, amt::int, upper(tag) FROM c WHERE {c_where()} RETURNING *"
    if k == 19:
        return f"UPDATE p SET qty = qty + 1 WHERE id = (SELECT p_id FROM c WHERE {c_where()} ORDER BY id LIMIT 1) RETURNING id, qty"
    if k == 20:
        return f"DELETE FROM p WHERE id NOT IN (SELECT p_id FROM c WHERE p_id IS NOT NULL) AND {p_where()} RETURNING id"
    if k == 21:
        return f"UPDATE p SET note = substr(coalesce(note, '') || code, 1, 10), price = coalesce(price, 0)::int WHERE {p_where()} RETURNING id, note, price"
    return f"INSERT INTO p (id, code, qty) VALUES ({NP + 1}, 'n1', 1), ({NP + 2}, 'n1', 2) ON CONFLICT (code) DO NOTHING RETURNING id, code"


DUMP = ("SELECT * FROM p ORDER BY id; SELECT * FROM c ORDER BY id; "
        "SELECT * FROM g ORDER BY id; SELECT * FROM u ORDER BY k")

os.makedirs(out, exist_ok=True)
with open(os.path.join(out, 'setup.sql'), 'w') as f:
    for line in setup():
        f.write(line + ';\n')
with open(os.path.join(out, 'queries.sql'), 'w') as f:
    for n in range(1, nq + 1):
        sql = stmt()
        f.write(f"\\echo ==Q{n} w{K[0]} dml\n")
        f.write(f"BEGIN; {sql}; {DUMP}; ROLLBACK;\n")
