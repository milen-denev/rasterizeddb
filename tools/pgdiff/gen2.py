#!/usr/bin/env python3
"""Differential generator v2: wider types (t3) and an indexed 2000-row table (t5).

usage: gen2.py SEED NQUERIES OUTDIR
"""
import random, sys, os

seed, nq, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
R = random.Random(seed)


def q(s):
    return "'" + s.replace("'", "''") + "'"


def maybe(v, p=0.15):
    return 'NULL' if R.random() < p else v


N3, N5 = 50, 2000
UUIDS = ['%08x-%04x-4%03x-a%03x-%012x' % (R.getrandbits(32), R.getrandbits(16), R.getrandbits(12), R.getrandbits(12), R.getrandbits(48)) for _ in range(12)]
UUIDS += ['00000000-0000-0000-0000-000000000000', 'ffffffff-ffff-ffff-ffff-ffffffffffff']


def setup():
    L = ["DROP TABLE IF EXISTS t3", "DROP TABLE IF EXISTS t5",
         "CREATE TABLE t3 (id INT PRIMARY KEY, u UUID, tz TIMESTAMPTZ, iv INTERVAL, n18 NUMERIC(18,6), r REAL, "
         "ch CHAR(3), js JSON, nn NUMERIC, bi BIGINT, tx TEXT, d DATE)",
         "CREATE TABLE t5 (id INT PRIMARY KEY, g INT NOT NULL, k TEXT NOT NULL, v NUMERIC(10,2), ts TIMESTAMP, flag BOOLEAN, nul INT)",
         ]
    rows = []
    for i in range(1, N3 + 1):
        u = maybe(q(R.choice(UUIDS)))
        tz = maybe(q('%04d-%02d-%02d %02d:%02d:%02d+%02d' % (R.choice([2023, 2024, 2025]), R.randint(1, 12), R.randint(1, 28), R.randint(0, 23), R.randint(0, 59), R.randint(0, 59), R.choice([0, 0, 2, 5]))))
        iv = maybe(q(R.choice(['1 day', '2 hours', '90 minutes', '1 day 03:00:00', '-5 days', '0', '1 mon', '2 years 3 mons', '00:00:30', '36 hours'])))
        n18 = maybe(R.choice(['%d.%06d' % (R.randint(-99999, 99999), R.randint(0, 999999)), '0', '1.5', '-0.000001', '123456789012.123456']))
        r = maybe(R.choice([str(R.randint(-100, 100) / 8), '0', '1.5', '-2.25', '100.125']))
        ch = maybe(q(R.choice(['a', 'ab', 'abc', 'A', 'b ', '', 'x'])))
        js = maybe(q(R.choice(['{"k": 1}', '{"k": "v", "n": [1, 2]}', '[1, 2]', '{"k": null}', '"s"', '{ "k" : 2 }'])))
        nn = maybe(R.choice(['1', '1.50', '2.500', '0.333', '-7', '1e3', '12345.6789', '0.0']))
        bi = maybe(str(R.choice([R.randint(-10**12, 10**12), 0, 2**40, -1])))
        tx = maybe(q(R.choice(['alpha', 'Beta', 'gamma ray', 'δέλτα', '', 'x_y', '50%', 'O\'Brien'])))
        d = maybe(q('%04d-%02d-%02d' % (R.choice([2023, 2024, 2024, 2025]), R.randint(1, 12), R.randint(1, 28))))
        rows.append(f"({i}, {u}, {tz}, {iv}, {n18}, {r}, {ch}, {js}, {nn}, {bi}, {tx}, {d})")
    L.append("INSERT INTO t3 (id, u, tz, iv, n18, r, ch, js, nn, bi, tx, d) VALUES " + ", ".join(rows))
    rows = []
    for i in range(1, N5 + 1):
        g = R.randint(0, 49)
        k = 'k%03d' % R.randint(0, 199)
        v = maybe('%d.%02d' % (R.randint(-1000, 1000), R.randint(0, 99)), 0.1)
        ts = maybe(q('2024-%02d-%02d %02d:00:00' % (R.randint(1, 12), R.randint(1, 28), R.randint(0, 23))), 0.1)
        flag = maybe(R.choice(['true', 'false']), 0.1)
        nul = maybe(str(R.randint(0, 9)), 0.3)
        rows.append(f"({i}, {g}, '{k}', {v}, {ts}, {flag}, {nul})")
        if len(rows) == 250:
            L.append("INSERT INTO t5 (id, g, k, v, ts, flag, nul) VALUES " + ", ".join(rows))
            rows = []
    if rows:
        L.append("INSERT INTO t5 (id, g, k, v, ts, flag, nul) VALUES " + ", ".join(rows))
    L += ["CREATE INDEX t5_g ON t5 (g)", "CREATE INDEX t5_k ON t5 (k)", "CREATE INDEX t5_ts ON t5 (ts)",
          "CREATE INDEX t5_nul ON t5 (nul)", "CREATE INDEX t3_tz ON t3 (tz)", "CREATE INDEX t3_u ON t3 (u)"]
    return L


def t3_expr():
    return R.choice([
        "tz + iv", "tz - interval '1 day'", "date_trunc('day', tz)", "date_trunc('month', tz)", "extract(epoch FROM iv)",
        "extract(hour FROM tz)", "extract(dow FROM tz)", "iv * 2", "iv + interval '1 hour'", "-iv",
        "to_char(tz, 'YYYY-MM-DD HH24:MI')", "u::text", "upper(u::text)", "n18 * 2", "n18 / 7", "round(n18, 2)",
        "n18 + nn", "r * 2", "r + 0.5", "r::numeric", "ch || 'x'", "length(ch)", "ch::text", "octet_length(ch)",
        "js->>'k'", "js::jsonb", "(js::jsonb)->'n'", "nn + 1", "nn * nn", "nn::int", "round(nn)", "trunc(nn, 1)",
        "bi / 3", "bi % 7", "bi::numeric / 3", "abs(bi)", "tx || '!'", "lower(tx)", "length(tx)", "left(tx, 3)",
        "d + 7", "d - d", "d + interval '1 day'", "extract(year FROM d)", "date_trunc('week', d)", "to_char(d, 'Mon DD')",
        "tz::date", "d::timestamp", "coalesce(iv, interval '0')", "justify_hours(iv)", "(tz AT TIME ZONE 'UTC')",
        "greatest(n18, nn)", "least(r, 1)", "nullif(ch, 'ab')", "n18::numeric(10,1)", "n18::float8", "nn::text",
        "split_part(tx, ' ', 1)", "md5(tx)", "date_part('month', d)", "age(d::timestamp, '2024-01-01'::timestamp)",
    ])


def t3_pred():
    return R.choice([
        "tz > '2024-06-01 00:00:00+00'", "tz <= '2025-01-01'", "iv > interval '1 day'", "iv < interval '0'",
        f"u = {q(R.choice(UUIDS))}", "u IS NULL", "u > '80000000-0000-0000-0000-000000000000'",
        "n18 BETWEEN -100 AND 100", "n18 > 1000.5", "n18 = 1.5", "r < 1.5", "r = 1.5", "r >= 0",
        "ch = 'ab'", "ch = 'ab '", "ch < 'b'", "ch LIKE 'a%'", "ch IS NULL", "js IS NOT NULL",
        "nn > 1", "nn = 1.5", "nn = 2.5", "bi > 0", "bi = 0", "tx LIKE '%a%'", "tx = ''", "tx ILIKE 'b%'",
        "d > '2024-06-01'", "d = '2024-03-15'", "d BETWEEN '2024-01-01' AND '2024-12-31'", "extract(month FROM d) = 3",
        "tz::date > d", "iv IS NULL", "nn::int = 2", "n18 < nn", "date_trunc('month', tz) = '2024-03-01 00:00:00+00'",
    ])


def t5_pred():
    g = R.randint(0, 49)
    k = 'k%03d' % R.randint(0, 199)
    return R.choice([
        f"g = {g}", f"g IN ({g}, {R.randint(0, 49)}, {R.randint(0, 49)})", f"g BETWEEN {g} AND {g + R.randint(0, 5)}",
        f"g > {g}", f"g <> {g}", f"k = '{k}'", f"k IN ('{k}', 'k{R.randint(0, 199):03d}')", f"k LIKE 'k0{R.randint(0, 9)}%'",
        f"k > '{k}'", f"ts > '2024-{R.randint(1, 12):02d}-15 00:00:00'", f"ts BETWEEN '2024-03-01' AND '2024-04-01'",
        f"ts IS NULL", f"nul = {R.randint(0, 9)}", "nul IS NULL", f"nul IN ({R.randint(0, 9)}, {R.randint(0, 9)})",
        f"nul NOT IN ({R.randint(0, 9)})", "flag", "NOT flag", "flag IS NULL", f"v > {R.randint(-1000, 1000)}",
        f"v BETWEEN {R.randint(-500, 0)} AND {R.randint(0, 500)}", f"id = {R.randint(1, N5)}", f"id IN ({R.randint(1, N5)}, {R.randint(1, N5)})",
        f"id > {R.randint(1, N5)}", f"(g = {g} OR k = '{k}')", f"(g = {g} AND nul = {R.randint(0, 9)})",
        f"NOT (g = {g})", f"g = {g} AND ts > '2024-06-01'", f"k = '{k}' OR nul IS NULL",
    ])


def t5_where(n=None):
    n = n or R.randint(1, 3)
    parts = [t5_pred() for _ in range(n)]
    j = R.choice([' AND ', ' OR '])
    return j.join(parts)


def sh_t3_select():
    exprs = ', '.join(f"{t3_expr()} AS e{i}" for i in range(R.randint(1, 3)))
    w = f" WHERE {t3_pred()}" if R.random() < 0.6 else ""
    return (f"SELECT id, {exprs} FROM t3{w} ORDER BY id", 'ordered')


def sh_t3_agg():
    a = ', '.join(R.choice(["count(*)", "sum(n18)", "avg(n18)", "min(tz)", "max(iv)", "sum(iv)", "avg(iv)", "min(u)", "max(ch)",
                            "sum(r)", "avg(nn)", "sum(nn)", "max(nn)", "min(d)", "count(DISTINCT ch)", "string_agg(tx, '|' ORDER BY id)",
                            "sum(bi)", "avg(bi)", "max(js::text)"]) for _ in range(R.randint(1, 3)))
    w = f" WHERE {t3_pred()}" if R.random() < 0.6 else ""
    if R.random() < 0.4:
        g = R.choice(["ch", "date_trunc('month', tz)", "extract(year FROM d)", "nn::int", "iv > interval '1 day'"])
        return (f"SELECT {g}, {a} FROM t3{w} GROUP BY {g}", 'sorted')
    return (f"SELECT {a} FROM t3{w}", 'ordered')


def sh_t3_order():
    o = R.choice(["tz", "iv", "u", "n18", "r", "ch", "nn", "d", "bi", "tx", "tz + iv"]) + R.choice(['', ' DESC']) + R.choice(['', ' NULLS FIRST', ' NULLS LAST'])
    return (f"SELECT id FROM t3 ORDER BY {o}, id LIMIT {R.randint(1, 20)}", 'ordered')


def sh_t5_select():
    cols = R.choice(["id", "id, g, k", "id, v, ts", "id, nul, flag"])
    lim = R.choice(['', f' LIMIT {R.randint(1, 20)}', f' LIMIT {R.randint(1, 10)} OFFSET {R.randint(0, 30)}'])
    o = R.choice(["id", "g, id", "k DESC, id", "ts NULLS FIRST, id", "v DESC NULLS LAST, id", "nul, id"])
    return (f"SELECT {cols} FROM t5 WHERE {t5_where()} ORDER BY {o}{lim}", 'ordered')


def sh_t5_count():
    return (f"SELECT count(*), sum(v), min(ts), max(k) FROM t5 WHERE {t5_where()}", 'ordered')


def sh_t5_group():
    g = R.choice(["g", "k", "nul", "flag", "g % 5", "date_trunc('month', ts)"])
    hav = R.choice(['', ' HAVING count(*) > 40', ' HAVING sum(v) > 0'])
    w = f" WHERE {t5_where()}" if R.random() < 0.7 else ""
    return (f"SELECT {g}, count(*), sum(v), max(id) FROM t5{w} GROUP BY {g}{hav}", 'sorted')


def sh_t5_join():
    return R.choice([
        lambda: (f"SELECT t5.id, t3.id FROM t5 JOIN t3 ON t5.g = t3.id WHERE {t5_where(1).replace('g', 't5.g').replace('k ', 't5.k ').replace('nul', 't5.nul')}", 'sorted'),
        lambda: (f"SELECT t5.g, count(*) FROM t5 JOIN t3 ON t3.id = t5.g GROUP BY t5.g", 'sorted'),
        lambda: (f"SELECT a.id, b.id FROM t5 a JOIN t5 b ON a.k = b.k AND a.id < b.id WHERE a.g = {R.randint(0, 49)}", 'sorted'),
        lambda: (f"SELECT count(*) FROM t5 WHERE g IN (SELECT id FROM t3 WHERE {t3_pred()})", 'ordered'),
        lambda: (f"SELECT count(*) FROM t5 WHERE NOT EXISTS (SELECT 1 FROM t3 WHERE t3.id = t5.g)", 'ordered'),
    ])()


def sh_t5_dml():
    g = R.randint(0, 49)
    stmt = R.choice([
        f"UPDATE t5 SET g = g + 1 WHERE {t5_where(1)}",
        f"UPDATE t5 SET k = 'zz' WHERE {t5_where(1)}",
        f"UPDATE t5 SET nul = NULL WHERE {t5_where(1)}",
        f"UPDATE t5 SET ts = ts + interval '1 day', v = v * 2 WHERE {t5_where(1)}",
        f"DELETE FROM t5 WHERE {t5_where(1)}",
        f"INSERT INTO t5 (id, g, k, v, ts, flag, nul) SELECT id + 10000, g, k, v, ts, flag, nul FROM t5 WHERE {t5_where(1)}",
    ])
    check = f"SELECT count(*), sum(g), sum(v), count(nul) FROM t5 WHERE {t5_where(1)}"
    return (f"BEGIN; {stmt}; {check}; SELECT count(*), sum(g), max(k) FROM t5; ROLLBACK", 'dml')


SHAPES = [(sh_t3_select, 25), (sh_t3_agg, 12), (sh_t3_order, 6), (sh_t5_select, 20), (sh_t5_count, 12), (sh_t5_group, 8), (sh_t5_join, 8), (sh_t5_dml, 9)]
os.makedirs(out, exist_ok=True)
with open(os.path.join(out, 'setup.sql'), 'w') as fh:
    for l in setup():
        fh.write(l + ';\n')
with open(os.path.join(out, 'queries.sql'), 'w') as fh:
    seen = set()
    n = 0
    while n < nq:
        f = R.choices([s[0] for s in SHAPES], [s[1] for s in SHAPES])[0]
        sql, mode = f()
        if sql in seen:
            continue
        seen.add(sql)
        n += 1
        fh.write(f"\\echo ==Q{n} {f.__name__} {mode}\n{sql};\n")
