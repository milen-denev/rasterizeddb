#!/usr/bin/env python3
"""Differential query generator: same SQL for PostgreSQL 17 and RasterizedDB.

usage: gen.py SEED NQUERIES OUTDIR [--only SHAPE,...]
writes OUTDIR/setup.sql and OUTDIR/queries.sql. Each query is one line,
preceded by "\\echo ==Q<n> <shape> <sorted|ordered>".
"""
import random, sys, os

# Seeded by main (or by oracle.py, which imports this module for its tables
# and predicate generator).
R = random.Random(0)

WORDS = ['', 'a', 'A', 'abc', 'Abc', 'ABC', 'abd', ' x', 'x ', 'a_b', 'a%b', "it''s", 'zeta',
         'Äpfel', 'émile', 'naïve', '日本', 'b', 'bb', 'a b c', '10', '9', '-1', 'NULLish', 'tab\tx']
WORDS = [w for w in WORDS if '\t' not in w]
N1, N2 = 60, 45


def maybe(v, p=0.15):
    return 'NULL' if R.random() < p else v


def q(s):
    return "'" + s + "'"


def setup():
    lines = [
        "DROP TABLE IF EXISTS t2", "DROP TABLE IF EXISTS t1",
        "CREATE TABLE t1 (id INT PRIMARY KEY, a INT, b BIGINT, sm SMALLINT, c NUMERIC(10,2), d DOUBLE PRECISION, "
        "s TEXT, v VARCHAR(20), f BOOLEAN, dt DATE, ts TIMESTAMP, j JSONB)",
        "CREATE TABLE t2 (id INT PRIMARY KEY, t1_id INT, k TEXT, n INT)",
    ]
    rows = []
    for i in range(1, N1 + 1):
        a = maybe(str(R.choice([R.randint(-20, 20), R.randint(-20, 20), 0, 1, -1, 100, 2147483000])))
        b = maybe(str(R.choice([R.randint(-1000, 1000), 9007199254740993, -9007199254740993, 0, 3_000_000_000])))
        sm = maybe(str(R.choice([R.randint(-300, 300), 32767, -32768, 0])))
        c = maybe(R.choice(['%d.%02d' % (R.randint(-500, 500), R.randint(0, 99)), '0.00', '0.01', '-0.50', '99999999.99']))
        d = maybe(R.choice([str(R.randint(-400, 400) / 4), '0', '-0.25', '1e10', '0.5']))
        s = maybe(q(R.choice(WORDS)))
        v = maybe(q(R.choice(WORDS)))
        f = maybe(R.choice(['true', 'false']))
        dt = maybe(q('%04d-%02d-%02d' % (R.choice([2023, 2024, 2024, 2025, 1999, 2000]), R.randint(1, 12), R.randint(1, 28))))
        ts = maybe(q('%04d-%02d-%02d %02d:%02d:%02d' % (R.choice([2024, 2024, 2025, 2000]), R.randint(1, 12),
                                                         R.randint(1, 28), R.randint(0, 23), R.randint(0, 59), R.randint(0, 59))))
        j = maybe(q(R.choice([
            '{"k": %d, "t": "%s"}' % (R.randint(-5, 5), R.choice(['x', 'y', 'Z', ''])),
            '{"k": null}', '{"a": [1, 2, 3], "k": 2}', '[1, "two", null]', '{"n": {"m": %d}}' % R.randint(0, 3),
            '{"k": 1.5, "b": true}', '{}', '"str"', '7'])))
        rows.append(f"({i}, {a}, {b}, {sm}, {c}, {d}, {s}, {v}, {f}, {dt}, {ts}, {j})")
    for k in range(0, len(rows), 20):
        lines.append("INSERT INTO t1 (id, a, b, sm, c, d, s, v, f, dt, ts, j) VALUES " + ", ".join(rows[k:k + 20]))
    rows = []
    for i in range(1, N2 + 1):
        t1 = maybe(str(R.choice([R.randint(1, N1), R.randint(1, 10), R.randint(N1 + 1, N1 + 10)])), 0.1)
        k = maybe(q(R.choice(WORDS)))
        n = maybe(str(R.randint(-20, 20)))
        rows.append(f"({i}, {t1}, {k}, {n})")
    lines.append("INSERT INTO t2 (id, t1_id, k, n) VALUES " + ", ".join(rows))
    return lines


# ---------- typed expression generator ----------
INTC = ['a', 'id', 'sm', 'a', 'a']
NUMC = ['c']
DBLC = ['d']
TXTC = ['s', 'v', 's']


def ilit():
    return str(R.choice([0, 1, -1, 2, 3, 5, 7, 10, -3, 20, 100]))


def tlit():
    return q(R.choice(WORDS))


def e_int(dep=0):
    r = R.random()
    if dep > 2 or r < 0.35:
        return R.choice(INTC) if R.random() < 0.8 else ilit()
    return R.choice([
        lambda: f"{e_int(dep+1)} + {e_int(dep+1)}",
        lambda: f"{e_int(dep+1)} - {ilit()}",
        lambda: f"{e_int(dep+1)} * {ilit()}",
        lambda: f"{e_int(dep+1)} / {R.choice(['2', '3', '-4', '7'])}",
        lambda: f"{e_int(dep+1)} % {R.choice(['2', '3', '-4', '7'])}",
        lambda: f"abs({e_int(dep+1)})",
        lambda: f"coalesce({e_int(dep+1)}, {ilit()})",
        lambda: f"nullif({e_int(dep+1)}, {ilit()})",
        lambda: f"greatest({e_int(dep+1)}, {e_int(dep+1)})",
        lambda: f"least({e_int(dep+1)}, {ilit()})",
        lambda: f"length({e_txt(dep+1)})",
        lambda: f"(CASE WHEN {e_bool(dep+1)} THEN {e_int(dep+1)} ELSE {ilit()} END)",
        lambda: f"(CASE {R.choice(INTC)} WHEN 0 THEN 1 WHEN 1 THEN 2 ELSE 3 END)",
        lambda: f"-{R.choice(INTC)}",
        lambda: f"extract(month FROM dt)::int",
        lambda: f"char_length({R.choice(TXTC)})",
        lambda: f"position({tlit()} IN {R.choice(TXTC)})",
        lambda: f"sign({e_int(dep+1)})",
        lambda: f"(b % 1000)::int",
    ])()


def e_num(dep=0):
    r = R.random()
    if dep > 2 or r < 0.35:
        return R.choice(['c', 'c', "1.25", "0.10"])
    return R.choice([
        lambda: f"{e_num(dep+1)} + {e_num(dep+1)}",
        lambda: f"{e_num(dep+1)} * {R.choice(['2', '0.5', '-1', 'a'])}",
        lambda: f"{e_num(dep+1)} / {R.choice(['3', '4', '0.5'])}",
        lambda: f"round({e_num(dep+1)}, {R.choice(['0', '1', '3'])})",
        lambda: f"round({e_num(dep+1)})",
        lambda: f"trunc({e_num(dep+1)}, 1)",
        lambda: f"abs({e_num(dep+1)})",
        lambda: f"ceil({e_num(dep+1)})",
        lambda: f"floor({e_num(dep+1)})",
        lambda: f"coalesce({e_num(dep+1)}, 0)",
        lambda: f"{e_int(dep+1)}::numeric(12,3)",
        lambda: f"c - a",
        lambda: f"mod(c, 3)",
    ])()


def e_dbl(dep=0):
    r = R.random()
    if dep > 1 or r < 0.4:
        return R.choice(['d', 'd', '2.5'])
    return R.choice([
        lambda: f"{e_dbl(dep+1)} + {e_dbl(dep+1)}",
        lambda: f"{e_dbl(dep+1)} * 2",
        lambda: f"{e_dbl(dep+1)} / 4",
        lambda: f"abs({e_dbl(dep+1)})",
        lambda: f"floor({e_dbl(dep+1)})",
        lambda: f"round({e_dbl(dep+1)})",
        lambda: f"{R.choice(INTC)}::double precision",
        lambda: f"d + a",
    ])()


def e_txt(dep=0):
    r = R.random()
    if dep > 2 or r < 0.35:
        return R.choice(TXTC) if R.random() < 0.8 else tlit()
    return R.choice([
        lambda: f"upper({e_txt(dep+1)})",
        lambda: f"lower({e_txt(dep+1)})",
        lambda: f"{e_txt(dep+1)} || {e_txt(dep+1)}",
        lambda: f"{e_txt(dep+1)} || {R.choice(INTC)}",
        lambda: f"substr({e_txt(dep+1)}, {R.choice(['1', '2', '0'])}, {R.choice(['1', '2', '5'])})",
        lambda: f"substring({e_txt(dep+1)} FROM 2)",
        lambda: f"trim({e_txt(dep+1)})",
        lambda: f"ltrim({e_txt(dep+1)})",
        lambda: f"replace({e_txt(dep+1)}, 'a', 'X')",
        lambda: f"left({e_txt(dep+1)}, 2)",
        lambda: f"right({e_txt(dep+1)}, 2)",
        lambda: f"concat({e_txt(dep+1)}, '-', {R.choice(INTC)})",
        lambda: f"concat_ws('/', {e_txt(dep+1)}, {e_txt(dep+1)})",
        lambda: f"coalesce({e_txt(dep+1)}, 'z')",
        lambda: f"{R.choice(INTC)}::text",
        lambda: f"c::text",
        lambda: f"reverse({e_txt(dep+1)})",
        lambda: f"lpad({e_txt(dep+1)}, 5, '*')",
        lambda: f"rpad({e_txt(dep+1)}, 4, '.')",
        lambda: f"repeat({e_txt(dep+1)}, 2)",
        lambda: f"initcap({e_txt(dep+1)})",
        lambda: f"nullif({e_txt(dep+1)}, '')",
        lambda: f"(CASE WHEN {e_bool(dep+1)} THEN {e_txt(dep+1)} ELSE {tlit()} END)",
        lambda: f"j->>'t'",
        lambda: f"j->>'k'",
        lambda: f"to_char(dt, 'YYYY-MM')",
        lambda: f"dt::text",
        lambda: f"f::text",
        lambda: f"split_part({e_txt(dep+1)}, ' ', 1)",
        lambda: f"md5({e_txt(dep+1)})",
    ])()


def cmp():
    return R.choice(['=', '<>', '<', '<=', '>', '>=', '!='])


def e_bool(dep=0):
    r = R.random()
    if dep > 2 or r < 0.5:
        return R.choice([
            lambda: f"{e_int(dep+1)} {cmp()} {e_int(dep+1) if R.random()<0.3 else ilit()}",
            lambda: f"{e_num(dep+1)} {cmp()} {R.choice(['0', '1.5', '-0.5', '100', 'a'])}",
            lambda: f"{e_dbl(dep+1)} {cmp()} {R.choice(['0', '2.5', '-10', 'c'])}",
            lambda: f"{e_txt(dep+1)} {cmp()} {tlit()}",
            lambda: f"{R.choice(['a', 's', 'c', 'd', 'f', 'dt', 'j', 'v', 'ts', 'b'])} IS {R.choice(['', 'NOT '])}NULL",
            lambda: f"{R.choice(INTC)} IN ({', '.join(ilit() for _ in range(R.randint(1, 4)))})",
            lambda: f"{R.choice(INTC)} NOT IN ({', '.join(ilit() for _ in range(R.randint(1, 3)))})",
            lambda: f"{R.choice(TXTC)} IN ({tlit()}, {tlit()})",
            lambda: f"{R.choice(INTC)} BETWEEN {R.randint(-10, 0)} AND {R.randint(0, 10)}",
            lambda: f"{R.choice(INTC)} NOT BETWEEN {R.randint(-10, 0)} AND {R.randint(0, 10)}",
            lambda: f"c BETWEEN {R.choice(['-10.5', '0'])} AND {R.choice(['50', '100.25'])}",
            lambda: f"{R.choice(TXTC)} {R.choice(['LIKE', 'NOT LIKE', 'ILIKE', 'NOT ILIKE'])} {q(R.choice(['a%', '%b%', '_', '%', 'A%', '%c', 'a\\_b', '%\\%%', '__%', 'ä%', 'Ä%']))}",
            lambda: f"f",
            lambda: f"NOT f",
            lambda: f"f IS {R.choice(['TRUE', 'FALSE', 'NOT TRUE', 'NOT FALSE', 'UNKNOWN', 'NOT UNKNOWN'])}",
            lambda: f"f = {R.choice(['true', 'false'])}",
            lambda: f"{R.choice(INTC)} IS {R.choice(['', 'NOT '])}DISTINCT FROM {R.choice([ilit(), 'NULL', 'sm'])}",
            lambda: f"dt {cmp()} {q(R.choice(['2024-06-01', '2000-01-01', '2025-01-15']))}",
            lambda: f"dt {cmp()} DATE {q(R.choice(['2024-06-01', '2000-01-01']))}",
            lambda: f"ts {cmp()} {q(R.choice(['2024-06-01 12:00:00', '2025-01-01']))}",
            lambda: f"ts::date {cmp()} {q('2024-07-01')}",
            lambda: f"b {cmp()} {R.choice(['0', '3000000000', '-5', '9007199254740993'])}",
            lambda: f"(j->>'k')::numeric {cmp()} {R.choice(['0', '2', '-1', '1.5'])}",
            lambda: f"j->>'t' = {q(R.choice(['x', 'y', 'Z', '']))}",
            lambda: f"j ? {q(R.choice(['k', 'a', 'n', 't']))}",
            lambda: f"j @> {q(R.choice(['{\"k\": 2}', '{\"b\": true}', '[1]', '{}']))}",
            lambda: f"{R.choice(TXTC)} ~ {q(R.choice(['^a', 'b$', '[0-9]', '^$', 'A|z']))}",
            lambda: f"{R.choice(TXTC)} ~* {q(R.choice(['^a', 'BC']))}",
            lambda: f"a = ANY(ARRAY[{ilit()}, {ilit()}])",
            lambda: f"{R.choice(INTC)} > ALL(ARRAY[{ilit()}, {ilit()}])",
            lambda: f"starts_with({R.choice(TXTC)}, {q(R.choice(['a', 'A', '']))})",
            lambda: f"(a, sm) {cmp()} ({ilit()}, {ilit()})",
            lambda: f"coalesce(f, {R.choice(['true', 'false'])})",
            lambda: f"{q(R.choice(['-1', '5', '10', '-5', '300', '0']))} {cmp()} {ilit()}",
            lambda: f"{R.choice(INTC)} {cmp()} {q(R.choice(['-1', '5', '10', '-5', '0']))}",
            lambda: f"c {cmp()} {q(R.choice(['1.5', '-0.5', '100', '0']))}",
            lambda: f"d {cmp()} {q(R.choice(['2.5', '-10', '0']))}",
            lambda: f"dt {cmp()} {q('2024-0' + str(R.randint(1, 9)) + '-15')}::date",
        ])()
    return R.choice([
        lambda: f"({e_bool(dep+1)} AND {e_bool(dep+1)})",
        lambda: f"({e_bool(dep+1)} OR {e_bool(dep+1)})",
        lambda: f"NOT ({e_bool(dep+1)})",
        lambda: f"({e_bool(dep+1)}) IS NOT TRUE",
    ])()


def any_expr():
    k = R.random()
    if k < 0.3:
        return e_int()
    if k < 0.45:
        return e_num()
    if k < 0.55:
        return e_dbl()
    if k < 0.85:
        return e_txt()
    return e_bool()


def where():
    return f" WHERE {e_bool()}" if R.random() < 0.85 else ""


def sel_list(k=None):
    k = k or R.randint(1, 3)
    return ", ".join(f"{any_expr()} AS x{i}" for i in range(k))


def agg():
    return R.choice([
        "count(*)", "count(a)", "count(DISTINCT a)", "sum(a)", "sum(c)", "sum(b)", "avg(a)", "avg(c)",
        "min(s)", "max(s)", "min(c)", "max(dt)", "min(ts)", "max(a)", "sum(d)", "avg(d)", "min(v)",
        "bool_and(f)", "bool_or(f)", "count(DISTINCT s)", "string_agg(s, ',' ORDER BY id)",
        "sum(a) FILTER (WHERE f)", "count(*) FILTER (WHERE a > 0)", "max(length(s))",
        "sum(a * 2)", "avg(sm)", "sum(sm)", "min(j->>'t')", "array_agg(a ORDER BY id)",
        "sum(CASE WHEN f THEN 1 ELSE 0 END)", "count(j)", "max(c) - min(c)", "stddev_pop(a)",
    ])


GROUPK = ['f', 'a % 3', 's', 'sm > 0', 'dt', "date_trunc('month', ts)", 'v', 'upper(s)', 'c > 0', 'a',
          "j->>'t'", 'extract(year FROM dt)', 'length(s)', 'coalesce(s, v)', '(a IS NULL)', 'f, a % 2']


def sh_select():
    return (f"SELECT id, {sel_list()} FROM t1{where()} ORDER BY id", 'ordered')


def sh_agg():
    k = R.randint(1, 4)
    return (f"SELECT {', '.join(agg() for _ in range(k))} FROM t1{where()}", 'ordered')


def sh_group():
    g = R.choice(GROUPK)
    aggs = ', '.join(agg() for _ in range(R.randint(1, 3)))
    hav = f" HAVING {R.choice(['count(*) > 1', 'sum(a) > 0', 'max(c) > 10', 'count(*) = 1', 'min(id) < 30', 'avg(a) IS NOT NULL'])}" if R.random() < 0.4 else ""
    return (f"SELECT {g}, {aggs} FROM t1{where()} GROUP BY {g}{hav}", 'sorted')


def ob_term():
    e = R.choice(['a', 's', 'c', 'd', 'dt', 'ts', 'f', 'v', 'b', 'sm', e_int(), e_txt(), "j->>'t'", 'length(s)', 'abs(a)', '-a', 'a % 3'])
    return e + R.choice(['', ' ASC', ' DESC']) + R.choice(['', '', ' NULLS FIRST', ' NULLS LAST'])


def sh_order():
    terms = ', '.join(ob_term() for _ in range(R.randint(1, 2)))
    lim = R.choice(['', f' LIMIT {R.randint(0, 15)}', f' LIMIT {R.randint(1, 10)} OFFSET {R.randint(0, 50)}', f' OFFSET {R.randint(40, 70)}'])
    cols = R.choice(['id', 'id, a, s', 'id, c, dt', 'id, d, f', f'id, {any_expr()} AS e'])
    return (f"SELECT {cols} FROM t1{where()} ORDER BY {terms}, id{lim}", 'ordered')


def sh_distinct():
    cols = R.choice(['a', 's', 'f', 'a, f', 'upper(s)', 'v, f', 'dt', 'a % 4', "j->>'t'", 'c', 'sm > 0, f', 'lower(v)'])
    if R.random() < 0.3:
        k = cols.split(',')[0]
        return (f"SELECT DISTINCT ON ({k}) {k}, id FROM t1{where()} ORDER BY {k}, id DESC", 'ordered')
    return (f"SELECT DISTINCT {cols} FROM t1{where()}", 'sorted')


def jpred():
    return R.choice([
        f"t2.n {cmp()} {ilit()}", f"t1.a {cmp()} {ilit()}", f"t2.k = t1.s", f"t2.k IS NULL", f"t1.f",
        f"t1.a > t2.n", f"t2.k LIKE 'a%'", f"t1.c > 0", f"t2.n IS NOT NULL", f"t1.s <> t2.k",
        f"coalesce(t2.n, 0) = 0", f"t1.id < 30",
    ])


def sh_join():
    kind = R.choice(['JOIN', 'INNER JOIN', 'LEFT JOIN', 'LEFT OUTER JOIN', 'JOIN', 'LEFT JOIN', 'RIGHT JOIN', 'FULL JOIN', 'CROSS JOIN'])
    on = '' if kind == 'CROSS JOIN' else ' ON ' + R.choice(['t1.id = t2.t1_id', 't2.t1_id = t1.id', 't1.a = t2.n', 't1.id = t2.t1_id AND t2.n > 0', 't1.s = t2.k'])
    w = f" WHERE {jpred()}" if R.random() < 0.7 else ""
    if kind == 'CROSS JOIN':
        w = " WHERE t1.id < 6 AND t2.id < 6" + (f" AND {jpred()}" if R.random() < 0.5 else "")
    if R.random() < 0.3:
        g = R.choice(['t1.f', 't2.k', 't1.a % 2', 't2.n'])
        return (f"SELECT {g}, count(*), sum(t2.n), max(t1.c) FROM t1 {kind} t2{on}{w} GROUP BY {g}", 'sorted')
    cols = R.choice(['t1.id, t2.id', 't1.id, t2.id, t1.a, t2.n', 't1.id, t2.k, t1.s', 't1.id, t2.id, t1.a + t2.n, t2.k || t1.s', 't1.*, t2.n'])
    return (f"SELECT {cols} FROM t1 {kind} t2{on}{w}", 'sorted')


def sh_sub():
    return R.choice([
        lambda: (f"SELECT id, a FROM t1 WHERE a IN (SELECT n FROM t2{' WHERE ' + jpred().replace('t1.', 't2.') if False else ''}) ORDER BY id", 'ordered'),
        lambda: (f"SELECT id, a FROM t1 WHERE a NOT IN (SELECT n FROM t2 WHERE n IS NOT NULL) ORDER BY id", 'ordered'),
        lambda: (f"SELECT id, a FROM t1 WHERE a NOT IN (SELECT n FROM t2) ORDER BY id", 'ordered'),
        lambda: (f"SELECT id FROM t1 WHERE {R.choice(['', 'NOT '])}EXISTS (SELECT 1 FROM t2 WHERE t2.t1_id = t1.id{' AND t2.n > ' + ilit() if R.random()<0.5 else ''}) ORDER BY id", 'ordered'),
        lambda: (f"SELECT id, (SELECT count(*) FROM t2 WHERE t2.t1_id = t1.id) AS cnt FROM t1{where()} ORDER BY id", 'ordered'),
        lambda: (f"SELECT id, (SELECT max(n) FROM t2) AS mx, a - (SELECT min(n) FROM t2) AS dlt FROM t1{where()} ORDER BY id", 'ordered'),
        lambda: (f"SELECT id FROM t1 WHERE a > (SELECT avg(n) FROM t2) ORDER BY id", 'ordered'),
        lambda: (f"SELECT id FROM t1 WHERE a = (SELECT max(a) FROM t1) ORDER BY id", 'ordered'),
        lambda: (f"SELECT x.f, x.cnt FROM (SELECT f, count(*) AS cnt FROM t1{where()} GROUP BY f) x WHERE x.cnt > 1", 'sorted'),
        lambda: (f"SELECT sub.id, sub.e FROM (SELECT id, {any_expr()} AS e FROM t1{where()}) sub WHERE sub.id % 2 = 0", 'sorted'),
        lambda: (f"SELECT id, s FROM t1 WHERE s IN (SELECT k FROM t2 WHERE n > {ilit()}) ORDER BY id", 'ordered'),
        lambda: (f"SELECT id FROM t1 WHERE id = ANY (SELECT t1_id FROM t2 WHERE n < 0) ORDER BY id", 'ordered'),
        lambda: (f"SELECT id FROM t1 t WHERE a > (SELECT avg(a) FROM t1 u WHERE u.f = t.f) ORDER BY id", 'ordered'),
    ])()


def sh_cte():
    return R.choice([
        lambda: (f"WITH x AS (SELECT id, {any_expr()} AS e FROM t1{where()}) SELECT id, e FROM x ORDER BY id", 'ordered'),
        lambda: (f"WITH g AS (SELECT {R.choice(['f', 'a % 3', 's'])} AS k, count(*) AS n, sum(a) AS sa FROM t1 GROUP BY 1) SELECT k, n, sa FROM g WHERE n > 1", 'sorted'),
        lambda: (f"WITH a1 AS (SELECT id, a FROM t1 WHERE a > 0), b1 AS (SELECT t1_id, n FROM t2) SELECT a1.id, a1.a, b1.n FROM a1 JOIN b1 ON a1.id = b1.t1_id", 'sorted'),
        lambda: (f"WITH x AS (SELECT id, a FROM t1{where()}) SELECT count(*), sum(a), min(id) FROM x", 'ordered'),
        lambda: (f"WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < {R.randint(3, 12)}) SELECT n, n * n FROM r", 'sorted'),
        lambda: (f"WITH x AS (SELECT id, s FROM t1) SELECT x.id, t2.n FROM x LEFT JOIN t2 ON t2.t1_id = x.id WHERE x.id < 20", 'sorted'),
    ])()


def sh_window():
    part = R.choice(['', 'PARTITION BY f ', 'PARTITION BY a % 3 ', 'PARTITION BY s ', 'PARTITION BY f, sm > 0 '])
    ordr = R.choice(['ORDER BY id', 'ORDER BY a NULLS LAST, id', 'ORDER BY c DESC, id', 'ORDER BY s, id', 'ORDER BY dt NULLS FIRST, id'])
    fn = R.choice([
        f"row_number() OVER ({part}{ordr})", f"rank() OVER ({part}ORDER BY a)", f"dense_rank() OVER ({part}ORDER BY a)",
        f"sum(a) OVER ({part})", f"sum(a) OVER ({part}{ordr})", f"count(*) OVER ({part})", f"avg(c) OVER ({part})",
        f"lag(a) OVER ({part}{ordr})", f"lead(a, 2, -99) OVER ({part}{ordr})", f"first_value(s) OVER ({part}{ordr})",
        f"max(c) OVER ({part}{ordr} ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)", f"ntile(3) OVER ({ordr})",
        f"sum(a) OVER ({part}{ordr} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        f"percent_rank() OVER ({part}ORDER BY a)", f"min(a) OVER ({part}{ordr} ROWS 2 PRECEDING)",
        f"last_value(a) OVER ({part}{ordr} ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
        f"count(a) OVER ({part}{ordr})", f"cume_dist() OVER ({part}ORDER BY a)",
    ])
    return (f"SELECT id, a, {fn} AS w FROM t1{where()} ORDER BY id", 'ordered')


def sh_setop():
    op = R.choice(['UNION', 'UNION ALL', 'INTERSECT', 'EXCEPT', 'INTERSECT ALL', 'EXCEPT ALL'])
    l = R.choice([f"SELECT a FROM t1{where()}", "SELECT n FROM t2", f"SELECT sm::int FROM t1{where()}", "SELECT a % 5 FROM t1"])
    r = R.choice([f"SELECT n FROM t2 WHERE n {cmp()} {ilit()}", "SELECT a FROM t1 WHERE f", "SELECT t1_id FROM t2", "SELECT 3"])
    return (f"{l} {op} {r}", 'sorted')


def set_clause():
    return R.choice([
        f"a = {e_int()}", f"a = a + 1", f"s = {e_txt()}", f"c = {e_num()}", f"f = NOT f", f"v = upper(v)",
        f"dt = dt + 1", f"sm = sm - 1", f"d = d * 2", f"a = NULL", f"s = s || '!'", f"c = c * 1.5, a = -a",
        f"j = jsonb_set(coalesce(j, '{{}}'), '{{k}}', '9')", f"b = b + 1", f"ts = ts + interval '1 hour'",
    ])


def sh_dml():
    k = R.random()
    tail = "SELECT count(*), sum(a), sum(c), string_agg(coalesce(s, '~'), ',' ORDER BY id), sum(sm), max(dt), bool_and(f), sum(d) FROM t1"
    if k < 0.45:
        stmt = f"UPDATE t1 SET {set_clause()}{where()} RETURNING id, a, s, c, f, sm, dt, d, v"
    elif k < 0.7:
        stmt = f"DELETE FROM t1{where()} RETURNING id, a, s"
    elif k < 0.85:
        stmt = f"INSERT INTO t1 (id, a, s, c, f) SELECT id + 1000, {e_int()}, {e_txt()}, c, f FROM t1{where()} RETURNING id, a, s, c, f"
    elif k < 0.93:
        stmt = f"UPDATE t1 SET a = t2.n FROM t2 WHERE t2.t1_id = t1.id AND t2.n > {ilit()} RETURNING t1.id, t1.a"
    else:
        stmt = f"INSERT INTO t1 (id, a, s) VALUES ({R.randint(1, 70)}, 5, 'ins') ON CONFLICT (id) DO UPDATE SET a = excluded.a + t1.a, s = t1.s || excluded.s RETURNING id, a, s"
    # one line: the harness runs each line as one psql statement batch
    return (f"BEGIN; {stmt}; {tail}; ROLLBACK", 'dml')


def sh_expr_nofrom():
    return (f"SELECT {R.choice(['1/3', '7 % -3', '-7 / 2', '2^10', '10.0/3', '1.5::int', '2.5::int', '-2.5::int', '(-7)::numeric / 2', '5::numeric(10,2) / 3', 'round(2.345, 2)', 'round(-2.5)', 'abs(-0.0)', '0.1 + 0.2', 'sqrt(16)', 'power(2, 0.5)', 'mod(-7, 3)', 'div(-7, 2)', '9223372036854775807 + 0', 'exp(1)', 'ln(10)', 'log(100)', 'pi()', 'trunc(-1.7)', 'ceil(-1.2)', 'width_bucket(5, 0, 10, 4)', 'gcd(12, 18)', 'lcm(4, 6)', 'factorial(5)', 'numeric_inc(1)' ])} AS v", 'ordered')


SHAPES = {
    'select': (sh_select, 20), 'agg': (sh_agg, 10), 'group': (sh_group, 12), 'order': (sh_order, 12),
    'distinct': (sh_distinct, 5), 'join': (sh_join, 10), 'sub': (sh_sub, 8), 'cte': (sh_cte, 5),
    'window': (sh_window, 8), 'setop': (sh_setop, 4), 'dml': (sh_dml, 10), 'nofrom': (sh_expr_nofrom, 2),
}
def main():
    seed, nq, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
    only = None
    if '--only' in sys.argv:
        only = set(sys.argv[sys.argv.index('--only') + 1].split(','))
    R.seed(seed)
    names = [n for n in SHAPES if not only or n in only]
    weights = [SHAPES[n][1] for n in names]

    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, 'setup.sql'), 'w') as fh:
        for l in setup():
            fh.write(l + ';\n')
    with open(os.path.join(out, 'queries.sql'), 'w') as fh:
        seen = set()
        n = 0
        while n < nq:
            name = R.choices(names, weights)[0]
            sql, mode = SHAPES[name][0]()
            if sql in seen:
                continue
            seen.add(sql)
            n += 1
            fh.write(f"\\echo ==Q{n} {name} {mode}\n{sql};\n")


if __name__ == '__main__':
    main()
