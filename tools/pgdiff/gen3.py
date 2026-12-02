#!/usr/bin/env python3
"""Differential generator, round 3: the function surface and query shapes
gen.py/gen2.py never produced (string, numeric and date functions, NULL
handling, DISTINCT ON, HAVING, NULLS FIRST/LAST, ordered aggregates, outer
join aggregates, NOT IN over NULLs, FILTER).

usage: gen3.py SEED NQUERIES OUTDIR
The data is gen.py's (t1, t2), written by running gen.py with 0 queries.
"""
import os, random, subprocess, sys

seed, nq, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
here = os.path.dirname(os.path.abspath(__file__))
subprocess.run([sys.executable, '-I', os.path.join(here, 'gen.py'), str(seed), '0', out], check=True)
R = random.Random(seed * 7 + 3)

INT = ['a', 'sm', 'id', 'a']
TXT = ['s', 'v']
WORDS = ['a', 'b', 'x', 'ab', '', ' ', 'A', 'é', '日']


def lit_s():
    return "'" + R.choice(WORDS) + "'"


def n_small():
    return str(R.choice([0, 1, 2, 3, -1, 5, 10]))


def f_text():
    s = R.choice(TXT)
    return R.choice([
        f"length({s})", f"upper({s})", f"lower({s})", f"initcap({s})",
        f"substr({s}, {R.choice([0, 1, 2, -1, 3])})", f"substr({s}, {R.choice([1, 2, 0])}, {R.choice([0, 1, 2, 5])})",
        f"left({s}, {R.choice([0, 1, 2, -1])})", f"right({s}, {R.choice([0, 1, 2, -1])})",
        f"lpad({s}, {R.choice([0, 3, 6])}, {R.choice(['*', 'ab'])!r})".replace('"', "'"),
        f"rpad({s}, {R.choice([0, 3, 6])})", f"ltrim({s})", f"rtrim({s})", f"btrim({s}, 'a ')",
        f"trim(both 'x' from {s})", f"replace({s}, 'a', 'Z')", f"translate({s}, 'ab', 'X')",
        f"position('b' in {s})", f"strpos({s}, 'a')", f"split_part({s}, ' ', {R.choice([1, 2, -1])})",
        f"repeat({s}, {R.choice([0, 2])})", f"reverse({s})", f"concat({s}, '-', a)", f"concat_ws('/', {s}, v, a)",
        f"{s} || a", f"md5({s})", f"ascii({s})", f"starts_with({s}, 'a')", f"to_hex(a)",
        f"format('%s|%s', {s}, a)", f"char_length({s})", f"octet_length({s})", f"{s} < 'b'",
        f"coalesce({s}, v, 'none')", f"nullif({s}, 'a')", f"{s} IS DISTINCT FROM v",
        f"left({s}, 1) = upper(left({s}, 1))", f"regexp_replace({s}, '[ab]', '#', 'g')",
    ])


def f_num():
    i = R.choice(INT)
    return R.choice([
        f"abs({i})", f"round(c)", f"round(c, {R.choice([0, 1, 3, -1])})", f"trunc(c, {R.choice([0, 1, -1])})",
        f"ceil(c)", f"floor(c)", f"sign(c)", f"mod({i}, {R.choice([3, -3, 7])})", f"{i} / {R.choice([2, -3, 7])}",
        f"{i} % {R.choice([2, -3, 7])}", f"c * {R.choice([2, 3, -1])}", f"c / {R.choice([3, 7, -4])}",
        f"c / 3.0", f"greatest({i}, 0, sm)", f"least({i}, c)", f"div(c, 3)", f"gcd(a, 12)", f"lcm(a, 4)",
        f"c::numeric(12,4)", f"round(c / 7, 2)", f"{i}::numeric / 4", f"power({i}, 2)", f"a::bigint * b",
        f"b / 1000", f"sm + sm", f"-c", f"abs(c) + 0.005", f"c::int", f"c::bigint", f"a::text || 'x'",
        f"width_bucket(c, -500, 500, 4)", f"coalesce({i}, -999)", f"nullif({i}, 0)",
        f"CASE WHEN {i} > 0 THEN 'pos' WHEN {i} < 0 THEN 'neg' ELSE 'zero' END",
    ])


def f_date():
    return R.choice([
        f"dt + {R.choice([1, 30, -1, 365])}", f"dt - {R.choice([1, 30])}", "dt - DATE '2024-01-01'",
        "extract(year from dt)", "extract(month from dt)", "extract(dow from dt)", "extract(doy from dt)",
        "date_part('day', dt)", "date_trunc('month', ts)", "date_trunc('year', ts)", "date_trunc('hour', ts)",
        "ts + interval '1 day'", "ts - interval '90 minutes'", "ts + interval '1 month'", "dt + interval '1 month'",
        "to_char(dt, 'YYYY-MM-DD')", "to_char(ts, 'HH24:MI:SS')", "to_char(dt, 'Mon DD YYYY')", "to_char(ts, 'YYYY\"Q\"Q')",
        "make_date(2024, 2, 29)", "dt::text", "ts::date", "extract(epoch from ts)", "ts::time",
        "age(ts, TIMESTAMP '2000-01-01')", "dt < DATE '2024-06-01'", "ts > TIMESTAMP '2024-06-01 12:00'",
        "extract(isodow from dt)", "extract(week from dt)", "extract(quarter from dt)", "date_trunc('week', ts)",
        "(ts - TIMESTAMP '2024-01-01')", "dt = ts::date", "greatest(dt, DATE '2024-01-01')",
    ])


def anyf():
    return R.choice([f_text, f_num, f_date, f_num, f_text])()


def pred():
    i = R.choice(INT)
    return R.choice([
        f"{i} > {n_small()}", f"{R.choice(TXT)} LIKE 'a%'", f"{R.choice(TXT)} IS NULL", f"f", "NOT f",
        f"dt >= DATE '2024-01-01'", f"c BETWEEN -100 AND 100", f"{i} IN (1, 2, 3, NULL)", f"length(s) > 1",
        f"ts::date < DATE '2024-07-01'", f"{i} % 2 = 0", "c IS NOT NULL",
    ])


def sh_fn():
    items = ', '.join(f"{anyf()} AS x{k}" for k in range(R.randint(1, 3)))
    w = f" WHERE {pred()}" if R.random() < 0.4 else ""
    return f"SELECT id, {items} FROM t1{w} ORDER BY id", 'ordered'


def sh_where_fn():
    e = anyf()
    op = R.choice(['=', '<>', '<', '>=', 'IS NOT DISTINCT FROM'])
    other = R.choice(["1", "'a'", "0", "c", "s", "dt"])
    return f"SELECT id FROM t1 WHERE ({e}) {op} {other} ORDER BY id", 'ordered'


def key():
    return R.choice(['f', 'sm % 3', 'length(s)', "extract(year from dt)", 'a > 0', 'coalesce(v, s)', 'upper(left(s, 1))',
                     'date_trunc(\'month\', ts)', 'round(c, -2)', 'a % 4'])


def aggf():
    return R.choice([
        "count(*)", "count(a)", "sum(sm)", "avg(c)", "min(dt)", "max(ts)", "max(s)", "min(c)",
        "string_agg(s, ',' ORDER BY id)", "string_agg(DISTINCT v, '|' ORDER BY v)", "array_agg(a ORDER BY id)",
        "bool_and(f)", "bool_or(f)", "every(a > 0)", "count(*) FILTER (WHERE f)", "sum(a) FILTER (WHERE a > 0)",
        "count(DISTINCT length(s))", "avg(a)", "sum(c)", "max(length(s))", "min(upper(s))",
        "sum(CASE WHEN f THEN 1 ELSE 0 END)", "array_agg(DISTINCT sm % 3 ORDER BY sm % 3)", "avg(sm)::numeric(10,3)",
    ])


def sh_group():
    k = key()
    aggs = ', '.join(aggf() for _ in range(R.randint(1, 3)))
    having = f" HAVING {R.choice(['count(*) > 1', 'sum(a) > 0', 'min(id) < 30', 'bool_or(f)', 'max(c) IS NOT NULL'])}" \
        if R.random() < 0.5 else ""
    return f"SELECT {k} AS k, {aggs} FROM t1 GROUP BY 1{having}", 'sorted'


def sh_agg():
    return f"SELECT {', '.join(aggf() for _ in range(R.randint(1, 4)))} FROM t1" + \
        (f" WHERE {pred()}" if R.random() < 0.5 else ""), 'sorted'


def sh_distinct_on():
    k = key()
    tie = R.choice(['id', 'id DESC'])
    return f"SELECT DISTINCT ON ({k}) {k} AS k, id, s FROM t1 ORDER BY {k}, {tie}", 'ordered'


def sh_nulls():
    col = R.choice(['a', 's', 'dt', 'c', 'f', 'ts', 'sm', 'v'])
    d = R.choice(['', ' DESC', ' ASC'])
    nl = R.choice(['', ' NULLS FIRST', ' NULLS LAST'])
    lim = R.choice(['', f' LIMIT {R.randint(1, 15)}', f' LIMIT {R.randint(1, 10)} OFFSET {R.randint(0, 50)}'])
    return f"SELECT id, {col} FROM t1 ORDER BY {col}{d}{nl}, id{lim}", 'ordered'


def sh_outer_agg():
    agg = R.choice(["count(t2.id)", "count(*)", "sum(t2.n)", "max(t2.k)", "coalesce(sum(t2.n), 0)",
                    "string_agg(t2.k, ',' ORDER BY t2.id)", "avg(t2.n)", "bool_or(t2.n > 0)"])
    w = f" WHERE t1.{pred()}" if R.random() < 0.3 else ""
    having = " HAVING count(t2.id) > 0" if R.random() < 0.3 else ""
    return f"SELECT t1.id, {agg} FROM t1 LEFT JOIN t2 ON t2.t1_id = t1.id{w} GROUP BY t1.id{having} ORDER BY t1.id", \
        'ordered'


def sh_not_in():
    col = R.choice(['a', 'id', 'sm'])
    sub_w = R.choice(['', ' WHERE n IS NOT NULL', ' WHERE n > 0', ' WHERE k = \'a\''])
    form = R.choice([
        f"{col} NOT IN (SELECT n FROM t2{sub_w})", f"{col} IN (SELECT n FROM t2{sub_w})",
        f"NOT EXISTS (SELECT 1 FROM t2 WHERE t2.t1_id = t1.id{sub_w.replace(' WHERE', ' AND')})",
        f"EXISTS (SELECT 1 FROM t2 WHERE t2.n = t1.{col})", f"{col} NOT IN (1, 2, NULL)",
        f"{col} = ANY (SELECT n FROM t2{sub_w})", f"{col} > ALL (SELECT n FROM t2{sub_w})",
        f"(SELECT count(*) FROM t2 WHERE t2.t1_id = t1.id) > 1",
    ])
    return f"SELECT id FROM t1 WHERE {form} ORDER BY id", 'ordered'


def sh_case_agg():
    return (f"SELECT {key()} AS k, sum(CASE WHEN {pred()} THEN {R.choice(['a', 'c', '1'])} END), "
            f"count(CASE WHEN {pred()} THEN 1 END) FROM t1 GROUP BY 1", 'sorted')


SHAPES = {
    'fn': (sh_fn, 30), 'wherefn': (sh_where_fn, 15), 'group3': (sh_group, 15), 'agg3': (sh_agg, 8),
    'distincton': (sh_distinct_on, 6), 'nulls': (sh_nulls, 8), 'outeragg': (sh_outer_agg, 8),
    'notin': (sh_not_in, 8), 'caseagg': (sh_case_agg, 5),
}
names = list(SHAPES)
weights = [SHAPES[n][1] for n in names]
with open(os.path.join(out, 'queries.sql'), 'w') as fh:
    seen, n = set(), 0
    while n < nq:
        name = R.choices(names, weights)[0]
        sql, mode = SHAPES[name][0]()
        if sql in seen:
            continue
        seen.add(sql)
        n += 1
        fh.write(f"\\echo ==Q{n} {name} {mode}\n{sql};\n")
