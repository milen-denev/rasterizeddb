#!/usr/bin/env python3
"""Differential generator, round 5: window functions with frames, date and
time functions, jsonb operators and functions, arrays. Over gen.py's data
(t1, t2), written by running gen.py with 0 queries.
Every ordering that could tie ends in id, so an answer is one answer.
usage: gen5.py SEED NQUERIES OUTDIR
"""
import os
import random
import subprocess
import sys

seed, nq, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
here = os.path.dirname(os.path.abspath(__file__))
subprocess.run([sys.executable, '-I', os.path.join(here, 'gen.py'), str(seed), '0', out], check=True)
R = random.Random(seed * 13 + 1)

PART = ['', 'PARTITION BY f', 'PARTITION BY a % 3', 'PARTITION BY dt IS NULL', 'PARTITION BY s']
NUMC = ['a', 'sm', 'c', 'd', 'b']


def wspec(order_needed=True, frame_ok=True):
    part = R.choice(PART)
    key = R.choice(['a', 'c', 'dt', 'ts', 's', 'sm'])
    dirn = R.choice(['', ' DESC', ' NULLS FIRST', ' DESC NULLS LAST'])
    order = f"ORDER BY {key}{dirn}, id" if order_needed or R.random() < 0.7 else ''
    frame = ''
    if frame_ok and order and R.random() < 0.6:
        frame = ' ' + R.choice([
            'ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING', 'ROWS UNBOUNDED PRECEDING',
            'ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING', 'ROWS BETWEEN 2 PRECEDING AND CURRENT ROW',
            'RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW', 'RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING',
            'GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING', 'ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING',
            'ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW',
            'ROWS BETWEEN 3 FOLLOWING AND 5 FOLLOWING'])
    return ' '.join(x for x in [part, order] if x) + frame


def wrange():
    # RANGE with an offset needs one numeric or date key.
    part = R.choice(PART)
    key, off = R.choice([('a', '2'), ('c', '10.5'), ('sm', '50'), ('dt', "interval '30 days'"), ('ts', "interval '12 hours'")])
    dirn = R.choice(['', ' DESC'])
    return f"{part} ORDER BY {key}{dirn} RANGE BETWEEN {off} PRECEDING AND {off} FOLLOWING".strip()


def wfun():
    k = R.randint(0, 16)
    n = R.choice(NUMC)
    if k == 0:
        return f"row_number() OVER ({wspec(frame_ok=False)})"
    if k == 1:
        return f"rank() OVER ({R.choice(PART)} ORDER BY {R.choice(['a', 'f', 's', 'dt'])})"
    if k == 2:
        return f"dense_rank() OVER ({R.choice(PART)} ORDER BY {R.choice(['a', 'f', 's', 'dt'])} DESC)"
    if k == 3:
        return f"round(percent_rank() OVER (ORDER BY {R.choice(['a', 'c', 'sm'])})::numeric, 6)"
    if k == 4:
        return f"round(cume_dist() OVER ({R.choice(PART)} ORDER BY {R.choice(['a', 'c'])})::numeric, 6)"
    if k == 5:
        return f"ntile({R.choice([2, 3, 7])}) OVER ({wspec(frame_ok=False)})"
    if k == 6:
        return f"lag({n}, {R.choice([1, 2])}{R.choice(['', ', 0'])}) OVER ({wspec(frame_ok=False)})"
    if k == 7:
        return f"lead({R.choice(['s', 'dt', n])}) OVER ({wspec(frame_ok=False)})"
    if k == 8:
        return f"first_value({R.choice(['s', n, 'dt'])}) OVER ({wspec()})"
    if k == 9:
        return f"last_value({R.choice(['s', n])}) OVER ({wspec()})"
    if k == 10:
        return f"nth_value({R.choice(['s', n])}, 2) OVER ({wspec()})"
    if k == 11:
        return f"sum({R.choice(['a', 'sm', 'c', 'b'])}) OVER ({wspec(order_needed=False)})"
    if k == 12:
        return f"round(avg({R.choice(['a', 'c', 'sm'])}) OVER ({wspec(order_needed=False)}), 4)"
    if k == 13:
        return f"count({R.choice(['*', 'a', 's'])}) OVER ({R.choice([wspec(order_needed=False), wrange()])})"
    if k == 14:
        return f"{R.choice(['min', 'max'])}({R.choice(['a', 's', 'dt', 'c'])}) OVER ({R.choice([wspec(), wrange()])})"
    if k == 15:
        return f"sum(a) FILTER (WHERE f) OVER ({wspec(order_needed=False)})"
    return f"string_agg(s, ',') OVER ({wspec()})"


def sh_window():
    items = ', '.join(wfun() for _ in range(R.randint(1, 3)))
    where = R.choice(['', ' WHERE a IS NOT NULL', ' WHERE id <= 30', ' WHERE f'])
    return f"SELECT id, {items} FROM t1{where} ORDER BY id", 'ordered'


def sh_window_outer():
    w = wfun()
    return f"SELECT * FROM (SELECT id, {w} AS w FROM t1) x WHERE w IS NOT NULL ORDER BY w, id LIMIT 15", 'ordered'


FIELDS = ['year', 'month', 'day', 'dow', 'doy', 'isodow', 'week', 'quarter', 'epoch', 'hour', 'minute', 'isoyear', 'century', 'decade', 'julian']


def f_time():
    k = R.randint(0, 22)
    unit = R.choice(['year', 'quarter', 'month', 'week', 'day', 'hour', 'minute'])
    if k == 0:
        return f"date_trunc('{unit}', ts)"
    if k == 1:
        return f"extract({R.choice(FIELDS)} FROM ts)"
    if k == 2:
        return f"extract({R.choice([f for f in FIELDS if f not in ('hour', 'minute')])} FROM dt)"
    if k == 3:
        return f"dt - DATE '{R.choice(['2024-01-01', '2000-02-29', '2025-12-31'])}'"
    if k == 4:
        return f"dt + {R.choice(['1', '-1', '30', '365'])}"
    if k == 5:
        return f"dt + interval '{R.choice(['1 month', '-1 month', '1 year 2 days', '36 hours', '1 mon -1 day'])}'"
    if k == 6:
        return f"ts - interval '{R.choice(['1 month', '90 minutes', '1 day 25:00:00', '-2 years'])}'"
    if k == 7:
        return f"age(ts, TIMESTAMP '{R.choice(['2024-01-31 00:00:00', '2000-01-01 12:00:00'])}')"
    if k == 8:
        return f"age(dt, DATE '2024-02-29')"
    if k == 9:
        return f"to_char(ts, '{R.choice(['YYYY-MM-DD', 'DD Mon YYYY', 'HH24:MI:SS', 'YYYY-\"Q\"Q', 'Day', 'IYYY-IW', 'FMMonth FMDD', 'J', 'DDD', 'HH12 AM'])}')"
    if k == 10:
        return f"to_char(dt, '{R.choice(['YYYY/MM/DD', 'Mon', 'D', 'WW', 'YY'])}')"
    if k == 11:
        return f"date_part('{R.choice(FIELDS)}', ts)"
    if k == 12:
        return f"ts::date"
    if k == 13:
        return f"dt::timestamp + time '{R.choice(['12:30', '23:59:59.5', '00:00'])}'"
    if k == 14:
        return f"justify_interval(ts - TIMESTAMP '2024-06-15 12:00:00')"
    if k == 15:
        return f"justify_days(interval '{R.choice(['35 days', '-35 days', '400 days 3 hours'])}') + (dt - DATE '2024-01-01') * interval '1 day'"
    if k == 16:
        return f"make_date(2024, {R.randint(1, 12)}, {R.randint(1, 28)}) - dt"
    if k == 17:
        return f"(ts - TIMESTAMP '2024-01-01')::text"
    if k == 18:
        return f"extract(epoch FROM ts - TIMESTAMP '2024-01-01 00:00:00')"
    if k == 19:
        return f"date_trunc('{unit}', dt)"
    if k == 20:
        return f"ts > dt::timestamp + interval '{R.randint(1, 23)} hours'"
    if k == 21:
        return f"make_interval(days => coalesce(a, 0), hours => coalesce(sm, 0) % 24)"
    return f"to_char(ts - interval '{R.randint(1, 900)} minutes', 'YYYY-MM-DD HH24:MI')"


def sh_time():
    items = ', '.join(f_time() for _ in range(R.randint(1, 3)))
    return f"SELECT id, {items} FROM t1 WHERE ts IS NOT NULL OR dt IS NOT NULL ORDER BY id", 'ordered'


def sh_time_where():
    p = R.choice([
        f"date_trunc('month', ts) = TIMESTAMP '2024-0{R.randint(1, 9)}-01'",
        f"extract(dow FROM dt) IN (0, 6)", f"dt BETWEEN DATE '2024-03-01' AND DATE '2024-08-31'",
        f"ts::date = dt", f"age(dt, DATE '2023-01-01') > interval '{R.randint(1, 30)} months'",
        f"ts - interval '1 day' < TIMESTAMP '2024-06-01'", f"to_char(ts, 'MM') = '0{R.randint(1, 9)}'",
        f"dt + interval '1 month' > DATE '2024-12-01'", f"extract(year FROM ts) = {R.choice([2024, 2025, 2000])}",
    ])
    return f"SELECT id, dt, ts FROM t1 WHERE {p} ORDER BY id", 'ordered'


def sh_time_group():
    k = R.choice(["date_trunc('month', ts)", "extract(year FROM dt)", "to_char(dt, 'YYYY-Q')", "extract(dow FROM ts)",
                  "date_trunc('week', dt)"])
    return f"SELECT {k} AS k, count(*), min(id), max(ts) FROM t1 GROUP BY 1 ORDER BY 1 NULLS FIRST", 'ordered'


def f_json():
    k = R.randint(0, 21)
    key = R.choice(['k', 't', 'a', 'n', 'b', 'zz'])
    if k == 0:
        return f"j->'{key}'"
    if k == 1:
        return f"j->>'{key}'"
    if k == 2:
        return f"j#>'{{n,m}}'"
    if k == 3:
        return f"j#>>'{{a,{R.randint(0, 3)}}}'"
    if k == 4:
        return f"j @> '{R.choice(['{\"k\": 2}', '{\"k\": null}', '{}', '{\"a\": [2]}', '[1]'])}'"
    if k == 5:
        return f"j ? '{key}'"
    if k == 6:
        return "jsonb_typeof(j)"
    if k == 7:
        return f"j - '{key}'"
    if k == 8:
        return f"j || '{R.choice(['{\"z\": 1}', '[9]', '{\"k\": \"over\"}'])}'"
    if k == 9:
        return f"(j->>'k')::numeric * 2"
    if k == 10:
        return f"jsonb_build_object('id', id, 'k', j->'k')"
    if k == 11:
        return f"j->'a'->{R.randint(-2, 3)}"
    if k == 12:
        return f"coalesce(j->>'t', '~') || '|'"
    if k == 13:
        return f"j ?| array['k', 'n']"
    if k == 14:
        return f"j ?& array['k', 'a']"
    if k == 15:
        return f"jsonb_strip_nulls(j)"
    if k == 16:
        return f"(j->'k') = '2'::jsonb"
    if k == 17:
        return f"j::text"
    if k == 18:
        return f"to_jsonb({R.choice(['a', 's', 'c', 'dt', 'f'])})"
    if k == 19:
        return f"jsonb_set(coalesce(j, '{{}}'), '{{{key}}}', '\"v\"')"
    if k == 20:
        return f"j @? '$.a[*] ? (@ > 1)'"
    return f"jsonb_path_query_first(j, '$.k')"


def sh_json():
    items = ', '.join(f_json() for _ in range(R.randint(1, 3)))
    return f"SELECT id, {items} FROM t1 WHERE j IS NOT NULL ORDER BY id", 'ordered'


def sh_json_where():
    p = R.choice([
        "j->>'k' = '2'", "(j->>'k')::int > 0", "j ? 'a'", "j @> '{\"k\": 2}'", "jsonb_typeof(j) = 'array'",
        "j->'n'->>'m' IS NOT NULL", "j->>'t' = ''", "j = '{}'", "j->'k' IS NULL", "j->>'k' IS NULL",
        "j->'a' @> '2'", "j ?| array['t', 'b']",
    ])
    return f"SELECT id, j FROM t1 WHERE {p} ORDER BY id", 'ordered'


def sh_json_agg():
    return (R.choice([
        "SELECT jsonb_agg(j ORDER BY id) FROM t1 WHERE id <= 12",
        "SELECT f, jsonb_object_agg(id, j->'k' ORDER BY id) FROM t1 WHERE id <= 20 GROUP BY f ORDER BY f NULLS FIRST",
        "SELECT j->>'t' AS t, count(*) FROM t1 GROUP BY 1 ORDER BY 1 NULLS FIRST",
        "SELECT id, e FROM t1, jsonb_array_elements(j) e WHERE jsonb_typeof(j) = 'array' ORDER BY id, e::text",
        "SELECT id, k FROM t1, jsonb_object_keys(j) k WHERE jsonb_typeof(j) = 'object' ORDER BY id, k",
        "SELECT id, key, value FROM t1, jsonb_each(j) WHERE jsonb_typeof(j) = 'object' ORDER BY id, key",
        "SELECT sum((j->>'k')::numeric) FROM t1 WHERE jsonb_typeof(j->'k') = 'number'",
    ]), 'ordered')


def f_array():
    k = R.randint(0, 14)
    if k == 0:
        return "ARRAY[a, sm]"
    if k == 1:
        return "array_length(ARRAY[a, sm, 3], 1)"
    if k == 2:
        return f"a = ANY(ARRAY[{R.randint(-5, 5)}, {R.randint(-5, 5)}, NULL])"
    if k == 3:
        return f"a <> ALL(ARRAY[1, 2, 3])"
    if k == 4:
        return "array_position(ARRAY['a', 'b', 'abc', NULL], s)"
    if k == 5:
        return "cardinality(string_to_array(s, 'b'))"
    if k == 6:
        return "array_to_string(ARRAY[s, v], '-', '*')"
    if k == 7:
        return "string_to_array(coalesce(s, ''), '')"
    if k == 8:
        return "(ARRAY[a, sm, id])[2]"
    if k == 9:
        return "ARRAY[s] || ARRAY[v]"
    if k == 10:
        return "array_append(ARRAY[a], sm)"
    if k == 11:
        return "array_remove(ARRAY[a, 1, a], 1)"
    if k == 12:
        return "ARRAY[1, 2] @> ARRAY[a]"
    if k == 13:
        return "ARRAY[a, 2] && ARRAY[2, 9]"
    return "array_cat(ARRAY[id], ARRAY[a, NULL])"


def sh_array():
    items = ', '.join(f_array() for _ in range(R.randint(1, 3)))
    return f"SELECT id, {items} FROM t1 ORDER BY id", 'ordered'


def sh_array_agg():
    return (R.choice([
        "SELECT f, array_agg(a ORDER BY a NULLS FIRST, id) FROM t1 GROUP BY f ORDER BY f NULLS FIRST",
        "SELECT id, x FROM t1, unnest(ARRAY[a, sm]) x WHERE id <= 15 ORDER BY id, x NULLS LAST",
        "SELECT unnest(ARRAY[1, 2, 3]) AS x, id FROM t1 WHERE id <= 3 ORDER BY id, x",
        "SELECT id, u.x, u.n FROM t1, unnest(ARRAY[s, v]) WITH ORDINALITY u(x, n) WHERE id <= 10 ORDER BY id, n",
        "SELECT array_agg(DISTINCT f) FROM t1",
        "SELECT a % 4 AS k, array_agg(s ORDER BY id) FILTER (WHERE s <> '') FROM t1 GROUP BY 1 ORDER BY 1 NULLS FIRST",
    ]), 'ordered')


SHAPES = {
    'win': (sh_window, 30), 'winout': (sh_window_outer, 6), 'time': (sh_time, 18), 'timew': (sh_time_where, 8),
    'timeg': (sh_time_group, 4), 'json': (sh_json, 14), 'jsonw': (sh_json_where, 6), 'jsonagg': (sh_json_agg, 3),
    'arr': (sh_array, 8), 'arragg': (sh_array_agg, 3),
}
names = list(SHAPES)
weights = [SHAPES[n][1] for n in names]
with open(os.path.join(out, 'queries.sql'), 'w') as fh:
    seen, n, tries = set(), 0, 0
    while n < nq and tries < nq * 50:
        tries += 1
        name = R.choices(names, weights)[0]
        sql, mode = SHAPES[name][0]()
        if sql in seen:
            continue
        seen.add(sql)
        n += 1
        fh.write(f"\\echo ==Q{n} {name} {mode}\n{sql};\n")
