-- 1
SET client_min_messages = error
-- 2
SET TIME ZONE 'UTC'
-- 3
CREATE TABLE s (id int PRIMARY KEY, w timestamptz, p timestamp, d date)
-- 4
INSERT INTO s VALUES (1, '2026-07-01 10:00:00+00', '2026-07-01 10:00:00', '2026-07-01'), (2, '2026-06-30 22:30:00+00', '2026-06-30 22:30:00', '2026-06-30'), (3, '2026-03-29 03:30:00+00', '2026-03-29 03:30:00', '2026-03-29'), (4, '2026-10-25 00:30:00+00', '2026-10-25 03:30:00', '2026-10-25'), (5, '2026-10-25 01:30:00+00', '2026-10-25 04:00:00', '2026-10-24'), (6, '2026-03-29 00:59:59.123456+00', '2026-03-29 02:59:59.123456', '2026-03-28'), (7, '2026-03-08 05:45:00+00', '2026-03-08 02:30:00', '2026-03-08'), (8, '2026-11-01 04:00:00+00', '2026-11-01 01:30:00', '2026-11-01'), (9, '2026-11-01 05:00:00+00', '2026-11-01 02:00:00', '2026-10-31'), (10, NULL, NULL, NULL)
-- 5
CREATE TABLE c (id int, w timestamptz, p timestamp, d date) USING columnar
-- 6
INSERT INTO c VALUES (1, '2026-07-01 10:00:00+00', '2026-07-01 10:00:00', '2026-07-01'), (2, '2026-06-30 22:30:00+00', '2026-06-30 22:30:00', '2026-06-30'), (3, '2026-03-29 03:30:00+00', '2026-03-29 03:30:00', '2026-03-29'), (4, '2026-10-25 00:30:00+00', '2026-10-25 03:30:00', '2026-10-25'), (5, '2026-10-25 01:30:00+00', '2026-10-25 04:00:00', '2026-10-24'), (6, '2026-03-29 00:59:59.123456+00', '2026-03-29 02:59:59.123456', '2026-03-28'), (7, '2026-03-08 05:45:00+00', '2026-03-08 02:30:00', '2026-03-08'), (8, '2026-11-01 04:00:00+00', '2026-11-01 01:30:00', '2026-11-01'), (9, '2026-11-01 05:00:00+00', '2026-11-01 02:00:00', '2026-10-31'), (10, NULL, NULL, NULL)
-- 7
SET TIME ZONE :'zone'
-- 8
CREATE TABLE a1 (id int PRIMARY KEY, w timestamptz, p timestamp, d date, t time, x text)
-- 9
INSERT INTO a1 VALUES (1, '2026-03-29 03:30:00', '2026-03-29 03:30:00', '2026-03-29') RETURNING 'A1', id, w, p, d, t, x
-- 10
INSERT INTO a1 VALUES (2, '2026-10-25 03:30:00', '2026-10-25 03:30:00+00', '2026-10-25 23:30:00') RETURNING 'A2', id, w, p, d, t, x
-- 11
INSERT INTO a1 VALUES (3, '2026-03-08 02:30:00', '2026-03-08 02:30:00+09', '2026-03-08') RETURNING 'A3', id, w, p, d, t, x
-- 12
INSERT INTO a1 VALUES (4, '2026-11-01 01:30:00', NULL, NULL) RETURNING 'A4', id, w, p, d, t, x
-- 13
INSERT INTO a1 VALUES (5, timestamp '2026-07-01 10:00', timestamptz '2026-07-01 10:00+00', timestamptz '2026-06-30 22:30+00') RETURNING 'A5', id, w, p, d, t, x
-- 14
INSERT INTO a1 VALUES (6, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz, '2026-06-30 22:30+00'::timestamptz) RETURNING 'A6', id, w, p, d, t, x
-- 15
INSERT INTO a1 VALUES (7, date '2026-07-01', date '2026-07-01', date '2026-07-01') RETURNING 'A7', id, w, p, d, t, x
-- 16
INSERT INTO a1 VALUES (8, '2026-07-01 10:00:00-04', '2026-07-01 10:00:00-04', '2026-07-01') RETURNING 'A8', id, w, p, d, t, x
-- 17
INSERT INTO a1 VALUES (9, '2026-07-01T10:00:00Z', '2026-07-01T10:00:00Z', '2026-07-01') RETURNING 'A9', id, w, p, d, t, x
-- 18
INSERT INTO a1 VALUES (12, to_timestamp(1782900000), to_timestamp(1782900000), to_timestamp(1782858600)) RETURNING 'A12', id, w, p, d, t, x
-- 19
INSERT INTO a1 VALUES (13, make_timestamptz(2026,7,1,10,0,0), make_timestamptz(2026,7,1,10,0,0), NULL) RETURNING 'A13', id, w, p, d, t, x
-- 20
INSERT INTO a1 VALUES (14, '2026-07-01 10:00+00'::timestamptz + interval '1 day', '2026-07-01 10:00+00'::timestamptz + interval '1 day', '2026-07-01 23:00+00'::timestamptz + interval '1 hour') RETURNING 'A14', id, w, p, d, t, x
-- 21
INSERT INTO a1 VALUES (15, '2026-07-01 10:00'::timestamp + interval '1 day', '2026-07-01 10:00'::timestamp + interval '1 day', NULL) RETURNING 'A15', id, w, p, d, t, x
-- 22
INSERT INTO a1 VALUES (16, '2026-07-01 10:00'::timestamptz AT TIME ZONE 'UTC', '2026-07-01 10:00'::timestamp AT TIME ZONE 'UTC', NULL) RETURNING 'A16', id, w, p, d, t, x
-- 23
INSERT INTO a1 (id, w, p) VALUES (17, date_trunc('day', '2026-06-30 22:30+00'::timestamptz), date_trunc('day', '2026-06-30 22:30+00'::timestamptz)) RETURNING 'A17', id, w, p, d, t, x
-- 24
INSERT INTO a1 (id, w, p) VALUES (18, '2026-07-01 10:00', '2026-07-01 10:00'), (19, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz), (20, '2026-07-01 10:00+00'::timestamptz, '2026-07-01 10:00'::timestamp) RETURNING 'A18', id, w, p, d, t, x
-- 25
INSERT INTO a1 (id, t) VALUES (21, '2026-07-01 10:00+00'::timestamptz) RETURNING 'A21', id, w, p, d, t, x
-- 26
INSERT INTO a1 (id, x) VALUES (22, '2026-07-01 10:00+00'::timestamptz::text) RETURNING 'A22', id, w, p, d, t, x
-- 27
INSERT INTO a1 (id, w, p) VALUES (23, coalesce(NULL, '2026-07-01 10:00'::timestamp), coalesce(NULL, '2026-07-01 10:00+00'::timestamptz)) RETURNING 'A23', id, w, p, d, t, x
-- 28
INSERT INTO a1 (id, w, p) VALUES (24, (SELECT p FROM s WHERE id = 1), (SELECT w FROM s WHERE id = 1)) RETURNING 'A24', id, w, p, d, t, x
-- 29
INSERT INTO a1 (id, w, p, d) SELECT 25, * FROM (VALUES ('2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz, '2026-06-30 22:30+00'::timestamptz)) v RETURNING 'A25', id, w, p, d, t, x
-- 30
INSERT INTO a1 (id, w, p) VALUES (26, now(), now()) RETURNING 'A26', w = now(), p = now()::timestamp, p = now(), w = p
-- 31
INSERT INTO a1 (id, w, p, d) VALUES (27, localtimestamp, current_timestamp, now()) RETURNING 'A27', w = now(), p = localtimestamp, d = current_date
-- 32
INSERT INTO a1 (id, w, p, d) VALUES (28, current_date, current_date, current_date) RETURNING 'A28', w = current_date, p = current_date, w::date = d
-- 33
SELECT 'A30', id, w, p, d, t, x FROM a1 WHERE id < 26 ORDER BY id
-- 34
SET TIME ZONE 'UTC'
-- 35
SELECT 'A31', id, w, p, d FROM a1 WHERE id < 26 ORDER BY id
-- 36
SET TIME ZONE :'zone'
-- 37
INSERT INTO a1 (id, w, p) VALUES (40, '2026-07-01 10:00', '2026-07-01 10:00') RETURNING 'A32', w::text, p::text, w::date, p::timestamptz, w - p, w = p, extract(hour from w), to_char(w, 'HH24:MI TZH'), date_trunc('day', w), w + interval '1 day', json_build_object('p', p)
-- 38
INSERT INTO a1 (id, w) VALUES (41, '2026-07-01 10:00+00') RETURNING 'A33', (w::timestamp)::text, extract(day from w), date_part('hour', w), date_trunc('month', w), w AT TIME ZONE 'UTC' = '2026-07-01 10:00'
-- 39
CREATE TABLE b1 (id int, w timestamptz, p timestamp, d date)
-- 40
CREATE TABLE b2 (id int, w timestamptz, p timestamp, d date) USING columnar
-- 41
CREATE TABLE b3 (id int, w timestamptz, p timestamp, d date) PARTITION BY RANGE (id)
-- 42
CREATE TABLE b3a PARTITION OF b3 FOR VALUES FROM (0) TO (5)
-- 43
CREATE TABLE b3b PARTITION OF b3 FOR VALUES FROM (5) TO (100)
-- 44
INSERT INTO b1 SELECT * FROM s
-- 45
SELECT 'B1', * FROM b1 ORDER BY id
-- 46
TRUNCATE b1
-- 47
INSERT INTO b1 SELECT id, p, w, w FROM s
-- 48
SELECT 'B2', * FROM b1 ORDER BY id
-- 49
TRUNCATE b1
-- 50
INSERT INTO b1 SELECT id, d, d, p FROM s
-- 51
SELECT 'B3', * FROM b1 ORDER BY id
-- 52
TRUNCATE b1
-- 53
INSERT INTO b1 SELECT id, p + interval '1 hour', w + interval '1 day', w + interval '1 hour' FROM s
-- 54
SELECT 'B4', * FROM b1 ORDER BY id
-- 55
TRUNCATE b1
-- 56
INSERT INTO b1 SELECT id, max(p), max(w), max(w) FROM s GROUP BY id
-- 57
SELECT 'B5', * FROM b1 ORDER BY id
-- 58
TRUNCATE b1
-- 59
INSERT INTO b1 (id, w, p, d) SELECT s.id, t.p, t.w, t.w FROM s JOIN s t ON s.id = t.id
-- 60
SELECT 'B6', * FROM b1 ORDER BY id
-- 61
TRUNCATE b1
-- 62
INSERT INTO b1 SELECT id, p, w, w FROM s ORDER BY id LIMIT 3
-- 63
SELECT 'B7', * FROM b1 ORDER BY id
-- 64
TRUNCATE b1
-- 65
INSERT INTO b1 SELECT DISTINCT id, p, w, w FROM s
-- 66
SELECT 'B8', * FROM b1 ORDER BY id
-- 67
TRUNCATE b1
-- 68
INSERT INTO b1 WITH q AS (SELECT id, p AS a, w AS b FROM s) SELECT id, a, b, b FROM q
-- 69
SELECT 'B9', * FROM b1 ORDER BY id
-- 70
TRUNCATE b1
-- 71
INSERT INTO b1 SELECT id, a, b, b FROM (SELECT id, p AS a, w AS b FROM s) q
-- 72
SELECT 'B10', * FROM b1 ORDER BY id
-- 73
TRUNCATE b1
-- 74
INSERT INTO b1 SELECT id, p, w, w FROM s WHERE id < 3 UNION ALL SELECT id, p, w, w FROM s WHERE id BETWEEN 3 AND 4
-- 75
SELECT 'B11', * FROM b1 ORDER BY id
-- 76
TRUNCATE b1
-- 77
INSERT INTO b1 SELECT id, CASE WHEN id > 1 THEN p END, CASE WHEN id > 1 THEN w ELSE p END, NULL FROM s
-- 78
SELECT 'B12', * FROM b1 ORDER BY id
-- 79
TRUNCATE b1
-- 80
INSERT INTO b1 SELECT id, p, w, w FROM s RETURNING 'B13', id, w, p, d
-- 81
TRUNCATE b1
-- 82
INSERT INTO b1 SELECT id, w::text::timestamptz, p::text::timestamp, w::text::date FROM s WHERE id <> 5
-- 83
SELECT 'B14', * FROM b1 ORDER BY id
-- 84
TRUNCATE b1
-- 85
INSERT INTO b1 SELECT id, p, w, w FROM c WHERE id > 0
-- 86
SELECT 'B15', * FROM b1 ORDER BY id
-- 87
TRUNCATE b1
-- 88
INSERT INTO b1 SELECT id, max(p), max(w), max(w) FROM c GROUP BY id
-- 89
SELECT 'B16', * FROM b1 ORDER BY id
-- 90
TRUNCATE b1
-- 91
INSERT INTO b1 SELECT id, lag(p, 0) OVER (ORDER BY id), lag(w, 0) OVER (ORDER BY id), first_value(w) OVER (PARTITION BY id) FROM s
-- 92
SELECT 'B17', * FROM b1 ORDER BY id
-- 93
TRUNCATE b1
-- 94
INSERT INTO b1 SELECT 1, g, g, g FROM generate_series('2026-03-28 22:00+00'::timestamptz, '2026-03-29 03:00+00'::timestamptz, interval '1 hour') g
-- 95
SELECT 'B18', * FROM b1 ORDER BY w
-- 96
TRUNCATE b1
-- 97
INSERT INTO b1 SELECT 1, g, g, g FROM generate_series('2026-03-29 01:00'::timestamp, '2026-03-29 05:00'::timestamp, interval '1 hour') g
-- 98
SELECT 'B19', * FROM b1 ORDER BY p
-- 99
TRUNCATE b1
-- 100
INSERT INTO b2 SELECT * FROM s
-- 101
SELECT 'B20', * FROM b2 ORDER BY id
-- 102
TRUNCATE b2
-- 103
INSERT INTO b2 SELECT id, p, w, w FROM s
-- 104
SELECT 'B21', * FROM b2 ORDER BY id
-- 105
TRUNCATE b2
-- 106
INSERT INTO b2 SELECT id, d, d, p FROM s
-- 107
SELECT 'B22', * FROM b2 ORDER BY id
-- 108
TRUNCATE b2
-- 109
INSERT INTO b2 SELECT id, p, w, w FROM c
-- 110
SELECT 'B23', * FROM b2 ORDER BY id
-- 111
TRUNCATE b2
-- 112
INSERT INTO b2 SELECT * FROM c
-- 113
SELECT 'B24', * FROM b2 ORDER BY id
-- 114
TRUNCATE b2
-- 115
INSERT INTO b2 VALUES (1, '2026-07-01 10:00', '2026-07-01 10:00+00', '2026-07-01'), (2, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz, '2026-06-30 22:30+00'::timestamptz), (3, '2026-03-29 03:30', '2026-03-29 03:30', NULL) RETURNING 'B25', id, w, p, d
-- 116
SELECT 'B26', * FROM b2 ORDER BY id
-- 117
INSERT INTO b3 SELECT id, p, w, w FROM s
-- 118
SELECT 'B27', * FROM b3 ORDER BY id
-- 119
TRUNCATE b3
-- 120
INSERT INTO b3 SELECT id, p, w, w FROM c
-- 121
SELECT 'B28', * FROM b3 ORDER BY id
-- 122
INSERT INTO b3 VALUES (50, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz, '2026-06-30 22:30+00'::timestamptz) RETURNING 'B29', id, w, p, d
-- 123
CREATE TABLE c1 (id int, w timestamptz DEFAULT '2026-07-01 10:00', p timestamp DEFAULT '2026-07-01 10:00', d date DEFAULT '2026-07-01', w2 timestamptz DEFAULT now(), p2 timestamp DEFAULT now(), d2 date DEFAULT now(), t2 time DEFAULT now(), p3 timestamp DEFAULT localtimestamp, w3 timestamptz DEFAULT '2026-07-01 10:00+00', w4 timestamptz DEFAULT '2026-07-01 10:00'::timestamp, p4 timestamp DEFAULT '2026-07-01 10:00+00'::timestamptz, w5 timestamptz DEFAULT date '2026-07-01', p5 timestamp DEFAULT (now() AT TIME ZONE 'UTC'), w6 timestamptz DEFAULT date_trunc('day', now()), w7 timestamptz DEFAULT now() + interval '1 day', p7 timestamp DEFAULT current_date)
-- 124
INSERT INTO c1 (id) VALUES (1)
-- 125
SELECT 'C1', w, p, d, w3, w4, p4, w5 FROM c1
-- 126
BEGIN
-- 127
INSERT INTO c1 (id) VALUES (2) RETURNING 'C2', w2 = now(), p2 = now()::timestamp, p2 = localtimestamp, d2 = current_date, t2 = localtime, p3 = localtimestamp, p5 = now() AT TIME ZONE 'UTC', w6 = date_trunc('day', now()), w7 = now() + interval '1 day', p7 = current_date
-- 128
SELECT 'C3', w2 = now(), p2 = now()::timestamp, p2 = localtimestamp, d2 = current_date, t2 = localtime, p3 = localtimestamp, p5 = now() AT TIME ZONE 'UTC', w6 = date_trunc('day', now()), w7 = now() + interval '1 day', p7 = current_date FROM c1 WHERE id = 2
-- 129
COMMIT
-- 130
SET TIME ZONE 'Asia/Tokyo'
-- 131
INSERT INTO c1 (id) VALUES (3)
-- 132
SELECT 'C4', w, p, d, w3, w4, p4, w5 FROM c1 WHERE id = 3
-- 133
SET TIME ZONE :'zone'
-- 134
SELECT 'C5', w, p, d, w3, w4, p4, w5 FROM c1 WHERE id = 3
-- 135
INSERT INTO c1 DEFAULT VALUES RETURNING 'C6', w, p, d, w3, w4, p4, w5
-- 136
INSERT INTO c1 (id, w, p) VALUES (4, DEFAULT, DEFAULT) RETURNING 'C7', w, p
-- 137
ALTER TABLE b3 ADD COLUMN w9 timestamptz DEFAULT '2026-07-01 10:00', ADD COLUMN p9 timestamp DEFAULT '2026-07-01 10:00'
-- 138
SELECT 'C9', id, w9, p9 FROM b3 WHERE id < 3 ORDER BY id
-- 139
CREATE TABLE c2 (id int)
-- 140
INSERT INTO c2 VALUES (1)
-- 141
ALTER TABLE c2 ADD COLUMN w timestamptz DEFAULT '2026-07-01 10:00'
-- 142
ALTER TABLE c2 ADD COLUMN p timestamp DEFAULT '2026-07-01 10:00+00'::timestamptz
-- 143
ALTER TABLE c2 ADD COLUMN w2 timestamptz DEFAULT '2026-07-01 10:00'::timestamp
-- 144
SELECT 'C10', * FROM c2
-- 145
ALTER TABLE c2 ALTER COLUMN w SET DEFAULT '2026-01-01 10:00'
-- 146
INSERT INTO c2 (id) VALUES (2)
-- 147
SELECT 'C11', * FROM c2 ORDER BY id
-- 148
CREATE TABLE c3 (id int, w timestamptz DEFAULT '2026-07-01 10:00', p timestamp DEFAULT '2026-07-01 10:00', p2 timestamp DEFAULT '2026-07-01 10:00+00'::timestamptz) USING columnar
-- 149
INSERT INTO c3 (id) VALUES (1)
-- 150
SELECT 'C12', * FROM c3
-- 151
CREATE TABLE d1 (id int PRIMARY KEY, w timestamptz, p timestamp, d date)
-- 152
INSERT INTO d1 SELECT * FROM s
-- 153
INSERT INTO d1 VALUES (1, '2026-07-02 10:00', '2026-07-02 10:00', '2026-07-02') ON CONFLICT (id) DO UPDATE SET w = excluded.w, p = excluded.p, d = excluded.d RETURNING 'D1', id, w, p, d
-- 154
INSERT INTO d1 VALUES (2, '2026-07-02 10:00', '2026-07-02 10:00', '2026-07-02') ON CONFLICT (id) DO UPDATE SET w = excluded.p, p = excluded.w, d = excluded.w RETURNING 'D2', id, w, p, d
-- 155
INSERT INTO d1 VALUES (3, '2026-07-02 10:00', '2026-07-02 10:00', '2026-07-02') ON CONFLICT (id) DO UPDATE SET w = d1.p, p = d1.w, d = d1.w RETURNING 'D3', id, w, p, d
-- 156
INSERT INTO d1 VALUES (4, '2026-07-02 10:00', '2026-07-02 10:00', '2026-07-02') ON CONFLICT (id) DO UPDATE SET w = greatest(d1.w, excluded.p), p = excluded.w + interval '1 day' WHERE d1.w < excluded.p RETURNING 'D4', id, w, p, d
-- 157
INSERT INTO d1 VALUES (1, '2026-07-02 10:00', '2026-07-02 10:00', '2026-07-02') ON CONFLICT (id) DO UPDATE SET d = '2026-01-01' WHERE d1.w = excluded.p RETURNING 'D5', id, w, p, d
-- 158
INSERT INTO d1 VALUES (5, '2026-07-02 10:00', '2026-07-02 10:00', '2026-07-02') ON CONFLICT (id) DO UPDATE SET w = '2026-07-03 10:00', p = '2026-07-03 10:00' RETURNING 'D6', id, w, p, d
-- 159
INSERT INTO d1 SELECT id, p, w, w FROM s WHERE id IN (6, 7) ON CONFLICT (id) DO UPDATE SET w = excluded.w, p = excluded.p, d = excluded.d RETURNING 'D7', id, w, p, d
-- 160
INSERT INTO d1 SELECT id, p, w, w FROM s WHERE id IN (8, 9) ON CONFLICT (id) DO UPDATE SET w = excluded.p, p = excluded.w, d = excluded.w
-- 161
SELECT 'D8', * FROM d1 ORDER BY id
-- 162
CREATE TABLE d2 (w timestamptz PRIMARY KEY, n int)
-- 163
INSERT INTO d2 VALUES ('2026-07-01 10:00+00', 1)
-- 164
INSERT INTO d2 VALUES ('2026-07-01 10:00', 2) ON CONFLICT (w) DO UPDATE SET n = d2.n + 100
-- 165
INSERT INTO d2 VALUES ('2026-07-01 10:00'::timestamp, 3) ON CONFLICT (w) DO UPDATE SET n = d2.n + 100
-- 166
INSERT INTO d2 SELECT p, 5 FROM s WHERE id = 1 ON CONFLICT (w) DO NOTHING
-- 167
SELECT 'D9', * FROM d2 ORDER BY w
-- 168
CREATE TABLE d3 (p timestamp PRIMARY KEY, n int)
-- 169
INSERT INTO d3 VALUES ('2026-07-01 10:00', 1)
-- 170
INSERT INTO d3 VALUES ('2026-07-01 10:00+00', 2) ON CONFLICT (p) DO UPDATE SET n = d3.n + 100
-- 171
INSERT INTO d3 VALUES ('2026-07-01 10:00+00'::timestamptz, 3) ON CONFLICT (p) DO UPDATE SET n = d3.n + 100
-- 172
INSERT INTO d3 SELECT w, 4 FROM s WHERE id = 1 ON CONFLICT (p) DO UPDATE SET n = d3.n + 1000
-- 173
SELECT 'D10', * FROM d3 ORDER BY p
-- 174
CREATE TABLE e1 (id int PRIMARY KEY, w timestamptz, p timestamp, d date, t time, x text)
-- 175
INSERT INTO e1 (id, w, p, d) SELECT * FROM s
-- 176
UPDATE e1 SET w = p, p = w, d = w WHERE id < 100
-- 177
SELECT 'E1', * FROM e1 ORDER BY id
-- 178
DELETE FROM e1
-- 179
INSERT INTO e1 (id, w, p, d) SELECT * FROM s
-- 180
UPDATE e1 SET w = d, p = d, d = p
-- 181
SELECT 'E2', * FROM e1 ORDER BY id
-- 182
DELETE FROM e1
-- 183
INSERT INTO e1 (id, w, p, d) SELECT * FROM s
-- 184
UPDATE e1 SET w = w + interval '1 day', p = p + interval '1 day', d = d + 1
-- 185
SELECT 'E3', * FROM e1 ORDER BY id
-- 186
DELETE FROM e1
-- 187
INSERT INTO e1 (id, w, p, d) SELECT * FROM s
-- 188
UPDATE e1 SET w = p + interval '1 day', p = w + interval '1 day', d = w + interval '1 hour'
-- 189
SELECT 'E4', * FROM e1 ORDER BY id
-- 190
DELETE FROM e1
-- 191
INSERT INTO e1 (id, w, p, d) SELECT * FROM s
-- 192
UPDATE e1 SET w = '2026-03-29 03:30', p = '2026-03-29 03:30+00', d = '2026-03-29' WHERE id = 1 RETURNING 'E5', id, w, p, d, t, x
-- 193
UPDATE e1 SET w = '2026-07-01 10:00'::timestamp, p = '2026-07-01 10:00+00'::timestamptz, d = '2026-06-30 22:30+00'::timestamptz WHERE id = 1 RETURNING 'E6', id, w, p, d, t, x
-- 194
UPDATE e1 SET w = date_trunc('day', w), p = date_trunc('day', w), t = w::time, x = w::text WHERE id = 2 RETURNING 'E7', id, w, p, d, t, x
-- 195
UPDATE e1 SET x = p || '/' || w, t = w::time WHERE id = 3 RETURNING 'E8', id, w, p, d, t, x
-- 196
UPDATE e1 SET w = coalesce(NULL, p), p = coalesce(NULL, w) WHERE id = 4 RETURNING 'E9', id, w, p, d, t, x
-- 197
UPDATE e1 SET w = CASE WHEN id = 5 THEN p ELSE w END, p = CASE WHEN id = 5 THEN w END WHERE id = 5 RETURNING 'E10', id, w, p, d, t, x
-- 198
UPDATE e1 SET w = w AT TIME ZONE 'UTC', p = p AT TIME ZONE 'UTC' WHERE id = 6 RETURNING 'E11', id, w, p, d, t, x
-- 199
UPDATE e1 SET (w, p) = (p, w) WHERE id = 7 RETURNING 'E12', id, w, p, d, t, x
-- 200
UPDATE e1 SET (w, p) = (SELECT p, w FROM s WHERE id = 8) WHERE id = 8 RETURNING 'E13', id, w, p, d, t, x
-- 201
UPDATE e1 SET w = (SELECT p FROM s WHERE id = 1), p = (SELECT w FROM s WHERE id = 1), d = (SELECT w FROM s WHERE id = 2) WHERE id = 9 RETURNING 'E14', id, w, p, d, t, x
-- 202
UPDATE e1 SET w = (SELECT max(p) FROM s), p = (SELECT max(w) FROM s) WHERE id = 9 RETURNING 'E15', id, w, p, d, t, x
-- 203
SELECT 'E16', * FROM e1 ORDER BY id
-- 204
DELETE FROM e1
-- 205
INSERT INTO e1 (id, w, p, d) SELECT * FROM s
-- 206
UPDATE e1 SET w = (SELECT p FROM s WHERE s.id = e1.id), p = (SELECT w FROM s WHERE s.id = e1.id), d = (SELECT w FROM s WHERE s.id = e1.id)
-- 207
SELECT 'E17', * FROM e1 ORDER BY id
-- 208
DELETE FROM e1
-- 209
INSERT INTO e1 (id, w, p, d) SELECT * FROM s
-- 210
UPDATE e1 SET x = 'hit' WHERE w = '2026-07-01 10:00'
-- 211
UPDATE e1 SET x = 'hitz' WHERE w = '2026-07-01 10:00+00'
-- 212
UPDATE e1 SET x = 'p' WHERE p = '2026-10-25 03:30'
-- 213
UPDATE e1 SET x = 'day' WHERE w::date = '2026-07-01' AND id = 2
-- 214
UPDATE e1 SET x = 'wp' WHERE w = p
-- 215
UPDATE e1 SET x = 'gt' WHERE w > '2026-10-31 23:00'
-- 216
SELECT 'E18', id, x FROM e1 ORDER BY id
-- 217
UPDATE e1 SET w = s.w, p = s.p, d = s.d FROM s WHERE s.id = e1.id
-- 218
SELECT 'E19', id, w, p, d FROM e1 ORDER BY id
-- 219
UPDATE e1 SET w = s.p, p = s.w, d = s.w FROM s WHERE s.id = e1.id
-- 220
SELECT 'E20', id, w, p, d FROM e1 ORDER BY id
-- 221
UPDATE e1 SET w = q.a, p = q.b FROM (SELECT id, p AS a, w AS b FROM s) q WHERE q.id = e1.id
-- 222
SELECT 'E22', id, w, p FROM e1 ORDER BY id
-- 223
WITH q AS (SELECT id, p AS a, w AS b FROM s) UPDATE e1 SET w = q.a, p = q.b FROM q WHERE q.id = e1.id
-- 224
SELECT 'E23', id, w, p FROM e1 ORDER BY id
-- 225
UPDATE e1 SET w = v.a, p = v.b FROM (VALUES (1, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz)) v(id, a, b) WHERE v.id = e1.id RETURNING 'E24', e1.id, w, p
-- 226
UPDATE e1 SET w = s.w, p = s.p FROM s WHERE s.id = e1.id
-- 227
UPDATE e1 SET x = 'cross' || s.id FROM s WHERE e1.w = s.p
-- 228
SELECT 'E25', id, x FROM e1 ORDER BY id
-- 229
UPDATE b2 SET w = p, p = w, d = w
-- 230
SELECT 'E26', * FROM b2 ORDER BY id
-- 231
UPDATE b2 SET w = w + interval '1 day', p = '2026-07-01 10:00+00'::timestamptz WHERE id = 1
-- 232
SELECT 'E27', * FROM b2 ORDER BY id
-- 233
UPDATE b3 SET w = p, p = w, d = w
-- 234
SELECT 'E28', id, w, p, d FROM b3 ORDER BY id
-- 235
UPDATE b3 SET w = s.p, p = s.w FROM s WHERE s.id = b3.id
-- 236
SELECT 'E29', id, w, p, d FROM b3 ORDER BY id
-- 237
UPDATE b2 SET w = s.p, p = s.w FROM s WHERE s.id = b2.id
-- 238
SELECT 'E30', id, w, p, d FROM b2 ORDER BY id
-- 239
UPDATE e1 SET w = now(), p = now(), d = now() WHERE id = 1 RETURNING 'E31', w = now(), p = localtimestamp, d = current_date
-- 240
CREATE TABLE f1 (id int PRIMARY KEY, w timestamptz, p timestamp, d date)
-- 241
INSERT INTO f1 SELECT * FROM s
-- 242
DELETE FROM f1 WHERE w = '2026-07-01 10:00' RETURNING 'F1', id, w, p, d
-- 243
DELETE FROM f1 WHERE w = '2026-07-01 10:00+00' RETURNING 'F2', id, w, p, d
-- 244
DELETE FROM f1 WHERE w < p AND id < 5 RETURNING 'F3', id, w, p, d
-- 245
SELECT 'F4', id FROM f1 ORDER BY id
-- 246
DELETE FROM f1
-- 247
INSERT INTO f1 SELECT * FROM s
-- 248
DELETE FROM f1 USING s WHERE f1.w = s.p
-- 249
SELECT 'F5', id FROM f1 ORDER BY id
-- 250
DELETE FROM f1
-- 251
INSERT INTO f1 SELECT * FROM s
-- 252
INSERT INTO f1 VALUES (20, '2026-07-01 10:00', '2026-07-01 13:00', NULL)
-- 253
DELETE FROM f1 USING s WHERE f1.w = s.p
-- 254
SELECT 'F6', id FROM f1 ORDER BY id
-- 255
DELETE FROM f1 USING s WHERE f1.id = s.id AND f1.w >= s.d AND s.w < '2026-06-30 23:00' RETURNING 'F7', f1.id
-- 256
DELETE FROM f1 WHERE w IN (SELECT p FROM s)
-- 257
SELECT 'F8', id FROM f1 ORDER BY id
-- 258
DELETE FROM b2 WHERE w >= '2026-07-01 10:00'
-- 259
SELECT 'F9', id FROM b2 ORDER BY id
-- 260
DELETE FROM f1 WHERE date_trunc('day', w) = '2026-07-01'
-- 261
SELECT 'F10', id FROM f1 ORDER BY id
-- 262
CREATE TABLE g1 (id int PRIMARY KEY, w timestamptz, p timestamp, d date)
-- 263
MERGE INTO g1 USING s ON g1.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.w, s.p, s.d)
-- 264
SELECT 'G1', * FROM g1 ORDER BY id
-- 265
MERGE INTO g1 USING s ON g1.id = s.id WHEN MATCHED THEN UPDATE SET w = s.w, p = s.p, d = s.d
-- 266
SELECT 'G2', * FROM g1 ORDER BY id
-- 267
MERGE INTO g1 USING s ON g1.id = s.id WHEN MATCHED THEN UPDATE SET w = s.p, p = s.w, d = s.w
-- 268
SELECT 'G3', * FROM g1 ORDER BY id
-- 269
DELETE FROM g1
-- 270
MERGE INTO g1 USING s ON g1.id = s.id WHEN NOT MATCHED THEN INSERT (id, w, p, d) VALUES (s.id, s.p, s.w, s.w)
-- 271
SELECT 'G4', * FROM g1 ORDER BY id
-- 272
DELETE FROM g1
-- 273
INSERT INTO g1 SELECT * FROM s
-- 274
MERGE INTO g1 USING s ON g1.id = s.id WHEN MATCHED AND g1.w < s.p THEN DELETE WHEN MATCHED THEN UPDATE SET w = '2026-07-01 10:00', p = '2026-07-01 10:00+00'
-- 275
SELECT 'G5', * FROM g1 ORDER BY id
-- 276
MERGE INTO g1 USING (SELECT id, p AS a, w AS b FROM s) q ON g1.id = q.id WHEN MATCHED THEN UPDATE SET w = q.a + interval '1 day', p = q.b + interval '1 day' WHEN NOT MATCHED THEN INSERT (id, w, p) VALUES (q.id, q.a, q.b)
-- 277
SELECT 'G6', * FROM g1 ORDER BY id
-- 278
MERGE INTO g1 USING (VALUES (1, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz)) v(id, a, b) ON g1.id = v.id WHEN MATCHED THEN UPDATE SET w = v.a, p = v.b RETURNING 'G7', merge_action(), g1.id, g1.w, g1.p
-- 279
MERGE INTO g1 USING s ON g1.w = s.p WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN DO NOTHING
-- 280
SELECT 'G8', * FROM g1 ORDER BY id
-- 281
DELETE FROM g1
-- 282
INSERT INTO g1 SELECT * FROM s WHERE id < 4
-- 283
INSERT INTO g1 VALUES (30, '2026-07-01 10:00', '2026-07-01 10:00', NULL)
-- 284
MERGE INTO g1 USING (SELECT * FROM s WHERE id < 3) q ON g1.id = q.id WHEN NOT MATCHED BY SOURCE AND g1.w = '2026-07-01 10:00' THEN DELETE WHEN NOT MATCHED BY SOURCE THEN UPDATE SET w = g1.p, p = g1.w
-- 285
SELECT 'G9', * FROM g1 ORDER BY id
-- 286
MERGE INTO g1 USING s ON g1.id = s.id WHEN NOT MATCHED THEN INSERT (id, w, p, d) VALUES (s.id, now(), now(), now())
-- 287
SELECT 'G10', count(*) FROM g1 WHERE w::timestamp = p AND w > '2026-12-01'
-- 288
CREATE TABLE h1 AS SELECT id, w, p, d, w::timestamp AS wp, p::timestamptz AS pw, w::date AS wd, w + interval '1 day' AS w1, date_trunc('day', w) AS w2, w::text AS wx FROM s
-- 289
SELECT 'H1', * FROM h1 ORDER BY id
-- 290
SELECT 'H2', column_name, data_type FROM information_schema.columns WHERE table_name = 'h1' ORDER BY ordinal_position
-- 291
SELECT id, p AS a, w AS b INTO h2 FROM s
-- 292
SELECT 'H3', * FROM h2 ORDER BY id
-- 293
CREATE TABLE h3 AS SELECT max(w) AS mw, min(p) AS mp, max(p)::timestamptz AS mpw, max(w)::timestamp AS mwp FROM s
-- 294
SELECT 'H4', * FROM h3
-- 295
CREATE TABLE h4 AS SELECT coalesce(w, p) AS a, greatest(w, p) AS b, CASE WHEN id = 1 THEN p ELSE w END AS c, id FROM s
-- 296
SELECT 'H5', id, a, b, c FROM h4 ORDER BY id
-- 297
CREATE TABLE h5 AS SELECT id, w, p, w::timestamp AS wp, p::timestamptz AS pw FROM c
-- 298
SELECT 'H6', * FROM h5 ORDER BY id
-- 299
CREATE TABLE h6 AS SELECT '2026-07-01 10:00'::timestamptz AS w, '2026-07-01 10:00'::timestamp AS p, timestamptz '2026-07-01 10:00+00' AS z
-- 300
SELECT 'H7', * FROM h6
-- 301
CREATE TABLE h7 AS SELECT s.id, s.p AS a, t.w AS b FROM s JOIN s t ON s.id = t.id
-- 302
SELECT 'H8', * FROM h7 ORDER BY id
-- 303
CREATE TABLE h8 AS SELECT id, w AS a FROM s WHERE id < 3 UNION ALL SELECT id, p FROM s WHERE id < 3
-- 304
SELECT 'H9', * FROM h8 ORDER BY 2, 3
-- 305
CREATE TABLE h9 AS TABLE s
-- 306
SELECT 'H10', * FROM h9 ORDER BY id
-- 307
CREATE TABLE h10 AS WITH q AS (SELECT id, w, p FROM s) SELECT id, w::date AS d, p::timestamptz AS pw FROM q
-- 308
SELECT 'H11', * FROM h10 ORDER BY id
-- 309
CREATE TABLE j1 AS SELECT * FROM s
-- 310
ALTER TABLE j1 ALTER COLUMN w TYPE timestamp
-- 311
ALTER TABLE j1 ALTER COLUMN p TYPE timestamptz
-- 312
SELECT 'J1', * FROM j1 ORDER BY id
-- 313
ALTER TABLE j1 ALTER COLUMN w TYPE timestamptz USING w AT TIME ZONE 'UTC'
-- 314
ALTER TABLE j1 ALTER COLUMN p TYPE timestamp USING p AT TIME ZONE 'UTC'
-- 315
SELECT 'J2', * FROM j1 ORDER BY id
-- 316
CREATE TABLE j2 AS SELECT * FROM s
-- 317
ALTER TABLE j2 ALTER COLUMN w TYPE date USING w::date
-- 318
ALTER TABLE j2 ALTER COLUMN p TYPE date USING p::date
-- 319
ALTER TABLE j2 ALTER COLUMN d TYPE timestamptz USING d::timestamptz
-- 320
SELECT 'J3', * FROM j2 ORDER BY id
-- 321
CREATE TABLE j3 AS SELECT * FROM s
-- 322
ALTER TABLE j3 ALTER COLUMN w TYPE text USING w::text
-- 323
ALTER TABLE j3 ALTER COLUMN p TYPE text USING p::text
-- 324
SELECT 'J4', * FROM j3 ORDER BY id
-- 325
ALTER TABLE j3 ALTER COLUMN w TYPE timestamp USING w::timestamp, ALTER COLUMN p TYPE timestamptz USING p::timestamptz
-- 326
SELECT 'J5', * FROM j3 ORDER BY id
-- 327
CREATE TABLE j5 AS SELECT id, w, w AS w2 FROM s WHERE id <> 6
-- 328
ALTER TABLE j5 ALTER COLUMN w2 TYPE timestamp(0)
-- 329
SELECT 'J7', * FROM j5 ORDER BY id
-- 330
CREATE TABLE j6 AS SELECT * FROM s
-- 331
CREATE INDEX j6i ON j6 (w)
-- 332
ALTER TABLE j6 ALTER COLUMN w TYPE timestamp
-- 333
SELECT 'J8', id FROM j6 WHERE w = '2026-07-01 13:00'
-- 334
SELECT 'J9', id, w FROM j6 WHERE w > '2026-07-01' ORDER BY id
-- 335
CREATE TABLE j7 (id int, w timestamptz, p timestamp) USING columnar
-- 336
INSERT INTO j7 SELECT id, w, p FROM s
-- 337
ALTER TABLE j7 ALTER COLUMN w TYPE timestamp
-- 338
ALTER TABLE j7 ALTER COLUMN p TYPE timestamptz
-- 339
SELECT 'J10', * FROM j7 ORDER BY id
-- 340
CREATE TABLE k1 (id int, w timestamptz, p timestamp, g1 timestamp GENERATED ALWAYS AS (w AT TIME ZONE 'UTC') STORED, g2 timestamptz GENERATED ALWAYS AS (p AT TIME ZONE 'Asia/Tokyo') STORED, g3 date GENERATED ALWAYS AS (p::date) STORED, g5 timestamp GENERATED ALWAYS AS (p + interval '1 day') STORED, g6 timestamp GENERATED ALWAYS AS (date_trunc('hour', p)) STORED)
-- 341
INSERT INTO k1 (id, w, p) SELECT id, w, p FROM s
-- 342
SELECT 'K1', * FROM k1 ORDER BY id
-- 343
UPDATE k1 SET w = '2026-07-01 10:00', p = '2026-03-29 03:30' WHERE id = 1 RETURNING 'K2', id, w, p, g1, g2, g3, g5, g6
-- 344
CREATE TABLE k3 (id int, w timestamptz CHECK (w >= '2026-07-01 00:00'), p timestamp CHECK (p >= '2026-07-01 00:00'), CHECK (w = p OR id > 10))
-- 345
INSERT INTO k3 VALUES (1, '2026-07-01 10:00', '2026-07-01 10:00')
-- 346
INSERT INTO k3 VALUES (2, '2026-07-01 10:00+00', '2026-07-01 10:00')
-- 347
INSERT INTO k3 VALUES (11, '2026-06-30 22:30+00', '2026-07-01 00:00')
-- 348
INSERT INTO k3 VALUES (12, '2026-06-30 20:30+00', '2026-07-01')
-- 349
INSERT INTO k3 VALUES (13, '2026-07-01 02:00+00', '2026-07-01')
-- 350
SELECT 'K3', * FROM k3 ORDER BY id
-- 351
SET TIME ZONE 'Asia/Tokyo'
-- 352
INSERT INTO k3 VALUES (14, '2026-07-01 00:30', '2026-07-01 00:30')
-- 353
SELECT 'K4', * FROM k3 ORDER BY id
-- 354
SET TIME ZONE :'zone'
-- 355
CREATE TABLE k4 (w timestamptz UNIQUE, p timestamp UNIQUE)
-- 356
INSERT INTO k4 VALUES ('2026-10-25 00:30+00', '2026-07-01 10:00')
-- 357
INSERT INTO k4 VALUES ('2026-10-25 01:30+00', '2026-07-01 10:00+00')
-- 358
INSERT INTO k4 VALUES ('2026-10-25 01:30+00', '2026-07-01 11:00')
-- 359
INSERT INTO k4 VALUES ('2026-10-25 03:30', '2026-07-01 12:00')
-- 360
SELECT 'K5', * FROM k4 ORDER BY w
-- 361
CREATE TABLE k5 (w timestamptz PRIMARY KEY, p timestamp UNIQUE)
-- 362
INSERT INTO k5 VALUES ('2026-07-01 10:00', '2026-07-01 10:00')
-- 363
CREATE TABLE k6 (id int, w timestamptz REFERENCES k5 (w), p timestamp REFERENCES k5 (p))
-- 364
INSERT INTO k6 VALUES (1, '2026-07-01 10:00', '2026-07-01 10:00')
-- 365
INSERT INTO k6 VALUES (2, '2026-07-01 10:00+00', NULL)
-- 366
INSERT INTO k6 VALUES (3, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00'::timestamptz)
-- 367
INSERT INTO k6 SELECT 4, p, p FROM s WHERE id = 1
-- 368
SELECT 'K6', * FROM k6 ORDER BY id
-- 369
CREATE TABLE k7 (id int, p timestamp REFERENCES k5 (w))
-- 370
INSERT INTO k7 VALUES (1, '2026-07-01 10:00')
-- 371
SELECT 'K7', * FROM k7
-- 372
CREATE TABLE k8 (id int, w timestamptz REFERENCES k5 (w) ON UPDATE CASCADE ON DELETE CASCADE)
-- 373
INSERT INTO k8 VALUES (1, '2026-07-01 10:00')
-- 374
DELETE FROM k6
-- 375
DELETE FROM k7
-- 376
UPDATE k5 SET w = '2026-10-25 03:30'
-- 377
SELECT 'K8', * FROM k8
-- 378
DELETE FROM k5 WHERE w = '2026-10-25 03:30'
-- 379
SELECT 'K9', count(*) FROM k8
-- 380
CREATE UNIQUE INDEX k1i ON k1 ((w AT TIME ZONE 'UTC'))
-- 381
INSERT INTO k1 (id, w) VALUES (99, '2026-07-01 10:00')
-- 382
SELECT 'K10', id FROM k1 WHERE w AT TIME ZONE 'UTC' = '2026-06-30 22:30'
-- 383
CREATE INDEX k1w ON k1 (w)
-- 384
CREATE INDEX k1p ON k1 (p)
-- 385
SELECT 'K11', id FROM k1 WHERE w = '2026-07-01 10:00' ORDER BY id
-- 386
SELECT 'K12', id FROM k1 WHERE p = '2026-06-30 22:30' ORDER BY id
-- 387
SELECT 'K13', id FROM k1 WHERE w BETWEEN '2026-06-30 20:00' AND '2026-07-01 13:00' ORDER BY id
-- 388
CREATE TABLE l1 (id int, w timestamptz) PARTITION BY RANGE (w)
-- 389
CREATE TABLE l1a PARTITION OF l1 FOR VALUES FROM ('2026-06-01') TO ('2026-07-01')
-- 390
CREATE TABLE l1b PARTITION OF l1 FOR VALUES FROM ('2026-07-01') TO ('2026-08-01')
-- 391
CREATE TABLE l1c PARTITION OF l1 FOR VALUES FROM ('2026-10-25 03:30') TO ('2026-10-26')
-- 392
CREATE TABLE l1d PARTITION OF l1 DEFAULT
-- 393
INSERT INTO l1 SELECT id, w FROM s
-- 394
INSERT INTO l1 VALUES (20, '2026-06-30 23:59'), (21, '2026-07-01 00:00'), (22, '2026-07-01'::date), (23, '2026-06-30 23:59'::timestamp), (24, '2026-06-30 20:59+00')
-- 395
SELECT 'L1', 'l1a', id, w FROM l1a UNION ALL SELECT 'L1', 'l1b', id, w FROM l1b UNION ALL SELECT 'L1', 'l1c', id, w FROM l1c UNION ALL SELECT 'L1', 'l1d', id, w FROM l1d ORDER BY 2, 3
-- 396
SELECT 'L2', id FROM l1 WHERE w >= '2026-07-01' AND w < '2026-08-01' ORDER BY id
-- 397
SELECT 'L3', id FROM l1 WHERE w = '2026-07-01'::timestamp ORDER BY id
-- 398
SELECT 'L4', id FROM l1 WHERE w = '2026-07-01'::date ORDER BY id
-- 399
SELECT 'L5', id FROM l1 WHERE w < '2026-07-01'::timestamp ORDER BY id
-- 400
SELECT 'L6', id FROM l1 WHERE w = (SELECT '2026-06-30 23:59'::timestamp) ORDER BY id
-- 401
INSERT INTO l1b VALUES (31, '2026-07-01 00:00')
-- 402
SET TIME ZONE 'UTC'
-- 403
INSERT INTO l1 VALUES (32, '2026-06-30 22:00')
-- 404
SELECT 'L7', id, w FROM l1 WHERE id > 29 ORDER BY id
-- 405
SELECT 'L7a', id FROM l1a WHERE id > 29 ORDER BY id
-- 406
SET TIME ZONE :'zone'
-- 407
UPDATE l1 SET w = '2026-06-30 23:00' WHERE id = 21
-- 408
UPDATE l1 SET w = w + interval '1 day' WHERE id = 23
-- 409
SELECT 'L10', id, w FROM l1 WHERE id IN (21, 23) ORDER BY id
-- 410
SELECT 'L10a', id FROM l1a ORDER BY id
-- 411
DELETE FROM l1 WHERE w >= '2026-07-01' AND w < '2026-08-01'
-- 412
SELECT 'L11', id FROM l1 ORDER BY id
-- 413
CREATE TABLE l2 (id int, p timestamp) PARTITION BY RANGE (p)
-- 414
CREATE TABLE l2a PARTITION OF l2 FOR VALUES FROM ('2026-06-01') TO ('2026-07-01')
-- 415
CREATE TABLE l2b PARTITION OF l2 FOR VALUES FROM ('2026-07-01') TO ('2026-08-01')
-- 416
INSERT INTO l2 VALUES (1, '2026-06-30 23:59'), (2, '2026-07-01'), (3, '2026-06-30 22:30+00'::timestamptz), (4, '2026-06-30 22:30+00')
-- 417
INSERT INTO l2 SELECT 5, w FROM s WHERE id = 2
-- 418
SELECT 'L12', * FROM l2 ORDER BY id
-- 419
SELECT 'L12a', id FROM l2a ORDER BY id
-- 420
SELECT 'L13', id FROM l2 WHERE p >= '2026-07-01' ORDER BY id
-- 421
SELECT 'L14', id FROM l2 WHERE p >= '2026-07-01 00:00'::timestamptz ORDER BY id
-- 422
CREATE TABLE l3 (id int, w timestamptz) PARTITION BY LIST (w)
-- 423
CREATE TABLE l3a PARTITION OF l3 FOR VALUES IN ('2026-07-01 10:00')
-- 424
INSERT INTO l3 VALUES (1, '2026-07-01 10:00')
-- 425
INSERT INTO l3 VALUES (2, '2026-07-01 10:00'::timestamp)
-- 426
SELECT 'L15', * FROM l3 ORDER BY id
-- 427
CREATE TABLE m1 (id int PRIMARY KEY, w timestamptz, p timestamp, d date, x text)
-- 428
CREATE TABLE m2 (op text, ow timestamptz, op_ timestamp, nw timestamptz, np timestamp, nd date, x text)
-- 429
CREATE FUNCTION m1f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.x := NEW.w::text || '/' || NEW.p || '/' || coalesce(NEW.d::text, '-'); IF NEW.id = 2 THEN NEW.w := NEW.p; ELSIF NEW.id = 3 THEN NEW.p := NEW.w; NEW.d := NEW.w; ELSIF NEW.id = 4 THEN NEW.w := '2026-07-01 10:00'; NEW.p := '2026-07-01 10:00'; ELSIF NEW.id = 5 THEN NEW.w := NEW.w + interval '1 day'; END IF; RETURN NEW; END $$
-- 430
CREATE FUNCTION m1g() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'INSERT' THEN INSERT INTO m2 VALUES (TG_OP, NULL, NULL, NEW.w, NEW.p, NEW.d, NEW.x); ELSIF TG_OP = 'UPDATE' THEN INSERT INTO m2 VALUES (TG_OP, OLD.w, OLD.p, NEW.p, NEW.w, NEW.w, NULL); ELSE INSERT INTO m2 VALUES (TG_OP, OLD.p, OLD.w, NULL, NULL, OLD.w, OLD.w); END IF; RETURN NULL; END $$
-- 431
CREATE TRIGGER m1b BEFORE INSERT ON m1 FOR EACH ROW EXECUTE FUNCTION m1f()
-- 432
CREATE TRIGGER m1a AFTER INSERT OR UPDATE OR DELETE ON m1 FOR EACH ROW EXECUTE FUNCTION m1g()
-- 433
INSERT INTO m1 VALUES (1, '2026-07-01 10:00', '2026-07-01 10:00', '2026-07-01'), (2, '2026-07-01 10:00', '2026-07-01 12:00', '2026-07-01')
-- 434
INSERT INTO m1 SELECT id, w, p, d FROM s WHERE id BETWEEN 3 AND 9
-- 435
SELECT 'M1', * FROM m1 ORDER BY id
-- 436
UPDATE m1 SET w = p WHERE id = 1
-- 437
UPDATE m1 SET p = w WHERE id = 6
-- 438
DELETE FROM m1 WHERE id IN (1, 7)
-- 439
SELECT 'M2', * FROM m2 ORDER BY op, nw, ow, x
-- 440
CREATE FUNCTION m3(a timestamptz, b timestamp) RETURNS text LANGUAGE plpgsql AS $$ DECLARE x timestamptz; y timestamp; z date; v timestamptz := '2026-07-01 10:00'; u timestamp := '2026-07-01 10:00+00'; q timestamptz := timestamp '2026-07-01 10:00'; BEGIN x := b; y := a; z := a; RETURN concat_ws('|', a, b, x, y, z, v, u, q, a = b, a = x, x > y, a + interval '1 day', date_trunc('day', a), extract(hour FROM a), a::date, b::timestamptz); END $$
-- 441
SELECT 'M3', id, m3(w, p) FROM s WHERE id < 10 ORDER BY id
-- 442
SELECT 'M4', m3('2026-07-01 10:00', '2026-07-01 10:00')
-- 443
SELECT 'M5', m3('2026-07-01 10:00'::timestamp, '2026-07-01 10:00'::timestamp)
-- 444
SELECT 'M6', m3((SELECT w FROM s WHERE id = 2), '2026-03-29 03:30')
-- 445
CREATE FUNCTION m4() RETURNS text LANGUAGE plpgsql AS $$ DECLARE r record; o text := ''; n int; a timestamptz; b timestamp; BEGIN FOR r IN SELECT * FROM s WHERE id < 6 ORDER BY id LOOP o := o || r.id || ':' || r.w || '/' || r.p || '/' || (r.w = r.p) || ' '; SELECT count(*) INTO n FROM s WHERE w = r.w; o := o || n; SELECT count(*) INTO n FROM s WHERE w > r.p; o := o || ',' || n || ' '; END LOOP; SELECT p, w INTO a, b FROM s WHERE id = 1; o := o || a || '/' || b; SELECT w, p INTO a, b FROM s WHERE id = 2; o := o || ' ' || a || '/' || b; UPDATE e1 SET w = b, p = a WHERE id = 2; SELECT p INTO b FROM s WHERE w = a; o := o || ' ' || b; RETURN o; END $$
-- 446
SELECT 'M7', m4()
-- 447
SELECT 'M8', id, w, p FROM e1 WHERE id = 2
-- 448
CREATE FUNCTION m5(n int) RETURNS timestamptz LANGUAGE plpgsql AS $$ DECLARE v timestamp; BEGIN SELECT p INTO v FROM s WHERE id = n; RETURN v; END $$
-- 449
CREATE FUNCTION m6(n int) RETURNS timestamp LANGUAGE plpgsql AS $$ DECLARE v timestamptz; BEGIN SELECT w INTO v FROM s WHERE id = n; RETURN v; END $$
-- 450
SELECT 'M9', m5(1), m6(1), m5(3), m6(3), m5(8), m6(8)
-- 451
CREATE FUNCTION m7(a timestamptz) RETURNS date LANGUAGE sql AS 'SELECT $1::date'
-- 452
CREATE FUNCTION m8(a timestamp) RETURNS timestamptz LANGUAGE sql AS 'SELECT a::timestamptz'
-- 453
SELECT 'M10', id, m7(w), m8(p) FROM s ORDER BY id
-- 454
SELECT 'M11', m7('2026-06-30 22:30+00'), m8('2026-07-01 10:00')
-- 455
CREATE FUNCTION m9() RETURNS TABLE (i int, a timestamptz, b timestamp) LANGUAGE sql AS 'SELECT id, w, p FROM s WHERE id < 4'
-- 456
SELECT 'M12', * FROM m9()
-- 457
CREATE FUNCTION m12() RETURNS SETOF s LANGUAGE sql AS 'SELECT id, p::timestamptz, w::timestamp, d FROM s WHERE id < 3'
-- 458
SELECT 'M15', * FROM m12()
-- 459
CREATE PROCEDURE m11(a timestamptz, b timestamp) LANGUAGE sql AS $$ INSERT INTO m2 VALUES ('PROC', a, b, b, a, a, a::text || '/' || b::text) $$
-- 460
CALL m11('2026-07-01 10:00', '2026-07-01 10:00')
-- 461
SELECT 'M14', * FROM m2 WHERE op = 'PROC'
-- 462
CREATE FUNCTION n3(a timestamptz) RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN a || ' ' || a::date || ' ' || a::timestamp || ' ' || '2026-07-01 10:00'::timestamptz; END $$
-- 463
SELECT 'N3', n3('2026-06-30 22:30+00')
-- 464
BEGIN
-- 465
SELECT 'N7', set_config('timezone', 'Asia/Tokyo', true)
-- 466
SELECT 'N8', w, p, w::timestamp FROM s WHERE id = 1
-- 467
COMMIT
-- 468
SELECT 'N9', w FROM s WHERE id = 1
-- 469
BEGIN
-- 470
SET LOCAL TIME ZONE 'Asia/Tokyo'
-- 471
SAVEPOINT a
-- 472
SET LOCAL TIME ZONE 'America/New_York'
-- 473
SELECT 'O1', * FROM i1 WHERE id >= 50 ORDER BY id
-- 474
ROLLBACK TO a
-- 475
SHOW timezone
-- 476
SELECT 'O2', * FROM i1 WHERE id >= 50 ORDER BY id
-- 477
SET TIME ZONE 'UTC'
-- 478
COMMIT
-- 479
SHOW timezone
-- 480
SELECT 'O3', * FROM i1 WHERE id >= 50
-- 481
SET TIME ZONE :'zone'
-- 482
BEGIN
-- 483
SET TIME ZONE 'Asia/Tokyo'
-- 484
ROLLBACK
-- 485
SELECT 'O4', count(*) FROM i1 WHERE id = 52
-- 486
SELECT 'O5', w FROM i1 WHERE id = 50
-- 487
BEGIN
-- 488
SET LOCAL TIME ZONE 'Asia/Tokyo'
-- 489
SELECT 1/0
-- 490
SELECT 1
-- 491
ROLLBACK
-- 492
SELECT 'O6', w FROM i1 WHERE id = 50
-- 493
CREATE VIEW p1 AS SELECT id, w, p, w::date AS wd, w::timestamp AS wp, p::timestamptz AS pw, date_trunc('day', w) AS w2 FROM s
-- 494
SELECT 'P1', * FROM p1 ORDER BY id
-- 495
SELECT 'P2', id FROM p1 WHERE wd = '2026-07-01' ORDER BY id
-- 496
SELECT 'P3', id FROM p1 WHERE pw = '2026-07-01 10:00' ORDER BY id
-- 497
SELECT 'P4', id FROM p1 WHERE wp >= '2026-07-01 00:00' ORDER BY id
-- 498
CREATE VIEW p2 AS SELECT id FROM s WHERE w >= '2026-07-01 00:00'
-- 499
CREATE VIEW p3 AS SELECT '2026-07-01 10:00'::timestamptz AS w, '2026-07-01 10:00'::timestamp AS p
-- 500
SELECT 'P5', * FROM p2 ORDER BY id
-- 501
SET TIME ZONE 'UTC'
-- 502
SELECT 'P6', * FROM p2 ORDER BY id
-- 503
SELECT 'P7', * FROM p3
-- 504
SET TIME ZONE :'zone'
-- 505
SELECT 'P8', * FROM p3
-- 506
CREATE MATERIALIZED VIEW p4 AS SELECT id, w, p, w::date AS wd, w::timestamp AS wp, p::timestamptz AS pw FROM s
-- 507
SELECT 'P9', * FROM p4 ORDER BY id
-- 508
REFRESH MATERIALIZED VIEW p4
-- 509
SELECT 'P10', * FROM p4 ORDER BY id
-- 510
SET TIME ZONE 'UTC'
-- 511
REFRESH MATERIALIZED VIEW p4
-- 512
SELECT 'P11', * FROM p4 WHERE id < 3 ORDER BY id
-- 513
SET TIME ZONE :'zone'
-- 514
CREATE VIEW p5 AS SELECT id, w, p FROM e1
-- 515
SELECT 'P12', * FROM p5 WHERE id > 1 AND id < 5 ORDER BY id
-- 516
CREATE VIEW p6 AS SELECT id, w, p, w::date AS wd, p::timestamptz AS pw FROM c
-- 517
SELECT 'P13', * FROM p6 ORDER BY id
-- 518
CREATE TABLE q1 (id int, w timestamptz, p timestamp, d date)
-- 519
PREPARE q1i(int, timestamptz, timestamp, date) AS INSERT INTO q1 VALUES ($1, $2, $3, $4) RETURNING 'Q1', id, w, p, d
-- 520
EXECUTE q1i(1, '2026-07-01 10:00', '2026-07-01 10:00', '2026-07-01')
-- 521
EXECUTE q1i(2, '2026-07-01 10:00+00', '2026-07-01 10:00+00', '2026-07-01')
-- 522
EXECUTE q1i(3, '2026-07-01 10:00'::timestamp, '2026-07-01 10:00+00'::timestamptz, '2026-06-30 22:30+00'::timestamptz)
-- 523
EXECUTE q1i(4, '2026-03-29 03:30', '2026-03-29 03:30', NULL)
-- 524
PREPARE q1x(timestamptz, timestamp) AS INSERT INTO q1 VALUES (5, $2, $1, $1) RETURNING 'Q2', id, w, p, d
-- 525
EXECUTE q1x('2026-07-01 10:00+00', '2026-07-01 10:00')
-- 526
PREPARE q1u(timestamptz, timestamp) AS UPDATE q1 SET w = $2, p = $1, d = $1 WHERE id = 1 RETURNING 'Q3', id, w, p, d
-- 527
EXECUTE q1u('2026-06-30 22:30+00', '2026-07-01 10:00')
-- 528
PREPARE q1s(timestamptz) AS SELECT 'Q4', id FROM s WHERE w = $1 OR p = $1 ORDER BY id
-- 529
EXECUTE q1s('2026-07-01 13:00')
-- 530
EXECUTE q1s('2026-07-01 10:00')
-- 531
PREPARE q1t(timestamp) AS SELECT 'Q5', id, $1, $1::timestamptz FROM s WHERE p = $1 OR w = $1 ORDER BY id
-- 532
EXECUTE q1t('2026-07-01 10:00')
-- 533
SET TIME ZONE 'UTC'
-- 534
EXECUTE q1i(6, '2026-07-01 10:00', '2026-07-01 10:00', NULL)
-- 535
EXECUTE q1s('2026-07-01 10:00')
-- 536
SET TIME ZONE :'zone'
-- 537
CREATE TABLE r1 (id int, aw timestamptz[], ap timestamp[], j json, b jsonb)
-- 538
INSERT INTO r1 VALUES (1, ARRAY['2026-07-01 10:00', '2026-07-01 10:00+00']::timestamptz[], ARRAY['2026-07-01 10:00', '2026-07-01 10:00+00']::timestamp[], NULL, NULL), (2, '{2026-07-01 10:00,"2026-03-29 03:30:00"}', '{2026-07-01 10:00}', NULL, NULL)
-- 539
SELECT 'R1', * FROM r1 ORDER BY id
-- 540
SELECT 'R2', aw[1], ap[1], aw[1]::timestamp, aw[1] = ap[1], ap[1]::timestamptz, array_length(aw, 1) FROM r1 ORDER BY id
-- 541
INSERT INTO r1 (id, aw, ap) SELECT 3, array_agg(w ORDER BY id), array_agg(p ORDER BY id) FROM s WHERE id < 5
-- 542
SELECT 'R3', aw, ap FROM r1 WHERE id = 3
-- 543
SELECT 'R4', u FROM r1, unnest(aw) u WHERE id = 3 ORDER BY u
-- 544
SELECT 'R5', u::date, u::timestamp FROM unnest(ARRAY['2026-06-30 22:30+00'::timestamptz]) u
-- 545
INSERT INTO r1 (id, aw) SELECT 4, ARRAY[p::timestamptz, w] FROM s WHERE id = 1
-- 546
INSERT INTO r1 (id, ap) SELECT 5, ARRAY[w::timestamp, p] FROM s WHERE id = 1
-- 547
SELECT 'R6', id, aw, ap FROM r1 WHERE id IN (4, 5) ORDER BY id
-- 548
SELECT 'R7', ARRAY['2026-07-01 10:00+00'::timestamptz]::timestamp[], ARRAY['2026-07-01 10:00'::timestamp]::timestamptz[]
-- 549
SELECT 'R8', id FROM s WHERE w = ANY (ARRAY['2026-07-01 13:00', '2026-07-01 01:30']::timestamptz[]) ORDER BY id
-- 550
SELECT 'R9', id FROM s WHERE w = ANY ('{2026-07-01 13:00}') ORDER BY id
-- 551
UPDATE r1 SET b = jsonb_build_object('w', '2026-07-01 10:00', 'p', '2026-07-01T10:00:00+00:00'), j = json_build_object('p', '2026-07-01 10:00+00'::timestamptz::timestamp) WHERE id = 2
-- 552
SELECT 'R10', j, b FROM r1 WHERE id = 2
-- 553
SELECT 'R12', jsonb_agg(p ORDER BY id) FROM s
-- 554
SELECT 'R14', to_json(p), json_build_array(p, d) FROM s WHERE id < 3 ORDER BY id
-- 555
SELECT 'R17', (b->>'w')::timestamptz, (b->>'w')::timestamp, (b->>'p')::timestamptz, (b->>'p')::timestamp FROM r1 WHERE id = 2
-- 556
SELECT 'R14a', left(to_json(w)#>>'{}', 19), left(to_jsonb(w)#>>'{}', 19), left(json_build_object('w', w)->>'w', 19), left(json_build_array(w)->>0, 19) FROM s WHERE id < 3 ORDER BY id
-- 557
SELECT 'R14b', left(json_agg(w)->>0, 19), left(jsonb_agg(w)->>0, 19), left(json_object_agg(id, w)->>'1', 19) FROM s WHERE id = 1
-- 558
SELECT 'R14c', left(json_build_object('w', w)->>'w', 19), left(to_json(w)#>>'{}', 19) FROM c WHERE id = 1
-- 559
SELECT 'R18', * FROM jsonb_to_recordset('[{"w":"2026-07-01 10:00","p":"2026-07-01 10:00"},{"w":"2026-07-01T10:00:00Z","p":"2026-07-01T10:00:00Z"}]') AS t(w timestamptz, p timestamp)
-- 560
SELECT 'R21', string_agg(w::text, ',' ORDER BY id), string_agg(p::text, ',' ORDER BY id) FROM s
-- 561
SELECT 'R23', array_to_string(aw, ','), aw::text, array_to_json(ap) FROM r1 WHERE id = 1
-- 562
SELECT 'R24', '2026-07-01 10:00+00'::timestamptz = ANY (aw) FROM r1 WHERE id < 3 ORDER BY id
-- 563
CREATE TABLE s1 (id int, rw tstzrange, rp tsrange)
-- 564
INSERT INTO s1 VALUES (1, '[2026-07-01 10:00,2026-07-01 12:00)', '[2026-07-01 10:00,2026-07-01 12:00)'), (2, tstzrange('2026-07-01 10:00', '2026-07-01 12:00'), tsrange('2026-07-01 10:00', '2026-07-01 12:00')), (3, tstzrange('2026-07-01 10:00+00', '2026-07-01 12:00+00', '[]'), tsrange('2026-07-01 10:00', NULL))
-- 565
SELECT 'S1', * FROM s1 ORDER BY id
-- 566
SELECT 'S2', lower(rw), upper(rw), lower(rp), upper(rp), lower(rw)::timestamp, lower(rp)::timestamptz FROM s1 ORDER BY id
-- 567
SELECT 'S5', id FROM s1 WHERE rw && tstzrange('2026-07-01 11:00', '2026-07-01 11:30') ORDER BY id
-- 568
SELECT 'S6', id FROM s1 WHERE lower(rw) = '2026-07-01 10:00' ORDER BY id
-- 569
INSERT INTO s1 (id, rw, rp) SELECT 10 + id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day') FROM s WHERE id < 5
-- 570
SELECT 'S7', * FROM s1 WHERE id > 10 ORDER BY id
-- 571
SELECT 'S9', s.id, s1.id FROM s JOIN s1 ON s1.rw @> s.w ORDER BY 2, 3
-- 572
SELECT 'S10', rw * tstzrange('2026-07-01 11:00', NULL), to_json(rw) FROM s1 WHERE id = 1
-- 573
SET TIME ZONE 'UTC'
-- 574
SELECT 'S11', * FROM s1 WHERE id < 4 ORDER BY id
-- 575
SET TIME ZONE :'zone'
-- 576
SELECT 'S12', tstzrange('2026-07-01 10:00', '2026-07-02 10:00'), '[2026-03-29 03:30,2026-03-30)'::tstzrange, '[2026-03-29 03:30,2026-03-30)'::tsrange
-- 577
CREATE TABLE t1 (id int PRIMARY KEY, w timestamptz, p timestamp, d date, x text)
-- 578
INSERT INTO t1 (id, w, p, d) SELECT * FROM s
-- 579
UPDATE t1 SET x = 'a' WHERE p = '2026-07-01 07:00+00'::timestamptz
-- 580
UPDATE t1 SET x = 'b' WHERE d = '2026-06-29 21:00+00'::timestamptz
-- 581
UPDATE t1 SET x = coalesce(x, '') || 'c' WHERE w = date '2026-07-01' + interval '10 hours'
-- 582
UPDATE t1 SET x = coalesce(x, '') || 'd' WHERE w = '2026-07-01 10:00'::timestamp
-- 583
UPDATE t1 SET x = coalesce(x, '') || 'e' WHERE p + interval '1 hour' = '2026-07-01 11:00'
-- 584
UPDATE t1 SET x = coalesce(x, '') || 'f' WHERE w = (SELECT '2026-07-01 10:00'::timestamp)
-- 585
UPDATE t1 SET x = coalesce(x, '') || 'g' WHERE w > (SELECT max(p) - interval '1 day' FROM s)
-- 586
SELECT 'T1', id, x FROM t1 ORDER BY id
-- 587
UPDATE t1 SET x = CASE WHEN p = '2026-07-01 10:00' THEN 'yes' ELSE 'no' END, d = CASE WHEN p > '2026-07-01' THEN d ELSE w END
-- 588
SELECT 'T2', id, d, x FROM t1 ORDER BY id
-- 589
UPDATE t1 SET x = p || '|' || (w::timestamp) || '|' || w
-- 590
SELECT 'T3', id, x FROM t1 ORDER BY id
-- 591
UPDATE t1 SET x = p
-- 592
SELECT 'T4', id, x FROM t1 ORDER BY id
-- 593
UPDATE t1 SET p = localtimestamp - interval '1 minute' WHERE id = 1
-- 594
UPDATE t1 SET x = 'past' WHERE p < now() AND p > now() - interval '1 hour'
-- 595
SELECT 'T5', id, x = 'past' FROM t1 WHERE id = 1
-- 596
DELETE FROM t1 WHERE p < now() - interval '1 hour' AND p > now() - interval '12 hours'
-- 597
SELECT 'T6', count(*) FROM t1
-- 598
UPDATE t1 SET p = current_date + 1 WHERE id = 2 RETURNING 'T7', p = current_date + 1
-- 599
CREATE TABLE t2 (id int, w timestamptz DEFAULT (now() AT TIME ZONE 'UTC'), p timestamp DEFAULT (now() AT TIME ZONE 'UTC'), p2 timestamp DEFAULT now() + interval '1 day', p3 timestamp DEFAULT date_trunc('day', now()), p4 timestamp DEFAULT current_date + 1, d date DEFAULT now() + interval '1 day', d2 date DEFAULT (now() AT TIME ZONE 'UTC'), x text DEFAULT now(), x2 text DEFAULT now()::timestamp, t time DEFAULT now(), t2 timetz DEFAULT now())
-- 600
BEGIN
-- 601
INSERT INTO t2 (id) VALUES (1)
-- 602
SELECT 'T8', w = (now() AT TIME ZONE 'UTC'), p = now() AT TIME ZONE 'UTC', p2 = now() + interval '1 day', p3 = date_trunc('day', now()), p4 = current_date + 1, d = (now() + interval '1 day')::date, d2 = (now() AT TIME ZONE 'UTC')::date, t = localtime, left(t2::text, 5) = left(localtime::text, 5) FROM t2
-- 603
COMMIT
-- 604
CREATE TABLE t3 (id int, w timestamptz, p timestamp)
-- 605
INSERT INTO t3 SELECT 1, b, b FROM (VALUES ('2026-07-01 10:00+00'::timestamptz)) v(b)
-- 606
INSERT INTO t3 SELECT 2, a, a FROM (VALUES ('2026-07-01 10:00'::timestamp)) v(a)
-- 607
INSERT INTO t3 SELECT 3, now(), now()
-- 608
UPDATE t3 SET w = p WHERE id = 3 AND w = p
-- 609
INSERT INTO t3 SELECT 4, '2026-07-01 10:00', '2026-07-01 10:00+00'
-- 610
SELECT 'T9', * FROM t3 WHERE id <> 3 ORDER BY id
-- 611
SELECT 'T10', w = p FROM t3 WHERE id = 3
-- 612
SELECT 'T11', '2026-07-01 13:00'::timestamp = '2026-07-01 13:00', p = '2026-07-01 10:00', p IN ('2026-07-01 10:00'), p BETWEEN '2026-07-01 10:00' AND '2026-07-01 11:00', w::timestamp >= '2026-07-01 00:00', coalesce(p, '2026-01-01') = '2026-07-01 10:00' FROM s WHERE id = 1
-- 613
CREATE TABLE t4 (id int, w timestamptz) PARTITION BY RANGE (w)
-- 614
CREATE TABLE t4a PARTITION OF t4 FOR VALUES FROM ('2026-06-01') TO ('2026-07-01')
-- 615
CREATE TABLE t4b PARTITION OF t4 FOR VALUES FROM ('2026-07-01') TO ('2026-08-01')
-- 616
INSERT INTO t4 VALUES (1, '2026-07-01 00:00'), (2, '2026-07-01 00:30'), (3, '2026-06-30 23:00'), (4, '2026-07-10 05:00')
-- 617
UPDATE t4 SET id = id + 10 WHERE w = '2026-07-01 00:30'
-- 618
UPDATE t4 SET id = id + 20 WHERE w = '2026-06-30 23:00'
-- 619
DELETE FROM t4 WHERE w = '2026-07-01 00:00'
-- 620
SELECT 'T12', * FROM t4 ORDER BY id
-- 621
SELECT 'T13', id FROM t4 WHERE w = '2026-07-01 00:30'
-- 622
SELECT 'T14', id FROM t4 WHERE w = '2026-06-30 23:00'::timestamp
-- 623
CREATE TABLE t5 (id int, p timestamp, n int)
-- 624
CREATE TABLE t6 (p timestamp PRIMARY KEY, n int)
-- 625
CREATE TABLE t7 (w timestamptz PRIMARY KEY, n int)
-- 626
INSERT INTO t5 SELECT id, p, 0 FROM s WHERE id < 5
-- 627
INSERT INTO t6 SELECT p, 0 FROM s WHERE id < 5
-- 628
INSERT INTO t7 SELECT w, 0 FROM s WHERE id < 5
-- 629
UPDATE t5 SET n = s.id FROM s WHERE s.id = t5.id
-- 630
UPDATE t6 SET n = s.id FROM s WHERE s.p = t6.p
-- 631
UPDATE t7 SET n = s.id FROM s WHERE s.w = t7.w
-- 632
SELECT 'T15', * FROM t5 ORDER BY id
-- 633
SELECT 'T16', * FROM t6 ORDER BY p
-- 634
SELECT 'T17', * FROM t7 ORDER BY w
-- 635
DELETE FROM t5 USING s WHERE s.id = t5.id AND s.id < 3
-- 636
DELETE FROM t6 USING s WHERE s.p = t6.p AND s.id < 3
-- 637
SELECT 'T18', id FROM t5 ORDER BY id
-- 638
SELECT 'T19', p FROM t6 ORDER BY p
-- 639
CREATE TABLE d9 (id int PRIMARY KEY, w timestamptz, p timestamp)
-- 640
INSERT INTO d9 VALUES (1, NULL, NULL), (2, NULL, NULL), (3, NULL, NULL)
-- 641
INSERT INTO d9 VALUES (1, NULL, '2026-07-01 10:00+00') ON CONFLICT (id) DO UPDATE SET w = excluded.p
-- 642
INSERT INTO d9 VALUES (2, '2026-07-01 10:00', NULL) ON CONFLICT (id) DO UPDATE SET p = excluded.w
-- 643
INSERT INTO d9 VALUES (3, NULL, '2026-07-01 10:00+05') ON CONFLICT (id) DO UPDATE SET w = excluded.p
-- 644
SELECT 'D9', * FROM d9 ORDER BY id
-- 645
SET TIME ZONE :'zone'
-- 646
CREATE TABLE gen1 (id int PRIMARY KEY, d date, ts timestamp GENERATED ALWAYS AS (d) STORED, tz timestamptz GENERATED ALWAYS AS (d::timestamp AT TIME ZONE 'UTC') STORED)
-- 647
INSERT INTO gen1 (id, d) VALUES (1, '2026-07-01'), (2, '2026-03-29'), (3, NULL)
-- 648
INSERT INTO gen1 (id, d) SELECT id + 10, d FROM s WHERE id < 5
-- 649
INSERT INTO gen1 (id, d) VALUES (4, date '2026-10-25') ON CONFLICT (id) DO NOTHING
-- 650
UPDATE gen1 SET d = '2026-10-25' WHERE id = 2
-- 651
SELECT 'GN1', * FROM gen1 ORDER BY id
-- 652
SELECT 'GN2', id FROM gen1 WHERE ts = d ORDER BY id
-- 653
CREATE TABLE gen2 (id int PRIMARY KEY, w timestamptz, p timestamp, wall timestamp GENERATED ALWAYS AS (w AT TIME ZONE 'UTC') STORED, inst timestamptz GENERATED ALWAYS AS (p AT TIME ZONE 'UTC') STORED)
-- 654
INSERT INTO gen2 (id, w, p) VALUES (1, '2026-07-01 12:00', '2026-07-01 12:00'), (2, '2026-03-29 03:30+00', '2026-03-29 03:30')
-- 655
SELECT 'GN3', * FROM gen2 ORDER BY id
-- 656
CREATE TABLE chk1 (id int PRIMARY KEY, p timestamp, w timestamptz, name text, CHECK (p <= w AND name LIKE 'a%'))
-- 657
INSERT INTO chk1 VALUES (1, '2026-07-01 12:00', '2026-07-01 12:00', 'ab')
-- 658
INSERT INTO chk1 VALUES (2, '2026-07-01 12:00:01', '2026-07-01 12:00', 'ab')
-- 659
INSERT INTO chk1 VALUES (3, '2026-07-01 12:00', '2026-07-01 12:00', 'b')
-- 660
INSERT INTO chk1 VALUES (4, '2026-07-01 12:00', NULL, 'ab')
-- 661
INSERT INTO chk1 VALUES (5, '2026-07-01 12:00', '2026-07-01 13:00', 'ab')
-- 662
UPDATE chk1 SET p = '2026-07-01 13:00:00' WHERE id = 5
-- 663
UPDATE chk1 SET p = '2026-07-01 13:00:01' WHERE id = 5
-- 664
UPDATE chk1 SET w = w - interval '1 second' WHERE id = 1
-- 665
SELECT 'CK1', id, p, w FROM chk1 ORDER BY id
-- 666
SET TIME ZONE 'UTC'
-- 667
INSERT INTO chk1 VALUES (6, '2026-07-01 12:00', '2026-07-01 12:00', 'ab')
-- 668
INSERT INTO chk1 VALUES (7, '2026-07-01 12:00:01', '2026-07-01 12:00', 'ab')
-- 669
CREATE TABLE chk2 (id int PRIMARY KEY, p timestamp, w timestamptz, d date, name text, CONSTRAINT chk2_c CHECK (p >= w AND name LIKE 'a%'), CONSTRAINT chk2_d CHECK (w >= '2026-01-01 12:00' AND name NOT LIKE '%z'))
-- 670
SET TIME ZONE :'zone'
-- 671
INSERT INTO chk1 VALUES (8, '2026-07-01 12:00', '2026-07-01 12:00', 'ab')
-- 672
INSERT INTO chk1 VALUES (9, '2026-07-01 12:00:01', '2026-07-01 12:00', 'ab')
-- 673
INSERT INTO chk2 VALUES (1, '2026-07-01 12:00', '2026-07-01 12:00', '2026-07-01', 'ab')
-- 674
INSERT INTO chk2 VALUES (2, '2026-07-01 11:59:59', '2026-07-01 12:00', '2026-07-01', 'ab')
-- 675
INSERT INTO chk2 VALUES (3, '2027-01-01 12:00', '2026-01-01 12:00+00', '2026-07-01', 'ab')
-- 676
INSERT INTO chk2 VALUES (4, '2027-01-01 12:00', '2026-01-01 11:59:59+00', '2026-07-01', 'ab')
-- 677
SELECT 'CK2', id, p, w FROM chk2 ORDER BY id
-- 678
ALTER TABLE chk2 ADD CONSTRAINT chk2_e CHECK (p >= w AND name LIKE '%b')
-- 679
ALTER TABLE chk2 ADD CONSTRAINT chk2_f CHECK (p > w AND name LIKE '%b')
-- 680
CREATE TABLE chk3 (id int PRIMARY KEY, w timestamptz, d date, name text, CHECK (d <= w AND name LIKE 'a%'))
-- 681
INSERT INTO chk3 VALUES (1, '2026-07-01 00:00', '2026-07-01', 'ab')
-- 682
INSERT INTO chk3 VALUES (2, '2026-06-30 23:59:59', '2026-07-01', 'ab')
-- 683
SELECT 'CK3', id, w, d FROM chk3 ORDER BY id
-- 684
CREATE TABLE seen (id int PRIMARY KEY, w timestamptz)
-- 685
INSERT INTO seen VALUES (1, '2026-07-01 12:00'), (2, '2026-07-02 00:00'), (3, '2026-07-02 12:00'), (4, '2026-07-03 00:00')
-- 686
CREATE VIEW seen_v1 AS SELECT * FROM (SELECT to_char(w, 'YYYY-MM-DD') AS w, id FROM seen) s WHERE w = '2026-07-02'
-- 687
SELECT 'VW1', id, w FROM seen_v1 ORDER BY id
-- 688
CREATE VIEW seen_v2 AS WITH c(w, id) AS (SELECT to_char(w, 'YYYY-MM-DD'), id FROM seen) SELECT id, w FROM c WHERE w = '2026-07-02'
-- 689
SELECT 'VW2', id, w FROM seen_v2 ORDER BY id
-- 690
CREATE VIEW seen_v3 AS SELECT to_char(w, 'YYYY-MM-DD') AS w, id FROM seen WHERE w >= '2026-07-02'
-- 691
SELECT 'VW3', id, w FROM seen_v3 ORDER BY id
-- 692
CREATE VIEW seen_v4 AS SELECT id, w FROM seen_v3 WHERE w = '2026-07-02'
-- 693
SELECT 'VW4', id, w FROM seen_v4 ORDER BY id
-- 694
CREATE VIEW seen_v5 AS SELECT id, w FROM (SELECT seen.w AS w, id FROM seen) s WHERE w >= '2026-07-02'
-- 695
SELECT 'VW5', id FROM seen_v5 ORDER BY id
-- 696
CREATE VIEW seen_v6 AS SELECT id, w FROM (SELECT w::date, id FROM seen) s WHERE w = '2026-07-02'
-- 697
SELECT 'VW6', id, w FROM seen_v6 ORDER BY id
-- 698
SET TIME ZONE 'UTC'
-- 699
SELECT 'VW7', id, w FROM seen_v1 ORDER BY id
-- 700
SELECT 'VW8', id FROM seen_v3 ORDER BY id
-- 701
SELECT 'VW9', id FROM seen_v5 ORDER BY id
-- 702
CREATE VIEW seen_u1 AS SELECT * FROM (SELECT to_char(w, 'YYYY-MM-DD') AS w, id FROM seen) s WHERE w = '2026-07-02'
-- 703
CREATE VIEW seen_u2 AS WITH c(w, id) AS (SELECT to_char(w, 'YYYY-MM-DD'), id FROM seen) SELECT id, w FROM c WHERE w = '2026-07-02'
-- 704
CREATE VIEW seen_u3 AS SELECT to_char(w, 'YYYY-MM-DD') AS w, id FROM seen WHERE w >= '2026-07-02'
-- 705
CREATE VIEW seen_u4 AS SELECT id, w FROM seen_u3 WHERE w = '2026-07-02'
-- 706
CREATE VIEW seen_u5 AS SELECT id, w FROM (SELECT seen.w AS w, id FROM seen) s WHERE w >= '2026-07-02'
-- 707
CREATE VIEW seen_u6 AS SELECT id, w FROM (SELECT w::date, id FROM seen) s WHERE w = '2026-07-02'
-- 708
SET TIME ZONE :'zone'
-- 709
SELECT 'UW1', id, w FROM seen_u1 ORDER BY id
-- 710
SELECT 'UW2', id, w FROM seen_u2 ORDER BY id
-- 711
SELECT 'UW3', id, w FROM seen_u3 ORDER BY id
-- 712
SELECT 'UW4', id, w FROM seen_u4 ORDER BY id
-- 713
SELECT 'UW5', id FROM seen_u5 ORDER BY id
-- 714
SELECT 'UW6', id, w FROM seen_u6 ORDER BY id
-- 715
SET TIME ZONE 'UTC'
-- 716
CREATE TABLE cat1 (id int, aw timestamptz[], ap timestamp[])
-- 717
INSERT INTO cat1 VALUES (1, '{2026-07-01 10:00+00}', '{2026-07-01 10:00}')
-- 718
CREATE TABLE rng1 (id int, rw tstzrange, rp tsrange)
-- 719
INSERT INTO rng1 VALUES (1, '[2026-07-01 10:00+00,2026-07-01 12:00+00)', '[2026-07-01 10:00,2026-07-01 12:00)'), (2, '[2026-07-01 07:00+00,2026-07-01 09:00+00)', '[2026-07-01 07:00,2026-07-01 09:00)'), (3, '[2026-07-01 04:30+00,2026-07-01 06:30+00)', '[2026-07-01 13:00,2026-07-01 15:00)'), (4, '[2026-07-01 13:00+00,2026-07-01 15:00+00)', NULL)
-- 720
SET TIME ZONE :'zone'
-- 721
SELECT 'V1', aw || '{2026-07-01 12:00}', '{2026-07-01 12:00}' || aw FROM cat1
-- 722
SELECT 'V2', ap || '{2026-07-01 12:00}', '{2026-07-01 12:00+09}' || ap FROM cat1
-- 723
SELECT 'V3', aw || '{2026-07-01 12:00+00,NULL}', array_length(aw || '{2026-07-01 12:00}', 1) FROM cat1
-- 724
SELECT 'V4', aw || '{x}' FROM cat1
-- 725
SELECT 'V5', id FROM rng1 WHERE rp @> '2026-07-01 11:00'::timestamp ORDER BY id
-- 726
SELECT 'V6', id FROM rng1 WHERE rw @> '2026-07-01 11:00'::timestamptz ORDER BY id
-- 727
SELECT 'V7', id FROM rng1 WHERE rw @> '2026-07-01 11:00+00'::timestamptz ORDER BY id
-- 728
SELECT 'V8', id FROM rng1 WHERE rp @> '2026-07-01 11:00+05'::timestamp ORDER BY id
-- 729
UPDATE cat1 SET aw = aw || '{2026-07-01 12:00}', ap = ap || '{2026-07-01 12:00}'
-- 730
SELECT 'V9', aw, ap FROM cat1
