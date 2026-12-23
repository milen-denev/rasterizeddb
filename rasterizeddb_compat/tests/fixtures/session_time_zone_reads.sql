-- setup0
SET TIME ZONE 'UTC'
-- setup1
CREATE TABLE r (id int PRIMARY KEY, w timestamptz, p timestamp, d date, g int, t text)
-- setup2
CREATE TABLE c (id int, w timestamptz, p timestamp, d date, g int, t text) USING columnar
-- setup3
CREATE TABLE q (id int, w timestamptz, p timestamp, d date, g int, t text) PARTITION BY RANGE (w)
-- setup4
CREATE TABLE q1 PARTITION OF q FOR VALUES FROM (MINVALUE) TO ('2026-07-01 00:00+00')
-- setup5
CREATE TABLE q2 PARTITION OF q FOR VALUES FROM ('2026-07-01 00:00+00') TO ('2026-10-25 01:00+00')
-- setup6
CREATE TABLE q3 PARTITION OF q FOR VALUES FROM ('2026-10-25 01:00+00') TO (MAXVALUE)
-- setup7
CREATE TABLE q4 PARTITION OF q DEFAULT
-- setup8
INSERT INTO r VALUES (1,'2026-07-01 10:00+00','2026-07-01 10:00','2026-07-01',1,'2026-07-01 10:00'),(2,'2026-06-30 22:30+00','2026-07-01 13:00','2026-06-30',1,'2026-07-01 13:00'),(3,'2026-07-01 13:00+00','2026-07-01 07:30','2026-07-01',1,'2026-07-01 10:00+00'),(4,'2026-07-01 07:00+00','2026-07-01 15:30','2026-07-02',2,'2026-07-01'),(5,'2026-03-29 00:30+00','2026-03-29 03:30','2026-03-29',2,'2026-03-29 03:30'),(6,'2026-03-29 01:30+00','2026-03-29 04:30','2026-03-28',2,'2026-03-29 04:30'),(7,'2026-10-25 00:30+00','2026-10-25 03:30','2026-10-25',3,'2026-10-25 03:30'),(8,'2026-10-25 01:30+00','2026-10-25 02:30','2026-10-24',3,'2026-10-25 01:30+00'),(9,'2026-03-08 05:15+00','2026-03-08 02:15','2026-03-08',3,'2026-03-08 02:15'),(10,'2026-03-08 05:45+00','2026-03-08 03:15','2026-03-07',4,'2026-03-08 03:15'),(11,'2026-11-01 03:45+00','2026-11-01 01:15','2026-11-01',4,'2026-11-01 01:15'),(12,'2026-11-01 04:45+00','2026-11-01 00:15','2026-10-31',4,'2026-11-01 04:45+00'),(13,NULL,'2026-07-01 00:00','2026-07-01',5,NULL),(14,'2026-01-15 21:00+00',NULL,NULL,5,'2026-01-15 23:00'),(15,'2026-06-30 21:00+00','2026-06-30 21:00:00.123456','2026-06-30',5,'2026-07-01 00:00')
-- setup9
INSERT INTO c SELECT * FROM r
-- setup10
INSERT INTO q SELECT * FROM r
-- setup11
CREATE TABLE ri (w timestamptz PRIMARY KEY, id int, p timestamp)
-- setup12
INSERT INTO ri SELECT w, id, p FROM r WHERE w IS NOT NULL
-- setup13
CREATE TABLE rp (p timestamp PRIMARY KEY, id int, w timestamptz)
-- setup14
INSERT INTO rp SELECT p, id, w FROM r WHERE p IS NOT NULL
-- setup15
CREATE TABLE rs (id int PRIMARY KEY, w timestamptz, p timestamp)
-- setup16
INSERT INTO rs SELECT id, w, p FROM r
-- setup17
CREATE INDEX rs_w ON rs (w)
-- setup18
CREATE INDEX rs_p ON rs (p)
-- setup19
CREATE TABLE br (id int PRIMARY KEY, w timestamptz, p timestamp)
-- setup20
INSERT INTO br SELECT i, '2026-01-01 00:00+00'::timestamptz + i * interval '30 minutes', '2026-01-01 00:00'::timestamp + i * interval '30 minutes' FROM generate_series(0, 17519) i
-- setup21
CREATE TABLE bc (id int, w timestamptz, p timestamp) USING columnar
-- setup22
INSERT INTO bc SELECT * FROM br
-- setup23
CREATE INDEX br_w ON br (w)
-- setup24
CREATE TABLE qp (id int, w timestamptz, p timestamp) PARTITION BY RANGE (p)
-- setup25
CREATE TABLE qp1 PARTITION OF qp FOR VALUES FROM (MINVALUE) TO ('2026-07-01 00:00')
-- setup26
CREATE TABLE qp2 PARTITION OF qp FOR VALUES FROM ('2026-07-01 00:00') TO ('2026-07-01 12:00')
-- setup27
CREATE TABLE qp3 PARTITION OF qp FOR VALUES FROM ('2026-07-01 12:00') TO (MAXVALUE)
-- setup28
INSERT INTO qp SELECT id, w, p FROM r WHERE p IS NOT NULL
-- setup29
CREATE TABLE inf (id int, w timestamptz, p timestamp, d date)
-- setup30
INSERT INTO inf VALUES (3,'2026-07-01 10:00+00','2026-07-01 10:00','2026-07-01'),(4,'0044-03-15 12:00+00 BC','0044-03-15 12:00 BC','0044-03-15 BC')
-- setup31
INSERT INTO inf VALUES (6,'1883-01-01 12:00+00','1883-01-01 12:00','1883-01-01'),(7,'2060-07-01 12:00+00','2060-07-01 12:00','2060-07-01')
-- setup32
CREATE TABLE infc (id int, w timestamptz, p timestamp, d date) USING columnar
-- setup33
INSERT INTO infc SELECT * FROM inf
-- setup34
CREATE TABLE nw (id int PRIMARY KEY, w timestamptz, p timestamp, d date)
-- setup35
INSERT INTO nw SELECT i, now() + i * interval '1 hour' + interval '10 minutes', now()::timestamp + i * interval '1 hour' + interval '10 minutes', current_date + i FROM generate_series(-30, 30) i
-- setup36
CREATE TABLE nwc (id int, w timestamptz, p timestamp, d date) USING columnar
-- setup37
INSERT INTO nwc SELECT * FROM nw
-- setup38
CREATE FUNCTION day_of(timestamptz) RETURNS date LANGUAGE sql STABLE AS 'SELECT $1::date'
-- setup39
CREATE FUNCTION wall_of(x timestamptz) RETURNS text LANGUAGE plpgsql STABLE AS 'BEGIN RETURN x::timestamp::text; END'
-- setup40
CREATE FUNCTION later(x timestamptz, y timestamp) RETURNS boolean LANGUAGE plpgsql STABLE AS 'BEGIN IF x > y THEN RETURN true; END IF; RETURN false; END'
-- setup41
CREATE VIEW vw AS SELECT id, w, p, w::date AS wd, w::timestamp AS wp, p::timestamptz AS pw FROM r
-- set.UTC
SET TIME ZONE 'UTC'
-- cmp24.q.UTC
SELECT id FROM q WHERE w >= '2026-07-01' ORDER BY id
-- cmp25.q.UTC
SELECT id FROM q WHERE w >= date '2026-07-01' ORDER BY id
-- cmp27.r.UTC
SELECT id FROM r WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp27.q.UTC
SELECT id FROM q WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp29.r.UTC
SELECT id FROM r WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp29.q.UTC
SELECT id FROM q WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp31.r.UTC
SELECT id FROM r WHERE d = '2026-06-30 21:00+00'::timestamptz ORDER BY id
-- cmp31.q.UTC
SELECT id FROM q WHERE d = '2026-06-30 21:00+00'::timestamptz ORDER BY id
-- cmp32.q.UTC
SELECT id FROM q WHERE w BETWEEN '2026-07-01 00:00' AND '2026-07-01 12:00' ORDER BY id
-- cmp35.q.UTC
SELECT id FROM q WHERE w BETWEEN date '2026-07-01' AND date '2026-07-02' ORDER BY id
-- cmp36.q.UTC
SELECT id FROM q WHERE w BETWEEN timestamp '2026-07-01 00:00' AND timestamp '2026-07-01 12:00' ORDER BY id
-- cmp37.r.UTC
SELECT id FROM r WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp37.q.UTC
SELECT id FROM q WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp42.r.UTC
SELECT id FROM r WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.c.UTC
SELECT id FROM c WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.q.UTC
SELECT id FROM q WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp43.r.UTC
SELECT id FROM r WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.c.UTC
SELECT id FROM c WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.q.UTC
SELECT id FROM q WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp47.c.UTC
SELECT id FROM c WHERE p = ANY(ARRAY[timestamptz '2026-07-01 10:00+00']) ORDER BY id
-- cmp53.r.UTC
SELECT id FROM r WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp53.q.UTC
SELECT id FROM q WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp98.q.UTC
SELECT count(*) FROM q WHERE w >= '2026-07-01'
-- cmp99.q.UTC
SELECT count(*) FROM q WHERE w >= '2026-07-01' AND w < '2026-07-02'
-- cmp102.r.UTC
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- cmp102.c.UTC
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- cmp102.q.UTC
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- sub1.r.UTC
SELECT id FROM r WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.c.UTC
SELECT id FROM c WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.q.UTC
SELECT id FROM q WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub2.r.UTC
SELECT id FROM r WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.c.UTC
SELECT id FROM c WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.q.UTC
SELECT id FROM q WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub3.r.UTC
SELECT id FROM r WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.c.UTC
SELECT id FROM c WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.q.UTC
SELECT id FROM q WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub5.c.UTC
SELECT id FROM c WHERE w IN (SELECT d FROM r) ORDER BY id
-- sub6.r.UTC
SELECT id FROM r WHERE d IN (SELECT w FROM r) ORDER BY id
-- sub6.c.UTC
SELECT id FROM c WHERE d IN (SELECT w FROM r) ORDER BY id
-- sub6.q.UTC
SELECT id FROM q WHERE d IN (SELECT w FROM r) ORDER BY id
-- sub10.r.UTC
SELECT id FROM r WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.c.UTC
SELECT id FROM c WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.q.UTC
SELECT id FROM q WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub11.r.UTC
SELECT id FROM r WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub11.c.UTC
SELECT id FROM c WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub11.q.UTC
SELECT id FROM q WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.r.UTC
SELECT id FROM r WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.c.UTC
SELECT id FROM c WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.q.UTC
SELECT id FROM q WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub13.r.UTC
SELECT id FROM r WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub13.q.UTC
SELECT id FROM q WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub14.r.UTC
SELECT id FROM r WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.c.UTC
SELECT id FROM c WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.q.UTC
SELECT id FROM q WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub16.r.UTC
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.c.UTC
SELECT id FROM c a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.q.UTC
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.r.UTC
SELECT id FROM r a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.c.UTC
SELECT id FROM c a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.q.UTC
SELECT id FROM q a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub18.r.UTC
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub18.q.UTC
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub27.r.UTC
SELECT id FROM r WHERE w > (SELECT avg(id) * interval '0 s' + max(p) FROM r WHERE g = 1) ORDER BY id
-- sub27.q.UTC
SELECT id FROM q WHERE w > (SELECT avg(id) * interval '0 s' + max(p) FROM r WHERE g = 1) ORDER BY id
-- sub30.r.UTC
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM r a ORDER BY id
-- sub30.c.UTC
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM c a ORDER BY id
-- sub30.q.UTC
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM q a ORDER BY id
-- sub31.r.UTC
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM r a ORDER BY id
-- sub31.c.UTC
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM c a ORDER BY id
-- sub31.q.UTC
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM q a ORDER BY id
-- sub38.r.UTC
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM r ORDER BY id
-- sub38.c.UTC
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM c ORDER BY id
-- sub38.q.UTC
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM q ORDER BY id
-- sub47.r.UTC
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM r) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- sub47.q.UTC
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM q) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- join1.c.UTC
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join2.c.UTC
SELECT a.id, b.id FROM c a JOIN c b ON b.p = a.w AND a.g = b.g ORDER BY 1, 2
-- join4.c.UTC
SELECT a.id, b.id FROM c a JOIN r b ON a.w = b.p ORDER BY 1, 2
-- join5.c.UTC
SELECT a.id, b.id FROM r a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join6.r.UTC
SELECT a.id, b.id FROM r a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join6.c.UTC
SELECT a.id, b.id FROM c a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join6.q.UTC
SELECT a.id, b.id FROM q a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join7.c.UTC
SELECT a.id, b.id FROM c a JOIN ri b ON a.p = b.w ORDER BY 1, 2
-- join8.c.UTC
SELECT a.id, b.id FROM c a JOIN rs b ON a.p = b.w ORDER BY 1, 2
-- join10.c.UTC
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.d ORDER BY 1, 2
-- join15.c.UTC
SELECT a.id, b.id FROM c a JOIN c b ON date_trunc('day', a.w) = b.d AND a.g = 1 ORDER BY 1, 2
-- join16.r.UTC
SELECT a.id, b.id FROM r a JOIN r b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join16.q.UTC
SELECT a.id, b.id FROM q a JOIN q b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join17.c.UTC
SELECT a.id, b.id FROM c a LEFT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join18.c.UTC
SELECT a.id, b.id FROM c a RIGHT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join19.c.UTC
SELECT a.id, b.id FROM c a FULL JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join21.c.UTC
SELECT a.id, b.id FROM c a, c b WHERE a.w = b.p ORDER BY 1, 2
-- join24.c.UTC
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join26.c.UTC
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a FULL JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join27.c.UTC
SELECT i, j, k FROM (SELECT id AS i, w AS k FROM c) a NATURAL JOIN (SELECT id AS j, p AS k FROM c) b ORDER BY 1, 2
-- join28.c.UTC
SELECT a.id, b.id FROM (SELECT id, w AS k, g FROM c) a JOIN (SELECT id, p AS k, g FROM c) b USING (k, g) ORDER BY 1, 2
-- join29.r.UTC
SELECT a.id, l.id, l.p FROM r a, LATERAL (SELECT b.id, b.p FROM r b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join29.q.UTC
SELECT a.id, l.id, l.p FROM q a, LATERAL (SELECT b.id, b.p FROM q b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join30.r.UTC
SELECT a.id, l.n FROM r a LEFT JOIN LATERAL (SELECT count(*) AS n FROM r b WHERE b.p = a.w) l ON true ORDER BY 1
-- join30.q.UTC
SELECT a.id, l.n FROM q a LEFT JOIN LATERAL (SELECT count(*) AS n FROM q b WHERE b.p = a.w) l ON true ORDER BY 1
-- join32.c.UTC
SELECT a.id, b.id, c.id FROM c a JOIN c b ON a.w = b.p JOIN c c ON c.id = b.id AND c.p = a.w ORDER BY 1, 2
-- join34.r.UTC
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM r a JOIN r b ON a.id = b.id ORDER BY 1
-- join34.q.UTC
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM q a JOIN q b ON a.id = b.id ORDER BY 1
-- join37.c.UTC
SELECT count(*), min(a.w), max(b.p) FROM c a JOIN c b ON a.w = b.p
-- set1.r.UTC
SELECT w FROM r UNION SELECT p FROM r ORDER BY 1
-- set1.c.UTC
SELECT w FROM c UNION SELECT p FROM c ORDER BY 1
-- set1.q.UTC
SELECT w FROM q UNION SELECT p FROM q ORDER BY 1
-- set3.r.UTC
SELECT w FROM r UNION ALL SELECT p FROM r ORDER BY 1
-- set3.c.UTC
SELECT w FROM c UNION ALL SELECT p FROM c ORDER BY 1
-- set3.q.UTC
SELECT w FROM q UNION ALL SELECT p FROM q ORDER BY 1
-- set4.c.UTC
SELECT w FROM c UNION SELECT d FROM c ORDER BY 1
-- set7.r.UTC
SELECT w FROM r INTERSECT SELECT p FROM r ORDER BY 1
-- set7.c.UTC
SELECT w FROM c INTERSECT SELECT p FROM c ORDER BY 1
-- set7.q.UTC
SELECT w FROM q INTERSECT SELECT p FROM q ORDER BY 1
-- set8.r.UTC
SELECT w FROM r EXCEPT SELECT p FROM r ORDER BY 1
-- set8.c.UTC
SELECT w FROM c EXCEPT SELECT p FROM c ORDER BY 1
-- set8.q.UTC
SELECT w FROM q EXCEPT SELECT p FROM q ORDER BY 1
-- set10.r.UTC
SELECT id, w FROM r WHERE id < 3 UNION ALL SELECT id, p FROM r WHERE id < 3 ORDER BY 1, 2
-- set10.c.UTC
SELECT id, w FROM c WHERE id < 3 UNION ALL SELECT id, p FROM c WHERE id < 3 ORDER BY 1, 2
-- set10.q.UTC
SELECT id, w FROM q WHERE id < 3 UNION ALL SELECT id, p FROM q WHERE id < 3 ORDER BY 1, 2
-- set11.c.UTC
SELECT w FROM c WHERE id < 3 UNION SELECT p FROM c WHERE id < 3 UNION SELECT d FROM c WHERE id < 3 ORDER BY 1
-- set14.r.UTC
SELECT x.w FROM (SELECT w FROM r UNION SELECT p FROM r) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.c.UTC
SELECT x.w FROM (SELECT w FROM c UNION SELECT p FROM c) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.q.UTC
SELECT x.w FROM (SELECT w FROM q UNION SELECT p FROM q) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set15.r.UTC
SELECT count(*), min(w), max(w) FROM (SELECT w FROM r UNION SELECT p FROM r) x
-- set15.c.UTC
SELECT count(*), min(w), max(w) FROM (SELECT w FROM c UNION SELECT p FROM c) x
-- set15.q.UTC
SELECT count(*), min(w), max(w) FROM (SELECT w FROM q UNION SELECT p FROM q) x
-- set18.r.UTC
WITH x AS (SELECT id, w FROM r UNION ALL SELECT id, p FROM r) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.c.UTC
WITH x AS (SELECT id, w FROM c UNION ALL SELECT id, p FROM c) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.q.UTC
WITH x AS (SELECT id, w FROM q UNION ALL SELECT id, p FROM q) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set21.r.UTC
SELECT DISTINCT extract(hour from w) FROM r ORDER BY 1
-- set21.q.UTC
SELECT DISTINCT extract(hour from w) FROM q ORDER BY 1
-- grp18.r.UTC
SELECT g, count(*) FROM r GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp18.q.UTC
SELECT g, count(*) FROM q GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp20.r.UTC
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM r GROUP BY g ORDER BY g
-- grp20.q.UTC
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM q GROUP BY g ORDER BY g
-- grp42.r.UTC
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM r GROUP BY 1 ORDER BY 1
-- grp42.c.UTC
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM c GROUP BY 1 ORDER BY 1
-- grp42.q.UTC
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM q GROUP BY 1 ORDER BY 1
-- win5.r.UTC
SELECT id FROM r ORDER BY extract(hour from w), id
-- win5.q.UTC
SELECT id FROM q ORDER BY extract(hour from w), id
-- win17.r.UTC
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM r ORDER BY id
-- win17.q.UTC
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM q ORDER BY id
-- fn26.r.UTC
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM r ORDER BY id
-- fn26.q.UTC
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM q ORDER BY id
-- fn30.r.UTC
SELECT id, 'x' || p FROM r ORDER BY id
-- fn30.q.UTC
SELECT id, 'x' || p FROM q ORDER BY id
-- fn42.r.UTC
SELECT id, to_json(p) FROM r ORDER BY id
-- fn42.c.UTC
SELECT id, to_json(p) FROM c ORDER BY id
-- fn42.q.UTC
SELECT id, to_json(p) FROM q ORDER BY id
-- fn47.r.UTC
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM r ORDER BY id
-- fn47.c.UTC
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM c ORDER BY id
-- fn47.q.UTC
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM q ORDER BY id
-- fn51.r.UTC
SELECT id, extract(minute from w) FROM r ORDER BY id
-- fn51.q.UTC
SELECT id, extract(minute from w) FROM q ORDER BY id
-- fn52.r.UTC
SELECT id, extract(hour from w) FROM r ORDER BY id
-- fn52.q.UTC
SELECT id, extract(hour from w) FROM q ORDER BY id
-- fn53.r.UTC
SELECT id, extract(day from w) FROM r ORDER BY id
-- fn53.q.UTC
SELECT id, extract(day from w) FROM q ORDER BY id
-- fn54.r.UTC
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM r ORDER BY id
-- fn54.c.UTC
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM c ORDER BY id
-- fn54.q.UTC
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM q ORDER BY id
-- fn55.r.UTC
SELECT id, extract(month from w) FROM r ORDER BY id
-- fn55.q.UTC
SELECT id, extract(month from w) FROM q ORDER BY id
-- fn57.r.UTC
SELECT id, extract(quarter from w) FROM r ORDER BY id
-- fn57.q.UTC
SELECT id, extract(quarter from w) FROM q ORDER BY id
-- fn63.r.UTC
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM r ORDER BY id
-- fn63.c.UTC
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM c ORDER BY id
-- fn63.q.UTC
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM q ORDER BY id
-- fn64.r.UTC
SELECT id, extract(dow from w) FROM r ORDER BY id
-- fn64.q.UTC
SELECT id, extract(dow from w) FROM q ORDER BY id
-- fn65.r.UTC
SELECT id, extract(isodow from w) FROM r ORDER BY id
-- fn65.c.UTC
SELECT id, extract(isodow from w) FROM c ORDER BY id
-- fn65.q.UTC
SELECT id, extract(isodow from w) FROM q ORDER BY id
-- fn66.r.UTC
SELECT id, extract(doy from w) FROM r ORDER BY id
-- fn66.q.UTC
SELECT id, extract(doy from w) FROM q ORDER BY id
-- fn67.r.UTC
SELECT id, extract(julian from w) FROM r ORDER BY id
-- fn67.c.UTC
SELECT id, extract(julian from w) FROM c ORDER BY id
-- fn67.q.UTC
SELECT id, extract(julian from w) FROM q ORDER BY id
-- fn69.r.UTC
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM r ORDER BY id
-- fn69.c.UTC
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM c ORDER BY id
-- fn69.q.UTC
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM q ORDER BY id
-- fn70.r.UTC
SELECT id, extract(timezone from w) FROM r ORDER BY id
-- fn70.c.UTC
SELECT id, extract(timezone from w) FROM c ORDER BY id
-- fn70.q.UTC
SELECT id, extract(timezone from w) FROM q ORDER BY id
-- fn71.r.UTC
SELECT id, extract(timezone_hour from w) FROM r ORDER BY id
-- fn71.c.UTC
SELECT id, extract(timezone_hour from w) FROM c ORDER BY id
-- fn71.q.UTC
SELECT id, extract(timezone_hour from w) FROM q ORDER BY id
-- fn72.r.UTC
SELECT id, extract(timezone_minute from w) FROM r ORDER BY id
-- fn72.c.UTC
SELECT id, extract(timezone_minute from w) FROM c ORDER BY id
-- fn72.q.UTC
SELECT id, extract(timezone_minute from w) FROM q ORDER BY id
-- fn79.r.UTC
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM r ORDER BY id
-- fn79.c.UTC
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM c ORDER BY id
-- fn79.q.UTC
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM q ORDER BY id
-- fn85.r.UTC
SELECT id, date_part('julian', w) FROM r ORDER BY id
-- fn85.c.UTC
SELECT id, date_part('julian', w) FROM c ORDER BY id
-- fn85.q.UTC
SELECT id, date_part('julian', w) FROM q ORDER BY id
-- fn97.r.UTC
SELECT id, extract(hour from w + interval '1 day') FROM r ORDER BY id
-- fn97.q.UTC
SELECT id, extract(hour from w + interval '1 day') FROM q ORDER BY id
-- fn98.r.UTC
SELECT id, extract(day from coalesce(w, p)) FROM r ORDER BY id
-- fn98.q.UTC
SELECT id, extract(day from coalesce(w, p)) FROM q ORDER BY id
-- fn99.r.UTC
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM r ORDER BY id
-- fn99.q.UTC
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM q ORDER BY id
-- fn100.r.UTC
SELECT id, extract(hour from w) + 1 FROM r ORDER BY id
-- fn100.q.UTC
SELECT id, extract(hour from w) + 1 FROM q ORDER BY id
-- fn134.r.UTC
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM r ORDER BY id
-- fn134.c.UTC
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM c ORDER BY id
-- fn134.q.UTC
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM q ORDER BY id
-- fn136.r.UTC
SELECT id, date_bin('1 day', w, '2026-01-01') FROM r ORDER BY id
-- fn136.c.UTC
SELECT id, date_bin('1 day', w, '2026-01-01') FROM c ORDER BY id
-- fn136.q.UTC
SELECT id, date_bin('1 day', w, '2026-01-01') FROM q ORDER BY id
-- fn139.r.UTC
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM r ORDER BY id
-- fn139.c.UTC
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM c ORDER BY id
-- fn139.q.UTC
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM q ORDER BY id
-- fn140.r.UTC
SELECT id, age(w, p) FROM r ORDER BY id
-- fn140.c.UTC
SELECT id, age(w, p) FROM c ORDER BY id
-- fn140.q.UTC
SELECT id, age(w, p) FROM q ORDER BY id
-- fn141.r.UTC
SELECT id, age(p, w) FROM r ORDER BY id
-- fn141.c.UTC
SELECT id, age(p, w) FROM c ORDER BY id
-- fn141.q.UTC
SELECT id, age(p, w) FROM q ORDER BY id
-- fn218.r.UTC
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM r ORDER BY id
-- fn218.q.UTC
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM q ORDER BY id
-- fn219.r.UTC
SELECT id, nullif(w, p) FROM r ORDER BY id
-- fn219.q.UTC
SELECT id, nullif(w, p) FROM q ORDER BY id
-- fn220.r.UTC
SELECT id, nullif(p, w) FROM r ORDER BY id
-- fn220.q.UTC
SELECT id, nullif(p, w) FROM q ORDER BY id
-- fn246.r.UTC
SELECT id, ARRAY[p] FROM r ORDER BY id
-- fn246.c.UTC
SELECT id, ARRAY[p] FROM c ORDER BY id
-- fn246.q.UTC
SELECT id, ARRAY[p] FROM q ORDER BY id
-- fn247.r.UTC
SELECT id, ARRAY[w::timestamp, p] FROM r ORDER BY id
-- fn247.c.UTC
SELECT id, ARRAY[w::timestamp, p] FROM c ORDER BY id
-- fn247.q.UTC
SELECT id, ARRAY[w::timestamp, p] FROM q ORDER BY id
-- fn266.r.UTC
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM r ORDER BY id
-- fn266.c.UTC
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM c ORDER BY id
-- fn266.q.UTC
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM q ORDER BY id
-- fn267.r.UTC
SELECT id, tstzrange(w, w + interval '1 day') FROM r ORDER BY id
-- fn267.c.UTC
SELECT id, tstzrange(w, w + interval '1 day') FROM c ORDER BY id
-- fn267.q.UTC
SELECT id, tstzrange(w, w + interval '1 day') FROM q ORDER BY id
-- fn269.r.UTC
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM r ORDER BY id
-- fn269.c.UTC
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM c ORDER BY id
-- fn269.q.UTC
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM q ORDER BY id
-- more5.r.UTC
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- more5.c.UTC
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- more5.q.UTC
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- more6.r.UTC
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM r
-- more6.q.UTC
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM q
-- more7.r.UTC
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM r
-- more7.c.UTC
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM c
-- more7.q.UTC
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM q
-- more8.r.UTC
SELECT id FROM r WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.c.UTC
SELECT id FROM c WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.q.UTC
SELECT id FROM q WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more9.r.UTC
SELECT id FROM r WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more9.c.UTC
SELECT id FROM c WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more9.q.UTC
SELECT id FROM q WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more11.r.UTC
SELECT id FROM r WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more11.c.UTC
SELECT id FROM c WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more11.q.UTC
SELECT id FROM q WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more12.r.UTC
SELECT id FROM r WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more12.c.UTC
SELECT id FROM c WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more12.q.UTC
SELECT id FROM q WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more14.r.UTC
SELECT id FROM r WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.c.UTC
SELECT id FROM c WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.q.UTC
SELECT id FROM q WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more17.r.UTC
SELECT id FROM r WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more17.q.UTC
SELECT id FROM q WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more18.r.UTC
SELECT id FROM r WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more18.c.UTC
SELECT id FROM c WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more18.q.UTC
SELECT id FROM q WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more19.r.UTC
SELECT id FROM r WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more19.q.UTC
SELECT id FROM q WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more21.r.UTC
SELECT id FROM r WHERE d >= timestamptz '2026-06-30 00:00' + interval '1 day' ORDER BY id
-- more21.q.UTC
SELECT id FROM q WHERE d >= timestamptz '2026-06-30 00:00' + interval '1 day' ORDER BY id
-- more22.r.UTC
SELECT id FROM r WHERE d IN (timestamptz '2026-06-30 21:00+00', timestamptz '2026-07-01 00:00+00') ORDER BY id
-- more22.q.UTC
SELECT id FROM q WHERE d IN (timestamptz '2026-06-30 21:00+00', timestamptz '2026-07-01 00:00+00') ORDER BY id
-- more23.r.UTC
SELECT id FROM r WHERE d BETWEEN timestamptz '2026-06-30 21:00+00' AND timestamptz '2026-07-01 21:00+00' ORDER BY id
-- more23.q.UTC
SELECT id FROM q WHERE d BETWEEN timestamptz '2026-06-30 21:00+00' AND timestamptz '2026-07-01 21:00+00' ORDER BY id
-- more24.r.UTC
SELECT id FROM r WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more24.q.UTC
SELECT id FROM q WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more25.r.UTC
SELECT id FROM r WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more25.q.UTC
SELECT id FROM q WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.r.UTC
SELECT id FROM r WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.q.UTC
SELECT id FROM q WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more27.r.UTC
SELECT id FROM r WHERE w IS DISTINCT FROM p ORDER BY id
-- more27.q.UTC
SELECT id FROM q WHERE w IS DISTINCT FROM p ORDER BY id
-- more28.r.UTC
SELECT id FROM r WHERE nullif(w, p) IS NULL ORDER BY id
-- more28.q.UTC
SELECT id FROM q WHERE nullif(w, p) IS NULL ORDER BY id
-- more34.r.UTC
SELECT id FROM r WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more34.c.UTC
SELECT id FROM c WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more34.q.UTC
SELECT id FROM q WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more35.r.UTC
SELECT id FROM r WHERE date_bin('1 day', w, '2026-01-01') = '2026-07-01' ORDER BY id
-- more35.c.UTC
SELECT id FROM c WHERE date_bin('1 day', w, '2026-01-01') = '2026-07-01' ORDER BY id
-- more35.q.UTC
SELECT id FROM q WHERE date_bin('1 day', w, '2026-01-01') = '2026-07-01' ORDER BY id
-- more39.r.UTC
SELECT g, count(*) FROM r GROUP BY g HAVING max(p) >= timestamptz '2026-07-01 12:30+00' ORDER BY g
-- more39.q.UTC
SELECT g, count(*) FROM q GROUP BY g HAVING max(p) >= timestamptz '2026-07-01 12:30+00' ORDER BY g
-- more40.r.UTC
SELECT g, count(*) FROM r GROUP BY g HAVING min(p) <= min(w) ORDER BY g
-- more40.q.UTC
SELECT g, count(*) FROM q GROUP BY g HAVING min(p) <= min(w) ORDER BY g
-- more48.r.UTC
SELECT p || '' FROM r WHERE id < 4 ORDER BY id
-- more48.q.UTC
SELECT p || '' FROM q WHERE id < 4 ORDER BY id
-- more51.c.UTC
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p + interval '3 hours' ORDER BY 1, 2
-- more52.c.UTC
SELECT a.id, b.id FROM c a JOIN c b ON a.w - interval '1 hour' = b.p ORDER BY 1, 2
-- more54.c.UTC
SELECT a.id, b.id FROM c a JOIN c b ON coalesce(a.w, a.p) = b.p ORDER BY 1, 2
-- more55.r.UTC
SELECT a.id, b.id FROM r a JOIN r b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more55.q.UTC
SELECT a.id, b.id FROM q a JOIN q b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more56.c.UTC
SELECT a.id FROM c a LEFT JOIN c b ON a.w = b.p WHERE b.id IS NULL ORDER BY 1
-- const10.-.UTC
SELECT '2026-07-01 10:00+05'::timestamp, '2026-07-01 23:00+05'::date, '10:00'::timetz, '10:00+02'::timetz, timestamptz '2026-07-01 10:00', timestamp with time zone '2026-07-01 10:00'
-- const13.-.UTC
SELECT '10:00'::timetz
-- const54.-.UTC
SELECT extract(epoch from '2026-10-26'::timestamptz - '2026-10-25'::timestamptz), extract(epoch from '2026-10-26'::timestamptz), extract(epoch from '2026-10-26'::timestamp), extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const58.-.UTC
SELECT extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const128.-.UTC
SELECT '0044-03-15 12:00 BC'::timestamptz::date, extract(year from '0044-03-15 12:00 BC'::timestamptz), extract(timezone from '1800-01-01'::timestamptz), date_trunc('day', '1800-01-01 12:00'::timestamptz), to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF'), '1800-01-01 12:00'::timestamptz::timetz
-- const131.-.UTC
SELECT extract(timezone from '1800-01-01'::timestamptz)
-- const133.-.UTC
SELECT to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF')
-- const134.-.UTC
SELECT '1800-01-01 12:00'::timestamptz::timetz
-- const170.-.UTC
WITH RECURSIVE x(n, w) AS (SELECT 1, '2026-10-24 03:30'::timestamptz UNION ALL SELECT n + 1, w + interval '1 day' FROM x WHERE n < 4) SELECT n, w, w::date, extract(hour from w) FROM x ORDER BY n
-- const176.-.UTC
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange, tstzrange('2026-07-01','2026-07-02') @> timestamptz '2026-07-01 22:00+00', lower(tstzrange('2026-07-01','2026-07-02')), upper(tstzrange('2026-07-01','2026-07-02'))::date, tstzrange('2026-07-01','2026-07-02') && tstzrange('2026-07-01 23:00+00','2026-07-03')
-- const177.-.UTC
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange
-- const178.-.UTC
SELECT tstzrange('2026-07-01','2026-07-02') @> timestamptz '2026-07-01 22:00+00'
-- const181.-.UTC
SELECT tstzrange('2026-07-01','2026-07-02') && tstzrange('2026-07-01 23:00+00','2026-07-03')
-- const192.-.UTC
SELECT '{"2026-07-01 10:00"}'::timestamp[]::timestamptz[]
-- const207.-.UTC
SELECT extract(timezone_hour from '2026-01-01'::timestamptz)
-- const208.-.UTC
SELECT extract(timezone_minute from '2026-01-01'::timestamptz)
-- const276.-.UTC
SELECT id FROM ri WHERE w IN (SELECT p FROM r) ORDER BY id
-- const282.-.UTC
SELECT id FROM rp WHERE p = timestamptz '2026-07-01 10:00+00'
-- const284.-.UTC
SELECT id FROM rp WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY p
-- const285.-.UTC
SELECT id FROM rp WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 07:00+00') ORDER BY p
-- const293.-.UTC
SELECT id FROM rs WHERE p = timestamptz '2026-07-01 10:00+00'
-- const294.-.UTC
SELECT id FROM rs WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const301.-.UTC
SELECT count(*), min(id), max(id) FROM br WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const302.-.UTC
SELECT count(*), min(id), max(id) FROM bc WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const305.-.UTC
SELECT count(*), min(id), max(id) FROM br WHERE p >= timestamptz '2026-10-25 00:00+00'
-- const321.-.UTC
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN bc b ON a.w = b.p
-- const322.-.UTC
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN br b ON a.w = b.p
-- const323.-.UTC
SELECT count(*) FROM br WHERE w IN (SELECT p FROM bc)
-- const324.-.UTC
SELECT count(*) FROM bc WHERE w IN (SELECT p FROM br)
-- const327.-.UTC
SELECT id FROM q WHERE w >= '2026-07-01 00:00' AND w < '2026-07-01 03:00' ORDER BY id
-- const330.-.UTC
SELECT id FROM q WHERE w = timestamp '2026-07-01 01:30' ORDER BY id
-- const331.-.UTC
SELECT id FROM q WHERE w >= date '2026-07-01' AND w < date '2026-07-02' ORDER BY id
-- const332.-.UTC
SELECT id FROM q WHERE w BETWEEN timestamp '2026-07-01' AND timestamp '2026-07-01 09:00' ORDER BY id
-- const335.-.UTC
SELECT id FROM qp WHERE p >= timestamptz '2026-07-01 00:00+00' ORDER BY id
-- const336.-.UTC
SELECT id FROM qp WHERE p < timestamptz '2026-07-01 10:01+00' ORDER BY id
-- const337.-.UTC
SELECT id FROM qp WHERE p = timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const351.-.UTC
EXECUTE s2('2026-07-01 10:00')
-- set.Sofia
SET TIME ZONE 'Europe/Sofia'
-- cmp24.q.Sofia
SELECT id FROM q WHERE w >= '2026-07-01' ORDER BY id
-- cmp25.q.Sofia
SELECT id FROM q WHERE w >= date '2026-07-01' ORDER BY id
-- cmp27.r.Sofia
SELECT id FROM r WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp27.q.Sofia
SELECT id FROM q WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp29.r.Sofia
SELECT id FROM r WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp29.q.Sofia
SELECT id FROM q WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp31.r.Sofia
SELECT id FROM r WHERE d = '2026-06-30 21:00+00'::timestamptz ORDER BY id
-- cmp31.q.Sofia
SELECT id FROM q WHERE d = '2026-06-30 21:00+00'::timestamptz ORDER BY id
-- cmp32.q.Sofia
SELECT id FROM q WHERE w BETWEEN '2026-07-01 00:00' AND '2026-07-01 12:00' ORDER BY id
-- cmp35.q.Sofia
SELECT id FROM q WHERE w BETWEEN date '2026-07-01' AND date '2026-07-02' ORDER BY id
-- cmp36.q.Sofia
SELECT id FROM q WHERE w BETWEEN timestamp '2026-07-01 00:00' AND timestamp '2026-07-01 12:00' ORDER BY id
-- cmp37.r.Sofia
SELECT id FROM r WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp37.q.Sofia
SELECT id FROM q WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp42.r.Sofia
SELECT id FROM r WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.c.Sofia
SELECT id FROM c WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.q.Sofia
SELECT id FROM q WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp43.r.Sofia
SELECT id FROM r WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.c.Sofia
SELECT id FROM c WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.q.Sofia
SELECT id FROM q WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp47.c.Sofia
SELECT id FROM c WHERE p = ANY(ARRAY[timestamptz '2026-07-01 10:00+00']) ORDER BY id
-- cmp53.r.Sofia
SELECT id FROM r WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp53.q.Sofia
SELECT id FROM q WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp98.q.Sofia
SELECT count(*) FROM q WHERE w >= '2026-07-01'
-- cmp99.q.Sofia
SELECT count(*) FROM q WHERE w >= '2026-07-01' AND w < '2026-07-02'
-- cmp102.r.Sofia
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- cmp102.c.Sofia
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- cmp102.q.Sofia
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- sub1.r.Sofia
SELECT id FROM r WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.c.Sofia
SELECT id FROM c WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.q.Sofia
SELECT id FROM q WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub2.r.Sofia
SELECT id FROM r WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.c.Sofia
SELECT id FROM c WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.q.Sofia
SELECT id FROM q WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub3.r.Sofia
SELECT id FROM r WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.c.Sofia
SELECT id FROM c WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.q.Sofia
SELECT id FROM q WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub5.c.Sofia
SELECT id FROM c WHERE w IN (SELECT d FROM r) ORDER BY id
-- sub6.r.Sofia
SELECT id FROM r WHERE d IN (SELECT w FROM r) ORDER BY id
-- sub6.c.Sofia
SELECT id FROM c WHERE d IN (SELECT w FROM r) ORDER BY id
-- sub6.q.Sofia
SELECT id FROM q WHERE d IN (SELECT w FROM r) ORDER BY id
-- sub10.r.Sofia
SELECT id FROM r WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.c.Sofia
SELECT id FROM c WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.q.Sofia
SELECT id FROM q WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub11.r.Sofia
SELECT id FROM r WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub11.c.Sofia
SELECT id FROM c WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub11.q.Sofia
SELECT id FROM q WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.r.Sofia
SELECT id FROM r WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.c.Sofia
SELECT id FROM c WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.q.Sofia
SELECT id FROM q WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub13.r.Sofia
SELECT id FROM r WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub13.q.Sofia
SELECT id FROM q WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub14.r.Sofia
SELECT id FROM r WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.c.Sofia
SELECT id FROM c WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.q.Sofia
SELECT id FROM q WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub16.r.Sofia
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.c.Sofia
SELECT id FROM c a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.q.Sofia
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.r.Sofia
SELECT id FROM r a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.c.Sofia
SELECT id FROM c a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.q.Sofia
SELECT id FROM q a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub18.r.Sofia
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub18.q.Sofia
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub27.r.Sofia
SELECT id FROM r WHERE w > (SELECT avg(id) * interval '0 s' + max(p) FROM r WHERE g = 1) ORDER BY id
-- sub27.q.Sofia
SELECT id FROM q WHERE w > (SELECT avg(id) * interval '0 s' + max(p) FROM r WHERE g = 1) ORDER BY id
-- sub30.r.Sofia
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM r a ORDER BY id
-- sub30.c.Sofia
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM c a ORDER BY id
-- sub30.q.Sofia
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM q a ORDER BY id
-- sub31.r.Sofia
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM r a ORDER BY id
-- sub31.c.Sofia
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM c a ORDER BY id
-- sub31.q.Sofia
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM q a ORDER BY id
-- sub38.r.Sofia
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM r ORDER BY id
-- sub38.c.Sofia
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM c ORDER BY id
-- sub38.q.Sofia
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM q ORDER BY id
-- sub47.r.Sofia
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM r) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- sub47.q.Sofia
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM q) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- join1.c.Sofia
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join2.c.Sofia
SELECT a.id, b.id FROM c a JOIN c b ON b.p = a.w AND a.g = b.g ORDER BY 1, 2
-- join4.c.Sofia
SELECT a.id, b.id FROM c a JOIN r b ON a.w = b.p ORDER BY 1, 2
-- join5.c.Sofia
SELECT a.id, b.id FROM r a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join6.r.Sofia
SELECT a.id, b.id FROM r a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join6.c.Sofia
SELECT a.id, b.id FROM c a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join6.q.Sofia
SELECT a.id, b.id FROM q a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join7.c.Sofia
SELECT a.id, b.id FROM c a JOIN ri b ON a.p = b.w ORDER BY 1, 2
-- join8.c.Sofia
SELECT a.id, b.id FROM c a JOIN rs b ON a.p = b.w ORDER BY 1, 2
-- join10.c.Sofia
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.d ORDER BY 1, 2
-- join15.c.Sofia
SELECT a.id, b.id FROM c a JOIN c b ON date_trunc('day', a.w) = b.d AND a.g = 1 ORDER BY 1, 2
-- join16.r.Sofia
SELECT a.id, b.id FROM r a JOIN r b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join16.q.Sofia
SELECT a.id, b.id FROM q a JOIN q b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join17.c.Sofia
SELECT a.id, b.id FROM c a LEFT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join18.c.Sofia
SELECT a.id, b.id FROM c a RIGHT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join19.c.Sofia
SELECT a.id, b.id FROM c a FULL JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join21.c.Sofia
SELECT a.id, b.id FROM c a, c b WHERE a.w = b.p ORDER BY 1, 2
-- join24.c.Sofia
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join26.c.Sofia
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a FULL JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join27.c.Sofia
SELECT i, j, k FROM (SELECT id AS i, w AS k FROM c) a NATURAL JOIN (SELECT id AS j, p AS k FROM c) b ORDER BY 1, 2
-- join28.c.Sofia
SELECT a.id, b.id FROM (SELECT id, w AS k, g FROM c) a JOIN (SELECT id, p AS k, g FROM c) b USING (k, g) ORDER BY 1, 2
-- join29.r.Sofia
SELECT a.id, l.id, l.p FROM r a, LATERAL (SELECT b.id, b.p FROM r b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join29.q.Sofia
SELECT a.id, l.id, l.p FROM q a, LATERAL (SELECT b.id, b.p FROM q b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join30.r.Sofia
SELECT a.id, l.n FROM r a LEFT JOIN LATERAL (SELECT count(*) AS n FROM r b WHERE b.p = a.w) l ON true ORDER BY 1
-- join30.q.Sofia
SELECT a.id, l.n FROM q a LEFT JOIN LATERAL (SELECT count(*) AS n FROM q b WHERE b.p = a.w) l ON true ORDER BY 1
-- join32.c.Sofia
SELECT a.id, b.id, c.id FROM c a JOIN c b ON a.w = b.p JOIN c c ON c.id = b.id AND c.p = a.w ORDER BY 1, 2
-- join34.r.Sofia
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM r a JOIN r b ON a.id = b.id ORDER BY 1
-- join34.q.Sofia
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM q a JOIN q b ON a.id = b.id ORDER BY 1
-- join37.c.Sofia
SELECT count(*), min(a.w), max(b.p) FROM c a JOIN c b ON a.w = b.p
-- set1.r.Sofia
SELECT w FROM r UNION SELECT p FROM r ORDER BY 1
-- set1.c.Sofia
SELECT w FROM c UNION SELECT p FROM c ORDER BY 1
-- set1.q.Sofia
SELECT w FROM q UNION SELECT p FROM q ORDER BY 1
-- set3.r.Sofia
SELECT w FROM r UNION ALL SELECT p FROM r ORDER BY 1
-- set3.c.Sofia
SELECT w FROM c UNION ALL SELECT p FROM c ORDER BY 1
-- set3.q.Sofia
SELECT w FROM q UNION ALL SELECT p FROM q ORDER BY 1
-- set4.c.Sofia
SELECT w FROM c UNION SELECT d FROM c ORDER BY 1
-- set7.r.Sofia
SELECT w FROM r INTERSECT SELECT p FROM r ORDER BY 1
-- set7.c.Sofia
SELECT w FROM c INTERSECT SELECT p FROM c ORDER BY 1
-- set7.q.Sofia
SELECT w FROM q INTERSECT SELECT p FROM q ORDER BY 1
-- set8.r.Sofia
SELECT w FROM r EXCEPT SELECT p FROM r ORDER BY 1
-- set8.c.Sofia
SELECT w FROM c EXCEPT SELECT p FROM c ORDER BY 1
-- set8.q.Sofia
SELECT w FROM q EXCEPT SELECT p FROM q ORDER BY 1
-- set10.r.Sofia
SELECT id, w FROM r WHERE id < 3 UNION ALL SELECT id, p FROM r WHERE id < 3 ORDER BY 1, 2
-- set10.c.Sofia
SELECT id, w FROM c WHERE id < 3 UNION ALL SELECT id, p FROM c WHERE id < 3 ORDER BY 1, 2
-- set10.q.Sofia
SELECT id, w FROM q WHERE id < 3 UNION ALL SELECT id, p FROM q WHERE id < 3 ORDER BY 1, 2
-- set11.c.Sofia
SELECT w FROM c WHERE id < 3 UNION SELECT p FROM c WHERE id < 3 UNION SELECT d FROM c WHERE id < 3 ORDER BY 1
-- set14.r.Sofia
SELECT x.w FROM (SELECT w FROM r UNION SELECT p FROM r) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.c.Sofia
SELECT x.w FROM (SELECT w FROM c UNION SELECT p FROM c) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.q.Sofia
SELECT x.w FROM (SELECT w FROM q UNION SELECT p FROM q) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set15.r.Sofia
SELECT count(*), min(w), max(w) FROM (SELECT w FROM r UNION SELECT p FROM r) x
-- set15.c.Sofia
SELECT count(*), min(w), max(w) FROM (SELECT w FROM c UNION SELECT p FROM c) x
-- set15.q.Sofia
SELECT count(*), min(w), max(w) FROM (SELECT w FROM q UNION SELECT p FROM q) x
-- set18.r.Sofia
WITH x AS (SELECT id, w FROM r UNION ALL SELECT id, p FROM r) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.c.Sofia
WITH x AS (SELECT id, w FROM c UNION ALL SELECT id, p FROM c) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.q.Sofia
WITH x AS (SELECT id, w FROM q UNION ALL SELECT id, p FROM q) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set21.r.Sofia
SELECT DISTINCT extract(hour from w) FROM r ORDER BY 1
-- set21.q.Sofia
SELECT DISTINCT extract(hour from w) FROM q ORDER BY 1
-- grp18.r.Sofia
SELECT g, count(*) FROM r GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp18.q.Sofia
SELECT g, count(*) FROM q GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp20.r.Sofia
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM r GROUP BY g ORDER BY g
-- grp20.q.Sofia
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM q GROUP BY g ORDER BY g
-- grp42.r.Sofia
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM r GROUP BY 1 ORDER BY 1
-- grp42.c.Sofia
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM c GROUP BY 1 ORDER BY 1
-- grp42.q.Sofia
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM q GROUP BY 1 ORDER BY 1
-- win5.r.Sofia
SELECT id FROM r ORDER BY extract(hour from w), id
-- win5.q.Sofia
SELECT id FROM q ORDER BY extract(hour from w), id
-- win17.r.Sofia
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM r ORDER BY id
-- win17.q.Sofia
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM q ORDER BY id
-- fn26.r.Sofia
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM r ORDER BY id
-- fn26.q.Sofia
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM q ORDER BY id
-- fn30.r.Sofia
SELECT id, 'x' || p FROM r ORDER BY id
-- fn30.q.Sofia
SELECT id, 'x' || p FROM q ORDER BY id
-- fn42.r.Sofia
SELECT id, to_json(p) FROM r ORDER BY id
-- fn42.c.Sofia
SELECT id, to_json(p) FROM c ORDER BY id
-- fn42.q.Sofia
SELECT id, to_json(p) FROM q ORDER BY id
-- fn47.r.Sofia
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM r ORDER BY id
-- fn47.c.Sofia
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM c ORDER BY id
-- fn47.q.Sofia
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM q ORDER BY id
-- fn52.r.Sofia
SELECT id, extract(hour from w) FROM r ORDER BY id
-- fn52.q.Sofia
SELECT id, extract(hour from w) FROM q ORDER BY id
-- fn53.r.Sofia
SELECT id, extract(day from w) FROM r ORDER BY id
-- fn53.q.Sofia
SELECT id, extract(day from w) FROM q ORDER BY id
-- fn54.r.Sofia
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM r ORDER BY id
-- fn54.c.Sofia
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM c ORDER BY id
-- fn54.q.Sofia
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM q ORDER BY id
-- fn55.r.Sofia
SELECT id, extract(month from w) FROM r ORDER BY id
-- fn55.q.Sofia
SELECT id, extract(month from w) FROM q ORDER BY id
-- fn57.r.Sofia
SELECT id, extract(quarter from w) FROM r ORDER BY id
-- fn57.q.Sofia
SELECT id, extract(quarter from w) FROM q ORDER BY id
-- fn63.r.Sofia
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM r ORDER BY id
-- fn63.c.Sofia
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM c ORDER BY id
-- fn63.q.Sofia
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM q ORDER BY id
-- fn64.r.Sofia
SELECT id, extract(dow from w) FROM r ORDER BY id
-- fn64.q.Sofia
SELECT id, extract(dow from w) FROM q ORDER BY id
-- fn65.r.Sofia
SELECT id, extract(isodow from w) FROM r ORDER BY id
-- fn65.c.Sofia
SELECT id, extract(isodow from w) FROM c ORDER BY id
-- fn65.q.Sofia
SELECT id, extract(isodow from w) FROM q ORDER BY id
-- fn66.r.Sofia
SELECT id, extract(doy from w) FROM r ORDER BY id
-- fn66.q.Sofia
SELECT id, extract(doy from w) FROM q ORDER BY id
-- fn67.r.Sofia
SELECT id, extract(julian from w) FROM r ORDER BY id
-- fn67.c.Sofia
SELECT id, extract(julian from w) FROM c ORDER BY id
-- fn67.q.Sofia
SELECT id, extract(julian from w) FROM q ORDER BY id
-- fn69.r.Sofia
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM r ORDER BY id
-- fn69.c.Sofia
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM c ORDER BY id
-- fn69.q.Sofia
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM q ORDER BY id
-- fn70.r.Sofia
SELECT id, extract(timezone from w) FROM r ORDER BY id
-- fn70.c.Sofia
SELECT id, extract(timezone from w) FROM c ORDER BY id
-- fn70.q.Sofia
SELECT id, extract(timezone from w) FROM q ORDER BY id
-- fn71.r.Sofia
SELECT id, extract(timezone_hour from w) FROM r ORDER BY id
-- fn71.c.Sofia
SELECT id, extract(timezone_hour from w) FROM c ORDER BY id
-- fn71.q.Sofia
SELECT id, extract(timezone_hour from w) FROM q ORDER BY id
-- fn79.r.Sofia
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM r ORDER BY id
-- fn79.c.Sofia
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM c ORDER BY id
-- fn79.q.Sofia
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM q ORDER BY id
-- fn85.r.Sofia
SELECT id, date_part('julian', w) FROM r ORDER BY id
-- fn85.c.Sofia
SELECT id, date_part('julian', w) FROM c ORDER BY id
-- fn85.q.Sofia
SELECT id, date_part('julian', w) FROM q ORDER BY id
-- fn97.r.Sofia
SELECT id, extract(hour from w + interval '1 day') FROM r ORDER BY id
-- fn97.q.Sofia
SELECT id, extract(hour from w + interval '1 day') FROM q ORDER BY id
-- fn98.r.Sofia
SELECT id, extract(day from coalesce(w, p)) FROM r ORDER BY id
-- fn98.q.Sofia
SELECT id, extract(day from coalesce(w, p)) FROM q ORDER BY id
-- fn99.r.Sofia
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM r ORDER BY id
-- fn99.q.Sofia
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM q ORDER BY id
-- fn100.r.Sofia
SELECT id, extract(hour from w) + 1 FROM r ORDER BY id
-- fn100.q.Sofia
SELECT id, extract(hour from w) + 1 FROM q ORDER BY id
-- fn134.r.Sofia
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM r ORDER BY id
-- fn134.c.Sofia
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM c ORDER BY id
-- fn134.q.Sofia
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM q ORDER BY id
-- fn136.r.Sofia
SELECT id, date_bin('1 day', w, '2026-01-01') FROM r ORDER BY id
-- fn136.c.Sofia
SELECT id, date_bin('1 day', w, '2026-01-01') FROM c ORDER BY id
-- fn136.q.Sofia
SELECT id, date_bin('1 day', w, '2026-01-01') FROM q ORDER BY id
-- fn139.r.Sofia
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM r ORDER BY id
-- fn139.c.Sofia
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM c ORDER BY id
-- fn139.q.Sofia
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM q ORDER BY id
-- fn140.r.Sofia
SELECT id, age(w, p) FROM r ORDER BY id
-- fn140.c.Sofia
SELECT id, age(w, p) FROM c ORDER BY id
-- fn140.q.Sofia
SELECT id, age(w, p) FROM q ORDER BY id
-- fn141.r.Sofia
SELECT id, age(p, w) FROM r ORDER BY id
-- fn141.c.Sofia
SELECT id, age(p, w) FROM c ORDER BY id
-- fn141.q.Sofia
SELECT id, age(p, w) FROM q ORDER BY id
-- fn218.r.Sofia
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM r ORDER BY id
-- fn218.q.Sofia
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM q ORDER BY id
-- fn219.r.Sofia
SELECT id, nullif(w, p) FROM r ORDER BY id
-- fn219.q.Sofia
SELECT id, nullif(w, p) FROM q ORDER BY id
-- fn220.r.Sofia
SELECT id, nullif(p, w) FROM r ORDER BY id
-- fn220.q.Sofia
SELECT id, nullif(p, w) FROM q ORDER BY id
-- fn246.r.Sofia
SELECT id, ARRAY[p] FROM r ORDER BY id
-- fn246.c.Sofia
SELECT id, ARRAY[p] FROM c ORDER BY id
-- fn246.q.Sofia
SELECT id, ARRAY[p] FROM q ORDER BY id
-- fn247.r.Sofia
SELECT id, ARRAY[w::timestamp, p] FROM r ORDER BY id
-- fn247.c.Sofia
SELECT id, ARRAY[w::timestamp, p] FROM c ORDER BY id
-- fn247.q.Sofia
SELECT id, ARRAY[w::timestamp, p] FROM q ORDER BY id
-- fn266.r.Sofia
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM r ORDER BY id
-- fn266.c.Sofia
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM c ORDER BY id
-- fn266.q.Sofia
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM q ORDER BY id
-- fn267.r.Sofia
SELECT id, tstzrange(w, w + interval '1 day') FROM r ORDER BY id
-- fn267.c.Sofia
SELECT id, tstzrange(w, w + interval '1 day') FROM c ORDER BY id
-- fn267.q.Sofia
SELECT id, tstzrange(w, w + interval '1 day') FROM q ORDER BY id
-- fn269.r.Sofia
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM r ORDER BY id
-- fn269.c.Sofia
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM c ORDER BY id
-- fn269.q.Sofia
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM q ORDER BY id
-- more5.r.Sofia
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- more5.c.Sofia
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- more5.q.Sofia
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- more6.r.Sofia
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM r
-- more6.q.Sofia
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM q
-- more7.r.Sofia
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM r
-- more7.c.Sofia
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM c
-- more7.q.Sofia
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM q
-- more8.r.Sofia
SELECT id FROM r WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.c.Sofia
SELECT id FROM c WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.q.Sofia
SELECT id FROM q WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more9.r.Sofia
SELECT id FROM r WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more9.c.Sofia
SELECT id FROM c WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more9.q.Sofia
SELECT id FROM q WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more11.r.Sofia
SELECT id FROM r WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more11.c.Sofia
SELECT id FROM c WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more11.q.Sofia
SELECT id FROM q WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more12.r.Sofia
SELECT id FROM r WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more12.c.Sofia
SELECT id FROM c WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more12.q.Sofia
SELECT id FROM q WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more14.r.Sofia
SELECT id FROM r WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.c.Sofia
SELECT id FROM c WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.q.Sofia
SELECT id FROM q WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more17.r.Sofia
SELECT id FROM r WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more17.q.Sofia
SELECT id FROM q WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more18.r.Sofia
SELECT id FROM r WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more18.c.Sofia
SELECT id FROM c WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more18.q.Sofia
SELECT id FROM q WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more19.r.Sofia
SELECT id FROM r WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more19.q.Sofia
SELECT id FROM q WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more21.r.Sofia
SELECT id FROM r WHERE d >= timestamptz '2026-06-30 00:00' + interval '1 day' ORDER BY id
-- more21.q.Sofia
SELECT id FROM q WHERE d >= timestamptz '2026-06-30 00:00' + interval '1 day' ORDER BY id
-- more22.r.Sofia
SELECT id FROM r WHERE d IN (timestamptz '2026-06-30 21:00+00', timestamptz '2026-07-01 00:00+00') ORDER BY id
-- more22.q.Sofia
SELECT id FROM q WHERE d IN (timestamptz '2026-06-30 21:00+00', timestamptz '2026-07-01 00:00+00') ORDER BY id
-- more23.r.Sofia
SELECT id FROM r WHERE d BETWEEN timestamptz '2026-06-30 21:00+00' AND timestamptz '2026-07-01 21:00+00' ORDER BY id
-- more23.q.Sofia
SELECT id FROM q WHERE d BETWEEN timestamptz '2026-06-30 21:00+00' AND timestamptz '2026-07-01 21:00+00' ORDER BY id
-- more24.r.Sofia
SELECT id FROM r WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more24.q.Sofia
SELECT id FROM q WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more25.r.Sofia
SELECT id FROM r WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more25.q.Sofia
SELECT id FROM q WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.r.Sofia
SELECT id FROM r WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.q.Sofia
SELECT id FROM q WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more27.r.Sofia
SELECT id FROM r WHERE w IS DISTINCT FROM p ORDER BY id
-- more27.q.Sofia
SELECT id FROM q WHERE w IS DISTINCT FROM p ORDER BY id
-- more28.r.Sofia
SELECT id FROM r WHERE nullif(w, p) IS NULL ORDER BY id
-- more28.q.Sofia
SELECT id FROM q WHERE nullif(w, p) IS NULL ORDER BY id
-- more34.r.Sofia
SELECT id FROM r WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more34.c.Sofia
SELECT id FROM c WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more34.q.Sofia
SELECT id FROM q WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more39.r.Sofia
SELECT g, count(*) FROM r GROUP BY g HAVING max(p) >= timestamptz '2026-07-01 12:30+00' ORDER BY g
-- more39.q.Sofia
SELECT g, count(*) FROM q GROUP BY g HAVING max(p) >= timestamptz '2026-07-01 12:30+00' ORDER BY g
-- more48.r.Sofia
SELECT p || '' FROM r WHERE id < 4 ORDER BY id
-- more48.q.Sofia
SELECT p || '' FROM q WHERE id < 4 ORDER BY id
-- more51.c.Sofia
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p + interval '3 hours' ORDER BY 1, 2
-- more52.c.Sofia
SELECT a.id, b.id FROM c a JOIN c b ON a.w - interval '1 hour' = b.p ORDER BY 1, 2
-- more54.c.Sofia
SELECT a.id, b.id FROM c a JOIN c b ON coalesce(a.w, a.p) = b.p ORDER BY 1, 2
-- more55.r.Sofia
SELECT a.id, b.id FROM r a JOIN r b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more55.q.Sofia
SELECT a.id, b.id FROM q a JOIN q b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more56.c.Sofia
SELECT a.id FROM c a LEFT JOIN c b ON a.w = b.p WHERE b.id IS NULL ORDER BY 1
-- const10.-.Sofia
SELECT '2026-07-01 10:00+05'::timestamp, '2026-07-01 23:00+05'::date, '10:00'::timetz, '10:00+02'::timetz, timestamptz '2026-07-01 10:00', timestamp with time zone '2026-07-01 10:00'
-- const13.-.Sofia
SELECT '10:00'::timetz
-- const54.-.Sofia
SELECT extract(epoch from '2026-10-26'::timestamptz - '2026-10-25'::timestamptz), extract(epoch from '2026-10-26'::timestamptz), extract(epoch from '2026-10-26'::timestamp), extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const58.-.Sofia
SELECT extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const128.-.Sofia
SELECT '0044-03-15 12:00 BC'::timestamptz::date, extract(year from '0044-03-15 12:00 BC'::timestamptz), extract(timezone from '1800-01-01'::timestamptz), date_trunc('day', '1800-01-01 12:00'::timestamptz), to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF'), '1800-01-01 12:00'::timestamptz::timetz
-- const131.-.Sofia
SELECT extract(timezone from '1800-01-01'::timestamptz)
-- const133.-.Sofia
SELECT to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF')
-- const134.-.Sofia
SELECT '1800-01-01 12:00'::timestamptz::timetz
-- const170.-.Sofia
WITH RECURSIVE x(n, w) AS (SELECT 1, '2026-10-24 03:30'::timestamptz UNION ALL SELECT n + 1, w + interval '1 day' FROM x WHERE n < 4) SELECT n, w, w::date, extract(hour from w) FROM x ORDER BY n
-- const176.-.Sofia
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange, tstzrange('2026-07-01','2026-07-02') @> timestamptz '2026-07-01 22:00+00', lower(tstzrange('2026-07-01','2026-07-02')), upper(tstzrange('2026-07-01','2026-07-02'))::date, tstzrange('2026-07-01','2026-07-02') && tstzrange('2026-07-01 23:00+00','2026-07-03')
-- const177.-.Sofia
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange
-- const178.-.Sofia
SELECT tstzrange('2026-07-01','2026-07-02') @> timestamptz '2026-07-01 22:00+00'
-- const181.-.Sofia
SELECT tstzrange('2026-07-01','2026-07-02') && tstzrange('2026-07-01 23:00+00','2026-07-03')
-- const192.-.Sofia
SELECT '{"2026-07-01 10:00"}'::timestamp[]::timestamptz[]
-- const207.-.Sofia
SELECT extract(timezone_hour from '2026-01-01'::timestamptz)
-- const276.-.Sofia
SELECT id FROM ri WHERE w IN (SELECT p FROM r) ORDER BY id
-- const282.-.Sofia
SELECT id FROM rp WHERE p = timestamptz '2026-07-01 10:00+00'
-- const284.-.Sofia
SELECT id FROM rp WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY p
-- const285.-.Sofia
SELECT id FROM rp WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 07:00+00') ORDER BY p
-- const293.-.Sofia
SELECT id FROM rs WHERE p = timestamptz '2026-07-01 10:00+00'
-- const294.-.Sofia
SELECT id FROM rs WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const301.-.Sofia
SELECT count(*), min(id), max(id) FROM br WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const302.-.Sofia
SELECT count(*), min(id), max(id) FROM bc WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const305.-.Sofia
SELECT count(*), min(id), max(id) FROM br WHERE p >= timestamptz '2026-10-25 00:00+00'
-- const321.-.Sofia
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN bc b ON a.w = b.p
-- const322.-.Sofia
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN br b ON a.w = b.p
-- const323.-.Sofia
SELECT count(*) FROM br WHERE w IN (SELECT p FROM bc)
-- const324.-.Sofia
SELECT count(*) FROM bc WHERE w IN (SELECT p FROM br)
-- const327.-.Sofia
SELECT id FROM q WHERE w >= '2026-07-01 00:00' AND w < '2026-07-01 03:00' ORDER BY id
-- const330.-.Sofia
SELECT id FROM q WHERE w = timestamp '2026-07-01 01:30' ORDER BY id
-- const331.-.Sofia
SELECT id FROM q WHERE w >= date '2026-07-01' AND w < date '2026-07-02' ORDER BY id
-- const332.-.Sofia
SELECT id FROM q WHERE w BETWEEN timestamp '2026-07-01' AND timestamp '2026-07-01 09:00' ORDER BY id
-- const335.-.Sofia
SELECT id FROM qp WHERE p >= timestamptz '2026-07-01 00:00+00' ORDER BY id
-- const336.-.Sofia
SELECT id FROM qp WHERE p < timestamptz '2026-07-01 10:01+00' ORDER BY id
-- const337.-.Sofia
SELECT id FROM qp WHERE p = timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const351.-.Sofia
EXECUTE s2('2026-07-01 10:00')
-- set.St_Johns
SET TIME ZONE 'America/St_Johns'
-- cmp27.r.St_Johns
SELECT id FROM r WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp27.q.St_Johns
SELECT id FROM q WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp29.r.St_Johns
SELECT id FROM r WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp29.q.St_Johns
SELECT id FROM q WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp37.r.St_Johns
SELECT id FROM r WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp37.q.St_Johns
SELECT id FROM q WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp42.r.St_Johns
SELECT id FROM r WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.c.St_Johns
SELECT id FROM c WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.q.St_Johns
SELECT id FROM q WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp43.r.St_Johns
SELECT id FROM r WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.c.St_Johns
SELECT id FROM c WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.q.St_Johns
SELECT id FROM q WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp47.c.St_Johns
SELECT id FROM c WHERE p = ANY(ARRAY[timestamptz '2026-07-01 10:00+00']) ORDER BY id
-- cmp53.r.St_Johns
SELECT id FROM r WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp53.q.St_Johns
SELECT id FROM q WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp102.r.St_Johns
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- cmp102.c.St_Johns
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- cmp102.q.St_Johns
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- sub1.r.St_Johns
SELECT id FROM r WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.c.St_Johns
SELECT id FROM c WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.q.St_Johns
SELECT id FROM q WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub2.r.St_Johns
SELECT id FROM r WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.c.St_Johns
SELECT id FROM c WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.q.St_Johns
SELECT id FROM q WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub3.r.St_Johns
SELECT id FROM r WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.c.St_Johns
SELECT id FROM c WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.q.St_Johns
SELECT id FROM q WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub10.r.St_Johns
SELECT id FROM r WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.c.St_Johns
SELECT id FROM c WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.q.St_Johns
SELECT id FROM q WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub12.r.St_Johns
SELECT id FROM r WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.c.St_Johns
SELECT id FROM c WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.q.St_Johns
SELECT id FROM q WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub13.r.St_Johns
SELECT id FROM r WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub13.q.St_Johns
SELECT id FROM q WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub14.r.St_Johns
SELECT id FROM r WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.c.St_Johns
SELECT id FROM c WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.q.St_Johns
SELECT id FROM q WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub16.r.St_Johns
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.c.St_Johns
SELECT id FROM c a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.q.St_Johns
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.r.St_Johns
SELECT id FROM r a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.c.St_Johns
SELECT id FROM c a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.q.St_Johns
SELECT id FROM q a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub18.r.St_Johns
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub18.q.St_Johns
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub30.r.St_Johns
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM r a ORDER BY id
-- sub30.c.St_Johns
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM c a ORDER BY id
-- sub30.q.St_Johns
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM q a ORDER BY id
-- sub31.r.St_Johns
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM r a ORDER BY id
-- sub31.c.St_Johns
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM c a ORDER BY id
-- sub31.q.St_Johns
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM q a ORDER BY id
-- sub38.r.St_Johns
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM r ORDER BY id
-- sub38.c.St_Johns
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM c ORDER BY id
-- sub38.q.St_Johns
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM q ORDER BY id
-- sub47.r.St_Johns
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM r) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- sub47.q.St_Johns
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM q) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- join1.c.St_Johns
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join2.c.St_Johns
SELECT a.id, b.id FROM c a JOIN c b ON b.p = a.w AND a.g = b.g ORDER BY 1, 2
-- join4.c.St_Johns
SELECT a.id, b.id FROM c a JOIN r b ON a.w = b.p ORDER BY 1, 2
-- join5.c.St_Johns
SELECT a.id, b.id FROM r a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join6.r.St_Johns
SELECT a.id, b.id FROM r a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join6.c.St_Johns
SELECT a.id, b.id FROM c a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join6.q.St_Johns
SELECT a.id, b.id FROM q a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join7.c.St_Johns
SELECT a.id, b.id FROM c a JOIN ri b ON a.p = b.w ORDER BY 1, 2
-- join8.c.St_Johns
SELECT a.id, b.id FROM c a JOIN rs b ON a.p = b.w ORDER BY 1, 2
-- join15.c.St_Johns
SELECT a.id, b.id FROM c a JOIN c b ON date_trunc('day', a.w) = b.d AND a.g = 1 ORDER BY 1, 2
-- join16.r.St_Johns
SELECT a.id, b.id FROM r a JOIN r b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join16.q.St_Johns
SELECT a.id, b.id FROM q a JOIN q b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join17.c.St_Johns
SELECT a.id, b.id FROM c a LEFT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join18.c.St_Johns
SELECT a.id, b.id FROM c a RIGHT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join19.c.St_Johns
SELECT a.id, b.id FROM c a FULL JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join21.c.St_Johns
SELECT a.id, b.id FROM c a, c b WHERE a.w = b.p ORDER BY 1, 2
-- join24.c.St_Johns
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join26.c.St_Johns
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a FULL JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join27.c.St_Johns
SELECT i, j, k FROM (SELECT id AS i, w AS k FROM c) a NATURAL JOIN (SELECT id AS j, p AS k FROM c) b ORDER BY 1, 2
-- join28.c.St_Johns
SELECT a.id, b.id FROM (SELECT id, w AS k, g FROM c) a JOIN (SELECT id, p AS k, g FROM c) b USING (k, g) ORDER BY 1, 2
-- join29.r.St_Johns
SELECT a.id, l.id, l.p FROM r a, LATERAL (SELECT b.id, b.p FROM r b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join29.q.St_Johns
SELECT a.id, l.id, l.p FROM q a, LATERAL (SELECT b.id, b.p FROM q b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join30.r.St_Johns
SELECT a.id, l.n FROM r a LEFT JOIN LATERAL (SELECT count(*) AS n FROM r b WHERE b.p = a.w) l ON true ORDER BY 1
-- join30.q.St_Johns
SELECT a.id, l.n FROM q a LEFT JOIN LATERAL (SELECT count(*) AS n FROM q b WHERE b.p = a.w) l ON true ORDER BY 1
-- join32.c.St_Johns
SELECT a.id, b.id, c.id FROM c a JOIN c b ON a.w = b.p JOIN c c ON c.id = b.id AND c.p = a.w ORDER BY 1, 2
-- join34.r.St_Johns
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM r a JOIN r b ON a.id = b.id ORDER BY 1
-- join34.q.St_Johns
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM q a JOIN q b ON a.id = b.id ORDER BY 1
-- join37.c.St_Johns
SELECT count(*), min(a.w), max(b.p) FROM c a JOIN c b ON a.w = b.p
-- set1.r.St_Johns
SELECT w FROM r UNION SELECT p FROM r ORDER BY 1
-- set1.c.St_Johns
SELECT w FROM c UNION SELECT p FROM c ORDER BY 1
-- set1.q.St_Johns
SELECT w FROM q UNION SELECT p FROM q ORDER BY 1
-- set3.r.St_Johns
SELECT w FROM r UNION ALL SELECT p FROM r ORDER BY 1
-- set3.c.St_Johns
SELECT w FROM c UNION ALL SELECT p FROM c ORDER BY 1
-- set3.q.St_Johns
SELECT w FROM q UNION ALL SELECT p FROM q ORDER BY 1
-- set4.c.St_Johns
SELECT w FROM c UNION SELECT d FROM c ORDER BY 1
-- set7.r.St_Johns
SELECT w FROM r INTERSECT SELECT p FROM r ORDER BY 1
-- set7.c.St_Johns
SELECT w FROM c INTERSECT SELECT p FROM c ORDER BY 1
-- set7.q.St_Johns
SELECT w FROM q INTERSECT SELECT p FROM q ORDER BY 1
-- set8.r.St_Johns
SELECT w FROM r EXCEPT SELECT p FROM r ORDER BY 1
-- set8.c.St_Johns
SELECT w FROM c EXCEPT SELECT p FROM c ORDER BY 1
-- set8.q.St_Johns
SELECT w FROM q EXCEPT SELECT p FROM q ORDER BY 1
-- set10.r.St_Johns
SELECT id, w FROM r WHERE id < 3 UNION ALL SELECT id, p FROM r WHERE id < 3 ORDER BY 1, 2
-- set10.c.St_Johns
SELECT id, w FROM c WHERE id < 3 UNION ALL SELECT id, p FROM c WHERE id < 3 ORDER BY 1, 2
-- set10.q.St_Johns
SELECT id, w FROM q WHERE id < 3 UNION ALL SELECT id, p FROM q WHERE id < 3 ORDER BY 1, 2
-- set11.c.St_Johns
SELECT w FROM c WHERE id < 3 UNION SELECT p FROM c WHERE id < 3 UNION SELECT d FROM c WHERE id < 3 ORDER BY 1
-- set14.r.St_Johns
SELECT x.w FROM (SELECT w FROM r UNION SELECT p FROM r) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.c.St_Johns
SELECT x.w FROM (SELECT w FROM c UNION SELECT p FROM c) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.q.St_Johns
SELECT x.w FROM (SELECT w FROM q UNION SELECT p FROM q) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set15.r.St_Johns
SELECT count(*), min(w), max(w) FROM (SELECT w FROM r UNION SELECT p FROM r) x
-- set15.c.St_Johns
SELECT count(*), min(w), max(w) FROM (SELECT w FROM c UNION SELECT p FROM c) x
-- set15.q.St_Johns
SELECT count(*), min(w), max(w) FROM (SELECT w FROM q UNION SELECT p FROM q) x
-- set18.r.St_Johns
WITH x AS (SELECT id, w FROM r UNION ALL SELECT id, p FROM r) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.c.St_Johns
WITH x AS (SELECT id, w FROM c UNION ALL SELECT id, p FROM c) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.q.St_Johns
WITH x AS (SELECT id, w FROM q UNION ALL SELECT id, p FROM q) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set21.r.St_Johns
SELECT DISTINCT extract(hour from w) FROM r ORDER BY 1
-- set21.q.St_Johns
SELECT DISTINCT extract(hour from w) FROM q ORDER BY 1
-- grp18.r.St_Johns
SELECT g, count(*) FROM r GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp18.q.St_Johns
SELECT g, count(*) FROM q GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp20.r.St_Johns
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM r GROUP BY g ORDER BY g
-- grp20.q.St_Johns
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM q GROUP BY g ORDER BY g
-- grp42.r.St_Johns
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM r GROUP BY 1 ORDER BY 1
-- grp42.c.St_Johns
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM c GROUP BY 1 ORDER BY 1
-- grp42.q.St_Johns
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM q GROUP BY 1 ORDER BY 1
-- win5.r.St_Johns
SELECT id FROM r ORDER BY extract(hour from w), id
-- win5.q.St_Johns
SELECT id FROM q ORDER BY extract(hour from w), id
-- win17.r.St_Johns
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM r ORDER BY id
-- win17.q.St_Johns
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM q ORDER BY id
-- fn26.r.St_Johns
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM r ORDER BY id
-- fn26.q.St_Johns
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM q ORDER BY id
-- fn30.r.St_Johns
SELECT id, 'x' || p FROM r ORDER BY id
-- fn30.q.St_Johns
SELECT id, 'x' || p FROM q ORDER BY id
-- fn42.r.St_Johns
SELECT id, to_json(p) FROM r ORDER BY id
-- fn42.c.St_Johns
SELECT id, to_json(p) FROM c ORDER BY id
-- fn42.q.St_Johns
SELECT id, to_json(p) FROM q ORDER BY id
-- fn47.r.St_Johns
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM r ORDER BY id
-- fn47.c.St_Johns
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM c ORDER BY id
-- fn47.q.St_Johns
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM q ORDER BY id
-- fn51.r.St_Johns
SELECT id, extract(minute from w) FROM r ORDER BY id
-- fn51.q.St_Johns
SELECT id, extract(minute from w) FROM q ORDER BY id
-- fn52.r.St_Johns
SELECT id, extract(hour from w) FROM r ORDER BY id
-- fn52.q.St_Johns
SELECT id, extract(hour from w) FROM q ORDER BY id
-- fn53.r.St_Johns
SELECT id, extract(day from w) FROM r ORDER BY id
-- fn53.q.St_Johns
SELECT id, extract(day from w) FROM q ORDER BY id
-- fn63.r.St_Johns
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM r ORDER BY id
-- fn63.c.St_Johns
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM c ORDER BY id
-- fn63.q.St_Johns
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM q ORDER BY id
-- fn64.r.St_Johns
SELECT id, extract(dow from w) FROM r ORDER BY id
-- fn64.q.St_Johns
SELECT id, extract(dow from w) FROM q ORDER BY id
-- fn65.r.St_Johns
SELECT id, extract(isodow from w) FROM r ORDER BY id
-- fn65.c.St_Johns
SELECT id, extract(isodow from w) FROM c ORDER BY id
-- fn65.q.St_Johns
SELECT id, extract(isodow from w) FROM q ORDER BY id
-- fn66.r.St_Johns
SELECT id, extract(doy from w) FROM r ORDER BY id
-- fn66.q.St_Johns
SELECT id, extract(doy from w) FROM q ORDER BY id
-- fn67.r.St_Johns
SELECT id, extract(julian from w) FROM r ORDER BY id
-- fn67.c.St_Johns
SELECT id, extract(julian from w) FROM c ORDER BY id
-- fn67.q.St_Johns
SELECT id, extract(julian from w) FROM q ORDER BY id
-- fn69.r.St_Johns
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM r ORDER BY id
-- fn69.c.St_Johns
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM c ORDER BY id
-- fn69.q.St_Johns
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM q ORDER BY id
-- fn70.r.St_Johns
SELECT id, extract(timezone from w) FROM r ORDER BY id
-- fn70.c.St_Johns
SELECT id, extract(timezone from w) FROM c ORDER BY id
-- fn70.q.St_Johns
SELECT id, extract(timezone from w) FROM q ORDER BY id
-- fn71.r.St_Johns
SELECT id, extract(timezone_hour from w) FROM r ORDER BY id
-- fn71.c.St_Johns
SELECT id, extract(timezone_hour from w) FROM c ORDER BY id
-- fn71.q.St_Johns
SELECT id, extract(timezone_hour from w) FROM q ORDER BY id
-- fn72.r.St_Johns
SELECT id, extract(timezone_minute from w) FROM r ORDER BY id
-- fn72.c.St_Johns
SELECT id, extract(timezone_minute from w) FROM c ORDER BY id
-- fn72.q.St_Johns
SELECT id, extract(timezone_minute from w) FROM q ORDER BY id
-- fn79.r.St_Johns
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM r ORDER BY id
-- fn79.c.St_Johns
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM c ORDER BY id
-- fn79.q.St_Johns
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM q ORDER BY id
-- fn85.r.St_Johns
SELECT id, date_part('julian', w) FROM r ORDER BY id
-- fn85.c.St_Johns
SELECT id, date_part('julian', w) FROM c ORDER BY id
-- fn85.q.St_Johns
SELECT id, date_part('julian', w) FROM q ORDER BY id
-- fn97.r.St_Johns
SELECT id, extract(hour from w + interval '1 day') FROM r ORDER BY id
-- fn97.q.St_Johns
SELECT id, extract(hour from w + interval '1 day') FROM q ORDER BY id
-- fn98.r.St_Johns
SELECT id, extract(day from coalesce(w, p)) FROM r ORDER BY id
-- fn98.q.St_Johns
SELECT id, extract(day from coalesce(w, p)) FROM q ORDER BY id
-- fn99.r.St_Johns
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM r ORDER BY id
-- fn99.q.St_Johns
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM q ORDER BY id
-- fn100.r.St_Johns
SELECT id, extract(hour from w) + 1 FROM r ORDER BY id
-- fn100.q.St_Johns
SELECT id, extract(hour from w) + 1 FROM q ORDER BY id
-- fn134.r.St_Johns
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM r ORDER BY id
-- fn134.c.St_Johns
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM c ORDER BY id
-- fn134.q.St_Johns
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM q ORDER BY id
-- fn136.r.St_Johns
SELECT id, date_bin('1 day', w, '2026-01-01') FROM r ORDER BY id
-- fn136.c.St_Johns
SELECT id, date_bin('1 day', w, '2026-01-01') FROM c ORDER BY id
-- fn136.q.St_Johns
SELECT id, date_bin('1 day', w, '2026-01-01') FROM q ORDER BY id
-- fn139.r.St_Johns
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM r ORDER BY id
-- fn139.c.St_Johns
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM c ORDER BY id
-- fn139.q.St_Johns
SELECT id, age(w, p), age(p, w), age(w, '2026-01-01'), age(timestamp '2026-12-01', p), age(w, timestamptz '2025-02-28 12:00+00') FROM q ORDER BY id
-- fn140.r.St_Johns
SELECT id, age(w, p) FROM r ORDER BY id
-- fn140.c.St_Johns
SELECT id, age(w, p) FROM c ORDER BY id
-- fn140.q.St_Johns
SELECT id, age(w, p) FROM q ORDER BY id
-- fn141.r.St_Johns
SELECT id, age(p, w) FROM r ORDER BY id
-- fn141.c.St_Johns
SELECT id, age(p, w) FROM c ORDER BY id
-- fn141.q.St_Johns
SELECT id, age(p, w) FROM q ORDER BY id
-- fn218.r.St_Johns
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM r ORDER BY id
-- fn218.q.St_Johns
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM q ORDER BY id
-- fn219.r.St_Johns
SELECT id, nullif(w, p) FROM r ORDER BY id
-- fn219.q.St_Johns
SELECT id, nullif(w, p) FROM q ORDER BY id
-- fn220.r.St_Johns
SELECT id, nullif(p, w) FROM r ORDER BY id
-- fn220.q.St_Johns
SELECT id, nullif(p, w) FROM q ORDER BY id
-- fn246.r.St_Johns
SELECT id, ARRAY[p] FROM r ORDER BY id
-- fn246.c.St_Johns
SELECT id, ARRAY[p] FROM c ORDER BY id
-- fn246.q.St_Johns
SELECT id, ARRAY[p] FROM q ORDER BY id
-- fn247.r.St_Johns
SELECT id, ARRAY[w::timestamp, p] FROM r ORDER BY id
-- fn247.c.St_Johns
SELECT id, ARRAY[w::timestamp, p] FROM c ORDER BY id
-- fn247.q.St_Johns
SELECT id, ARRAY[w::timestamp, p] FROM q ORDER BY id
-- fn266.r.St_Johns
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM r ORDER BY id
-- fn266.c.St_Johns
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM c ORDER BY id
-- fn266.q.St_Johns
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM q ORDER BY id
-- fn267.r.St_Johns
SELECT id, tstzrange(w, w + interval '1 day') FROM r ORDER BY id
-- fn267.c.St_Johns
SELECT id, tstzrange(w, w + interval '1 day') FROM c ORDER BY id
-- fn267.q.St_Johns
SELECT id, tstzrange(w, w + interval '1 day') FROM q ORDER BY id
-- more5.r.St_Johns
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- more5.c.St_Johns
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- more5.q.St_Johns
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- more6.r.St_Johns
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM r
-- more6.q.St_Johns
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM q
-- more7.r.St_Johns
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM r
-- more7.c.St_Johns
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM c
-- more7.q.St_Johns
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM q
-- more8.r.St_Johns
SELECT id FROM r WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.c.St_Johns
SELECT id FROM c WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.q.St_Johns
SELECT id FROM q WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more14.r.St_Johns
SELECT id FROM r WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.c.St_Johns
SELECT id FROM c WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.q.St_Johns
SELECT id FROM q WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more17.r.St_Johns
SELECT id FROM r WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more17.q.St_Johns
SELECT id FROM q WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more19.r.St_Johns
SELECT id FROM r WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more19.q.St_Johns
SELECT id FROM q WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more24.r.St_Johns
SELECT id FROM r WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more24.q.St_Johns
SELECT id FROM q WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more25.r.St_Johns
SELECT id FROM r WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more25.q.St_Johns
SELECT id FROM q WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.r.St_Johns
SELECT id FROM r WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.q.St_Johns
SELECT id FROM q WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more27.r.St_Johns
SELECT id FROM r WHERE w IS DISTINCT FROM p ORDER BY id
-- more27.q.St_Johns
SELECT id FROM q WHERE w IS DISTINCT FROM p ORDER BY id
-- more28.r.St_Johns
SELECT id FROM r WHERE nullif(w, p) IS NULL ORDER BY id
-- more28.q.St_Johns
SELECT id FROM q WHERE nullif(w, p) IS NULL ORDER BY id
-- more40.r.St_Johns
SELECT g, count(*) FROM r GROUP BY g HAVING min(p) <= min(w) ORDER BY g
-- more40.q.St_Johns
SELECT g, count(*) FROM q GROUP BY g HAVING min(p) <= min(w) ORDER BY g
-- more48.r.St_Johns
SELECT p || '' FROM r WHERE id < 4 ORDER BY id
-- more48.q.St_Johns
SELECT p || '' FROM q WHERE id < 4 ORDER BY id
-- more51.c.St_Johns
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p + interval '3 hours' ORDER BY 1, 2
-- more52.c.St_Johns
SELECT a.id, b.id FROM c a JOIN c b ON a.w - interval '1 hour' = b.p ORDER BY 1, 2
-- more54.c.St_Johns
SELECT a.id, b.id FROM c a JOIN c b ON coalesce(a.w, a.p) = b.p ORDER BY 1, 2
-- more55.r.St_Johns
SELECT a.id, b.id FROM r a JOIN r b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more55.q.St_Johns
SELECT a.id, b.id FROM q a JOIN q b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more56.c.St_Johns
SELECT a.id FROM c a LEFT JOIN c b ON a.w = b.p WHERE b.id IS NULL ORDER BY 1
-- const10.-.St_Johns
SELECT '2026-07-01 10:00+05'::timestamp, '2026-07-01 23:00+05'::date, '10:00'::timetz, '10:00+02'::timetz, timestamptz '2026-07-01 10:00', timestamp with time zone '2026-07-01 10:00'
-- const13.-.St_Johns
SELECT '10:00'::timetz
-- const54.-.St_Johns
SELECT extract(epoch from '2026-10-26'::timestamptz - '2026-10-25'::timestamptz), extract(epoch from '2026-10-26'::timestamptz), extract(epoch from '2026-10-26'::timestamp), extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const58.-.St_Johns
SELECT extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const128.-.St_Johns
SELECT '0044-03-15 12:00 BC'::timestamptz::date, extract(year from '0044-03-15 12:00 BC'::timestamptz), extract(timezone from '1800-01-01'::timestamptz), date_trunc('day', '1800-01-01 12:00'::timestamptz), to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF'), '1800-01-01 12:00'::timestamptz::timetz
-- const131.-.St_Johns
SELECT extract(timezone from '1800-01-01'::timestamptz)
-- const133.-.St_Johns
SELECT to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF')
-- const134.-.St_Johns
SELECT '1800-01-01 12:00'::timestamptz::timetz
-- const170.-.St_Johns
WITH RECURSIVE x(n, w) AS (SELECT 1, '2026-10-24 03:30'::timestamptz UNION ALL SELECT n + 1, w + interval '1 day' FROM x WHERE n < 4) SELECT n, w, w::date, extract(hour from w) FROM x ORDER BY n
-- const176.-.St_Johns
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange, tstzrange('2026-07-01','2026-07-02') @> timestamptz '2026-07-01 22:00+00', lower(tstzrange('2026-07-01','2026-07-02')), upper(tstzrange('2026-07-01','2026-07-02'))::date, tstzrange('2026-07-01','2026-07-02') && tstzrange('2026-07-01 23:00+00','2026-07-03')
-- const177.-.St_Johns
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange
-- const192.-.St_Johns
SELECT '{"2026-07-01 10:00"}'::timestamp[]::timestamptz[]
-- const207.-.St_Johns
SELECT extract(timezone_hour from '2026-01-01'::timestamptz)
-- const208.-.St_Johns
SELECT extract(timezone_minute from '2026-01-01'::timestamptz)
-- const276.-.St_Johns
SELECT id FROM ri WHERE w IN (SELECT p FROM r) ORDER BY id
-- const282.-.St_Johns
SELECT id FROM rp WHERE p = timestamptz '2026-07-01 10:00+00'
-- const284.-.St_Johns
SELECT id FROM rp WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY p
-- const285.-.St_Johns
SELECT id FROM rp WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 07:00+00') ORDER BY p
-- const293.-.St_Johns
SELECT id FROM rs WHERE p = timestamptz '2026-07-01 10:00+00'
-- const294.-.St_Johns
SELECT id FROM rs WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const301.-.St_Johns
SELECT count(*), min(id), max(id) FROM br WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const302.-.St_Johns
SELECT count(*), min(id), max(id) FROM bc WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const305.-.St_Johns
SELECT count(*), min(id), max(id) FROM br WHERE p >= timestamptz '2026-10-25 00:00+00'
-- const321.-.St_Johns
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN bc b ON a.w = b.p
-- const322.-.St_Johns
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN br b ON a.w = b.p
-- const323.-.St_Johns
SELECT count(*) FROM br WHERE w IN (SELECT p FROM bc)
-- const324.-.St_Johns
SELECT count(*) FROM bc WHERE w IN (SELECT p FROM br)
-- const336.-.St_Johns
SELECT id FROM qp WHERE p < timestamptz '2026-07-01 10:01+00' ORDER BY id
-- const337.-.St_Johns
SELECT id FROM qp WHERE p = timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const351.-.St_Johns
EXECUTE s2('2026-07-01 10:00')
-- set.Kolkata
SET TIME ZONE 'Asia/Kolkata'
-- cmp24.q.Kolkata
SELECT id FROM q WHERE w >= '2026-07-01' ORDER BY id
-- cmp25.q.Kolkata
SELECT id FROM q WHERE w >= date '2026-07-01' ORDER BY id
-- cmp27.r.Kolkata
SELECT id FROM r WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp27.q.Kolkata
SELECT id FROM q WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- cmp29.r.Kolkata
SELECT id FROM r WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp29.q.Kolkata
SELECT id FROM q WHERE p = '2026-07-01 10:00+00'::timestamptz ORDER BY id
-- cmp32.q.Kolkata
SELECT id FROM q WHERE w BETWEEN '2026-07-01 00:00' AND '2026-07-01 12:00' ORDER BY id
-- cmp35.q.Kolkata
SELECT id FROM q WHERE w BETWEEN date '2026-07-01' AND date '2026-07-02' ORDER BY id
-- cmp36.q.Kolkata
SELECT id FROM q WHERE w BETWEEN timestamp '2026-07-01 00:00' AND timestamp '2026-07-01 12:00' ORDER BY id
-- cmp37.r.Kolkata
SELECT id FROM r WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp37.q.Kolkata
SELECT id FROM q WHERE p BETWEEN timestamptz '2026-07-01 00:00+00' AND timestamptz '2026-07-01 12:00+00' ORDER BY id
-- cmp42.r.Kolkata
SELECT id FROM r WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.c.Kolkata
SELECT id FROM c WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp42.q.Kolkata
SELECT id FROM q WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 13:00+00') ORDER BY id
-- cmp43.r.Kolkata
SELECT id FROM r WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.c.Kolkata
SELECT id FROM c WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp43.q.Kolkata
SELECT id FROM q WHERE w IN (p, '2026-07-01 13:00') ORDER BY id
-- cmp47.c.Kolkata
SELECT id FROM c WHERE p = ANY(ARRAY[timestamptz '2026-07-01 10:00+00']) ORDER BY id
-- cmp53.r.Kolkata
SELECT id FROM r WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp53.q.Kolkata
SELECT id FROM q WHERE w IS NOT DISTINCT FROM p ORDER BY id
-- cmp98.q.Kolkata
SELECT count(*) FROM q WHERE w >= '2026-07-01'
-- cmp99.q.Kolkata
SELECT count(*) FROM q WHERE w >= '2026-07-01' AND w < '2026-07-02'
-- cmp102.r.Kolkata
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- cmp102.c.Kolkata
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- cmp102.q.Kolkata
SELECT sum(CASE WHEN w > p THEN 1 ELSE 0 END), sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- sub1.r.Kolkata
SELECT id FROM r WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.c.Kolkata
SELECT id FROM c WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub1.q.Kolkata
SELECT id FROM q WHERE w IN (SELECT p FROM r) ORDER BY id
-- sub2.r.Kolkata
SELECT id FROM r WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.c.Kolkata
SELECT id FROM c WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub2.q.Kolkata
SELECT id FROM q WHERE p IN (SELECT w FROM r) ORDER BY id
-- sub3.r.Kolkata
SELECT id FROM r WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.c.Kolkata
SELECT id FROM c WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub3.q.Kolkata
SELECT id FROM q WHERE w NOT IN (SELECT p FROM r WHERE p IS NOT NULL) ORDER BY id
-- sub10.r.Kolkata
SELECT id FROM r WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.c.Kolkata
SELECT id FROM c WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub10.q.Kolkata
SELECT id FROM q WHERE w = ANY(SELECT p FROM r) ORDER BY id
-- sub11.r.Kolkata
SELECT id FROM r WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub11.c.Kolkata
SELECT id FROM c WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub11.q.Kolkata
SELECT id FROM q WHERE w > ALL(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.r.Kolkata
SELECT id FROM r WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.c.Kolkata
SELECT id FROM c WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub12.q.Kolkata
SELECT id FROM q WHERE w > ANY(SELECT p FROM r WHERE g = 1) ORDER BY id
-- sub13.r.Kolkata
SELECT id FROM r WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub13.q.Kolkata
SELECT id FROM q WHERE p <= ALL(SELECT w FROM r WHERE g = 1) ORDER BY id
-- sub14.r.Kolkata
SELECT id FROM r WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.c.Kolkata
SELECT id FROM c WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub14.q.Kolkata
SELECT id FROM q WHERE (w, g) IN (SELECT p, g FROM r) ORDER BY id
-- sub16.r.Kolkata
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.c.Kolkata
SELECT id FROM c a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub16.q.Kolkata
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.r.Kolkata
SELECT id FROM r a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.c.Kolkata
SELECT id FROM c a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub17.q.Kolkata
SELECT id FROM q a WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.p = a.w) ORDER BY id
-- sub18.r.Kolkata
SELECT id FROM r a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub18.q.Kolkata
SELECT id FROM q a WHERE EXISTS (SELECT 1 FROM r b WHERE b.w > a.p AND b.g = a.g) ORDER BY id
-- sub27.r.Kolkata
SELECT id FROM r WHERE w > (SELECT avg(id) * interval '0 s' + max(p) FROM r WHERE g = 1) ORDER BY id
-- sub27.q.Kolkata
SELECT id FROM q WHERE w > (SELECT avg(id) * interval '0 s' + max(p) FROM r WHERE g = 1) ORDER BY id
-- sub30.r.Kolkata
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM r a ORDER BY id
-- sub30.c.Kolkata
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM c a ORDER BY id
-- sub30.q.Kolkata
SELECT id, (SELECT max(b.w) FROM r b WHERE b.w < a.p) FROM q a ORDER BY id
-- sub31.r.Kolkata
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM r a ORDER BY id
-- sub31.c.Kolkata
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM c a ORDER BY id
-- sub31.q.Kolkata
SELECT id, (SELECT count(*) FROM r b WHERE b.p < a.w) FROM q a ORDER BY id
-- sub38.r.Kolkata
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM r ORDER BY id
-- sub38.c.Kolkata
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM c ORDER BY id
-- sub38.q.Kolkata
SELECT id, w IN (SELECT p FROM r WHERE p IS NOT NULL) FROM q ORDER BY id
-- sub47.r.Kolkata
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM r) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- sub47.q.Kolkata
WITH x AS MATERIALIZED (SELECT id, w, p, w::timestamp AS wp FROM q) SELECT id, w, p, wp, w = wp, extract(hour from w), extract(hour from wp) FROM x ORDER BY 1
-- join1.c.Kolkata
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join2.c.Kolkata
SELECT a.id, b.id FROM c a JOIN c b ON b.p = a.w AND a.g = b.g ORDER BY 1, 2
-- join4.c.Kolkata
SELECT a.id, b.id FROM c a JOIN r b ON a.w = b.p ORDER BY 1, 2
-- join5.c.Kolkata
SELECT a.id, b.id FROM r a JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join6.c.Kolkata
SELECT a.id, b.id FROM c a JOIN rp b ON a.w = b.p ORDER BY 1, 2
-- join7.c.Kolkata
SELECT a.id, b.id FROM c a JOIN ri b ON a.p = b.w ORDER BY 1, 2
-- join8.c.Kolkata
SELECT a.id, b.id FROM c a JOIN rs b ON a.p = b.w ORDER BY 1, 2
-- join15.c.Kolkata
SELECT a.id, b.id FROM c a JOIN c b ON date_trunc('day', a.w) = b.d AND a.g = 1 ORDER BY 1, 2
-- join16.r.Kolkata
SELECT a.id, b.id FROM r a JOIN r b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join16.q.Kolkata
SELECT a.id, b.id FROM q a JOIN q b ON extract(hour from a.w) = extract(hour from b.p) ORDER BY 1, 2
-- join17.c.Kolkata
SELECT a.id, b.id FROM c a LEFT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join18.c.Kolkata
SELECT a.id, b.id FROM c a RIGHT JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join19.c.Kolkata
SELECT a.id, b.id FROM c a FULL JOIN c b ON a.w = b.p ORDER BY 1, 2
-- join21.c.Kolkata
SELECT a.id, b.id FROM c a, c b WHERE a.w = b.p ORDER BY 1, 2
-- join24.c.Kolkata
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join26.c.Kolkata
SELECT a.id, b.id, k FROM (SELECT id, w AS k FROM c) a FULL JOIN (SELECT id, p AS k FROM c) b USING (k) ORDER BY 1, 2
-- join27.c.Kolkata
SELECT i, j, k FROM (SELECT id AS i, w AS k FROM c) a NATURAL JOIN (SELECT id AS j, p AS k FROM c) b ORDER BY 1, 2
-- join28.c.Kolkata
SELECT a.id, b.id FROM (SELECT id, w AS k, g FROM c) a JOIN (SELECT id, p AS k, g FROM c) b USING (k, g) ORDER BY 1, 2
-- join29.r.Kolkata
SELECT a.id, l.id, l.p FROM r a, LATERAL (SELECT b.id, b.p FROM r b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join29.q.Kolkata
SELECT a.id, l.id, l.p FROM q a, LATERAL (SELECT b.id, b.p FROM q b WHERE b.p > a.w ORDER BY b.p, b.id LIMIT 1) l ORDER BY 1
-- join30.r.Kolkata
SELECT a.id, l.n FROM r a LEFT JOIN LATERAL (SELECT count(*) AS n FROM r b WHERE b.p = a.w) l ON true ORDER BY 1
-- join30.q.Kolkata
SELECT a.id, l.n FROM q a LEFT JOIN LATERAL (SELECT count(*) AS n FROM q b WHERE b.p = a.w) l ON true ORDER BY 1
-- join32.c.Kolkata
SELECT a.id, b.id, c.id FROM c a JOIN c b ON a.w = b.p JOIN c c ON c.id = b.id AND c.p = a.w ORDER BY 1, 2
-- join34.r.Kolkata
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM r a JOIN r b ON a.id = b.id ORDER BY 1
-- join34.q.Kolkata
SELECT a.id, b.w::date, extract(hour from b.w), date_trunc('day', b.w), b.p::timestamptz FROM q a JOIN q b ON a.id = b.id ORDER BY 1
-- join37.c.Kolkata
SELECT count(*), min(a.w), max(b.p) FROM c a JOIN c b ON a.w = b.p
-- set1.r.Kolkata
SELECT w FROM r UNION SELECT p FROM r ORDER BY 1
-- set1.c.Kolkata
SELECT w FROM c UNION SELECT p FROM c ORDER BY 1
-- set1.q.Kolkata
SELECT w FROM q UNION SELECT p FROM q ORDER BY 1
-- set3.r.Kolkata
SELECT w FROM r UNION ALL SELECT p FROM r ORDER BY 1
-- set3.c.Kolkata
SELECT w FROM c UNION ALL SELECT p FROM c ORDER BY 1
-- set3.q.Kolkata
SELECT w FROM q UNION ALL SELECT p FROM q ORDER BY 1
-- set4.c.Kolkata
SELECT w FROM c UNION SELECT d FROM c ORDER BY 1
-- set7.r.Kolkata
SELECT w FROM r INTERSECT SELECT p FROM r ORDER BY 1
-- set7.c.Kolkata
SELECT w FROM c INTERSECT SELECT p FROM c ORDER BY 1
-- set7.q.Kolkata
SELECT w FROM q INTERSECT SELECT p FROM q ORDER BY 1
-- set8.r.Kolkata
SELECT w FROM r EXCEPT SELECT p FROM r ORDER BY 1
-- set8.c.Kolkata
SELECT w FROM c EXCEPT SELECT p FROM c ORDER BY 1
-- set8.q.Kolkata
SELECT w FROM q EXCEPT SELECT p FROM q ORDER BY 1
-- set10.r.Kolkata
SELECT id, w FROM r WHERE id < 3 UNION ALL SELECT id, p FROM r WHERE id < 3 ORDER BY 1, 2
-- set10.c.Kolkata
SELECT id, w FROM c WHERE id < 3 UNION ALL SELECT id, p FROM c WHERE id < 3 ORDER BY 1, 2
-- set10.q.Kolkata
SELECT id, w FROM q WHERE id < 3 UNION ALL SELECT id, p FROM q WHERE id < 3 ORDER BY 1, 2
-- set11.c.Kolkata
SELECT w FROM c WHERE id < 3 UNION SELECT p FROM c WHERE id < 3 UNION SELECT d FROM c WHERE id < 3 ORDER BY 1
-- set14.r.Kolkata
SELECT x.w FROM (SELECT w FROM r UNION SELECT p FROM r) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.c.Kolkata
SELECT x.w FROM (SELECT w FROM c UNION SELECT p FROM c) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set14.q.Kolkata
SELECT x.w FROM (SELECT w FROM q UNION SELECT p FROM q) x WHERE x.w >= '2026-07-01' ORDER BY 1
-- set15.r.Kolkata
SELECT count(*), min(w), max(w) FROM (SELECT w FROM r UNION SELECT p FROM r) x
-- set15.c.Kolkata
SELECT count(*), min(w), max(w) FROM (SELECT w FROM c UNION SELECT p FROM c) x
-- set15.q.Kolkata
SELECT count(*), min(w), max(w) FROM (SELECT w FROM q UNION SELECT p FROM q) x
-- set18.r.Kolkata
WITH x AS (SELECT id, w FROM r UNION ALL SELECT id, p FROM r) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.c.Kolkata
WITH x AS (SELECT id, w FROM c UNION ALL SELECT id, p FROM c) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set18.q.Kolkata
WITH x AS (SELECT id, w FROM q UNION ALL SELECT id, p FROM q) SELECT id, w, w::date FROM x WHERE id < 4 ORDER BY 1, 2
-- set21.r.Kolkata
SELECT DISTINCT extract(hour from w) FROM r ORDER BY 1
-- set21.q.Kolkata
SELECT DISTINCT extract(hour from w) FROM q ORDER BY 1
-- grp18.r.Kolkata
SELECT g, count(*) FROM r GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp18.q.Kolkata
SELECT g, count(*) FROM q GROUP BY g HAVING max(w) > max(p) ORDER BY g
-- grp20.r.Kolkata
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM r GROUP BY g ORDER BY g
-- grp20.q.Kolkata
SELECT g, extract(hour from max(w)), date_trunc('day', min(w)) FROM q GROUP BY g ORDER BY g
-- grp42.r.Kolkata
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM r GROUP BY 1 ORDER BY 1
-- grp42.c.Kolkata
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM c GROUP BY 1 ORDER BY 1
-- grp42.q.Kolkata
SELECT date_bin('6 hours', w, '2026-01-01'), count(*) FROM q GROUP BY 1 ORDER BY 1
-- win5.r.Kolkata
SELECT id FROM r ORDER BY extract(hour from w), id
-- win5.q.Kolkata
SELECT id FROM q ORDER BY extract(hour from w), id
-- win17.r.Kolkata
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM r ORDER BY id
-- win17.q.Kolkata
SELECT id, rank() OVER (ORDER BY extract(hour from w)) FROM q ORDER BY id
-- fn26.r.Kolkata
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM r ORDER BY id
-- fn26.q.Kolkata
SELECT id, cast(w AS varchar), cast(w AS text) || '!', w || '', 'x' || p, concat(w, '/', p), concat_ws(',', w, d), format('%s %s', w, p) FROM q ORDER BY id
-- fn30.r.Kolkata
SELECT id, 'x' || p FROM r ORDER BY id
-- fn30.q.Kolkata
SELECT id, 'x' || p FROM q ORDER BY id
-- fn42.r.Kolkata
SELECT id, to_json(p) FROM r ORDER BY id
-- fn42.c.Kolkata
SELECT id, to_json(p) FROM c ORDER BY id
-- fn42.q.Kolkata
SELECT id, to_json(p) FROM q ORDER BY id
-- fn47.r.Kolkata
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM r ORDER BY id
-- fn47.c.Kolkata
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM c ORDER BY id
-- fn47.q.Kolkata
SELECT id, extract(microseconds from w), extract(milliseconds from w), extract(second from w), extract(minute from w), extract(hour from w), extract(day from w) FROM q ORDER BY id
-- fn51.r.Kolkata
SELECT id, extract(minute from w) FROM r ORDER BY id
-- fn51.q.Kolkata
SELECT id, extract(minute from w) FROM q ORDER BY id
-- fn52.r.Kolkata
SELECT id, extract(hour from w) FROM r ORDER BY id
-- fn52.q.Kolkata
SELECT id, extract(hour from w) FROM q ORDER BY id
-- fn53.r.Kolkata
SELECT id, extract(day from w) FROM r ORDER BY id
-- fn53.q.Kolkata
SELECT id, extract(day from w) FROM q ORDER BY id
-- fn54.r.Kolkata
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM r ORDER BY id
-- fn54.c.Kolkata
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM c ORDER BY id
-- fn54.q.Kolkata
SELECT id, extract(month from w), extract(year from w), extract(quarter from w), extract(week from w), extract(isoyear from w), extract(decade from w), extract(century from w), extract(millennium from w) FROM q ORDER BY id
-- fn55.r.Kolkata
SELECT id, extract(month from w) FROM r ORDER BY id
-- fn55.q.Kolkata
SELECT id, extract(month from w) FROM q ORDER BY id
-- fn57.r.Kolkata
SELECT id, extract(quarter from w) FROM r ORDER BY id
-- fn57.q.Kolkata
SELECT id, extract(quarter from w) FROM q ORDER BY id
-- fn63.r.Kolkata
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM r ORDER BY id
-- fn63.c.Kolkata
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM c ORDER BY id
-- fn63.q.Kolkata
SELECT id, extract(dow from w), extract(isodow from w), extract(doy from w), extract(julian from w), extract(epoch from w) FROM q ORDER BY id
-- fn64.r.Kolkata
SELECT id, extract(dow from w) FROM r ORDER BY id
-- fn64.q.Kolkata
SELECT id, extract(dow from w) FROM q ORDER BY id
-- fn65.r.Kolkata
SELECT id, extract(isodow from w) FROM r ORDER BY id
-- fn65.c.Kolkata
SELECT id, extract(isodow from w) FROM c ORDER BY id
-- fn65.q.Kolkata
SELECT id, extract(isodow from w) FROM q ORDER BY id
-- fn66.r.Kolkata
SELECT id, extract(doy from w) FROM r ORDER BY id
-- fn66.q.Kolkata
SELECT id, extract(doy from w) FROM q ORDER BY id
-- fn67.r.Kolkata
SELECT id, extract(julian from w) FROM r ORDER BY id
-- fn67.c.Kolkata
SELECT id, extract(julian from w) FROM c ORDER BY id
-- fn67.q.Kolkata
SELECT id, extract(julian from w) FROM q ORDER BY id
-- fn69.r.Kolkata
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM r ORDER BY id
-- fn69.c.Kolkata
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM c ORDER BY id
-- fn69.q.Kolkata
SELECT id, extract(timezone from w), extract(timezone_hour from w), extract(timezone_minute from w) FROM q ORDER BY id
-- fn70.r.Kolkata
SELECT id, extract(timezone from w) FROM r ORDER BY id
-- fn70.c.Kolkata
SELECT id, extract(timezone from w) FROM c ORDER BY id
-- fn70.q.Kolkata
SELECT id, extract(timezone from w) FROM q ORDER BY id
-- fn71.r.Kolkata
SELECT id, extract(timezone_hour from w) FROM r ORDER BY id
-- fn71.c.Kolkata
SELECT id, extract(timezone_hour from w) FROM c ORDER BY id
-- fn71.q.Kolkata
SELECT id, extract(timezone_hour from w) FROM q ORDER BY id
-- fn72.r.Kolkata
SELECT id, extract(timezone_minute from w) FROM r ORDER BY id
-- fn72.c.Kolkata
SELECT id, extract(timezone_minute from w) FROM c ORDER BY id
-- fn72.q.Kolkata
SELECT id, extract(timezone_minute from w) FROM q ORDER BY id
-- fn79.r.Kolkata
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM r ORDER BY id
-- fn79.c.Kolkata
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM c ORDER BY id
-- fn79.q.Kolkata
SELECT id, date_part('hour', w), date_part('day', w), date_part('dow', w), date_part('epoch', w), date_part('timezone', w), date_part('julian', w), date_part('week', w), date_part('minute', w) FROM q ORDER BY id
-- fn85.r.Kolkata
SELECT id, date_part('julian', w) FROM r ORDER BY id
-- fn85.c.Kolkata
SELECT id, date_part('julian', w) FROM c ORDER BY id
-- fn85.q.Kolkata
SELECT id, date_part('julian', w) FROM q ORDER BY id
-- fn97.r.Kolkata
SELECT id, extract(hour from w + interval '1 day') FROM r ORDER BY id
-- fn97.q.Kolkata
SELECT id, extract(hour from w + interval '1 day') FROM q ORDER BY id
-- fn98.r.Kolkata
SELECT id, extract(day from coalesce(w, p)) FROM r ORDER BY id
-- fn98.q.Kolkata
SELECT id, extract(day from coalesce(w, p)) FROM q ORDER BY id
-- fn99.r.Kolkata
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM r ORDER BY id
-- fn99.q.Kolkata
SELECT id, extract(hour from w) + 1, extract(hour from w)::int, round(extract(epoch from w)) FROM q ORDER BY id
-- fn100.r.Kolkata
SELECT id, extract(hour from w) + 1 FROM r ORDER BY id
-- fn100.q.Kolkata
SELECT id, extract(hour from w) + 1 FROM q ORDER BY id
-- fn134.r.Kolkata
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM r ORDER BY id
-- fn134.c.Kolkata
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM c ORDER BY id
-- fn134.q.Kolkata
SELECT id, date_bin('15 minutes', w, '2026-01-01'), date_bin('1 day', w, '2026-01-01'), date_bin('1 day', w, timestamptz '2026-01-01 00:00+00'), date_bin('1 day', p, '2026-01-01') FROM q ORDER BY id
-- fn136.r.Kolkata
SELECT id, date_bin('1 day', w, '2026-01-01') FROM r ORDER BY id
-- fn136.c.Kolkata
SELECT id, date_bin('1 day', w, '2026-01-01') FROM c ORDER BY id
-- fn136.q.Kolkata
SELECT id, date_bin('1 day', w, '2026-01-01') FROM q ORDER BY id
-- fn218.r.Kolkata
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM r ORDER BY id
-- fn218.q.Kolkata
SELECT id, nullif(w, p), nullif(p, w), nullif(w, '2026-07-01 10:00'), nullif(w, d) FROM q ORDER BY id
-- fn219.r.Kolkata
SELECT id, nullif(w, p) FROM r ORDER BY id
-- fn219.q.Kolkata
SELECT id, nullif(w, p) FROM q ORDER BY id
-- fn220.r.Kolkata
SELECT id, nullif(p, w) FROM r ORDER BY id
-- fn220.q.Kolkata
SELECT id, nullif(p, w) FROM q ORDER BY id
-- fn246.r.Kolkata
SELECT id, ARRAY[p] FROM r ORDER BY id
-- fn246.c.Kolkata
SELECT id, ARRAY[p] FROM c ORDER BY id
-- fn246.q.Kolkata
SELECT id, ARRAY[p] FROM q ORDER BY id
-- fn247.r.Kolkata
SELECT id, ARRAY[w::timestamp, p] FROM r ORDER BY id
-- fn247.c.Kolkata
SELECT id, ARRAY[w::timestamp, p] FROM c ORDER BY id
-- fn247.q.Kolkata
SELECT id, ARRAY[w::timestamp, p] FROM q ORDER BY id
-- fn266.r.Kolkata
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM r ORDER BY id
-- fn266.c.Kolkata
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM c ORDER BY id
-- fn266.q.Kolkata
SELECT id, tstzrange(w, w + interval '1 day'), tsrange(p, p + interval '1 day'), w <@ tstzrange('2026-07-01', '2026-07-02'), p <@ tsrange('2026-07-01', '2026-07-02') FROM q ORDER BY id
-- fn267.r.Kolkata
SELECT id, tstzrange(w, w + interval '1 day') FROM r ORDER BY id
-- fn267.c.Kolkata
SELECT id, tstzrange(w, w + interval '1 day') FROM c ORDER BY id
-- fn267.q.Kolkata
SELECT id, tstzrange(w, w + interval '1 day') FROM q ORDER BY id
-- fn269.r.Kolkata
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM r ORDER BY id
-- fn269.c.Kolkata
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM c ORDER BY id
-- fn269.q.Kolkata
SELECT id, w <@ tstzrange('2026-07-01', '2026-07-02') FROM q ORDER BY id
-- more5.r.Kolkata
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM r
-- more5.c.Kolkata
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM c
-- more5.q.Kolkata
SELECT sum(CASE WHEN w >= timestamp '2026-07-01 10:00' THEN 1 ELSE 0 END) FROM q
-- more6.r.Kolkata
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM r
-- more6.q.Kolkata
SELECT sum(CASE WHEN p >= timestamptz '2026-07-01 10:00+00' THEN 1 ELSE 0 END) FROM q
-- more7.r.Kolkata
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM r
-- more7.c.Kolkata
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM c
-- more7.q.Kolkata
SELECT count(*) FILTER (WHERE w >= timestamp '2026-07-01 10:00'), count(*) FILTER (WHERE p >= timestamptz '2026-07-01 10:00+00') FROM q
-- more8.r.Kolkata
SELECT id FROM r WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.c.Kolkata
SELECT id FROM c WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more8.q.Kolkata
SELECT id FROM q WHERE w < timestamp '2026-07-01' + interval '10 hours' ORDER BY id
-- more9.r.Kolkata
SELECT id FROM r WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more9.c.Kolkata
SELECT id FROM c WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more9.q.Kolkata
SELECT id FROM q WHERE w < timestamp '2026-06-30' + interval '1 day' ORDER BY id
-- more11.r.Kolkata
SELECT id FROM r WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more11.c.Kolkata
SELECT id FROM c WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more11.q.Kolkata
SELECT id FROM q WHERE w < date '2026-06-30' + interval '1 day' ORDER BY id
-- more12.r.Kolkata
SELECT id FROM r WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more12.c.Kolkata
SELECT id FROM c WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more12.q.Kolkata
SELECT id FROM q WHERE w >= date_trunc('day', timestamp '2026-07-01 10:00') ORDER BY id
-- more14.r.Kolkata
SELECT id FROM r WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.c.Kolkata
SELECT id FROM c WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more14.q.Kolkata
SELECT id FROM q WHERE w >= make_timestamp(2026, 7, 1, 10, 0, 0) ORDER BY id
-- more17.r.Kolkata
SELECT id FROM r WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more17.q.Kolkata
SELECT id FROM q WHERE p < timestamptz '2026-07-01 07:00+00' + interval '3 hours' ORDER BY id
-- more18.r.Kolkata
SELECT id FROM r WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more18.c.Kolkata
SELECT id FROM c WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more18.q.Kolkata
SELECT id FROM q WHERE p < timestamptz '2026-06-30 00:00+00' + interval '1 day' ORDER BY id
-- more19.r.Kolkata
SELECT id FROM r WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more19.q.Kolkata
SELECT id FROM q WHERE p >= to_timestamp(1782900000) ORDER BY id
-- more21.r.Kolkata
SELECT id FROM r WHERE d >= timestamptz '2026-06-30 00:00' + interval '1 day' ORDER BY id
-- more21.q.Kolkata
SELECT id FROM q WHERE d >= timestamptz '2026-06-30 00:00' + interval '1 day' ORDER BY id
-- more24.r.Kolkata
SELECT id FROM r WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more24.q.Kolkata
SELECT id FROM q WHERE NOT (p >= timestamptz '2026-07-01 10:00+00') ORDER BY id
-- more25.r.Kolkata
SELECT id FROM r WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more25.q.Kolkata
SELECT id FROM q WHERE p <> timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.r.Kolkata
SELECT id FROM r WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more26.q.Kolkata
SELECT id FROM q WHERE p IS DISTINCT FROM timestamptz '2026-07-01 10:00+00' ORDER BY id
-- more27.r.Kolkata
SELECT id FROM r WHERE w IS DISTINCT FROM p ORDER BY id
-- more27.q.Kolkata
SELECT id FROM q WHERE w IS DISTINCT FROM p ORDER BY id
-- more28.r.Kolkata
SELECT id FROM r WHERE nullif(w, p) IS NULL ORDER BY id
-- more28.q.Kolkata
SELECT id FROM q WHERE nullif(w, p) IS NULL ORDER BY id
-- more34.r.Kolkata
SELECT id FROM r WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more34.c.Kolkata
SELECT id FROM c WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more34.q.Kolkata
SELECT id FROM q WHERE w <@ tstzrange('2026-07-01', '2026-07-02') ORDER BY id
-- more35.r.Kolkata
SELECT id FROM r WHERE date_bin('1 day', w, '2026-01-01') = '2026-07-01' ORDER BY id
-- more35.c.Kolkata
SELECT id FROM c WHERE date_bin('1 day', w, '2026-01-01') = '2026-07-01' ORDER BY id
-- more35.q.Kolkata
SELECT id FROM q WHERE date_bin('1 day', w, '2026-01-01') = '2026-07-01' ORDER BY id
-- more39.r.Kolkata
SELECT g, count(*) FROM r GROUP BY g HAVING max(p) >= timestamptz '2026-07-01 12:30+00' ORDER BY g
-- more39.q.Kolkata
SELECT g, count(*) FROM q GROUP BY g HAVING max(p) >= timestamptz '2026-07-01 12:30+00' ORDER BY g
-- more40.r.Kolkata
SELECT g, count(*) FROM r GROUP BY g HAVING min(p) <= min(w) ORDER BY g
-- more40.q.Kolkata
SELECT g, count(*) FROM q GROUP BY g HAVING min(p) <= min(w) ORDER BY g
-- more48.r.Kolkata
SELECT p || '' FROM r WHERE id < 4 ORDER BY id
-- more48.q.Kolkata
SELECT p || '' FROM q WHERE id < 4 ORDER BY id
-- more51.c.Kolkata
SELECT a.id, b.id FROM c a JOIN c b ON a.w = b.p + interval '3 hours' ORDER BY 1, 2
-- more54.c.Kolkata
SELECT a.id, b.id FROM c a JOIN c b ON coalesce(a.w, a.p) = b.p ORDER BY 1, 2
-- more55.r.Kolkata
SELECT a.id, b.id FROM r a JOIN r b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more55.q.Kolkata
SELECT a.id, b.id FROM q a JOIN q b ON a.w IS NOT DISTINCT FROM b.p ORDER BY 1, 2
-- more56.c.Kolkata
SELECT a.id FROM c a LEFT JOIN c b ON a.w = b.p WHERE b.id IS NULL ORDER BY 1
-- now1.nw.Kolkata
SELECT id FROM nw WHERE w > localtimestamp ORDER BY id
-- now1.nwc.Kolkata
SELECT id FROM nwc WHERE w > localtimestamp ORDER BY id
-- now3.nw.Kolkata
SELECT id FROM nw WHERE p > now() ORDER BY id
-- now4.nwc.Kolkata
SELECT id FROM nwc WHERE p > localtimestamp ORDER BY id
-- now5.nw.Kolkata
SELECT id FROM nw WHERE p > now() - interval '5 hours' ORDER BY id
-- now6.nwc.Kolkata
SELECT id FROM nwc WHERE p > now()::timestamp ORDER BY id
-- now7.nw.Kolkata
SELECT id FROM nw WHERE w > now()::timestamp ORDER BY id
-- now7.nwc.Kolkata
SELECT id FROM nwc WHERE w > now()::timestamp ORDER BY id
-- now8.nw.Kolkata
SELECT id FROM nw WHERE w > localtimestamp + interval '1 hour' ORDER BY id
-- now8.nwc.Kolkata
SELECT id FROM nwc WHERE w > localtimestamp + interval '1 hour' ORDER BY id
-- now9.nw.Kolkata
SELECT id FROM nw WHERE p > current_timestamp ORDER BY id
-- now21.nw.Kolkata
SELECT count(*) FILTER (WHERE p > now()), sum(CASE WHEN p > now() THEN 1 ELSE 0 END), sum(CASE WHEN w > localtimestamp THEN 1 ELSE 0 END) FROM nw
-- const10.-.Kolkata
SELECT '2026-07-01 10:00+05'::timestamp, '2026-07-01 23:00+05'::date, '10:00'::timetz, '10:00+02'::timetz, timestamptz '2026-07-01 10:00', timestamp with time zone '2026-07-01 10:00'
-- const13.-.Kolkata
SELECT '10:00'::timetz
-- const54.-.Kolkata
SELECT extract(epoch from '2026-10-26'::timestamptz - '2026-10-25'::timestamptz), extract(epoch from '2026-10-26'::timestamptz), extract(epoch from '2026-10-26'::timestamp), extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const58.-.Kolkata
SELECT extract(hour from '2026-07-01 10:00+00'::timestamptz)
-- const128.-.Kolkata
SELECT '0044-03-15 12:00 BC'::timestamptz::date, extract(year from '0044-03-15 12:00 BC'::timestamptz), extract(timezone from '1800-01-01'::timestamptz), date_trunc('day', '1800-01-01 12:00'::timestamptz), to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF'), '1800-01-01 12:00'::timestamptz::timetz
-- const131.-.Kolkata
SELECT extract(timezone from '1800-01-01'::timestamptz)
-- const133.-.Kolkata
SELECT to_char('1800-01-01 12:00'::timestamptz, 'YYYY-MM-DD HH24:MI:SS OF')
-- const134.-.Kolkata
SELECT '1800-01-01 12:00'::timestamptz::timetz
-- const170.-.Kolkata
WITH RECURSIVE x(n, w) AS (SELECT 1, '2026-10-24 03:30'::timestamptz UNION ALL SELECT n + 1, w + interval '1 day' FROM x WHERE n < 4) SELECT n, w, w::date, extract(hour from w) FROM x ORDER BY n
-- const176.-.Kolkata
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange, tstzrange('2026-07-01','2026-07-02') @> timestamptz '2026-07-01 22:00+00', lower(tstzrange('2026-07-01','2026-07-02')), upper(tstzrange('2026-07-01','2026-07-02'))::date, tstzrange('2026-07-01','2026-07-02') && tstzrange('2026-07-01 23:00+00','2026-07-03')
-- const177.-.Kolkata
SELECT '["2026-07-01 10:00","2026-07-02"]'::tstzrange
-- const178.-.Kolkata
SELECT tstzrange('2026-07-01','2026-07-02') @> timestamptz '2026-07-01 22:00+00'
-- const181.-.Kolkata
SELECT tstzrange('2026-07-01','2026-07-02') && tstzrange('2026-07-01 23:00+00','2026-07-03')
-- const192.-.Kolkata
SELECT '{"2026-07-01 10:00"}'::timestamp[]::timestamptz[]
-- const207.-.Kolkata
SELECT extract(timezone_hour from '2026-01-01'::timestamptz)
-- const208.-.Kolkata
SELECT extract(timezone_minute from '2026-01-01'::timestamptz)
-- const276.-.Kolkata
SELECT id FROM ri WHERE w IN (SELECT p FROM r) ORDER BY id
-- const282.-.Kolkata
SELECT id FROM rp WHERE p = timestamptz '2026-07-01 10:00+00'
-- const284.-.Kolkata
SELECT id FROM rp WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY p
-- const285.-.Kolkata
SELECT id FROM rp WHERE p IN (timestamptz '2026-07-01 10:00+00', timestamptz '2026-07-01 07:00+00') ORDER BY p
-- const293.-.Kolkata
SELECT id FROM rs WHERE p = timestamptz '2026-07-01 10:00+00'
-- const294.-.Kolkata
SELECT id FROM rs WHERE p >= timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const301.-.Kolkata
SELECT count(*), min(id), max(id) FROM br WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const302.-.Kolkata
SELECT count(*), min(id), max(id) FROM bc WHERE w >= timestamp '2026-10-25' AND w < timestamp '2026-10-25' + interval '1 day'
-- const305.-.Kolkata
SELECT count(*), min(id), max(id) FROM br WHERE p >= timestamptz '2026-10-25 00:00+00'
-- const321.-.Kolkata
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN bc b ON a.w = b.p
-- const322.-.Kolkata
SELECT count(*), sum(a.id - b.id) FROM bc a JOIN br b ON a.w = b.p
-- const323.-.Kolkata
SELECT count(*) FROM br WHERE w IN (SELECT p FROM bc)
-- const324.-.Kolkata
SELECT count(*) FROM bc WHERE w IN (SELECT p FROM br)
-- const327.-.Kolkata
SELECT id FROM q WHERE w >= '2026-07-01 00:00' AND w < '2026-07-01 03:00' ORDER BY id
-- const331.-.Kolkata
SELECT id FROM q WHERE w >= date '2026-07-01' AND w < date '2026-07-02' ORDER BY id
-- const332.-.Kolkata
SELECT id FROM q WHERE w BETWEEN timestamp '2026-07-01' AND timestamp '2026-07-01 09:00' ORDER BY id
-- const335.-.Kolkata
SELECT id FROM qp WHERE p >= timestamptz '2026-07-01 00:00+00' ORDER BY id
-- const336.-.Kolkata
SELECT id FROM qp WHERE p < timestamptz '2026-07-01 10:01+00' ORDER BY id
-- const337.-.Kolkata
SELECT id FROM qp WHERE p = timestamptz '2026-07-01 10:00+00' ORDER BY id
-- const351.-.Kolkata
EXECUTE s2('2026-07-01 10:00')
