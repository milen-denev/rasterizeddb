-- YCSB scan: up to 100 rows in key order from a Zipfian start key.
\set k random_zipfian(0, :records - 1, 1.01)
\set n random(1, 100)
SELECT * FROM usertable WHERE ycsb_key >= :k ORDER BY ycsb_key LIMIT :n;
