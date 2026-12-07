-- YCSB read-modify-write: read a row and write it back in one transaction.
\set k random_zipfian(0, :records - 1, 1.01)
\set v random(1, 2000000000)
BEGIN;
SELECT * FROM usertable WHERE ycsb_key = :k;
UPDATE usertable SET field2 = lpad(:v::text, 100, 'r') WHERE ycsb_key = :k;
COMMIT;
