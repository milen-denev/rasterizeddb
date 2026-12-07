-- YCSB update: rewrite one field of one row.
\set k random_zipfian(0, :records - 1, 1.01)
\set v random(1, 2000000000)
UPDATE usertable SET field1 = lpad(:v::text, 100, 'u') WHERE ycsb_key = :k;
