-- YCSB read with keys drawn uniformly: no hot set, so on data larger than
-- memory most reads must go to the disk.
\set k random(0, :records - 1)
SELECT * FROM usertable WHERE ycsb_key = :k;
