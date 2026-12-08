-- YCSB read: one row by key, keys drawn Zipfian (hot keys are hit far more often).
\set k random_zipfian(0, :records - 1, 1.01)
SELECT * FROM usertable WHERE ycsb_key = :k;
