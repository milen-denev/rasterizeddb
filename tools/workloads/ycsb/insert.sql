-- YCSB insert: a new key above the loaded range. Two clients may draw the
-- same key; ON CONFLICT keeps that from failing the run.
\set k random(:records, 1000000000000)
INSERT INTO usertable VALUES (:k, lpad(:k::text, 100, 'a'), lpad(:k::text, 100, 'b'), lpad(:k::text, 100, 'c'), lpad(:k::text, 100, 'd'), lpad(:k::text, 100, 'e'), lpad(:k::text, 100, 'f'), lpad(:k::text, 100, 'g'), lpad(:k::text, 100, 'h'), lpad(:k::text, 100, 'i'), lpad(:k::text, 100, 'j')) ON CONFLICT (ycsb_key) DO NOTHING;
