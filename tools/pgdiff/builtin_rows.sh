#!/bin/bash
# Writes the built-in rows of pg_proc and pg_operator, as PostgreSQL 18 has
# them, into rasterizeddb_core/src/pgwire/pg18_{functions,operators}.txt, which
# core/rql/catalog_model/built_in.rs reads. The oids are the same in every PostgreSQL
# 18; what initdb numbers itself (12000 and above) is left out.
#
# PSQL="psql -h … -U postgres -d postgres" tools/pgdiff/builtin_rows.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
out=rasterizeddb_core/src/pgwire
psql=${PSQL:-psql}

# An oid, then fields between tabs. A source that is the function's name is
# left out, and so are the defaults of most columns.
$psql -XAtq -F '' >"$out/pg18_functions.txt" <<'SQL'
SELECT p.oid || ' ' || concat_ws(E'\t', proname, prolang, procost, prorows, provariadic, prosupport::oid, prokind,
         concat(CASE WHEN prosecdef THEN 'd' END, CASE WHEN proleakproof THEN 'l' END,
                CASE WHEN proisstrict THEN 's' END, CASE WHEN proretset THEN 'r' END),
         provolatile, proparallel, prorettype, proargtypes,
         coalesce(array_to_string(proallargtypes, ' '), ''), coalesce(array_to_string(proargmodes, ''), ''),
         coalesce(array_to_string(proargnames, ','), ''),
         coalesce(pg_get_expr(proargdefaults, 0), ''),
         replace(coalesce(array_to_string(proacl, ','), ''), 'postgres', '@'),
         CASE WHEN prosqlbody IS NOT NULL OR prosrc = proname THEN '' ELSE replace(replace(prosrc, E'\n', ' '), E'\t', ' ') END,
         coalesce(probin, ''))
FROM pg_proc p WHERE p.oid < 12000 ORDER BY p.oid
SQL

# The operator as regoperator prints it comes first.
$psql -XAtq -F '' >"$out/pg18_operators.txt" <<'SQL'
SELECT o.oid || ' ' || concat_ws(E'\t', regexp_replace(o.oid::regoperator::text, '^pg_catalog\.', ''), oprkind,
         concat(CASE WHEN oprcanmerge THEN 'm' END, CASE WHEN oprcanhash THEN 'h' END),
         oprleft, oprright, oprresult, oprcom, oprnegate, oprcode::oid, oprrest::oid, oprjoin::oid)
FROM pg_operator o WHERE o.oid < 12000 ORDER BY o.oid
SQL
