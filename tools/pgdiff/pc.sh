#!/bin/bash
# usage: pc.sh 'SQL'... ; like pq.sh but compares SQLSTATE (VERBOSITY sqlstate)
for sql in "$@"; do
  a=$(printf '\\set VERBOSITY sqlstate\n%s\n' "$sql" | PGPASSWORD=x psql -h 127.0.0.1 -p 55491 -U postgres -AtXq -P null=NULL 2>&1 | sed 's/^psql:<stdin>:[0-9]*: //' | head -3 | tr '\n' ' ')
  b=$(printf '\\set VERBOSITY sqlstate\n%s\n' "$sql" | psql -h 127.0.0.1 -p 55492 -U postgres -AtXq -P null=NULL 2>&1 | sed 's/^psql:<stdin>:[0-9]*: //' | head -3 | tr '\n' ' ')
  [ "$a" = "$b" ] && echo "SAME $a | $sql" || echo "DIFF pg[$a] ours[$b] | $sql"
done
