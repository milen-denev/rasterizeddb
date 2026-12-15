#!/bin/bash
# usage: pq.sh 'SQL' ['SQL'...] ; runs each on PG17 and ours, prints side by side
for sql in "$@"; do
  echo "== $sql"
  a=$(printf '\\set VERBOSITY terse\n%s\n' "$sql" | PGPASSWORD=x psql -h 127.0.0.1 -p 55491 -U postgres -AtXq -P null=NULL 2>&1 | sed 's/^psql:<stdin>:[0-9]*: //')
  b=$(printf '\\set VERBOSITY terse\n%s\n' "$sql" | psql -h 127.0.0.1 -p 55492 -U postgres -AtXq -P null=NULL 2>&1 | sed 's/^psql:<stdin>:[0-9]*: //')
  if [ "$a" = "$b" ]; then echo "  SAME: $(echo "$a" | head -5 | tr '\n' ' ')"; else echo "  pg  : $(echo "$a" | head -8 | tr '\n' ' ')"; echo "  ours: $(echo "$b" | head -8 | tr '\n' ' ')"; fi
done
