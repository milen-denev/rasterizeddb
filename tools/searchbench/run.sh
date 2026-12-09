#!/usr/bin/env bash
# The search benchmark: `run.sh BIN WORKDIR ROWS [label]`.
# Starts BIN on WORKDIR (made new), loads ROWS rows, times search statements
# beside the same question asked of plain full-text search, and prints the
# server's memory. Timings are psql's, median of seven, in milliseconds.
set -euo pipefail
BIN="$1"; WORK="$2"; ROWS="$3"; LABEL="${4:-run}"
HERE="$(cd "$(dirname "$0")" && pwd)"
PORT="${PORT:-55731}"
rm -rf "$WORK"; mkdir -p "$WORK/db"
python3 "$HERE/gen.py" "$ROWS" "$WORK/load.sql"
setsid "$BIN" --location "$WORK/db" --protocol pgwire --pg-port "$PORT" --pg-addr 127.0.0.1 --pg-auth trust --pg-tls disable > "$WORK/server.log" 2>&1 < /dev/null &
SERVER=$!
trap 'kill $SERVER 2>/dev/null || true' EXIT
P=(psql -X -q -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -v ON_ERROR_STOP=1)
for _ in $(seq 100); do "${P[@]}" -c "SELECT 1" >/dev/null 2>&1 && break; sleep 0.2; done
rss() { awk '/VmRSS|RssAnon/ {printf "%s %d MB  ", $1, $2/1024}' "/proc/$SERVER/status"; echo; }
echo "[$LABEL] empty: $(rss)"
if [ "${PLAIN:-0}" = 1 ]; then
  # The same rows in plain text columns with the full-text indexes a search
  # column has: what the memory and the load time are without search_text.
  sed -i "1s/search_text('simple')/text/g" "$WORK/load.sql"
  sed -i "1a CREATE INDEX docs_title_fts ON docs USING gin (to_tsvector('simple', title));\nCREATE INDEX docs_body_fts ON docs USING gin (to_tsvector('simple', body));" "$WORK/load.sql"
fi
start=$(date +%s.%N)
"${P[@]}" -f "$WORK/load.sql" > /dev/null
echo "[$LABEL] loaded $ROWS rows in $(echo "$(date +%s.%N) - $start" | bc) s: $(rss)"
word() { awk -v r="$1" '$1 == r {print $2}' "$WORK/load.sql.words"; }
W0=$(word 0); W3=$(word 3); W30=$(word 30); W300=$(word 300); W3000=$(word 3000); W30000=$(word 30000)
typo() { echo "$1" | sed -E 's/^(.)(.)(.)/\1\3\2/'; }
timed() { # name, sql
  local times=()
  for _ in 1 2 3 4 5 6 7; do
    times+=("$("${P[@]}" -c '\timing on' -c "$2" 2>&1 | awk '/^Time:/ {print $2}' | tail -1)")
  done
  local rows; rows=$("${P[@]}" -At -c "SELECT count(*) FROM (${2%%ORDER BY search_score()*}) q" 2>/dev/null || echo "?")
  printf '[%s] %-34s %8s ms  (%s rows)\n' "$LABEL" "$1" "$(printf '%s\n' "${times[@]}" | sort -n | sed -n 4p)" "$rows"
}
if [ "${PLAIN:-0}" = 1 ]; then
  timed "tsvector: medium word"        "SELECT id FROM docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '$W3000') LIMIT 20"
  timed "tsvector: common word count"  "SELECT count(*) FROM docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '$W30')"
  echo "[$LABEL] after queries: $(rss)"
  du -sm "$WORK/db" | awk '{print "data directory: " $1 " MB"}'
  exit 0
fi
# The text as a bound parameter, as the clients send it.
echo "[$LABEL] bound parameter: $(printf '%s\n' "SELECT count(*) FROM docs WHERE search(title, body, \$1) \\bind '$W3000' \\g" | "${P[@]}" -At 2>&1 | tr '\n' ' ')"
TOP="ORDER BY search_score() DESC LIMIT 20"
timed "rare word, top 20"            "SELECT id FROM docs WHERE search(title, body, '$W30000') $TOP"
timed "medium word, top 20"          "SELECT id FROM docs WHERE search(title, body, '$W3000') $TOP"
timed "common word, top 20"          "SELECT id FROM docs WHERE search(title, body, '$W30') $TOP"
timed "most common word, top 20"     "SELECT id FROM docs WHERE search(title, body, '$W0') $TOP"
timed "two words, top 20"            "SELECT id FROM docs WHERE search(title, body, '$W30 $W300') $TOP"
timed "common + rare, top 20"        "SELECT id FROM docs WHERE search(title, body, '$W0 $W3000') $TOP"
timed "typo of medium word"          "SELECT id FROM docs WHERE search(title, body, '$(typo "$W3000")') $TOP"
timed "prefix (3 letters)"           "SELECT id FROM docs WHERE search(title, body, '${W300:0:3}') $TOP"
timed "one row's code"               "SELECT id FROM docs WHERE search(body, 'sku$((ROWS / 2))') $TOP"
timed "word + filter, top 20"        "SELECT id FROM docs WHERE search(title, body, '$W30') AND price < 100 $TOP"
timed "common word, count(*)"        "SELECT count(*) FROM docs WHERE search(title, body, '$W30')"
timed "highlight + snippet, top 20"  "SELECT id, search_highlight(title), search_snippet(body, 12) FROM docs WHERE search(title, body, '$W300') $TOP"
timed "tsvector: medium word"        "SELECT id FROM docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '$W3000') LIMIT 20"
timed "tsvector: common word count"  "SELECT count(*) FROM docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '$W30')"
echo "[$LABEL] after queries: $(rss)"
ls -la "$WORK/db" | awk '{s+=$5} END {printf "data directory (top level): %d MB\n", s/1048576}'
du -sm "$WORK/db" | awk '{print "data directory: " $1 " MB"}'
