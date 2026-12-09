#!/usr/bin/env bash
# Fetches the model a semantic search_text column is searched with
# (docs/search.md) into the directory given, and checks each file against the
# hashes the server checks (rasterizeddb_core/src/core/semantic/mod.rs). A
# release archive carries the directory as `model/` beside the binary, which
# is one of the places the server looks.
#
#   .github/scripts/fetch-semantic-model.sh <dir>
set -euo pipefail

dir="${1:?usage: fetch-semantic-model.sh <dir>}"
base="https://huggingface.co/ibm-granite/granite-embedding-97m-multilingual-r2/resolve/main"

# file, SHA-256 (empty: not checked by the server; the licence text)
files=(
  "model.safetensors f3ea88b230492811046145513710e76b4cc8c2ad49e8708da0e7247e548903be"
  "tokenizer.json 4f2842d568e2724370aec203652a42ac783c7937f8347a1a2cc7506d71f1582f"
  "config.json de948b0bdc6f356afad7a84b276d8dd7e7fe10fb9add1bb5e610621c28e41ebc"
  "LICENSE"
)

mkdir -p "$dir"
for entry in "${files[@]}"; do
  read -r name want <<<"$entry"
  if [ -n "${want:-}" ] && [ -f "$dir/$name" ] && [ "$(sha256sum "$dir/$name" | cut -d' ' -f1)" = "$want" ]; then
    continue
  fi
  curl --fail --location --silent --show-error --retry 5 --retry-delay 5 -o "$dir/$name.part" "$base/$name"
  if [ -n "${want:-}" ]; then
    got="$(sha256sum "$dir/$name.part" | cut -d' ' -f1)"
    if [ "$got" != "$want" ]; then
      rm -f "$dir/$name.part"
      echo "fetch-semantic-model: $name has SHA-256 $got, not $want" >&2
      exit 1
    fi
  fi
  mv "$dir/$name.part" "$dir/$name"
done
echo "fetch-semantic-model: $dir is complete"
