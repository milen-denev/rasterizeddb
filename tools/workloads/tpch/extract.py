#!/usr/bin/env python3
"""Writes go-tpc's 22 TPC-H queries, PostgreSQL forms, to q1.sql … q22.sql.

usage: extract.py GO_TPC_SOURCE_DIR OUT_DIR
GO_TPC_SOURCE_DIR is go-tpc's module source, e.g.
$(go env GOMODCACHE)/github.com/pingcap/go-tpc@v1.0.12
"""
import os, re, sys
src = open(os.path.join(sys.argv[1], "tpch", "query.go")).read()
out = sys.argv[2]
os.makedirs(out, exist_ok=True)
for q, var in re.findall(r'"(q\d+):postgres":\s*(\w+)', src):
    body = re.search(r"\b" + var + r"\s*=\s*`(.*?)`", src, re.S).group(1)
    open(os.path.join(out, q + ".sql"), "w").write(body.replace("/*PLACEHOLDER*/", "").strip() + "\n")
