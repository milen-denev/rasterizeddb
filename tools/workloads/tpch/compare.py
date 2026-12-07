#!/usr/bin/env python3
"""Compares two servers' TPC-H answers, numbers to two decimal places.

usage: compare.py DIR_A DIR_B   (each holding q1.out … q22.out from answers.sh)
"""
import sys

def norm(path):
    rows = []
    for line in open(path):
        cells = []
        for c in line.rstrip("\n").split("|"):
            try:
                cells.append(f"{float(c):.2f}")
            except ValueError:
                cells.append(c.strip())
        rows.append("|".join(cells))
    return rows

a_dir, b_dir = sys.argv[1], sys.argv[2]
for n in range(1, 23):
    a, b = f"{a_dir}/q{n}.out", f"{b_dir}/q{n}.out"
    ta, tb = open(a).read(), open(b).read()
    if "ERROR" in ta or "ERROR" in tb:
        print(f"q{n}: error  {a_dir}: {'ERROR' in ta}  {b_dir}: {'ERROR' in tb}")
        continue
    ra, rb = norm(a), norm(b)
    print(f"q{n}: " + (f"same ({len(ra)} rows)" if ra == rb else f"DIFFERENT ({len(ra)} vs {len(rb)} rows)"))
