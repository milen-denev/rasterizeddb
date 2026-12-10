#!/usr/bin/env python3
"""Rows for the search benchmark: `gen.py ROWS OUT.sql [semantic]`.

Texts are drawn from a Zipf-like vocabulary, so there are words every other
row has and words one row has, as in real text. Deterministic.
"""
import random, sys

rows, out = int(sys.argv[1]), sys.argv[2]
rng = random.Random(7)
SYLL = ["ka", "to", "mi", "ren", "sol", "va", "dor", "len", "pi", "qua", "zed", "mor", "fin", "tal", "gro", "bek", "sun", "lam", "ver", "nox"]
VOCAB = 60000
words = []
seen = set()
while len(words) < VOCAB:
    w = "".join(rng.choice(SYLL) for _ in range(rng.randint(2, 4)))
    if w not in seen:
        seen.add(w)
        words.append(w)
weights = [1.0 / (i + 1) for i in range(VOCAB)]
cum = []
total = 0.0
for w in weights:
    total += w
    cum.append(total)

def text(n):
    return " ".join(rng.choices(words, cum_weights=cum, k=n))

with open(out, "w") as f:
    f.write("CREATE TABLE docs (id bigint PRIMARY KEY, title search_text('simple'), body search_text('simple'), price int);\n")
    batch = []
    for i in range(rows):
        batch.append(f"({i}, '{text(rng.randint(3, 7))}', '{text(rng.randint(20, 60))} sku{i}', {rng.randint(1, 1000)})")
        if len(batch) == 500:
            f.write("INSERT INTO docs VALUES " + ", ".join(batch) + ";\n")
            batch = []
    if batch:
        f.write("INSERT INTO docs VALUES " + ", ".join(batch) + ";\n")
# The words the queries use, by how common they are.
with open(out + ".words", "w") as f:
    for rank in (0, 3, 30, 300, 3000, 30000):
        f.write(f"{rank} {words[rank]}\n")
