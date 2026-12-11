#!/usr/bin/env python3
"""Concatenate result CSVs that share a header:  python3 merge_csv.py merged.csv a.csv b.csv ..."""
import csv, sys
out, ins = sys.argv[1], sys.argv[2:]
rows, header = [], None
for fn in ins:
    r = csv.DictReader(open(fn)); header = header or r.fieldnames; rows += list(r)
with open(out, "w", newline="") as f:
    w = csv.DictWriter(f, header); w.writeheader(); w.writerows(rows)
print(f"{len(rows)} rows -> {out}")
