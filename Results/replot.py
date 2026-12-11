#!/usr/bin/env python3
"""Regenerate every graph from the CSV files in a Results folder:  python3 replot.py [results_dir]"""
import csv, os, sys
here = os.path.dirname(os.path.abspath(__file__)); res = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else here)
sys.path.insert(0, here)
import run_experiments, run_part1
def rd(n):
    p = os.path.join(res, n); return list(csv.DictReader(open(p))) if os.path.exists(p) else []
if rd("Part1_results.csv"): run_part1.plot(rd("Part1_results.csv"), res)
data = {"Part1": rd("Part1_baseline_results.csv"), "Case1": rd("Part2_Case1_results.csv"),
        "Case2": rd("Part2_Case2_results.csv"), "Case2_Enhanced": rd("Part2_Case2_Enhanced_results.csv")}
data = {k: v for k, v in data.items() if v}
if data:
    probs = sorted({float(r["fault_prob"]) for v in data.values() for r in v})
    run_experiments.plot(data, res, probs)
print("graphs written to", res)
