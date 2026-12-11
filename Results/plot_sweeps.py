#!/usr/bin/env python3
"""Plots goodput vs number of parallel connections for Case 2 - Enhanced (p = 0.001):
   loopback / warm cache, loopback / cold cache, and the emulated per-connection-capped link."""
import csv, glob, os, re, statistics as stt, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

here = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.abspath(__file__))
P_SEL = 0.001

def goodputs(fn):
    rows = [r for r in csv.DictReader(open(fn)) if r["status"] == "ok" and abs(float(r["fault_prob"]) - P_SEL) < 1e-12]
    return [float(r["goodput_MBps"]) for r in rows]

def series(prefix, baseline_file):
    pts = {}
    for fn in glob.glob(os.path.join(here, prefix + "_N*_results.csv")):
        n = int(re.search(r"_N(\d+)_results", fn).group(1)); pts[n] = goodputs(fn)
    if baseline_file and os.path.exists(os.path.join(here, baseline_file)) and 1 not in pts:
        pts[1] = goodputs(os.path.join(here, baseline_file))          # Case 2 == one connection
    return dict(sorted((n, v) for n, v in pts.items() if v))

S = {"loopback, warm cache": series("Part2_Case2_Enhanced", None),
     "loopback, cold cache (page cache evicted)": series("Part2_Case2_Enhanced_cold", None),
     "emulated: 10 MB/s per connection + 5 ms setup delay": series("Part2_Case2_Enhanced_emu", "Part2_Case2_emu_results.csv")}
fig, ax = plt.subplots(1, 2, figsize=(11, 4.2))
for label, pts in S.items():
    if not pts: continue
    ns = list(pts); m = [stt.mean(v) for v in pts.values()]; e = [stt.pstdev(v) for v in pts.values()]
    ax[0].errorbar(ns, m, yerr=e, marker="o", capsize=3, label=label)
    ax[1].plot(ns, [x / m[0] for x in m], marker="o", label=label)
ax[0].set(xlabel="parallel connections N", ylabel="goodput (MB/s)", title="Case 2 - Enhanced, failure probability 0.001")
ax[1].set(xlabel="parallel connections N", ylabel="speed-up relative to N = 1", title="Speed-up from parallel connections")
for a in ax: a.set_xscale("log", base=2); a.grid(alpha=.3)
ax[1].axhline(1, color="grey", lw=.8, ls="--"); ax[0].legend(fontsize=7.5)
fig.tight_layout(); fig.savefig(os.path.join(here, "Part2_Case2_Enhanced_connections_throughput.png"), dpi=150)
print("ok")
