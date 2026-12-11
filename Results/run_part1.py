#!/usr/bin/env python3
"""Part I experiment: aggregate file-transfer rate vs number of clients, single- vs multi-threaded server.

Aggregate rate of one run = total bytes delivered to all clients / (latest client end - earliest client start),
using the wall-clock stamps (start_epoch/end_epoch) the Part 1 client prints.  Client j requests topic j mod 10.

Single machine:  python3 run_part1.py --root ../raw-img
Lab (3 nodes):   on the server node start  ./server <port> <root> [--single-threaded]  yourself, then on EACH client node
                 python3 run_part1.py --no-server --ip <server_ip> --port <port> --modes multi --clients 4 --total-clients 8 \
                        --runs 3 --start-at <same epoch on both nodes> --csv node1.csv
                 (clients = clients on THIS node, total-clients = clients on all nodes; ONE mode and ONE client count per invocation,
                 --period seconds between runs must exceed the longest run; clocks of the nodes must be NTP-synchronised).  Merge + plot with:
                 python3 run_part1.py --merge node1.csv node2.csv --csv Part1_results.csv"""
import argparse, csv, os, shutil, statistics as stt, subprocess, sys, tempfile, time

COLS = ["mode", "nclients", "run", "client", "topic", "files", "bytes", "seconds", "MBps", "start_epoch", "end_epoch"]

def parse_stats(text):
    for line in text.splitlines()[::-1]:
        if line.startswith("STATS,"):
            return dict(kv.split("=", 1) for kv in line.split(",")[1:] if "=" in kv)
    return None

def aggregate(rows):
    """-> {(mode, nclients): [aggregate MB/s of every run]}"""
    runs = {}
    for r in rows:
        runs.setdefault((r["mode"], int(r["nclients"]), int(r["run"])), []).append(r)
    out = {}
    for (mode, n, _), rs in sorted(runs.items()):
        window = max(float(r["end_epoch"]) for r in rs) - min(float(r["start_epoch"]) for r in rs)
        total = sum(float(r["bytes"]) for r in rs)
        out.setdefault((mode, n), []).append(total / window / 1048576.0 if window > 0 else 0.0)
    return out

def plot(rows, outdir):
    import matplotlib; matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    agg = aggregate(rows)
    fig, ax = plt.subplots(figsize=(6.8, 4.4))
    for mode, label in (("single", "single-threaded server"), ("multi", "multi-threaded server")):
        pts = sorted((n, v) for (m, n), v in agg.items() if m == mode)
        if pts:
            ax.errorbar([n for n, _ in pts], [stt.mean(v) for _, v in pts], yerr=[stt.pstdev(v) for _, v in pts],
                        marker="o", capsize=3, label=label)
    ax.set(xlabel="number of concurrent clients", ylabel="aggregate transfer rate (MB/s)",
           title="Part I - aggregate transfer rate vs number of clients")
    ax.set_xscale("log", base=2); ax.grid(alpha=.3); ax.legend(); fig.tight_layout()
    fig.savefig(os.path.join(outdir, "Part1_throughput.png"), dpi=150); plt.close(fig)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="../raw-img"); ap.add_argument("--bin", default="../Part1")
    ap.add_argument("--clients", default="1,2,4,8,16"); ap.add_argument("--modes", default="single,multi")
    ap.add_argument("--runs", type=int, default=3); ap.add_argument("--ip", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9500); ap.add_argument("--no-server", action="store_true")
    ap.add_argument("--total-clients", type=int, default=0, help="clients over all nodes (default: = --clients)")
    ap.add_argument("--start-at", type=float, default=0, help="epoch at which run 0 starts (sync several nodes)")
    ap.add_argument("--period", type=float, default=30, help="seconds between the starts of consecutive runs when --start-at is used")
    ap.add_argument("--max-concurrent", type=int, default=64); ap.add_argument("--timeout", type=int, default=600)
    ap.add_argument("--csv", default="Part1_results.csv"); ap.add_argument("--merge", nargs="*")
    ap.add_argument("--no-plot", action="store_true", help="only write the CSV (client nodes without matplotlib)")
    a = ap.parse_args()
    outdir = os.path.dirname(os.path.abspath(a.csv))
    if a.merge:
        rows = [r for f in a.merge for r in csv.DictReader(open(f))]
        with open(a.csv, "w", newline="") as f:
            w = csv.DictWriter(f, COLS); w.writeheader(); w.writerows(rows)
        plot(rows, outdir); return
    topics = sorted(d for d in os.listdir(a.root) if os.path.isdir(os.path.join(a.root, d)))
    rows = []
    for mode in a.modes.split(","):
        srv = None
        if not a.no_server:
            cmd = [os.path.join(a.bin, "server"), str(a.port), a.root] + (["--single-threaded"] if mode == "single" else [str(a.max_concurrent)])
            srv = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); time.sleep(0.5)
        for n in [int(x) for x in a.clients.split(",")]:
            for run in range(a.runs):
                if a.start_at: time.sleep(max(0, a.start_at + run * a.period - time.time()))   # run r starts at start_at + r*period on every node
                outs = [tempfile.mkdtemp(prefix="p1out_") for _ in range(n)]
                procs = [subprocess.Popen([os.path.join(a.bin, "client"), a.ip, str(a.port), topics[j % len(topics)], outs[j]],
                                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) for j in range(n)]
                for j, pr in enumerate(procs):
                    try: st = parse_stats(pr.communicate(timeout=a.timeout)[0])
                    except subprocess.TimeoutExpired: pr.kill(); st = None
                    if st: rows.append({"mode": mode, "nclients": a.total_clients or n, "run": run, "client": j,
                                        **{k: st[k] for k in COLS[4:]}})
                    else: print(f"  client {j} failed", file=sys.stderr)
                for o in outs: shutil.rmtree(o, ignore_errors=True)
                agg = [r for r in rows if r["mode"] == mode and int(r["nclients"]) == (a.total_clients or n) and int(r["run"]) == run]
                print(f"{mode:6s} clients={n:2d} run {run}: aggregate {aggregate(agg).get((mode, a.total_clients or n), [0])[0]:.1f} MB/s", flush=True)
        if srv: srv.terminate(); srv.wait(); a.port += 1
    with open(a.csv, "w", newline="") as f:
        w = csv.DictWriter(f, COLS); w.writeheader(); w.writerows(rows)
    if not a.no_plot: plot(rows, outdir)

if __name__ == "__main__":
    main()
