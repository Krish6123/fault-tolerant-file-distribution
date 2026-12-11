#!/usr/bin/env python3
"""Part II experiment driver: varies the fault-injection rate for Case 1, Case 2 and Case 2-Enhanced (and, as case 0, the
Part 1 server as a no-fault baseline), writes raw CSV logs (Part2_<Case><tag>_results.csv) and graphs.
All cases are measured INTERLEAVED (for each failure probability: run 1 of every case, run 2 of every case, ...) so that
slow drifts of the machine hit every case equally.

Single machine:  python3 run_experiments.py --root ../raw-img --topic elefante --cases 0,1,2,3
Lab:  start the servers yourself (one per case/probability), then use --no-server --ip <server_ip> --port <port>
      with ONE case and ONE probability per invocation (--cases 2 --probs 0.001 ...).
Options: --clients N concurrent clients; --conns N parallel connections (Enhanced); --cold evict the topic from the page
cache before each run; --proxy-mbps R emulate a per-connection bandwidth cap via throttle_proxy.py; --tag suffix."""
import argparse, csv, os, subprocess, statistics as stt, sys, tempfile, time, shutil

HERE = os.path.dirname(os.path.abspath(__file__))
CASES = {0: ("Part1", "Part1"), 1: ("Part2_Case1", "Case1"), 2: ("Part2_Case2", "Case2"), 3: ("Part2_Case2_Enhanced", "Case2_Enhanced")}
COLS = ["case", "topic", "fault_prob", "run", "client", "nclients", "conns", "status", "attempts", "faults",
        "useful_bytes", "payload_bytes", "redundant_bytes", "wire_bytes", "overhead_bytes", "seconds",
        "goodput_MBps", "wire_MBps"]

def parse_stats(text):
    for line in text.splitlines()[::-1]:
        if line.startswith("STATS,"):
            return dict(kv.split("=", 1) for kv in line.split(",")[1:] if "=" in kv)
    return None

def from_part1(st):          # Part 1 client STATS -> common columns (overhead / wire are not measured there)
    return {"status": "ok", "attempts": 1, "faults": 0, "useful_bytes": st["bytes"], "payload_bytes": st["bytes"],
            "redundant_bytes": 0, "wire_bytes": "", "overhead_bytes": "", "seconds": st["seconds"],
            "goodput_MBps": st["MBps"], "wire_MBps": ""}

def evict(topic_dir):
    """Drop the topic's file pages from the page cache (posix_fadvise DONTNEED; needs no root)."""
    for name in os.listdir(topic_dir):
        fd = os.open(os.path.join(topic_dir, name), os.O_RDONLY)
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED); os.close(fd)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="../raw-img"); ap.add_argument("--topic", required=True)
    ap.add_argument("--probs", default="0,0.0005,0.001,0.002"); ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--cases", default="1,2,3"); ap.add_argument("--clients", type=int, default=1)
    ap.add_argument("--conns", type=int, default=4); ap.add_argument("--ip", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9400); ap.add_argument("--no-server", action="store_true")
    ap.add_argument("--max-concurrent", type=int, default=64); ap.add_argument("--max-attempts", type=int, default=5000)
    ap.add_argument("--timeout", type=int, default=300, help="seconds per client before it is counted as failed")
    ap.add_argument("--bin-root", default=".."); ap.add_argument("--out", default=".")
    ap.add_argument("--tag", default=""); ap.add_argument("--no-plot", action="store_true")
    ap.add_argument("--proxy-mbps", type=float, default=0); ap.add_argument("--proxy-delay-ms", type=float, default=5.0)
    ap.add_argument("--cold", action="store_true")
    ap.add_argument("--port-per-case", action="store_true", help="with --no-server: case c is served on --port + c (see lab_servers.sh)")
    a = ap.parse_args()
    probs = [float(x) for x in a.probs.split(",")]
    cases = [int(c) for c in a.cases.split(",")]
    results = {c: [] for c in cases}

    for pi, p in enumerate(probs):
        procs, ports = [], {}
        for case in cases:                                   # one server (and optional proxy) per case
            if a.no_server: ports[case] = a.port + case if a.port_per_case else a.port; continue
            sport = a.port + case * 100 + pi
            cmd = [os.path.join(a.bin_root, CASES[case][0], "server"), str(sport), a.root]
            cmd += [] if case == 0 else [str(p), str(a.max_concurrent)]
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            ports[case] = sport
            if a.proxy_mbps:
                procs.append(subprocess.Popen([sys.executable, os.path.join(HERE, "throttle_proxy.py"), "--listen", str(sport + 1000),
                                               "--target", str(sport), "--rate-mbps", str(a.proxy_mbps), "--delay-ms", str(a.proxy_delay_ms)]))
                ports[case] = sport + 1000
        time.sleep(0.8)
        for run in range(a.runs):
            order = cases[run % len(cases):] + cases[:run % len(cases)]          # rotate the order every run
            for case in order:
                if a.cold: evict(os.path.join(a.root, a.topic))
                outs = [tempfile.mkdtemp(prefix="p2out_") for _ in range(a.clients)]
                base = [os.path.join(a.bin_root, CASES[case][0], "client"), a.ip, str(ports[case]), a.topic]
                cmds = []
                for o in outs:
                    c = base + [o]
                    if case == 3: c += [str(a.conns)]
                    if case in (1, 2, 3): c += [str(a.max_attempts)]
                    cmds.append(c)
                running = [subprocess.Popen(c, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True) for c in cmds]
                for ci, pr in enumerate(running):
                    try: st = parse_stats(pr.communicate(timeout=a.timeout)[0])
                    except subprocess.TimeoutExpired: pr.kill(); st = None
                    if st and case == 0: st = from_part1(st)
                    st = st or {"status": "timeout", "seconds": a.timeout}
                    results[case].append({"case": CASES[case][1], "topic": a.topic, "fault_prob": p, "run": run, "client": ci,
                                          "nclients": a.clients, "conns": a.conns if case == 3 else 1, **{k: st.get(k, 0) for k in COLS[7:]}})
                for o in outs: shutil.rmtree(o, ignore_errors=True)
            print(f"p={p} run {run}: " + ", ".join(f"{CASES[c][1]}={results[c][-1]['status']}" for c in cases), flush=True)
        for pr in procs: pr.terminate()
        for pr in procs: pr.wait()

    for case, rows in results.items():
        fname = f"Part1_baseline{a.tag}_results.csv" if case == 0 else f"Part2_{CASES[case][1]}{a.tag}_results.csv"
        with open(os.path.join(a.out, fname), "w", newline="") as f:
            w = csv.DictWriter(f, COLS); w.writeheader(); w.writerows(rows)
    if not a.no_plot: plot({CASES[c][1]: r for c, r in results.items()}, a.out, probs)

def plot(results, out, probs):
    import matplotlib; matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    def agg(rows, p, fn, only_ok=True):
        v = [fn(r) for r in rows if float(r["fault_prob"]) == p and (r["status"] == "ok" or not only_ok)]
        return (stt.mean(v), stt.pstdev(v)) if v else (float("nan"), 0.0)
    pct = lambda r: 100.0 * float(r["overhead_bytes"]) / max(float(r["useful_bytes"]), 1)
    metrics = {"throughput": ("Goodput (MB/s)  [useful bytes / completion time]", lambda r: float(r["goodput_MBps"]), False),
               "overhead": ("Overhead (% of useful bytes)  [(wire - useful) / useful]", pct, True),
               "time": ("Completion time (s)", lambda r: float(r["seconds"]), True)}
    for key, (label, fn, only_ok) in metrics.items():
        fig_all, ax_all = plt.subplots(figsize=(7, 4.5))
        for name, rows in results.items():
            if key == "overhead" and name == "Part1": continue          # not measured for Part 1
            m = [agg(rows, p, fn, only_ok) for p in probs]
            lab = "Part 1 (no fault injection)" if name == "Part1" else name
            if name != "Part1":
                fig, ax = plt.subplots(figsize=(6.5, 4.2))
                ax.errorbar(probs, [x[0] for x in m], yerr=[x[1] for x in m], marker="o", capsize=3)
                ax.set(xlabel="failure probability (per 64 KB chunk)", ylabel=label, title=f"Part II - {name}")
                ax.grid(alpha=.3); fig.tight_layout(); fig.savefig(os.path.join(out, f"Part2_{name}_{key}.png"), dpi=150); plt.close(fig)
            ax_all.errorbar(probs, [x[0] for x in m], yerr=[x[1] for x in m], marker="o", capsize=3, label=lab, ls="--" if name == "Part1" else "-")
        ax_all.set(xlabel="failure probability (per 64 KB chunk)", ylabel=label, title=f"Part II comparison - {key}")
        if key != "throughput": ax_all.set_yscale("log")
        ax_all.grid(alpha=.3); ax_all.legend(); fig_all.tight_layout()
        fig_all.savefig(os.path.join(out, f"Part2_comparison_{key}.png"), dpi=150); plt.close(fig_all)

if __name__ == "__main__":
    main()
