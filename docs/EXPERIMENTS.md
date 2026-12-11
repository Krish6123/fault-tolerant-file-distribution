# Experiments, Benchmarks, and Verification

This document details the metrics, automated benchmark drivers, verification suite, and empirical datasets stored in [`Results/`](../Results/).

> **Environment Provenance Note:** **All CSV files and PNG graphs in `Results/` were recorded on a single virtual machine over loopback (`127.0.0.1`)**, including warm-cache, cold-cache (`posix_fadvise`), and emulated per-connection-throttled (`throttle_proxy.py`) runs. Raw multi-machine LAN datasets are not included in this repository.

---

## 1. Metric Definitions

Throughout the C programs (`1 MB = 1,048,576 bytes = 2^20 B`) and Python analysis scripts, measurements are defined as follows:

| Metric | Formula / Definition |
|---|---|
| `useful_bytes` | Total size of the topic's files correctly written to disk on completion. |
| `payload_bytes` | Sum of all file-content bytes received across all TCP attempts (including discarded/retransmitted bytes). |
| `redundant_bytes` | `payload_bytes - useful_bytes` (bytes of file content transmitted more than once). |
| `wire_bytes` | Total bytes read from the socket via `recv()` (`bufio_t.recv_bytes`: payload + headers + control traffic). |
| `overhead_bytes` | `wire_bytes - useful_bytes` (all protocol headers and retransmitted data beyond useful file bytes). |
| `overhead (%)` | `100 * overhead_bytes / useful_bytes`. |
| `seconds` | Wall-clock monotonic duration (`CLOCK_MONOTONIC`) from first connection attempt until final `END` (Part 2) or `OK` to `END` (Part 1). |
| `goodput_MBps` | `useful_bytes / seconds / 1,048,576`. |
| `wire_MBps` | `wire_bytes / seconds / 1,048,576`. |
| `Part I aggregate MB/s` | `sum(bytes across all clients in run) / (max(end_epoch) - min(start_epoch)) / 1,048,576`. |

*Note:* Part 1 clients do not track `wire_bytes` or `overhead_bytes`, so those columns are blank in `Part1_baseline_results.csv`.

---

## 2. Correctness Verification

[`Results/verify_all_topics.sh`](../Results/verify_all_topics.sh) runs an end-to-end regression across all 10 topics of the Animals-10 dataset (`cane`, `cavallo`, `elefante`, `farfalla`, `gallina`, `gatto`, `mucca`, `pecora`, `ragno`, `scoiattolo`) against:
1. `Part1` (multi-threaded)
2. `Part1` (`--single-threaded`)
3. `Part2_Case1` (`p = 0.0003`)
4. `Part2_Case2` (`p = 0.0003`)
5. `Part2_Case2_Enhanced` (`p = 0.0003`, default `N = 4`)

Every downloaded topic directory is compared byte-for-byte against the source directory via `diff -rq`, plus explicit checks for case-insensitive topic matching (`CANE` -> `cane/`) and non-zero rejection of an unknown topic (`no_such_topic`). Run after building all four directories:

```bash
cd Results && ./verify_all_topics.sh ../raw-img
```

---

## 3. Loopback & Emulated Benchmark Results (`Results/*.csv`)

All Part II sweeps below transferred the `elefante` topic (`58,509,473 bytes` = `55.80 MiB` across `1,446` files; `C = 1,922` chunks of `64 KB`). Values show **mean ± population standard deviation (`pstdev`)**, matching the error bars plotted by [`Results/run_part1.py`](../Results/run_part1.py), [`Results/run_experiments.py`](../Results/run_experiments.py), and [`Results/plot_sweeps.py`](../Results/plot_sweeps.py).

### 3.1 Part I: Single-Threaded vs. Multi-Threaded (`Part1_results.csv`)

5 runs per client count (`1, 2, 4, 8, 16`), cycling topics `j mod 10` across `j = 0 .. nclients-1`:

| Concurrent Clients | Single-Threaded Aggregate (MB/s) | Multi-Threaded Aggregate (MB/s) | Speedup (Multi / Single) |
|---:|---:|---:|---:|
| 1 | 71.07 ± 15.72 | 64.05 ± 11.90 | 0.90x |
| 2 | 66.28 ± 11.45 | 111.84 ± 24.96 | 1.69x |
| 4 | 80.92 ± 10.40 | 373.57 ± 92.26 | 4.62x |
| 8 | 108.46 ± 16.56 | 287.43 ± 51.43 | 2.65x |
| 16 | 100.08 ± 16.79 | 327.37 ± 33.89 | 3.27x |

![Part I aggregate throughput](../Results/Part1_throughput.png)

**Interpretation:** At 1 client, both modes execute sequentially and achieve similar throughput. As client count increases, single-threaded throughput remains flat (~66–108 MB/s) because clients wait in the kernel listen backlog (`128`), whereas the multi-threaded server overlaps per-file syscalls and socket writes across concurrent threads, peaking at `373.57 MB/s` at 4 clients on the loopback test VM.

---

### 3.2 Part II: Fault Probability Sweep (`p = 0` to `0.003`, Interleaved, 5 Runs/Point)

Source files:
- [`Results/Part1_baseline_results.csv`](../Results/Part1_baseline_results.csv) (no fault injection)
- [`Results/Part2_Case1_results.csv`](../Results/Part2_Case1_results.csv)
- [`Results/Part2_Case2_results.csv`](../Results/Part2_Case2_results.csv)
- [`Results/Part2_Case2_Enhanced_results.csv`](../Results/Part2_Case2_Enhanced_results.csv) (`N = 4` connections)

#### Goodput (MB/s) and Completion Time (s)

| Fault Prob `p` | Part 1 Baseline (MB/s / s) | Case 1: Restart (MB/s / s) | Case 2: Resume (MB/s / s) | Enhanced `N=4` (MB/s / s) |
|---:|---:|---:|---:|---:|
| `0.0` | 138.00 ± 14.48 (0.409s) | 140.59 ± 16.93 (0.403s) | 133.50 ± 14.82 (0.423s) | 127.08 ± 14.25 (0.445s) |
| `0.0005` | 128.55 ± 17.49 (0.443s) | 100.44 ± 24.97 (0.606s) | 121.31 ± 10.49 (0.464s) | 125.57 ± 9.80 (0.447s) |
| `0.001` | 144.68 ± 9.24 (0.387s) | 106.09 ± 31.05 (0.588s) | 130.60 ± 11.92 (0.431s) | 136.13 ± 5.38 (0.411s) |
| `0.002` | 143.44 ± 11.51 (0.392s) | 46.25 ± 22.56 (1.937s) | 137.86 ± 8.95 (0.407s) | 134.00 ± 12.02 (0.420s) |
| `0.003` | 141.84 ± 11.21 (0.396s) | 6.47 ± 5.19 (16.852s) | 133.27 ± 11.11 (0.421s) | 125.49 ± 6.28 (0.446s) |

#### Faults, Retransmitted Data, and Protocol Overhead

| Fault Prob `p` | Case 1 Avg Faults | Case 1 Redundant (MiB) | Case 1 Overhead (%) | Case 2 Avg Faults | Case 2 Redundant (MiB) | Case 2 Overhead (%) | Enhanced Avg Faults | Enhanced Redundant (MiB) | Enhanced Overhead (%) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `0.0` | 0.0 | 0.00 | 0.139% | 0.0 | 0.00 | 0.139% | 0.0 | 0.00 | 0.140% |
| `0.0005` | 2.0 | 46.13 | 82.924% | 0.2 | 0.00 | 0.139% | 0.4 | 0.00 | 0.140% |
| `0.001` | 2.4 | 53.63 | 96.396% | 1.4 | 0.00 | 0.140% | 1.6 | 0.00 | 0.140% |
| `0.002` | 26.6 | 377.41 | 677.486% | 2.6 | 0.00 | 0.140% | 3.0 | 0.00 | 0.140% |
| `0.003` | 395.6 | 3,709.61 | 6,658.015% | 4.8 | 0.00 | 0.140% | 6.2 | 0.00 | 0.140% |

| Goodput Comparison | Overhead Comparison (Log Scale) | Completion Time Comparison (Log Scale) |
|---|---|---|
| ![Part II goodput](../Results/Part2_comparison_throughput.png) | ![Part II overhead](../Results/Part2_comparison_overhead.png) | ![Part II time](../Results/Part2_comparison_time.png) |

**Interpretation:**
- **Case 1** degrades geometrically as `p` increases: at `p = 0.003`, the survival probability of a 1,922-chunk pass is $(1 - 0.003)^{1922} \approx 0.31\%$. Case 1 averaged `395.6` faults and retransmitted `3,709.61 MiB` (`6,658%` overhead) to deliver `55.80 MiB`, dropping goodput to `6.47 MB/s`.
- **Case 2** and **Case 2 Enhanced** reduce redundant payload bytes to **0** across every tested probability by resuming from the exact client-side byte offset. Wire overhead remains constant at `0.140%` (text headers + small `RESUME` commands).

---

### 3.3 Parallel Connections Sweep (`Part2_Case2_Enhanced`, `p = 0.001`)

To separate CPU/loopback saturation from per-connection network bottlenecks, [`Results/plot_sweeps.py`](../Results/plot_sweeps.py) compares `N = 1, 2, 4, 8, 16` parallel connections under three regimes (`p = 0.001`):
1. **Loopback, warm cache** (5 runs/point): `Part2_Case2_Enhanced_N{1,2,4,8,16}_results.csv`
2. **Loopback, cold cache** (`--cold` using `POSIX_FADV_DONTNEED`, 5 runs/point): `Part2_Case2_Enhanced_cold_N{1,2,4,8,16}_results.csv`
3. **Emulated per-connection cap** (`throttle_proxy.py`: `10 MB/s` cap + `5 ms` connection setup delay, 3 runs/point): `Part2_Case2_Enhanced_emu_N{2,4,8,16}_results.csv` with `Part2_Case2_emu_results.csv` as `N = 1`.

| Parallel Connections `N` | Loopback Warm (MB/s) | Loopback Cold (MB/s) | Emulated 10 MB/s + 5 ms (MB/s) | Emulated Speedup vs `N=1` |
|---:|---:|---:|---:|---:|
| 1 | 134.80 ± 11.75 | 115.51 ± 5.73 | 9.91 ± 0.01 | 1.00x |
| 2 | 131.81 ± 4.63 | 107.59 ± 10.01 | 19.34 ± 0.06 | 1.95x |
| 4 | 118.75 ± 4.57 | 108.33 ± 3.64 | 37.07 ± 0.56 | 3.74x |
| 8 | 110.09 ± 7.07 | 103.77 ± 14.25 | 56.79 ± 2.05 | 5.73x |
| 16 | 123.26 ± 6.22 | 96.70 ± 9.44 | 70.74 ± 7.09 | 7.14x |

For comparison under the same cold-cache and emulated proxy conditions at `N = 1` (`p = 0.001` unless noted):
- `Part2_Case1_cold_results.csv` (`p = 0.001`, 5 runs): `69.57 ± 29.29 MB/s`, `1.022 s`, `7.2` faults, `237.80%` overhead.
- `Part2_Case2_cold_results.csv` (`p = 0.001`, 5 runs): `97.74 ± 10.22 MB/s`, `0.578 s`, `2.0` faults, `0.140%` overhead.
- `Part2_Case1_emu_results.csv` (`p = 0` / `0.001`, 3 runs each): `9.89 MB/s` (`5.640 s`) at `p = 0`; `5.89 MB/s` (`12.491 s`, `2.7` faults, `121.44%` overhead) at `p = 0.001`.
- `Part2_Case2_emu_results.csv` (`p = 0` / `0.001`, 3 runs each): `9.93 MB/s` (`5.622 s`) at `p = 0`; `9.91 MB/s` (`5.628 s`, `0.7` faults, `0.140%` overhead) at `p = 0.001`.

![Enhanced parallel connections sweep](../Results/Part2_Case2_Enhanced_connections_throughput.png)

**Interpretation:**
- On unrestricted loopback (`127.0.0.1`), a single connection already saturates the single-vCPU loopback path (`134.8 MB/s`), so adding parallel threads/sockets slightly decreases goodput due to scheduling and syscall contention.
- When individual TCP streams are rate-limited (`10 MB/s` + `5 ms` setup delay via `throttle_proxy.py`), parallel connections scale goodput from `9.91 MB/s` (`N = 1`) to `70.74 MB/s` (`N = 16`, `7.14x` speedup) while keeping redundant payload bytes at `0`.

---

## 4. Reproducing Benchmarks

### Single-Machine Loopback Automation

```bash
# Part I sweep (single vs multi-threaded)
python3 Results/run_part1.py --root /path/to/raw-img --bin Part1 --csv Results/Part1_results.csv

# Part II interleaved fault-probability sweep (Baseline + Case 1 + Case 2 + Enhanced)
python3 Results/run_experiments.py --bin-root . --root /path/to/raw-img --topic elefante --cases 0,1,2,3 --probs 0,0.0005,0.001,0.002,0.003 --runs 5 --out Results

# Part II emulated bandwidth-capped sweep
python3 Results/run_experiments.py --bin-root . --root /path/to/raw-img --topic elefante --cases 3 --conns 4 --probs 0,0.001 --runs 3 --proxy-mbps 10 --proxy-delay-ms 5 --out Results --tag _emu_N4

# Regenerate graphs from existing CSVs
python3 Results/replot.py Results
python3 Results/plot_sweeps.py Results
```

### Three-Computer Lab Setup

Use [`Results/lab_servers.sh`](../Results/lab_servers.sh) on the server node (`node A`) and run `run_part1.py --no-server` / `run_experiments.py --no-server --port-per-case` on NTP-synchronized client nodes (`node B`, `node C`), then merge with `run_part1.py --merge` and [`Results/merge_csv.py`](../Results/merge_csv.py).
