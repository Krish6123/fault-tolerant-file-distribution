# Fault-Tolerant Topic-Based File Distribution Service

**Author:** Krishkumar Ravibhai Modiya

A concurrent TCP topic-based file distribution system written in **C** using POSIX sockets and POSIX threads (`pthreads`). This repository contains four progressive implementations that evaluate concurrency models, abrupt mid-transfer connection drops, stateless byte-offset checkpoint resumption, and parallel TCP streaming.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Problem Statement](#2-problem-statement)
3. [Main Features](#3-main-features)
4. [Architecture](#4-architecture)
5. [How the System Works](#5-how-the-system-works)
6. [Implementation Details: The Four Variants](#6-implementation-details-the-four-variants)
7. [Repository Structure](#7-repository-structure)
8. [Build Instructions](#8-build-instructions)
9. [Running Servers and Clients](#9-running-servers-and-clients)
10. [Example Terminal Commands](#10-example-terminal-commands)
11. [Benchmark Methodology](#11-benchmark-methodology)
12. [Results and Graphs](#12-results-and-graphs)
13. [Limitations](#13-limitations)
14. [Future Improvements](#14-future-improvements)
15. [Technologies Used](#15-technologies-used)

---

## 1. Project Overview

Given a root directory organized by topic sub-folders (tested with the 10-class Kaggle Animals-10 image dataset), clients connect over TCP, request a topic by name, and reconstruct `<output_dir>/<topic>/` locally with exact file names and byte contents.

The project is split into two parts across four runnable implementations:
- **Part 1 (`Part1/`)**: Compares a sequential single-threaded server against a semaphore-bounded multi-threaded server.
- **Part 2 (`Part2_Case1/`, `Part2_Case2/`, `Part2_Case2_Enhanced/`)**: Introduces probabilistic per-chunk connection faults on the server and compares three client/server recovery strategies—restart-from-scratch, stateless checkpoint resumption, and parallel multi-connection resumption.

---

## 2. Problem Statement

Distributing directories of thousands of small-to-medium files over TCP introduces two practical challenges:
1. **Concurrency**: Serving multiple clients sequentially forces clients to wait in the kernel `listen()` queue, underutilizing server I/O and network links.
2. **Mid-transfer connection drops**: When a TCP connection breaks mid-stream, a naive client must restart the entire topic from file 0—incurring heavy redundant traffic and catastrophic goodput collapse as failure probability grows. Furthermore, single TCP streams can be bottlenecked by per-connection round-trip latency or bandwidth shaping.

---

## 3. Main Features

- **Case-insensitive filesystem topic resolution**: Maps `GET <topic>` dynamically to immediate sub-directories of `<topics_root_dir>` via `strcasecmp()` without hardcoded topic lists.
- **Mixed text/binary TCP framing (`bufio_t`)**: Custom `64 KB` buffered socket reader that parses `\n`-terminated ASCII headers and exact binary payloads on the same stream without losing lookahead bytes.
- **Bounded thread-per-connection concurrency**: Uses a POSIX counting semaphore (`sem_t`) acquired before `accept()` so excess clients queue cleanly in the kernel `listen()` backlog (`128`) without unbounded thread creation.
- **Deterministic fault injection (`fault.c`)**: Server-side per-64 KB chunk failure simulation using thread-local `rand_r()` (optionally seeded via `FAULT_SEED`) and abrupt socket teardown (`shutdown(SHUT_RDWR)` + `close()`).
- **Stateless server checkpoint resumption**: `Part2_Case2` uses `scandir` + `alphasort` ordering and `RESUME <topic> <file> <offset>` so the server stores zero per-client state while the client tracks exact byte offsets in memory and in a `.session` disk mirror.
- **Parallel TCP streams**: `Part2_Case2_Enhanced` partitions sorted topic files round-robin (`index % N == i`) across `N` independent resumable TCP sessions (`1 <= N <= 256`).
- **Automated benchmarking & verification**: Python drivers for Part I/II sweeps, cold-cache eviction (`posix_fadvise`), emulated bandwidth throttling (`throttle_proxy.py`), graph plotting, and byte-for-byte `diff -rq` verification.

---

## 4. Architecture

```mermaid
flowchart LR
    subgraph Client ["Client Process"]
        CLI["CLI & Stats Logger"]
        PAR["parallel.c (Enhanced: N pthreads)"]
        SES["session.c (Checkpoint + .session Mirror)"]
        BIO_C["bufio_t (64 KB Buffered Reader)"]
        DISK[("output_dir/topic/")]
    end

    subgraph Network ["TCP Socket Stream(s)"]
        CTRL["Control: GET topic PARALLEL N (Enhanced)"]
        DATA["Data: GET / STREAM / RESUME"]
    end

    subgraph Server ["Server Process (POSIX Threads + Semaphore)"]
        ACC["accept() bounded by sem_t slot_sem"]
        REQ["Request Parser (GET / STREAM / RESUME)"]
        FS["resolve_topic_dir() + scandir/alphasort"]
        FLT["fault_should_fail() per 64 KB chunk"]
        SND["send_file() + send_all()"]
        TOPICS[("topics_root_dir/")]
    end

    CLI --> PAR --> SES --> BIO_C --> DISK
    SES <--> CTRL
    SES <--> DATA
    CTRL --> ACC
    DATA --> ACC
    ACC --> REQ --> FS --> TOPICS
    FS --> SND --> FLT --> DATA
```

For full protocol specifications, buffered I/O mechanics, checkpoint consistency rules, and edge-case handling, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## 5. How the System Works

### Wire Protocol Summary
- **Framing**: Every control or file header is an ASCII line ending in `\n`, immediately followed by raw file bytes where applicable.
- **Standard request (`Part1`, `Part2_Case1`, `Part2_Case2`)**:
  - Client sends `GET <topic>\n`.
  - Server replies `OK <nfiles>\n`, then for each file `FILE <name> <size>\n` followed by `<size>` bytes, ending with `END\n` (or `ERR TOPIC_NOT_FOUND <topic>\n` / `ERR BAD_REQUEST\n` / `ERR SERVER_ERROR\n`).
- **Checkpoint resume (`Part2_Case2`)**:
  - Client sends `RESUME <topic> <last_file> <offset>\n`.
  - Server validates the file in the `alphasort`-ordered directory and checks `0 <= offset <= size`, then replies `RESUMED <last_file> <size - offset>\n` followed by the remaining tail and subsequent files (or `ERR INVALID_CHECKPOINT\n`).
- **Parallel transfer (`Part2_Case2_Enhanced`)**:
  - Control socket: `GET <topic> PARALLEL <N>\n` -> `OK <nfiles> <total_bytes>\n`.
  - `N` worker threads open independent connections using `STREAM <topic> <i> <N>\n` and resume with `RESUME <topic> <i> <N> <last_file> <offset>\n`, each receiving files where `file_index % N == i`.

### Fault Injection & Recovery
In all Part 2 servers, `send_file()` reads files in `64 KB` (`65536`-byte) chunks and calls `fault_should_fail()` immediately before `send_all()`. With per-chunk failure probability $p$, a pass of $C$ chunks survives without a drop with probability $(1 - p)^C$. When triggered, the server prints `FAULT,topic=...,file=...,offset=...` and cuts the TCP socket via `shutdown(SHUT_RDWR)` + `close()`. Clients detect any stream termination prior to `END\n` as a drop and recover according to their Case strategy.

---

## 6. Implementation Details: The Four Variants

| Variant | Server Threading | File Ordering | Fault Injection | Recovery Mechanism | Parallel Streams |
|---|---|---|---|---|---|
| **Part 1** (`Part1/`) | Single-threaded (`--single-threaded`) or semaphore-bounded multi-threaded (default) | `readdir()` (unsorted) | None | None (single attempt) | 1 |
| **Part 2 Case 1** (`Part2_Case1/`) | Semaphore-bounded multi-threaded | `scandir()` unsorted | Per-64 KB chunk `p` | Restart topic from file 0 (`GET`), overwrite via `O_TRUNC` | 1 |
| **Part 2 Case 2** (`Part2_Case2/`) | Semaphore-bounded multi-threaded (stateless) | `scandir()` + `alphasort` | Per-64 KB chunk `p` | In-memory checkpoint + 1024-byte `.session` disk mirror + `RESUME` | 1 |
| **Part 2 Case 2 Enhanced** (`Part2_Case2_Enhanced/`) | Semaphore-bounded multi-threaded (stateless) | `scandir()` + `alphasort` | Per-64 KB chunk `p` | Independent Case 2 session per stream + round-robin split (`k % N == i`) | `N` (`1..256`, default `4`) |

Key design details observed directly in the source:
- **Zero-redundant-byte checkpointing**: `Part2_Case2/session.c` advances the in-memory offset after every successful `pwrite()`, flushes the `.session` mirror every `64 KB` and at file completion, and calls `ftruncate()` on `RESUMED` so any bytes written after the last mirror flush are never duplicated or misaligned.
- **Clean output folder**: Session mirror files are written to `<output_dir>/.<topic>.session` (or `.session.<i>` in Enhanced) outside `<output_dir>/<topic>/` and deleted upon reading `END`.
- **Backward compatibility**: `Part2_Case2_Enhanced/server.c` accepts both parallel (`GET ... PARALLEL`, `STREAM`, 6-arg `RESUME`) and plain Case 2 (`GET`, 4-arg `RESUME`) requests.

---

## 7. Repository Structure

```text
.
├── Part1/                     # Single- and multi-threaded server + baseline client
│   ├── Makefile
│   ├── common.c / common.h    # bufio_t, send_all, topic lookup, serve_topic_request
│   ├── server.c               # Single server binary (--single-threaded or multi-threaded)
│   ├── client.c               # Single-attempt client with monotonic + epoch timing
│   └── README.md              # Original Part 1 notes
├── Part2_Case1/               # Fault injection without session state (restart from scratch)
│   ├── Makefile
│   ├── common.c / common.h    # Shared Part 2 buffered reader, threaded server, send_file
│   ├── fault.c / fault.h      # Thread-local rand_r() per-chunk fault injector
│   ├── server.c
│   └── client.c
├── Part2_Case2/               # Fault injection with checkpoint/RESUME session recovery
│   ├── Makefile
│   ├── common.c / common.h
│   ├── fault.c / fault.h
│   ├── session.c / session.h  # Checkpoint state, FTFS1 .session mirror, RESUME loop
│   ├── server.c
│   └── client.c
├── Part2_Case2_Enhanced/      # Case 2 + N parallel blocking TCP connections
│   ├── Makefile
│   ├── common.c / common.h
│   ├── fault.c / fault.h
│   ├── session.c / session.h
│   ├── parallel.c / parallel.h # pthread fan-out and stats aggregation
│   ├── server.c
│   └── client.c
├── Results/                   # Experiment scripts, loopback/emulated CSVs, and PNG plots
│   ├── run_part1.py           # Part 1 aggregate throughput sweep & plotting
│   ├── run_experiments.py     # Part 2 interleaved sweep (warm, cold, or throttled proxy)
│   ├── throttle_proxy.py      # Asyncio per-connection rate/delay emulator
│   ├── plot_sweeps.py         # Parallel connection N-sweep comparison plots
│   ├── replot.py              # Regenerates standard Part 1/2 graphs from CSVs
│   ├── merge_csv.py           # Concatenates multi-node/per-probability CSVs
│   ├── lab_servers.sh         # Starts all 4 servers for 3-machine lab runs
│   ├── verify_all_topics.sh   # End-to-end byte-for-byte diff check across all topics
│   ├── *.csv                  # Recorded loopback & emulated benchmark CSVs
│   └── *.png                  # Generated benchmark charts
├── docs/
│   ├── ARCHITECTURE.md        # Detailed protocol, concurrency, and recovery internals
│   └── EXPERIMENTS.md         # Metric definitions, full tables, and reproduction guide
├── .gitignore
└── README.md
```

---

## 8. Build Instructions

The codebase targets **Linux / POSIX** (uses `<sys/socket.h>`, `<pthread.h>`, `<semaphore.h>`, `scandir`, `alphasort`, `rand_r`, `pwrite`, and `MSG_NOSIGNAL`). Each part folder builds two executables (`server` and `client`) cleanly under `gcc -Wall -Wextra -O2 -pthread`.

```bash
# Build all four implementations
for dir in Part1 Part2_Case1 Part2_Case2 Part2_Case2_Enhanced; do
    make -C "$dir"
done

# Clean build artifacts
for dir in Part1 Part2_Case1 Part2_Case2 Part2_Case2_Enhanced; do
    make -C "$dir" clean
done
```

### Dataset Preparation (Animals-10)
Place each topic as a direct sub-directory under a single root folder (e.g., `raw-img/cane/`, `raw-img/elefante/`, etc.):

```bash
mkdir -p raw-img
unzip -q Dataset1.zip -d raw-img
unzip -q Dataset2.zip -d raw-img
```

---

## 9. Running Servers and Clients

| Implementation | Server Command | Client Command |
|---|---|---|
| **Part 1** | `./Part1/server <port> <topics_root> [--single-threaded \| max_concurrent]` | `./Part1/client <ip> <port> <topic> <output_dir>` |
| **Part 2 Case 1** | `./Part2_Case1/server <port> <topics_root> <failure_prob> [max_concurrent]` | `./Part2_Case1/client <ip> <port> <topic> <output_dir> [max_attempts]` |
| **Part 2 Case 2** | `./Part2_Case2/server <port> <topics_root> <failure_prob> [max_concurrent]` | `./Part2_Case2/client <ip> <port> <topic> <output_dir> [max_attempts]` |
| **Part 2 Case 2 Enhanced** | `./Part2_Case2_Enhanced/server <port> <topics_root> <failure_prob> [max_concurrent]` | `./Part2_Case2_Enhanced/client <ip> <port> <topic> <output_dir> [num_connections=4] [max_attempts]` |

- `max_concurrent` defaults to `20`.
- `max_attempts` defaults to `100000`.
- Set `FAULT_SEED=<int>` on the server environment for deterministic fault injection runs.

---

## 10. Example Terminal Commands

**Part 1 (Multi-threaded server, case-insensitive topic request):**
```bash
# Terminal 1 (Server)
./Part1/server 9000 ./raw-img

# Terminal 2 (Client)
./Part1/client 127.0.0.1 9000 Gatto ./received
# Writes files to ./received/Gatto/
```

**Part 2 Case 2 (Checkpoint recovery with reproducible fault seed):**
```bash
# Terminal 1 (Server with per-chunk failure probability 0.001)
FAULT_SEED=42 ./Part2_Case2/server 9102 ./raw-img 0.001

# Terminal 2 (Client)
./Part2_Case2/client 127.0.0.1 9102 elefante ./received
```

**Part 2 Case 2 Enhanced (8 parallel TCP streams):**
```bash
# Terminal 1 (Server)
./Part2_Case2_Enhanced/server 9103 ./raw-img 0.001

# Terminal 2 (Client)
./Part2_Case2_Enhanced/client 127.0.0.1 9103 elefante ./received 8
```

**Byte-for-byte verification across all 10 topics:**
```bash
cd Results && ./verify_all_topics.sh ../raw-img
```

---

## 11. Benchmark Methodology

- **Part I (`Results/run_part1.py`)**: Sweeps `1, 2, 4, 8, 16` concurrent clients (5 runs each) for both `--single-threaded` and multi-threaded modes (`max_concurrent=64`), computing aggregate throughput as `total_bytes / (max(end_epoch) - min(start_epoch))`.
- **Part II (`Results/run_experiments.py`)**: Evaluates `Part1` (baseline, no faults), `Case1`, `Case2`, and `Case2_Enhanced` (`N = 4`) across per-chunk failure probabilities `p = 0, 0.0005, 0.001, 0.002, 0.003` on the `elefante` topic (`58,509,473 bytes`, `1,446` files, `1,922` 64 KB chunks; 5 interleaved runs per point). Runs are rotated by case each iteration to avoid temporal drift bias.
- **Parallel Connection Scaling (`Results/plot_sweeps.py`)**: Sweeps `N = 1, 2, 4, 8, 16` at `p = 0.001` across three scenarios: loopback warm cache, loopback cold cache (`POSIX_FADV_DONTNEED`), and an emulated bandwidth-capped link (`10 MB/s` per connection + `5 ms` setup delay via `Results/throttle_proxy.py`).

> **Important Scope Note:** All CSV files and plots in `Results/` were collected on **one machine over loopback (`127.0.0.1`)** (plus `throttle_proxy.py` bandwidth-cap emulation). Raw multi-node LAN CSVs are not included in this repository. See [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md) for exact tables and metric definitions.

---

## 12. Results and Graphs

### Part I: Single-Threaded vs. Multi-Threaded (Loopback)
- At 1 client, both modes perform similarly (`71.07 MB/s` single vs `64.05 MB/s` multi).
- At 4 concurrent clients, multi-threaded aggregate throughput reaches `373.57 MB/s` vs `80.92 MB/s` single-threaded (`4.62x`).

![Part I aggregate transfer rate vs clients](Results/Part1_throughput.png)

### Part II: Fault Tolerance Comparison (Loopback, `elefante`)
- **Case 1** suffers exponential degradation as `p` rises: at `p = 0.003`, it averaged `395.6` faults and retransmitted `3,709.61 MiB` (`6,658%` wire overhead) to deliver `55.80 MiB`, dropping goodput to `6.47 MB/s` (`16.85 s`).
- **Case 2** and **Case 2 Enhanced** incur **0 redundant payload bytes** and constant **`0.140%` wire overhead** across all tested fault probabilities, keeping goodput steady at `121–138 MB/s` (`0.41–0.46 s`).

| Goodput vs. Failure Probability | Protocol Overhead vs. Failure Probability |
|---|---|
| ![Part II goodput comparison](Results/Part2_comparison_throughput.png) | ![Part II overhead comparison](Results/Part2_comparison_overhead.png) |

### Part II Enhanced: Parallel Connections Sweep (`p = 0.001`)
- On unrestricted loopback, 1 TCP connection already saturates the single-vCPU loopback path (`134.80 MB/s`), so extra connections add scheduling overhead (`110–132 MB/s`).
- Under an emulated per-connection bottleneck (`10 MB/s` + `5 ms` delay), parallel streams scale goodput nearly linearly from `9.91 MB/s` (`N = 1`) to `70.74 MB/s` (`N = 16`, `7.14x` speedup) with zero redundant bytes.

![Enhanced parallel connections sweep](Results/Part2_Case2_Enhanced_connections_throughput.png)

Full numerical tables are available in [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md).

---

## 13. Limitations

- **Linux/POSIX dependency**: Relies on POSIX sockets, `pthreads`, `sem_t`, `scandir`/`alphasort`, and `MSG_NOSIGNAL`; does not compile natively on Windows without WSL or a POSIX compatibility layer.
- **No whitespace in filenames**: Protocol headers parse `FILE <name> <size>` and `RESUME` fields using whitespace delimiters (`sscanf`/`strtok_r`), assuming filenames have no spaces.
- **No cryptographic integrity check**: Correctness relies on TCP checksums and announced byte counts; no per-file MD5/SHA-256 checksums are exchanged on the wire.
- **Static dataset assumption during `RESUME`**: Because the server is stateless and resolves `RESUME` against the current `alphasort` listing, adding or deleting files in `<topics_root_dir>` mid-transfer can invalidate file positions.
- **No transport encryption or authentication**: Plaintext TCP protocol without TLS or client access control.

---

## 14. Future Improvements

- Add per-file SHA-256 verification and length-prefixed or escaped filename framing to support arbitrary filenames.
- Replace thread-per-connection with a persistent thread pool or `epoll`-based event loop for high-concurrency deployments (`C10K+`).
- Support byte-range chunking within large individual files rather than only whole-file round-robin partitioning in `Part2_Case2_Enhanced`.
- Add socket timeouts (`SO_RCVTIMEO` / `SO_SNDTIMEO`) and exponential backoff on client reconnects instead of a fixed `50 ms` sleep.

---

## 15. Technologies Used

- **Language**: C (GNU C17, compiled with `gcc -Wall -Wextra -O2 -pthread`)
- **Networking & Concurrency**: POSIX Sockets (`AF_INET`, `SOCK_STREAM`, `TCP_NODELAY`), POSIX Threads (`pthread`), POSIX Semaphores (`sem_t`)
- **Build & Automation**: GNU Make, Bash (`verify_all_topics.sh`, `lab_servers.sh`), Python 3 (`asyncio`, `csv`, `statistics`, `matplotlib`)
- **Dataset**: Kaggle Animals-10 (10 topic directories)
