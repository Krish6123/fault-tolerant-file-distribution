# System Architecture

This document describes the internal design, wire protocols, concurrency model, fault-injection mechanism, and session recovery state machines implemented across the four variants of the **Fault-Tolerant Topic-Based File Distribution Service**.

All four implementations are written in C using POSIX sockets (`AF_INET`, `SOCK_STREAM`), POSIX threads (`pthread`), and POSIX semaphores (`sem_t`), and compile with `gcc -Wall -Wextra -O2 -pthread`.

---

## 1. Module Structure Across Variants

| Module | Role | Used In |
|---|---|---|
| `common.c` / `common.h` | Buffered socket reader (`bufio_t`), `send_all()`, case-insensitive topic lookup (`resolve_topic_dir()`), file listing (`filelist_load()`), chunked sender (`send_file()`), ordered transfer (`serve_sequence()`), semaphore-bounded accept loop (`run_threaded_server()`) | All (`Part1` has its own `common.c`/`.h`; all `Part2_*` directories share an identical `common.c`/`.h`) |
| `fault.c` / `fault.h` | Per-connection `rand_r()` fault-injection state (`fault_t`) | `Part2_Case1`, `Part2_Case2`, `Part2_Case2_Enhanced` |
| `session.c` / `session.h` | Client-side checkpoint state, 1024-byte `.session` mirror file, and reconnect/resume loop (`session_run()`) | `Part2_Case2`, `Part2_Case2_Enhanced` |
| `parallel.c` / `parallel.h` | Spawns `N` worker threads running independent `session_run()` instances and aggregates metrics (`run_parallel()`) | `Part2_Case2_Enhanced` |
| `server.c` | CLI parsing, request parsing, per-case serving logic, and server-side `STATS` logging | All |
| `client.c` | CLI parsing, transfer orchestration, and client-side `STATS` logging | All |

---

## 2. Core Primitives

### 2.1 Topic-to-Directory Mapping (`resolve_topic_dir`)

Rather than maintaining an in-memory hash table or hardcoded manifest, the server treats the filesystem under `<topics_root_dir>` as the topic directory table:
- Opens `<topics_root_dir>` via `opendir()` / `readdir()`.
- Skips dot-prefixed entries (`ent->d_name[0] == '.'`).
- Matches directory names case-insensitively with `strcasecmp()` (so `cane`, `Cane`, and `CANE` all resolve to `cane/`).
- Verifies with `stat()` and `S_ISDIR()` that the match is a directory.

Because the topic table is read-only on disk, concurrent worker threads do not share mutable topic state and require no locking.

### 2.2 Mixed Text/Binary Framing (`bufio_t`)

Headers are newline-delimited ASCII lines (`\n`, with optional `\r\n` stripped), while file contents are transmitted as raw unencoded binary bytes immediately following each `FILE` or `RESUMED` header.

To read both text lines and fixed-length binary payloads from the same TCP byte stream without losing buffered lookahead bytes:
- `bufio_t` maintains a `65536`-byte (`BUFIO_SIZE`) internal read buffer (`buf[start..end)`).
- `bufio_read_line()` scans up to `\n` from the buffer, refilling via `recv()` when exhausted.
- `bufio_read_exact()` (Part 1) and `bufio_read_some()` (Part 2) consume from the same `[start, end)` window before calling `recv()`.
- In Part 2, `bufio_t.recv_bytes` accumulates every byte returned by `recv()`, providing exact `wire_bytes` accounting (payload + headers + control responses).

On the write side, `send_all()` loops until all bytes are written, retrying on `EINTR`. In Part 2, `send_all()` passes `MSG_NOSIGNAL` and both `server.c` and `client.c` ignore `SIGPIPE` (`signal(SIGPIPE, SIG_IGN)`) so abrupt client/server disconnects return errors cleanly instead of terminating the process. Accepted client sockets set `TCP_NODELAY`.

### 2.3 Filename Assumptions

`FILE <name> <size>` and `RESUME ... <name> <offset>` headers are parsed with `sscanf()` / `strtok_r()` on whitespace. Filenames are therefore assumed to contain no spaces. Part 2 clients also reject filenames containing `/` to prevent path traversal outside `<output_dir>/<topic>/`.

---

## 3. Concurrency Model

```
Part 1 (--single-threaded)
  accept() ──> handle_client() ──> close() ──> next accept()

Part 1 (default) & All Part 2 Servers
  sem_wait(&slot_sem) ──> accept() ──> pthread_create(detached) ──> handle() ──> close() ──> sem_post(&slot_sem)
  (excess incoming TCP connections queue in kernel listen backlog = 128)
```

- **Part 1 (`Part1/server.c`)**: Compiles a single `server` executable that supports both sequential mode (`--single-threaded`) and multi-threaded mode (default `max_concurrent = 20`, or an integer override).
- **Part 2 (`common.c: run_threaded_server`)**: Always multi-threaded, bounded by a counting semaphore `g_slots` initialized to `max_concurrent` (default `20`). Calling `sem_wait(&g_slots)` **before** `accept()` prevents unbounded thread spawning under load while letting excess clients wait in the kernel `listen()` queue (`LISTEN_BACKLOG = 128`).

---

## 4. Fault Injection Model (`fault.c`, `send_file`)

All three Part 2 servers use the same server-side fault injector (`fault.c`):

1. Each accepted connection receives a monotonically increasing `conn_id` and initializes a thread-local `fault_t` with:
   - `p`: per-chunk failure probability in `[0.0, 1.0]`.
   - `seed`: `base ^ (conn_id * 2654435761UL)`, where `base` comes from `FAULT_SEED` (if set in the environment) or `time(NULL) ^ (getpid() << 16)`.
2. Inside `send_file()`, each file is read in `CHUNK_SIZE = 65536` (64 KB) blocks.
3. **Immediately before** `send_all()` writes a 64 KB chunk to the socket, `fault_should_fail(&fi)` draws `r` uniformly from `[0, 1)` using `rand_r(&f->seed)`.
4. If `r < p`:
   - The chunk is **not** sent.
   - The server logs `FAULT,topic=<t>,file=<f>,offset=<pos>` to stdout.
   - `send_file()` returns `1`, and `conn_thread()` calls `shutdown(cfd, SHUT_RDWR)` followed by `close(cfd)`.
5. Control connections (`GET <topic> PARALLEL <N>`) and protocol header lines (`OK`, `FILE`, `RESUMED`, `END`, `ERR`) never trigger fault injection.

Because the check runs once per 64 KB chunk, a topic containing $C$ chunks survives a single pass without failure with probability $(1 - p)^C$. Files smaller than 64 KB have one decision point at offset `0`, while larger files can fail at any 64 KB boundary.

---

## 5. Wire Protocols & Variant Behavior

### 5.1 Part 1 & Part 2 Case 1 (`GET` Only)

```
Client -> Server:  GET <topic>\n

Server -> Client:  ERR TOPIC_NOT_FOUND <topic>\n
               or  ERR BAD_REQUEST\n
               or  ERR SERVER_ERROR\n
               or  OK <nfiles>\n
                   FILE <filename_1> <size_1>\n
                   <size_1 raw bytes>
                   ...
                   FILE <filename_n> <size_n>\n
                   <size_n raw bytes>
                   END\n
```

- **Part 1**: Single request per connection; client exits `0` if `files_ok == nfiles`, else `1`.
- **Part 2 Case 1**: Server uses unsorted `filelist_load(tpath, &fl, 0)` (`scandir` without `alphasort`). Client loops up to `max_attempts` (default `100000`). If the stream ends before `END\n`, the client discards progress (`useful = 0`), reconnects (waiting `50 ms` on `connect()` failure), issues `GET <topic>` again, and overwrites existing files via `O_TRUNC`.

### 5.2 Part 2 Case 2 (Stateless Server, Client Checkpoint + `RESUME`)

Case 2 introduces deterministic file ordering (`filelist_load(tpath, &fl, 1)` using `scandir` + `alphasort`) so both client and server agree on the exact file sequence without exchanging a manifest.

```
Initial request:
  Client -> Server:  GET <topic>\n
  Server -> Client:  OK <nfiles>\n  [FILE <name> <size>\n <bytes>]*  END\n

Resume after drop:
  Client -> Server:  RESUME <topic> <last_file> <offset>\n
  Server -> Client:  ERR INVALID_CHECKPOINT\n
                 or  RESUMED <last_file> <size - offset>\n
                     <remaining (size - offset) raw bytes>
                     [FILE <next_file> <size>\n <bytes>]*
                     END\n
```

#### Server Statelessness & Validation (`Part2_Case2/server.c`, `serve_sequence`)
- The server keeps **no per-client state** in memory.
- On `RESUME <topic> <last_file> <offset>`, the server loads the sorted directory listing, finds `<last_file>`, and checks `0 <= offset <= size`.
- If `<last_file>` is missing, `offset` fails parsing, or `offset > size`, the server replies `ERR INVALID_CHECKPOINT\n` before sending any payload.
- If `offset == size` (the connection dropped right after the last byte of a file before the next `FILE` header), the server sends `RESUMED <last_file> 0\n` and proceeds immediately to the next file.

#### Client Checkpoint & Disk Mirror (`Part2_Case2/session.c`)
- **In-memory checkpoint**: `checkpoint_t { valid, name, offset }`. Set to `(name, 0)` upon reading `FILE <name> <size>`, and incremented after every `write_full()` (`pwrite`).
- **On-disk mirror**: Stored at `<output_dir>/.<topic>.session` (outside `<output_dir>/<topic>/` so the downloaded directory stays identical to the source). Written as a fixed `1024`-byte record via `pwrite(..., 0)`:
  ```
  FTFS1
  <topic>
  <filename>
  <offset>
  END
  ```
- The mirror is updated every `64 KB` (`CHUNK_SIZE`) during `recv_payload()` and upon completion of each file, then unlinked (`ck_remove()`) when `END` is received.
- **Process-restart recovery**: At startup, `session_run()` calls `ck_load()`. If the mirror is valid and the partial file exists on disk with `st_size >= ck.offset`, the client resumes from `(ck.name, ck.offset)`.
- **Consistency on `RESUMED`**: Before appending the remaining bytes, the client opens the file without `O_TRUNC` and calls `ftruncate(ffd, ck.offset)` so any trailing bytes written between the last 64 KB mirror flush and a crash are discarded cleanly.
- **Fallback**: On `ERR INVALID_CHECKPOINT`, the client clears the checkpoint, removes the mirror, resets `useful = 0`, and falls back to `GET <topic>`.

### 5.3 Part 2 Case 2 Enhanced (Parallel TCP Connections)

Enhanced Case 2 parallelizes transfers across `N` blocking TCP connections (`1 <= N <= 256`, default `4`) using round-robin whole-file partitioning over the sorted file listing.

```
1. Control connection (never fault-injected):
   Client -> Server:  GET <topic> PARALLEL <N>\n
   Server -> Client:  OK <nfiles> <total_bytes>\n

2. N independent worker threads (0 <= i < N):
   Initial:  STREAM <topic> <i> <N>\n  ->  OK <n_i>\n  [FILE ...]*  END\n
   Resume:   RESUME <topic> <i> <N> <last_file> <offset>\n  ->  RESUMED ... | ERR INVALID_CHECKPOINT
```

- **Deterministic partitioning**: Worker `i` (`0 <= i < N`) owns all files at indices `k` in the `alphasort`-ordered directory listing such that `k % N == i`. Neither side needs to transmit or reassemble a file list.
- **Independent recovery**: Each worker `i` runs `session_run()` with `enhanced = 1`, maintaining its own checkpoint and mirror file `<output_dir>/.<topic>.session.<i>`, and tolerating independent mid-stream faults on its own TCP socket.
- **Backward compatibility**: `Part2_Case2_Enhanced/server.c` also accepts plain `GET <topic>` and `RESUME <topic> <file> <offset>` (`i = 0, N = 1`).
- **Sanity verification**: After `pthread_join()` across all `N` workers, the client checks that `tot.useful == total_bytes` announced by the control connection.
