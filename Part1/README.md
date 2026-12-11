# Part I — Topic-Based File Distribution

Implements the single-threaded and multi-threaded topic-based file
servers from Part I, plus the client. Written in C, POSIX sockets +
pthreads. **One `server` binary handles both modes** (see below).

## Build

```sh
make            # builds server and client
make clean
```

No warnings with -Wall -Wextra.

## Dataset setup

The Kaggle animals10 dataset needs to end up as one directory
with one sub-folder per topic (lowercase Italian names, as shipped):
cane/ cavallo/ elefante/ farfalla/ gallina/ gatto/ mucca/ pecora/
ragno/ scoiattolo/. If you received it as two zips, merge them into
one root, e.g.:

```sh
mkdir -p raw-img
unzip -q Dataset1.zip -d raw-img
unzip -q Dataset2.zip -d raw-img
```

raw-img/ is then `<topics_root_dir>`.

## Run

The server is a single binary that defaults to multi-threaded mode and
supports an optional trailing argument to select single-threaded mode
or tune the concurrency cap:

```sh
# Default (multi-threaded, default concurrency cap 20):
./server <port> <topics_root_dir>

# Single-threaded mode, for the Part I throughput comparison:
./server <port> <topics_root_dir> --single-threaded

# Multi-threaded with a custom concurrency cap:
./server <port> <topics_root_dir> <max_concurrent_threads>
```

Client (works against either mode):
```sh
./client <server_ip> <server_port> <topic> <output_dir>
# e.g. ./client 127.0.0.1 9002 Gatto ./received
# -> writes files to ./received/Gatto/
```

Topic matching is case-insensitive (`Gatto`, `gatto`, `GATTO` all
match the `gatto/` directory).

## Wire protocol

Plain-text request line, then a text/binary-mixed response:

```
Client -> Server:  GET <topic>\n

Server -> Client (error):
  ERR TOPIC_NOT_FOUND <topic>\n | ERR BAD_REQUEST\n | ERR SERVER_ERROR\n

Server -> Client (topic found):
  OK <nfiles>\n
  FILE <filename1> <filesize1>\n
  <filesize1 raw bytes>
  FILE <filename2> <filesize2>\n
  <filesize2 raw bytes>
  ...
  END\n
```

Assumes filenames contain no whitespace (true for this dataset).
common.c/common.h implement a small buffered-socket reader
(bufio_*) so header lines and the raw file bytes that immediately
follow them can be read off the same TCP stream without any framing
ambiguity.

## Design notes

- Single-threaded mode: sequential accept() loop; fully
  services one client (sends every file for its topic) before
  accepting the next. This is the Part I baseline for the throughput
  comparison.
- Multi-threaded mode (default): one worker thread per client
  connection. Concurrency is bounded by a counting semaphore of size
  max_concurrent_threads (default 20): accept() only runs once a
  slot is free, so any clients beyond the limit simply wait in the
  kernel's listen backlog -- a natural, low-complexity request queue --
  rather than spawning unbounded threads. Verified: with the limit set
  to 5, launching multiple concurrent clients still completed
  correctly (threads were reused as slots freed up).
- Timing/throughput: both server and client measure elapsed time
  with clock_gettime(CLOCK_MONOTONIC, ...) around the transfer and
  print a STATS,... line (mode, bytes, seconds, MB/s) to stdout --
  parse these from run logs (or use `Results/run_part1.py`) to build
  the throughput-vs-clients table and graph.
- Correctness check performed: ran the server (both modes) against
  the real dataset (10 topics, ~15k + ~11k files) and verified
  received files are byte-identical to the source via md5sum, plus
  tested case-insensitive matching, an unknown-topic error path, and
  multiple concurrent clients against a 5-thread-slot multi-threaded
  server.
