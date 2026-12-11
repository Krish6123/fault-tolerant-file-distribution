#!/bin/bash
# Correctness regression: every topic, every program, byte-for-byte comparison with the source.
# usage: ./verify_all_topics.sh <topics_root_dir> [failure_probability=0.0003]   (run from the Results/ folder, after `make` in each Part folder)
ROOT=$(cd "$1" && pwd); P=${2:-0.0003}; BASE=$(cd "$(dirname "$0")/.." && pwd); PORT=9700
OUT=$(mktemp -d); fail=0; PIDS=()
start() { "$@" > /dev/null 2>&1 & PIDS+=($!); }
start "$BASE/Part1/server" $((PORT+0)) "$ROOT"
start "$BASE/Part1/server" $((PORT+1)) "$ROOT" --single-threaded
start "$BASE/Part2_Case1/server" $((PORT+2)) "$ROOT" "$P"
start "$BASE/Part2_Case2/server" $((PORT+3)) "$ROOT" "$P"
start "$BASE/Part2_Case2_Enhanced/server" $((PORT+4)) "$ROOT" "$P"
sleep 1
printf "%-11s %-10s %-10s %-9s %-9s %-9s\n" topic "P1-multi" "P1-single" "Case1" "Case2" "Case2-Enh"
for t in $(ls "$ROOT"); do
  row=""
  for spec in "Part1:0" "Part1:1" "Part2_Case1:2" "Part2_Case2:3" "Part2_Case2_Enhanced:4"; do
    dir=${spec%%:*}; off=${spec##*:}; o="$OUT/$dir.$off"; rm -rf "$o"; mkdir -p "$o"
    "$BASE/$dir/client" 127.0.0.1 $((PORT+off)) "$t" "$o" > /dev/null 2>&1
    if [ $? -eq 0 ] && diff -rq "$ROOT/$t" "$o/$t" > /dev/null 2>&1; then r=OK; else r=FAIL; fail=1; fi
    row="$row$(printf '%-10s ' $r)"; rm -rf "$o"
  done
  printf "%-11s %s\n" "$t" "$row"
done
# case-insensitive topic name and unknown topic
o="$OUT/ci"; mkdir -p "$o"; "$BASE/Part2_Case2/client" 127.0.0.1 $((PORT+3)) CANE "$o" > /dev/null 2>&1 && diff -rq "$ROOT/cane" "$o/CANE" > /dev/null 2>&1 && echo "case-insensitive topic (CANE): OK" || { echo "case-insensitive topic: FAIL"; fail=1; }
"$BASE/Part2_Case2/client" 127.0.0.1 $((PORT+3)) no_such_topic "$o" > /dev/null 2>&1 && { echo "unknown topic: FAIL (client exited 0)"; fail=1; } || echo "unknown topic rejected: OK"
kill "${PIDS[@]}" 2>/dev/null; rm -rf "$OUT"
[ $fail -eq 0 ] && echo "ALL CHECKS PASSED" || echo "SOME CHECKS FAILED"; exit $fail
