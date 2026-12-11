#!/bin/bash
# Lab helper (run on the SERVER node): starts all four servers for ONE failure probability and keeps them running.
#   Part 1 (no faults) on <base>, Part2_Case1 on <base>+1, Part2_Case2 on <base>+2, Part2_Case2_Enhanced on <base>+3.
# usage: ./lab_servers.sh <topics_root_dir> <failure_probability> [base_port=9100]      (Ctrl-C stops all four)
ROOT=$1; P=$2; BASE=${3:-9100}
[ -z "$ROOT" ] || [ -z "$P" ] && { echo "usage: $0 <topics_root_dir> <failure_probability> [base_port]"; exit 1; }
DIR=$(cd "$(dirname "$0")/.." && pwd); LOG="$DIR/Results/server_logs"; mkdir -p "$LOG"
"$DIR/Part1/server" $BASE "$ROOT" 64                                  > "$LOG/part1_p$P.log"  2>&1 &
"$DIR/Part2_Case1/server" $((BASE+1)) "$ROOT" "$P" 64                 > "$LOG/case1_p$P.log"  2>&1 &
"$DIR/Part2_Case2/server" $((BASE+2)) "$ROOT" "$P" 64                 > "$LOG/case2_p$P.log"  2>&1 &
"$DIR/Part2_Case2_Enhanced/server" $((BASE+3)) "$ROOT" "$P" 64        > "$LOG/case3_p$P.log"  2>&1 &
trap 'kill $(jobs -p) 2>/dev/null' INT TERM EXIT
echo "servers up (failure probability $P): Part1:$BASE  Case1:$((BASE+1))  Case2:$((BASE+2))  Enhanced:$((BASE+3))   - Ctrl-C to stop"
wait
