#!/bin/bash
# runs the given experiments one after another: runs.sh <step>...
cd "$(dirname "$0")"
for step in "$@"; do
  case $step in
    warmup) bash pipeline.sh warmup alb 2 256 4000000 HISTOGRAM=1 ;;
    repro)  bash pipeline.sh repro-10r alb 2 256 1000000 ;;
    one)    NUM_RESORTS=1 bash pipeline.sh one-queue direct 2 256 300000 ;;
    three)  NUM_RESORTS=3 bash pipeline.sh three-queues direct 2 256 600000 ;;
    direct) bash pipeline.sh direct-10r direct 2 256 1000000 ;;
    *) echo "unknown step $step"; exit 1 ;;
  esac > "logs/run-$step.log" 2>&1
  echo "step $step exit $?"
  python3 -I analyze.py runs/*"$( [ $step = repro ] && echo repro-10r || ([ $step = one ] && echo one-queue) || ([ $step = three ] && echo three-queues) || ([ $step = direct ] && echo direct-10r) || echo warmup)"
done
