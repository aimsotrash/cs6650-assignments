#!/bin/bash
# per-core busy % every 5 s as CSV: time,core,busy
prev=$(grep '^cpu[0-9]' /proc/stat)
while sleep 5; do
  cur=$(grep '^cpu[0-9]' /proc/stat)
  paste -d' ' <(echo "$prev") <(echo "$cur") | awk -v t="$(date +%T)" '{n=NF/2; b0=$2+$3+$4+$7+$8; i0=$5+$6; b1=$(n+2)+$(n+3)+$(n+4)+$(n+7)+$(n+8); i1=$(n+5)+$(n+6); d=(b1-b0)+(i1-i0); printf "%s,%s,%.0f\n", t, $1, d ? 100*(b1-b0)/d : 0}'
  prev=$cur
done
