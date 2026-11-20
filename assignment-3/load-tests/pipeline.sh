#!/bin/bash
# Runs one end-to-end load test and puts everything in load-tests/runs/<name>/ (run from my laptop):
#   bash load-tests/pipeline.sh <name> <alb|server-N> <clients> <threads per client> <swipes per client> [KEEP=1] [HISTOGRAM=1]
#   e.g. bash load-tests/pipeline.sh baseline-500k alb 2 256 250000
# HISTOGRAM=1 runs the clients in histogram mode (per-second counts instead of a record per swipe: long runs)
# the clients run detached on their hosts (nohup), so a dropped ssh session can't kill a long run; this script polls
# until they exit. to stop a run early (e.g. a stop criterion fired), kill them yourself:
#   ssh ec2-user@<client-N public IP> 'kill $(cat /tmp/client.pid)'   (then this script collects as usual)
# the host IPs come from fleet.sh (they change on every start). unless KEEP=1, the database is emptied and the
# consumer restarted first (its leaderboard is loaded from the database at startup, so both start from zero).
# on the hosts: ~/db_monitor.py (db), ~/host_stats.sh (all), ~/client.jar, ~/queue_monitor.py and ~/rabbit.env
# (RABBIT_PASS, mode 600) on cs6650-a3-client-1
set -euo pipefail
name=$1 target=$2 clients=$3 threads=$4 swipes=$5
out="$(dirname "$0")/runs/$name"
mkdir -p "$out"
hosts=$(bash "$(dirname "$0")/../deployment/fleet.sh" list | awk '$4 == "running"')
pub() { echo "$hosts" | awk -v n="cs6650-a3-$1" '$1 == n {print $5}'; }
priv() { echo "$hosts" | awk -v n="cs6650-a3-$1" '$1 == n {print $6}'; }
on() { local h=$1; shift; ssh -o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30 -o ServerAliveCountMax=10 "ec2-user@$(pub "$h")" "$@"; }
all=$(echo "$hosts" | awk '{sub("cs6650-a3-", "", $1); print $1}')

if [ "$target" = alb ]; then
  url="http://$(aws elbv2 describe-load-balancers --region us-west-2 --names cs6650-a3-alb \
    --query 'LoadBalancers[0].DNSName' --output text)/skitrak"
else
  url="http://$(priv "$target"):8080/skitrak"
fi
echo "run $name: $clients client(s) x $threads threads x $swipes swipes -> $url" | tee "$out/settings.txt"

if [[ " $* " != *" KEEP=1 "* ]]; then
  on db-1 "sudo -u postgres psql -d skitrak -q < database/reset.sql"
  on consumer-1 "sudo systemctl restart skitrak-consumer"
  sleep 10
fi
start=$(date -u "+%Y-%m-%d %H:%M:%S")   # the hosts log in UTC

# monitors (background, stopped through their pid files; SIGTERM, since background jobs ignore SIGINT)
for h in $all; do
  on "$h" "bash ~/host_stats.sh 86400 > /tmp/host.csv 2>&1 < /dev/null & echo \$! > /tmp/host_stats.pid"
done
on db-1 "cp db_monitor.py /tmp/; cd /tmp; sudo -u postgres python3 db_monitor.py /tmp/db_metrics.csv > /tmp/db_monitor.txt 2>&1 < /dev/null & echo \$! > /tmp/db_monitor.pid"
b=0
for broker in $(echo "$hosts" | awk '$1 ~ /broker/ {print $1}'); do
  b=$((b + 1))
  on client-1 "set -a; . ./rabbit.env; set +a; python3 queue_monitor.py http://$(priv "${broker#cs6650-a3-}"):15672 /tmp/queue_b$b.csv > /tmp/queue_b$b.txt 2>&1 < /dev/null & echo \$! > /tmp/queue_b$b.pid"
done

# the clients, at the same time
mode=""
[[ " $* " == *" HISTOGRAM=1 "* ]] && mode="10 histogram"
for c in $(seq 1 "$clients"); do
  on "client-$c" "nohup java -XX:+UseParallelGC -jar client.jar $url $threads $swipes out $mode > client.txt 2>&1 < /dev/null & echo \$! > /tmp/client.pid"
done
for c in $(seq 1 "$clients"); do
  until on "client-$c" "! kill -0 \$(cat /tmp/client.pid) 2>/dev/null"; do sleep 10; done
  scp -q "ec2-user@$(pub "client-$c"):client.txt" "$out/client$c.txt"
done

# stop the monitors and collect
for h in $all; do
  on "$h" "kill \$(cat /tmp/host_stats.pid)" || true
  scp -q "ec2-user@$(pub "$h"):/tmp/host.csv" "$out/host_$h.csv" || true
done
on db-1 "sudo kill -TERM \$(cat /tmp/db_monitor.pid)"
sleep 2
scp -q "ec2-user@$(pub db-1):/tmp/db_metrics.csv" "ec2-user@$(pub db-1):/tmp/db_monitor.txt" "$out/"
for i in $(seq 1 "$b"); do
  on client-1 "kill -TERM \$(cat /tmp/queue_b$i.pid)" || true
  sleep 1
  scp -q "ec2-user@$(pub client-1):/tmp/queue_b$i.csv" "ec2-user@$(pub client-1):/tmp/queue_b$i.txt" "$out/" || true
done
for c in $(seq 1 "$clients"); do
  scp -q "ec2-user@$(pub "client-$c"):out/metrics.json" "$out/metrics$c.json" || true
  scp -q "ec2-user@$(pub "client-$c"):out/throughput.png" "$out/throughput$c.png" || true
done
on consumer-1 "journalctl -u skitrak-consumer --since '$start' --no-pager -o cat" > "$out/consumer_log.txt"
grep -h -E 'Successful|Failed swipes|Overall|Main phase|^p99|^Mean|missed the swipe|server wait|caught up' "$out"/client*.txt
cat "$out/db_monitor.txt"
