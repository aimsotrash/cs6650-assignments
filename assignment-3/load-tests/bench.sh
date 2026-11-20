#!/bin/bash
# Runs one WriteBench configuration and puts everything it produced in load-tests/bench/<name>/ (run from my laptop):
#   bash load-tests/bench.sh <db public IP> <bench/consumer host public IP> <name> [SETTING=value ...]
#   e.g. bash load-tests/bench.sh 1.2.3.4 5.6.7.8 grid-b1000-f100 BATCH_SIZE=1000 FLUSH_MS=100 RATE=47000 TOTAL=3000000
# expects on the DB host: ~/database (reset.sql) and ~/db_monitor.py; on the bench host: ~/consumer.jar,
# ~/host_stats.sh and ~/db.env (DB_URL, DB_USER, DB_PASS; chmod 600, so the password is never on a command line).
# the tables are emptied first unless one of the settings is KEEP=1 (to keep a big table for the next run or for
# the query timings)
set -euo pipefail
DB=${1:?usage: bench.sh <db IP> <bench IP> <name> [SETTING=value ...]}
BENCH=${2:?bench host public IP}
name=${3:?run name}
shift 3
out="$(dirname "$0")/bench/$name"
mkdir -p "$out"
ssh_db() { ssh -o StrictHostKeyChecking=accept-new "ec2-user@$DB" "$@"; }
ssh_bench() { ssh -o StrictHostKeyChecking=accept-new "ec2-user@$BENCH" "$@"; }

if [[ " $* " != *" KEEP=1 "* ]]; then
  ssh_db "sudo -u postgres psql -d skitrak -q < database/reset.sql"
fi
ssh_db "sudo -u postgres psql -d skitrak -qAt -c 'SELECT pg_stat_statements_reset()' > /dev/null"
# monitors in the background, stopped (SIGTERM -> summary; background jobs ignore SIGINT) through their pid files
# after the run. (postgres can't read ec2-user's home, hence the copy to /tmp and the reset script on stdin)
ssh_db "cp db_monitor.py /tmp/; cd /tmp; sudo -u postgres python3 db_monitor.py /tmp/db_metrics.csv > /tmp/db_monitor.txt 2>&1 < /dev/null & echo \$! > /tmp/db_monitor.pid;
        bash ~/host_stats.sh 86400 > /tmp/host_db.csv 2>&1 < /dev/null & echo \$! > /tmp/host_stats.pid"
ssh_bench "bash host_stats.sh 86400 > /tmp/host_bench.csv 2>&1 < /dev/null & echo \$! > /tmp/host_stats.pid"

# the settings go to the bench as environment variables (they are only names and numbers)
ssh_bench "set -a; . ./db.env; set +a; env $* java ${JAVA_OPTS:--Xms2g -Xmx2g} -cp consumer.jar WriteBench" | tee "$out/bench.txt"

ssh_db "sudo kill -TERM \$(cat /tmp/db_monitor.pid); kill \$(cat /tmp/host_stats.pid); sleep 2;
        cd /tmp && sudo -u postgres psql -d skitrak -c \"SELECT calls, round(mean_exec_time::numeric, 2) AS mean_ms,
          round(total_exec_time::numeric) AS total_ms, left(query, 60) AS query FROM pg_stat_statements
          ORDER BY total_exec_time DESC LIMIT 8\"" > "$out/pg_stat_statements.txt"
ssh_bench "kill \$(cat /tmp/host_stats.pid)"
scp -q "ec2-user@$DB:/tmp/db_metrics.csv" "ec2-user@$DB:/tmp/db_monitor.txt" "ec2-user@$DB:/tmp/host_db.csv" "$out/"
scp -q "ec2-user@$BENCH:/tmp/host_bench.csv" "$out/"
echo "settings: $*" > "$out/settings.txt"
cat "$out/db_monitor.txt"
