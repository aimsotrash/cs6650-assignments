# Monitoring

Run these during a test (`load-tests/pipeline.sh` and `load-tests/bench.sh` start and stop them and collect their output).

| What | How |
|---|---|
| Database: transactions/s, statements/s, rows inserted/updated per s, HOT update share, buffer cache hit ratio, WAL MB/s and full-page images, connections (all / active), backends waiting on locks / LWLocks / I/O, autovacuum workers, disk IOPS, MB/s and % busy, database size, `active_skiers` size with its TOAST table | `sudo -u postgres python3 db_monitor.py db_metrics.csv [seconds] [disk]` on the DB host: a CSV row per second, averages/peaks at the end (Ctrl-C or SIGTERM). Lock wait time = the `lock_waits` column summed (backend-seconds). |
| Slowest statements | `pg_stat_statements` (calls, mean and total time), saved at the end of every bench run |
| Queue depth (ready and unacked separately) and publish/deliver/ack rates | `RABBIT_PASS=... python3 queue_monitor.py http://BROKER_IP:15672 queue_metrics.csv [seconds]`, one per broker. A swipe is acked only once its batch is in the database, so up to `PREFETCH` (2000) messages per resort are unacked: that's the write-behind buffer, not a backlog. "ready" is the backlog. |
| Consumer: swipes counted and their rate, consumer lag, ready messages, swipes written and their rate, writer buffers, batch write time and persist lag (commit time - ingest time) p50/p95/p99/max, DB failures, parked/replayed swipes, circuit breaker state, duplicates, rejected, broadcasts, CPU (whole process and per pool: consumers, aggregators, DB writers, other = GC, JIT, rabbit I/O) | `journalctl -u skitrak-consumer -f` on the consumer host, a line every 5 s |
| CPU, memory, network of a host | `bash host_stats.sh 300 > stats.csv` on each host (CSV every 5 s) |
| The DB host's EBS burst balance | CloudWatch `EBSByteBalance%` / `EBSIOBalance%` for the instance (the m8azn.large EBS baseline is 156 MB/s and 5,000 IOPS, with a 30-minute burst): `aws cloudwatch get-metric-statistics --region us-west-2 --namespace AWS/EC2 --metric-name EBSByteBalance% --dimensions Name=InstanceId,Value=<db instance id> --start-time ... --end-time ... --period 60 --statistics Minimum` |
| Write path alone (no RabbitMQ) | `java -cp consumer.jar WriteBench` (see `load-tests/bench.sh`) |
