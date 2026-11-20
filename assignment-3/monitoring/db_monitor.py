#!/usr/bin/env python3
"""Samples PostgreSQL and the disk under it once a second during a test, on the DB host:

    sudo -u postgres python3 db_monitor.py db_metrics.csv [seconds] [disk]

Writes one CSV row per second and prints averages/peaks at the end (after [seconds], or on Ctrl-C / SIGTERM).
disk is the block device holding the data directory (default nvme0n1, the root EBS volume).
Columns: transactions/s and statements/s, rows inserted/updated per s, share of HOT updates, buffer cache hit
ratio, blocks read from disk/OS per s, WAL MB/s and full-page images/s, client connections (all / active),
backends waiting on a heavyweight lock / an LWLock / I/O right now, autovacuum workers, disk IOPS, MB/s and
% busy, database size, and active_skiers' size with its TOAST table (each batch rewrites a ~12 KB bitmap, the
old copies wait for vacuum). "Lock wait time" is the lock_waits column summed over the samples (backend-seconds).
"""
import csv
import signal
import subprocess
import sys
import time

QUERY = """
SELECT (SELECT sum(xact_commit + xact_rollback) FROM pg_stat_database),
       (SELECT coalesce(sum(calls), 0) FROM pg_stat_statements),
       (SELECT sum(tup_inserted) FROM pg_stat_database),
       (SELECT sum(tup_updated) FROM pg_stat_database),
       (SELECT coalesce(sum(n_tup_hot_upd), 0) FROM pg_stat_user_tables),
       (SELECT sum(blks_hit) FROM pg_stat_database),
       (SELECT sum(blks_read) FROM pg_stat_database),
       (SELECT wal_bytes FROM pg_stat_wal),
       (SELECT wal_fpi FROM pg_stat_wal),
       count(*) FILTER (WHERE backend_type = 'client backend'),
       count(*) FILTER (WHERE backend_type = 'client backend' AND state = 'active'),
       count(*) FILTER (WHERE wait_event_type = 'Lock'),
       count(*) FILTER (WHERE wait_event_type = 'LWLock'),
       count(*) FILTER (WHERE wait_event_type = 'IO'),
       count(*) FILTER (WHERE backend_type = 'autovacuum worker'),
       pg_database_size('skitrak'),
       coalesce(pg_total_relation_size(to_regclass('active_skiers')), 0)
FROM pg_stat_activity
"""
# which of the values above are counters (per-second rates are their differences)
COUNTERS = 9


def sample_db():
    out = subprocess.run(["psql", "-d", "skitrak", "-At", "-F,", "-c", QUERY],
                         capture_output=True, text=True, check=True).stdout.strip()
    return [float(v or 0) for v in out.split(",")]


def sample_disk(disk):
    with open("/proc/diskstats") as f:
        for line in f:
            p = line.split()
            if p[2] == disk:
                # reads, sectors read, writes, sectors written, ms spent doing I/O
                return [int(p[3]), int(p[5]), int(p[7]), int(p[9]), int(p[12])]
    raise SystemExit("no disk " + disk + " in /proc/diskstats")


def stop(signum, frame):
    raise KeyboardInterrupt


def main():
    # a background job started by a script ignores SIGINT, so it is stopped with SIGTERM
    signal.signal(signal.SIGTERM, stop)
    out = sys.argv[1]
    duration = float(sys.argv[2]) if len(sys.argv) > 2 else float("inf")
    disk = sys.argv[3] if len(sys.argv) > 3 else "nvme0n1"
    columns = ["time", "elapsed_s", "tps", "qps", "rows_ins_s", "rows_upd_s", "hot_upd_pct", "hit_ratio_pct",
               "blks_read_s", "wal_mb_s", "fpi_s", "conns", "active", "lock_waits", "lwlock_waits", "io_waits",
               "autovacuum", "disk_r_iops", "disk_w_iops", "disk_r_mb_s", "disk_w_mb_s", "disk_util_pct", "db_size_mb", "active_skiers_kb"]
    rows = []
    start = last_t = time.time()
    last_db, last_disk = sample_db(), sample_disk(disk)
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        try:
            while time.time() - start < duration:
                time.sleep(max(0.0, 1.0 - (time.time() - last_t)))
                try:
                    db = sample_db()
                except subprocess.CalledProcessError:
                    continue  # the database is down (e.g. the outage test): no sample this second
                dsk, now = sample_disk(disk), time.time()
                dt = now - last_t
                d = [(db[i] - last_db[i]) / dt for i in range(COUNTERS)]
                io = [(dsk[i] - last_disk[i]) / dt for i in range(5)]
                hits = d[5] + d[6]
                row = [time.strftime("%H:%M:%S"), round(now - start),
                       round(d[0]), round(d[1]), round(d[2]), round(d[3]),
                       round(100 * d[4] / d[3], 1) if d[3] else "",
                       round(100 * d[5] / hits, 2) if hits else "",
                       round(d[6]), round(d[7] / 2**20, 1), round(d[8]),
                       int(db[9]), int(db[10]), int(db[11]), int(db[12]), int(db[13]), int(db[14]),
                       round(io[0]), round(io[2]), round(io[1] * 512 / 2**20, 1), round(io[3] * 512 / 2**20, 1),
                       round(io[4] / 10, 1), round(db[15] / 2**20), round(db[16] / 1024)]
                writer.writerow(row)
                f.flush()
                rows.append(row)
                last_db, last_disk, last_t = db, dsk, now
        except KeyboardInterrupt:
            pass
    if not rows:
        return
    print("samples: %d" % len(rows))
    for name in ["tps", "rows_ins_s", "rows_upd_s", "wal_mb_s", "fpi_s", "disk_w_iops", "disk_w_mb_s",
                 "disk_util_pct", "active", "lwlock_waits"]:
        values = [float(r[columns.index(name)]) for r in rows]
        print("%-14s avg %10.1f  peak %10.1f" % (name, sum(values) / len(values), max(values)))
    hit = [float(r[columns.index("hit_ratio_pct")]) for r in rows if r[columns.index("hit_ratio_pct")] != ""]
    if hit:
        print("%-14s avg %10.2f  min  %10.2f" % ("hit_ratio_pct", sum(hit) / len(hit), min(hit)))
    print("lock wait time: %d backend-seconds" % sum(r[columns.index("lock_waits")] for r in rows))
    print("database size: %s MB, active_skiers (with TOAST): %s KB, peak %s KB" % (rows[-1][-2], rows[-1][-1],
          max(r[-1] for r in rows)))


if __name__ == "__main__":
    main()
