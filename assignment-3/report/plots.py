#!/usr/bin/env python3
"""Figures for report.tex, from the CSVs and logs in ../load-tests. stdlib + matplotlib only; rerun any time:
    python3 plots.py        (writes report/images/*.png, overwriting)"""
import csv
import os
import re
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
RUNS = os.path.join(HERE, "..", "load-tests", "runs")
BENCH = os.path.join(HERE, "..", "load-tests", "bench")
OUT = os.path.join(HERE, "images")
os.makedirs(OUT, exist_ok=True)
plt.rcParams.update({"font.size": 6.5, "axes.titlesize": 7, "axes.labelsize": 6.5, "legend.fontsize": 5.5,
                     "axes.spines.top": False, "axes.spines.right": False, "lines.linewidth": 0.9})
W, H = 3.4, 1.4


def rows(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def save(fig, name):
    fig.tight_layout(pad=0.4)
    fig.savefig(os.path.join(OUT, name), dpi=220)
    plt.close(fig)


def queue(run, name, title, brokers=("b1", "b2")):
    fig, ax = plt.subplots(figsize=(W, H))
    for b, style in zip(brokers, ("-", "--", ":")):
        r = rows(f"{RUNS}/{run}/queue_{b}.csv")
        ax.plot([int(x["elapsed_s"]) / 60 for x in r], [int(x["depth"]) / 1000 for x in r], style, label=f"broker {b[1]}")
    ax.set(xlabel="minutes", ylabel="thousand msgs queued", title=title)
    ax.legend(frameon=False)
    save(fig, name)


def endurance_throughput():
    r1, r2 = rows(f"{RUNS}/endurance-30m/queue_b1.csv"), rows(f"{RUNS}/endurance-30m/queue_b2.csv")
    n = min(len(r1), len(r2))
    t = [int(r1[i]["elapsed_s"]) / 60 for i in range(n)]
    pub = [int(r1[i]["publish_rate"]) + int(r2[i]["publish_rate"]) for i in range(n)]
    ack = [int(r1[i]["ack_rate"]) + int(r2[i]["ack_rate"]) for i in range(n)]
    fig, ax = plt.subplots(figsize=(W, H))
    ax.plot(t, [p / 1000 for p in pub], label="accepted (publish rate, 2 brokers)")
    ax.plot(t, [a / 1000 for a in ack], label="persisted (ack rate, 2 brokers)", alpha=0.8)
    ax.set(xlabel="minutes", ylabel="thousand swipes/s", title="Endurance: ingest and persist rate", ylim=(0, 100))
    ax.legend(frameon=False, loc="upper right")
    save(fig, "endurance_throughput.png")


def endurance_db(run="endurance-30m", name="endurance_db.png", title="Endurance: database"):
    r = rows(f"{RUNS}/{run}/db_metrics.csv")
    t = [int(x["elapsed_s"]) / 60 for x in r]
    fig, axs = plt.subplots(4, 1, figsize=(W, 2.85), sharex=True)
    series = [("rows_ins_s", 1000, "k rows inserted/s"), ("wal_mb_s", 1, "WAL MB/s"),
              ("disk_util_pct", 1, "disk busy %"), ("hit_ratio_pct", 1, "buffer hit %")]
    for ax, (col, div, lab) in zip(axs, series):
        ax.plot(t, [float(x[col] or 0) / div for x in r], lw=0.6)
        ax.set_ylabel(lab)
    axs[3].set_ylim(90, 100.5)
    axs[0].set_title(title)
    axs[3].set_xlabel("minutes")
    save(fig, name)


def disks(run, name, title, data, wal):
    """iostat -dxmt 5 on the DB host (iostat_db.txt): data-disk writes/s and busy %, WAL MB/s; data = device(s) holding
    the data directory (several are summed for writes/s and averaged for busy %), wal = the WAL device"""
    t0 = datetime.strptime(rows(f"{RUNS}/{run}/db_metrics.csv")[0]["time"], "%H:%M:%S")
    t, ts, w, u, wal_mb = [], None, {}, {}, {}
    for line in open(f"{RUNS}/{run}/iostat_db.txt"):
        m = re.match(r"\d\d/\d\d/\d\d (\d\d:\d\d:\d\d)", line)
        if m:
            ts = (datetime.strptime(m.group(1), "%H:%M:%S") - t0).total_seconds() / 60
            continue
        p = line.split()
        if ts is None or not p or p[0] not in data + (wal,):
            continue
        if p[0] == wal:
            wal_mb[ts] = float(p[8])
        else:
            w[ts] = w.get(ts, 0) + float(p[7])
            u.setdefault(ts, []).append(float(p[-1]))
    t = sorted(w)
    fig, axs = plt.subplots(3, 1, figsize=(W, 2.2), sharex=True)
    axs[0].plot(t, [w[x] / 1000 for x in t], lw=0.6)
    axs[0].set_ylabel("data k writes/s")
    axs[1].plot(t, [sum(u[x]) / len(u[x]) for x in t], lw=0.6)
    axs[1].set_ylabel("data busy %")
    axs[2].plot(sorted(wal_mb), [wal_mb[x] for x in sorted(wal_mb)], lw=0.6)
    axs[2].set_ylabel("WAL MB/s")
    axs[0].set_title(title)
    axs[2].set_xlabel("minutes")
    save(fig, name)


def ingest_vs_written(run, name, title, brokers):
    qs = [rows(f"{RUNS}/{run}/queue_{b}.csv") for b in brokers]
    n = min(len(q) for q in qs)
    t = [int(qs[0][i]["elapsed_s"]) / 60 for i in range(n)]
    pub = [sum(int(q[i]["publish_rate"]) for q in qs) / 1000 for i in range(n)]
    pat = re.compile(r"^(\d\d:\d\d:\d\d) processed=\d+ rate=\d+/s .*?written=\d+ rate=(\d+)/s")
    log = [pat.match(l) for l in open(f"{RUNS}/{run}/consumer_log.txt")]
    log = [m.groups() for m in log if m]
    t0 = datetime.strptime(log[0][0], "%H:%M:%S")
    tw = [(datetime.strptime(x[0], "%H:%M:%S") - t0).total_seconds() / 60 for x in log]
    fig, ax = plt.subplots(figsize=(W, H))
    ax.plot(t, pub, label="ingest (broker publish rate, summed)")
    ax.plot(tw, [int(x[1]) / 1000 for x in log], label="written to PostgreSQL (consumer log)", alpha=0.8)
    ax.set(xlabel="minutes", ylabel="thousand swipes/s", title=title, ylim=(0, 100))
    ax.legend(frameon=False, loc="upper right")
    save(fig, name)


def db_conns():
    r = rows(f"{RUNS}/endurance-30m/db_metrics.csv")
    t = [int(x["elapsed_s"]) / 60 for x in r]
    fig, ax = plt.subplots(figsize=(W, H))
    ax.plot(t, [int(x["conns"]) for x in r], label="connections (all)")
    ax.plot(t, [int(x["active"]) for x in r], label="active (running a query)", lw=0.5)
    ax.set(xlabel="minutes", ylabel="backends", title="Endurance: DB connections (max_connections 200)")
    ax.legend(frameon=False, loc="center right")
    save(fig, "db_connections.png")


def consumer_log():
    out = []
    pat = re.compile(r"^(\d\d:\d\d:\d\d) processed=\d+ rate=(\d+)/s .*cpu=(\d+)% consumers=(\d+)% aggregators=(\d+)% "
                     r"dbwriters=(\d+)% other=(\d+)%")
    for line in open(f"{RUNS}/endurance-30m/consumer_log.txt"):
        m = pat.match(line)
        if m:
            out.append(m.groups())
    return out


def consumer_cpu():
    log = consumer_log()
    t0 = datetime.strptime(log[0][0], "%H:%M:%S")
    t = [(datetime.strptime(x[0], "%H:%M:%S") - t0).total_seconds() / 60 for x in log]
    fig, ax = plt.subplots(figsize=(W, H))
    for i, lab in ((3, "consumers (10)"), (4, "aggregators (2)"), (5, "DB writers (10)"), (6, "other: GC, JIT, rabbit I/O")):
        ax.plot(t, [int(x[i]) for x in log], label=lab, lw=0.7)
    ax.set(xlabel="minutes", ylabel="% of one core", title="Endurance: consumer CPU by pool")
    ax.legend(frameon=False, ncol=2, loc="upper left")
    ax.set_ylim(0, 160)
    save(fig, "consumer_cpu.png")


def memory():
    fig, ax = plt.subplots(figsize=(W, H))
    for host, lab in (("consumer-1", "consumer"), ("db-1", "database"), ("server-1", "server 1"), ("broker-1", "broker 1")):
        r = rows(f"{RUNS}/endurance-30m/host_{host}.csv")
        ax.plot([i * 5 / 60 for i in range(len(r))], [int(x["mem_used_mb"]) for x in r], label=lab, lw=0.7)
    ax.set(xlabel="minutes", ylabel="MB used (8 GB hosts)", title="Endurance: memory per host")
    ax.legend(frameon=False, ncol=2, loc="upper left")
    ax.set_ylim(0, 800)
    save(fig, "memory.png")


def bench_value(run, pat):
    for line in open(f"{BENCH}/{run}/bench.txt"):
        m = re.search(pat, line)
        if m:
            return m.groups()
    raise SystemExit(f"{run}: {pat} not found")


def batch():
    sizes = (100, 500, 1000, 5000)
    tput = [int(bench_value(f"2a-max-b{b}", r"throughput: ([\d,]+)")[0].replace(",", "")) / 1000 for b in sizes]
    fig, ax = plt.subplots(figsize=(W, H))
    bars = ax.bar([str(b) for b in sizes], tput, color="#4c78a8")
    ax.bar_label(bars, fmt="%.0f", fontsize=6)
    ax.axhline(47, color="k", ls=":", lw=0.7)
    ax.text(3.45, 49, "47K/s target", ha="right", fontsize=5.5)
    ax.set(xlabel="batch size (swipes), flush 100 ms", ylabel="thousand swipes/s", title="Max write rate by batch size")
    save(fig, "batch_max.png")

    cfgs = [("2b-47k-b100-f100", "100/100"), ("2b-47k-b500-f500", "500/500"), ("2b-47k-b1000-f100", "1000/100"),
            ("2b-47k-b1000-f1000", "1000/1000"), ("2b-47k-b5000-f1000", "5000/1000")]
    p50, p99 = [], []
    for run, _ in cfgs:
        g = bench_value(run, r"Persist lag .*: (\d+)/(\d+)/(\d+)/(\d+) ms")
        p50.append(int(g[0]))
        p99.append(int(g[2]))
    fig, ax = plt.subplots(figsize=(W, H))
    xs = range(len(cfgs))
    ax.bar([x - 0.2 for x in xs], p50, 0.4, label="p50", color="#4c78a8")
    ax.bar([x + 0.2 for x in xs], p99, 0.4, label="p99", color="#e45756")
    for x, a, b in zip(xs, p50, p99):
        ax.text(x - 0.2, a, str(a), ha="center", va="bottom", fontsize=5)
        ax.text(x + 0.2, b, str(b), ha="center", va="bottom", fontsize=5)
    ax.set_xticks(list(xs))
    ax.set_xticklabels([c[1] for c in cfgs])
    ax.set(xlabel="batch size / flush ms, 47K swipes/s", ylabel="persist lag (ms)", title="Persist lag per config")
    ax.legend(frameon=False)
    save(fig, "batch_lag.png")


def main_phase(run):
    total = 0
    for c in (1, 2):
        with open(f"{RUNS}/{run}/client{c}.txt") as f:
            for line in f:
                m = re.match(r"Main phase .*, (\d+) swipes/s", line)
                if m:
                    total += int(m.group(1))
                    break
    return total / 1000


def tuning():
    cfgs = [("apples-2x1m-ack-after-commit", "2 brokers,\n3 servers"), ("tune-flush20-2x1m", "2 brokers,\nFLUSH_MS 20"),
            ("final-3b-2x1m", "3 brokers,\n2 servers"), ("tune-3b-384t-2x1m", "3 brokers,\n384 threads"),
            ("tune-3b-pool200-384t-2x1m", "3 brokers, 384 thr.,\npool 200, 400 thr.")]
    vals = [main_phase(r) for r, _ in cfgs]
    fig, ax = plt.subplots(figsize=(W, H))
    bars = ax.bar(range(len(cfgs)), vals, color=["#4c78a8", "#9ecae9", "#54a24b", "#e45756", "#f2a6a5"])
    ax.bar_label(bars, fmt="%.1f", fontsize=6)
    ax.set_xticks(range(len(cfgs)))
    ax.set_xticklabels([c[1] for c in cfgs], fontsize=4.8)
    ax.set(ylabel="thousand swipes/s (main phase)", title="Tuning runs, 2 x 1M swipes", ylim=(0, 80))
    save(fig, "tuning.png")


if __name__ == "__main__":
    tuning()
    queue("stress-1m", "queue_stress.png", "Stress 1M: queue depth")
    queue("endurance-30m", "queue_endurance.png", "Endurance: queue depth")
    endurance_throughput()
    endurance_db()
    r2 = "final-3b-endurance-30m"
    queue(r2, "queue_endurance2.png", "Endurance run 2 (3 brokers): queue depth", ("b1", "b2", "b3"))
    ingest_vs_written(r2, "ingest_endurance2.png", "Endurance run 2: ingest vs written", ("b1", "b2", "b3"))
    endurance_db(r2, "endurance2_db.png", "Endurance run 2: database")
    r3 = "e3-endurance-30m"
    ingest_vs_written(r3, "ingest_endurance3.png", "Endurance run 3: ingest vs written", ("b1", "b2", "b3"))
    disks(r3, "disks_endurance3.png", "Endurance run 3: database disks", ("nvme0n1",), "nvme1n1")
    db_conns()
    consumer_cpu()
    memory()
    batch()
