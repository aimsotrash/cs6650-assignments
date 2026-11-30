#!/usr/bin/env python3
"""One-screen summary of a run folder: client throughput, host CPU (avg/peak of busy samples), hottest core,
broker flow-control samples, queue depth peak.   python3 analyze.py runs/<name> [...]"""
import csv, glob, os, re, sys, collections

def busy(rows, col):
    v = [float(r[col]) for r in rows if r.get(col, "").replace(".", "").isdigit()]
    v = [x for x in v if x > 15]
    return (sum(v) / len(v), max(v), len(v)) if v else (0, 0, 0)

for d in sys.argv[1:]:
    print(f"== {os.path.basename(d)}")
    s = open(os.path.join(d, "settings.txt")).read().strip() if os.path.exists(os.path.join(d, "settings.txt")) else ""
    print("  " + s.split(" -> ")[0])
    tot_o = tot_m = 0
    for f in sorted(glob.glob(os.path.join(d, "client*.txt"))):
        t = open(f).read()
        m = re.search(r"Main phase \((\d+) threads\): \d+ ms, (\d+) swipes/s", t)
        o = re.search(r"Overall throughput: (\d+)", t)
        fail = re.search(r"Failed swipes: (\d+)", t)
        p = re.findall(r"^p99: ([\d.]+)", t, re.M)
        c = re.search(r"Client CPU \(main phase\): (\d+)% busy.*about ([\d,]+)", t)
        if m and o:
            tot_o += int(o.group(1)); tot_m += int(m.group(2))
            print(f"  {os.path.basename(f)}: overall {int(o.group(1)):,} main {int(m.group(2)):,}  failed {fail.group(1) if fail else '?'}  "
                  f"p99 {p[0] if p else '?'} ms  cpu {c.group(1) + '% (limit ~' + c.group(2) + ')' if c else '?'}")
    print(f"  TOTAL overall {tot_o:,}  main {tot_m:,}")
    for f in sorted(glob.glob(os.path.join(d, "host_*.csv"))):
        name = os.path.basename(f)[5:-4]
        rows = list(csv.DictReader(open(f)))
        a, pk, n = busy(rows, "cpu_busy_pct")
        core = collections.defaultdict(list)
        pc = os.path.join(d, f"percore_{name}.csv")
        if os.path.exists(pc):
            for line in open(pc):
                parts = line.strip().split(",")
                if len(parts) == 3 and parts[2].isdigit():
                    core[parts[0]].append(max(int(parts[2]), 0))
        # per sample time: the busier core; report avg over busy samples
        hot = [max(v) for v in core.values() if len(v) >= 2 and sum(v) / len(v) > 15]
        hc = f"  hottest core avg {sum(hot)/len(hot):.0f}% peak {max(hot)}%" if hot else ""
        print(f"  {name:12s} cpu avg {a:5.1f}% peak {pk:3.0f}% (n={n}){hc}")
    fl = os.path.join(d, "flow.csv")
    if os.path.exists(fl):
        flow = collections.Counter(); samples = collections.Counter(); qflow = collections.Counter()
        for r in csv.DictReader(open(fl)):
            if r["connection_states"] == "error":
                continue
            samples[r["broker"]] += 1
            m = re.search(r"'flow': (\d+)", r["connection_states"])
            if m and int(m.group(1)) > 0:
                flow[r["broker"]] += 1
            if "'flow'" in r["queue_states"]:
                qflow[r["broker"]] += 1
        for b in samples:
            print(f"  flow {b}: connections in flow in {flow[b]}/{samples[b]} samples, a queue in flow in {qflow[b]}/{samples[b]}")
    for f in sorted(glob.glob(os.path.join(d, "queue_b*.txt"))):
        t = open(f).read().strip().splitlines()
        print(f"  {os.path.basename(f)}: " + " | ".join(x.strip() for x in t[-3:]))
