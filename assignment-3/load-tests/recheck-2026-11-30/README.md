# Was Assignment 3 at its throughput limit? (re-check, 2026-11-30)

No. The first A3 runs put the ceiling at RabbitMQ (~70K swipes/s main phase). Rebuilt on the same 9-host
layout (3 brokers, 2 servers behind an internal ALB, 1 consumer, PostgreSQL, 2 client hosts) and tested piece by
piece, the ceiling was the **load client**. With one JVM per client host, each JVM delivered about 33K swipes/s at
67–70% host CPU (41K when it was the only client). All 256 sender threads in a JVM share one
`java.net.http.HttpClient`, the likely point of contention, though no run isolated it. Two JVMs per client host
(2 × 128 threads, the same 512 threads in total) took the same pipeline to **82,573 swipes/s overall (85,967 main) direct** and **77,954 (81,023) through
the ALB**, 0 failed. That is +16% over A3's best through the ALB (67,165 / 70,036).

## Runs

All runs: 10 resorts unless noted, 0 failed swipes, every host m8azn.large in us-west-2b. "direct" = client-N
talks to server-N with no ALB. Overall (main phase), summed over the client JVMs. CPU = host average of 5 s
samples above 15%.

| Run (`runs/...`) | Clients | Path | Overall (main) /s | What it shows |
|---|---|---|---|---|
| `warmup` | 2 × 256 thr | new ALB | 15,875 (15,918) | a new ALB sat at ~11.5K/s for 6.5 min, then scaled up |
| `repro-10r` | 2 × 256 | ALB (2 nodes, one in us-west-2a) | 27,156 (27,472) | a part-warm ALB is a confound: mean POST 18 ms vs 7 ms |
| `direct-10r` | 2 × 256 | direct | 64,943 (67,430) | **reproduces A3's ceiling without the ALB** |
| `direct-10r-hist` | 2 × 256, histogram mode | direct | 64,958 (67,583) | per-request records in the client aren't the cause |
| `direct-10r-threads` | 2 × 256 | direct | 66,297 (67,902) | per-thread `top`: busiest client thread 25%, server 10%; nothing pinned |
| `one-queue` | 2 × 256, **1 resort** | direct | 54,540 (59,665) | one queue on one broker took 57.6K/s peak: **not a per-queue limit** |
| `three-queues` | 2 × 256, 3 resorts | direct | 60,565 (64,015) | one queue per broker: about the same as 10 queues |
| `one-server` | 2 × 256 → server-1 only | direct | 59,295 (61,710) | **one server carries 59K** (83% CPU): the server tier isn't it |
| `one-client` | **1 × 256** | direct | 41,056 (42,957) | the 2nd client host adds only ~25K/s |
| `jvm2x128` | **2 hosts × 2 JVMs × 128** | direct | 73,981 (79,196) | same 512 threads, past the old ceiling; client hosts 91% CPU |
| `jvm2x256` | 2 hosts × 2 JVMs × 256 | direct | 70,147 (74,953) | 1024 threads: worse (client CPU 86–90%, p99 ~41 ms) |
| `jvm2x128-confirm` | 2 × 2 × 128, 6M swipes | direct | **82,573 (85,967)** | longer run; p99 19–21 ms |
| `alb-warm2` | 2 × 2 × 128, 8M, histogram | ALB | 81,171 (83,620) | the ALB, now scaled, carries it |
| `alb-jvm2x128` | 2 × 2 × 128, 6M | ALB | **77,954 (81,023)** | A3's deployment, +16% over A3's best |

The 3M-swipe `jvm2x128` and the 6M-swipe `jvm2x128-confirm` differ by 12% (74.0K vs 82.6K overall). Both are well
above 67K. The shorter run spends more of its time in warm-up and JIT, but run-to-run variance hasn't been measured.

## What was ruled out, and how

- **RabbitMQ per-queue limit** (my first hypothesis): one queue took 57.6K publishes/s at peak (`one-queue`).
- **RabbitMQ broker CPU**: one broker alone did 55–60K/s, three together the same ~65K. Broker CPU% overstates the
  load (Erlang schedulers busy-wait): three brokers at ~22K/s each showed 70–79%, one at 55K/s showed 86–90%.
  Flow control (`flow.csv`, from the management API) never engaged on any connection or queue in any run.
- **Broker disk**: A3's own `runs/apples-2x1m-ack-after-commit/broker_disk.txt` shows ~9 MB written per broker
  for a whole 2 × 1M run. Messages are consumed long before they need disk.
- **Ingest servers**: one server alone carried 59K/s (`one-server`).
- **ALB**: once warm it carried 78–81K/s. Cold or part-warm it caps at 11.5–27K/s.
- **EC2 networking**: `ethtool -S` on every host showed 0 for `bw_in/out`, `pps`, `conntrack` and `linklocal`
  `allowance_exceeded`.
- **Consumer and PostgreSQL**: 44–66% and 37–46% CPU; the queues never backed up.

## Where it stops now

At ~82–86K/s main phase, both the client hosts (86–89% CPU, 100% peaks) and broker-1 (86–90%, 95–97% peaks; it
has 4 of the 10 resorts) are close to full. Going further needs more client CPU, which the 9-instance lab cap
rules out without dropping a pipeline host, and a rebalanced hot shard.

## Differences from the A3 runs

- RabbitMQ 4.4.1 on Erlang 29.1.3, PostgreSQL 17.12, Corretto 11.0.33, AMI al2023 2026-11-27. The A3 jars and WAR
  are the ones built on 2026-11-19 from commit `f237c7a`.
- The DB volume is gp3 at 3000 IOPS / 125 MB/s. The lab's service control policy now denies anything above that,
  while A3's final runs used 5000 / 156. At 2–8M rows the DB stayed at 37–46% CPU, so this doesn't affect these runs.
- Runs are short (30–90 s main phase, 5 s samples), like A3's max runs; endurance was not re-run.
- `percore_*.csv` and `flow.csv` are new probes. `host_*.csv`, `queue_b*`, `db_*` and the client output match
  A3's `pipeline.sh` output.

## Scripts

- `pipeline.sh` is A3's `load-tests/pipeline.sh` with these additions: `NUM_RESORTS=<n>` (the client's 5th
  argument), target `direct` (client-N → server-N), `JVMS=<n>` (n client JVMs per host), per-core CPU and
  flow-control probes. It reads the hosts from `hosts.txt` (`fleet.sh list` format) and the ALB name from
  `alb.txt` in this folder instead of calling the AWS CLI.
- `setup.sh` sets up all 9 hosts in parallel from A3's `deployment/` scripts. It expects `hosts.txt` and a
  `conf/` folder with filled-in `setenv.sh`, `consumer.env`, `rabbit.env`, `dbpass` and `rabbitpass` (not saved).
- `runs.sh` contains the named steps above. `analyze.py runs/<name>...` prints the per-run summaries in the table.
- `percore.sh`: per-core busy % every 5 s. `flow.py`: connection and queue flow-control state per broker every 5 s.
- The fleet was terminated after these runs. To rebuild, launch with `deployment/aws-setup.sh` (set the DB
  volume to 3000 IOPS / 125 MB/s), write `hosts.txt` and `conf/`, run `setup.sh`, then create the ALB with
  `deployment/alb-setup.sh` and warm it up (about 6–7 min of load).
