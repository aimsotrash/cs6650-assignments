# CS6650 Assignment 3: SkiTrak with persistence, write-behind and a stats API

Nikhil Pawar, Fall 2026

Builds on Assignment 2. The consumer now writes every swipe to PostgreSQL with write-behind: each resort's
writer collects swipes into batches (1000 swipes or 100 ms) and commits one idempotent statement per batch, and a
swipe is acked to RabbitMQ only after its batch commits. If the database is down, a circuit breaker parks batches in a
dead-letter queue and a replayer writes them back later. The ingest servers (`server-v3`) add `GET /skiers/{id}/stats`
(with read-your-own-writes via `?after=<eventId>`) and `GET /metrics`, both read from the database. Three RabbitMQ
brokers split the ten resort queues (the first runs used two); two servers sit behind an ALB (three in the first runs); two load clients drive it. Both layouts fit the 9-instance Learner Lab cap (server-3 was converted to broker-3, see `deployment/README.md`).

```
Clients -> ALB -> [2 ingest servers] -> resort.1..10 (3 brokers) -> consumers (10) -> DB writers (10) -> PostgreSQL
                                                                         |                 |  breaker open / retries failed
                                                                         v                 v
                                                      aggregators (2) -> leaderboard   skitrak.db.dead -> replayer -> PostgreSQL
Clients (stats, /metrics) -> ALB -> servers -> PostgreSQL (Hikari pool of 8 per server)
```

## Folders

| Folder | What's in it |
|---|---|
| `database/` | PostgreSQL schema, settings, install script, the core and analytics queries, design notes ([README](database/README.md)) |
| `consumer-v3/` | The consumer: consumer, aggregator and DB-writer pools, write-behind, retry, circuit breaker, dead-letter replayer, `WriteBench` |
| `server-v3/` | The ingest server: Assignment 2's publish path plus the stats and metrics APIs (Hikari pool, 5 s metrics cache) |
| `client/` | The load client: swipes, leaderboard subscribers, read-your-writes probe, `/metrics` logging |
| `deployment/` | EC2 setup: security groups, brokers, DB host, consumer service, Tomcat settings, ALB ([README](deployment/README.md)) |
| `monitoring/` | DB sampler, queue-depth sampler, per-host CPU/memory script ([README](monitoring/README.md)) |
| `load-tests/` | `bench.sh`, `pipeline.sh`, and the results: `bench/` (WriteBench: batch sizes, 68M-row index comparison) and `runs/` (pipeline runs); `recheck-2026-11-30/` (the [throughput re-check](load-tests/recheck-2026-11-30/): was ~70K/s really the limit?) |
| `report/` | The report ([`report.pdf`](report/report.pdf): database design on pages 1-2, performance report after it; LaTeX source, `plots.py` and images) |
| [`transcripts/`](transcripts/) | The AI chat transcripts for this assignment |
| [`AI_USAGE.md`](AI_USAGE.md) | How I used AI tools for this assignment |

## Build

Java 11 and Maven 3, from this folder:

```bash
mvn clean package
```

Builds `client/target/client.jar`, `consumer-v3/target/consumer.jar` and `server-v3/target/skitrak.war`.
`java -cp consumer-v3/target/consumer.jar WriteBench` runs the write path alone against a database (settings through
environment variables, see `load-tests/bench.sh`). The report's figures: `python3 report/plots.py` (needs matplotlib),
then `cd report && latexmk -pdf report.tex`.

## database

PostgreSQL 17, one primary. Tables `swipes` (every swipe once, keyed by a time-ordered `event_id`), `skier_day`
(runs and vertical per skier/resort/day), `active_skiers` (a bitmap per minute and resort for unique-skier counts) and
`swipes_per_second`. A covering index on `swipes (skier_id, resort_id, day_id, lift_id)` answers the favorite lift; there
is no index on `skier_day.vertical`, so updates are HOT. `database/README.md` has the reasoning and the measurements
(68M-row comparison of three Q1 designs, the Q4 `count(DISTINCT)` to bitmap change, backup and scaling notes).

## consumer-v3

Three fixed pools: message consumers (one per resort queue), statistics aggregators (2) and DB writers (one per
resort, each with its own connection). `DbWriter` batches and commits with one `INSERT ... ON CONFLICT DO NOTHING`
statement that feeds the aggregate upserts, acks the channel after the commit, retries a failed batch 3 times, and
parks it in `skitrak.db.dead` when the retries fail or the `CircuitBreaker` (5 failures, open 5 s) is open;
`DbDeadLetters` replays parked batches. A redelivered swipe is checked against the database on the consumer thread.
A status line every 5 s reports rates, persist lag percentiles, breaker state and CPU per pool. Settings:
`deployment/consumer.env`.

## server-v3

`SkierServlet` validates and publishes swipes (201 only after the broker's confirm) and serves
`/skiers/{id}/stats` (database; `?after=<eventId>` waits up to 1 s for that swipe to be persisted). `MetricsServlet`
serves `/metrics` (Q1-Q4 and analytics, each with its query time; analytics cached 5 s per server, live counters
uncached, `?fresh=1` bypasses the cache). Database access goes through HikariCP (`DB_POOL_SIZE`, `DB_WAIT_MS`), which
doubles as a bulkhead. Settings: `deployment/setenv.sh`.

## Results

Every host an m8azn.large in us-west-2b (PostgreSQL, consumer, 2 clients, and 3 brokers + 2 servers behind an ALB, or 2 brokers + 3 servers in the first runs).
Throughput is the sum of the two clients, overall (main phase). Every run: 0 failed swipes, and every swipe sent was
persisted. Raw output, queue samples, DB and host samples are in the linked folders; the report explains them.

| Run | Throughput swipes/s | Client POST p50 / p99 ms | DB persist lag p50 / p99 | Result |
|---|---|---|---|---|
| [Baseline 500K](load-tests/runs/baseline-500k/), 2 brokers | 55,821 (64,175) | 7.3 / 16.5 | 67 / 122 ms | queue peak 4,478 |
| [Stress 1M](load-tests/runs/stress-1m/), 2 brokers | 64,079 (69,624) | 6.9 / 14.9 | 72 / 129 ms | queue peak 5,742 |
| [Baseline 500K](load-tests/runs/final-3b-baseline-500k/), 3 brokers | 56,139 (65,412) | 7.1 / 16.4-18.7 | - | 0 failed |
| [Stress 1M](load-tests/runs/final-3b-stress-1m/), 3 brokers | 62,303 (67,339) | 6.8-7.5 / 17.9-18.4 | - | 0 failed |
| [Max, 2x1M](load-tests/runs/final-3b-2x1m/), 3 brokers, 1 client JVM per host | 67,165 (70,036) | 6.8-7.5 / 16.6-17.4 | 61-72 / 114-131 ms | 0 failed |
| [Re-check, 2 JVMs per client host](load-tests/recheck-2026-11-30/runs/jvm2x128-confirm/), 3 brokers, clients straight to the servers | **82,573 (85,967)** | 5.0 / 19.4-20.8 | - | 6M swipes, 0 failed |
| [Re-check through the ALB](load-tests/recheck-2026-11-30/runs/alb-jvm2x128/), 2 JVMs per client host | **77,954 (81,023)** | 5.2 / 18.9-19.5 | - | 6M swipes, 0 failed, +16% over the 2x1M max |
| [Drain 1.5M backlog](load-tests/runs/drain-1.5m/) | consumer peak 205,772/s into PostgreSQL | - | queue age 28.7 s | emptied in about 10 s |
| [Endurance 100M, run 1](load-tests/runs/endurance-30m/), 2 brokers | 60,777 (60,818) for 27 min | 1 / 3 (1 ms buckets) | 70 / 125 ms steady | 100,015,325 persisted; checkpoint stalls at ~95M rows (gp3 volume at 3,000 IOPS), backlog 1.9M drained |
| [Endurance, run 2](load-tests/runs/final-3b-endurance-30m/), 3 brokers, final settings | 60,448 (60,486) for 28 min = 86% of the 1-JVM max (70% of the re-check max) | mean 1.3 / p99 7-8 (1 ms buckets) | 78 / 161 ms avg (max p99 1.9 s) | 100,016,350 persisted, 0 failed, 0 retries; DB caught up 0.24 s after the last client finished; volume 5,000 IOPS / 156 MB/s, `max_wal_size` 40 GB, `checkpoint_timeout` 30 min |
| [Endurance, run 3](load-tests/runs/e3-endurance-30m/), 3 brokers, 2 client JVMs per host | 71,228 for 21 min = 83% of the re-check max, then the DB fell behind | - (client logs lost when stopped) | 245 / 409 ms avg (minutes 1-21) | 102,696,503 persisted, 0 dead letters; the data volume (the lab's 3,000 IOPS cap, WAL on a second volume) ran out of write IOPS at ~88M rows, the queues grew to 1.82M and the pre-set stop criteria fired at 24 min; the backlog drained in ~40 s |
| [Postgres outage](load-tests/runs/resilience-a2-db-outage-fixed/) | 43,981 | 2.6 / 11.4 | - | 20 s outage, 1,164,862 swipes parked and replayed, 0 lost |
| [Consumer `kill -9`](load-tests/runs/resilience-b2-consumer-kill-fixed/) | 42,587 | 2.6 / 13.2 | - | 2,419 redeliveries recognised, 0 lost |
| [WriteBench batch sweep](load-tests/bench/) | 187K/s (batch 1000), 47K/s configs in `2b-*` | - | 63 / 146 ms at 47K/s (1000/100) | `bench/2a-*`, `bench/2b-*` |
| [WriteBench at 68M rows](load-tests/bench/3-scale68m-b1cov/) | 142,296/s sustained | - | 300 / 1,035 ms | covering index vs. two alternatives: `bench/3-scale68m-*` |

The two resilience runs each found a bug (a lock-order deadlock between the replayer and a live writer; a race in the
redelivery check) that the report describes with the failing and the fixed run (`resilience-a-db-outage`,
`resilience-b-consumer-kill` are the runs before the fixes).

**Tuning** (report section 3.4): `FLUSH_MS` 20 vs 100 (70.3K vs 70.0K/s main phase, no gain), a third broker (broker CPU 93-99% down to 74-89%, same ~70K/s), 384 client threads (66.4K/s, higher latency), channel pool 200 + Tomcat 400 threads (64.8K/s, reverted). With one client JVM per client host the pipeline stopped at about 70K swipes/s main phase (67K overall).

**Bottleneck:** at first the load client, not RabbitMQ as I first concluded. The [re-check](load-tests/recheck-2026-11-30/) (report section 3.5) rebuilt the fleet and ruled out the brokers, servers, ALB, network and database one at a time; two client JVMs per client host reached 86.0K/s main phase. At that rate the next limits are the client hosts (88% CPU) and broker-1, the hot shard with 4 of the 10 resorts (86-90%). At this volume and with the final database settings PostgreSQL is not the bottleneck: the consumer-to-DB path wrote 201,971 swipes/s in the drain (2.3x the 86.0K/s maximum) and PostgreSQL alone writes 142-203K swipes/s. Endurance run 1 was disk-bound near 60M rows on the original settings (gp3 volume at 3,000 IOPS, continuous checkpoints, 1.89M backlog); run 2, with the volume and WAL fixes, ran flat.

## Links

- Report: [`report/report.pdf`](report/report.pdf)
- AI usage: [`AI_USAGE.md`](AI_USAGE.md), chat transcripts: [`transcripts/`](transcripts/)
