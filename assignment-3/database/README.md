# Database design

PostgreSQL 17 on one EC2 host (m8azn.large: 2 cores at 5 GHz, 8 GB, 100 GB gp3). Files: `schema.sql` (tables and
indexes), `skitrak.conf` (settings), `postgres-setup.sh` (install), `queries.sql` (the core and analytics queries),
`reset.sql` (empty the tables between test runs). The `SKIER_LIFT=true` WriteBench variant needs the commented-out `skier_lift` DDL at the bottom of `schema.sql` (that table was dropped from the real schema). The numbers below are from `load-tests/bench/` (WriteBench: the
consumer's real write path with no RabbitMQ in front) and `load-tests/runs/` (the whole pipeline).

## Why PostgreSQL (relational) for these queries

The goal was the fastest pipeline, so the database had to take at least the ~47K swipes/s Assignment 2 ingested,
with room to spare, and still answer the queries.

- **The queries are aggregations, not just lookups.** Q1 and Q3 are lookups by skier, but Q2 (top N per resort/day),
  Q4 (unique skiers in a time window) and every analytics query are GROUP BY / ORDER BY ... LIMIT / count-distinct
  questions. SQL plus the right indexes and rollups answers all of them in one place.
- **Idempotent writes and aggregates in one round trip.** Each batch is one statement: an `INSERT ... SELECT FROM
  unnest(arrays) ON CONFLICT (event_id) DO NOTHING RETURNING ...` feeding the aggregate upserts in the same statement.
  Only swipes that were really new reach the aggregates, so writing a batch twice (a redelivery, a replay) changes
  nothing, and raw rows and aggregates commit together.
- **Fast enough.** WriteBench measured 187-203K swipes/s on small tables and 142K/s sustained up to 68M rows (load-tests/bench).
  In the pipeline the consumer drained a 1.5M backlog into the database at 201,971 swipes/s written, 2.3x the 86.0K/s
  maximum main-phase rate the pipeline reached (load-tests/recheck-2026-11-30). At this volume, with the final settings, persisting is not the bottleneck.
- **Rejected:** DynamoDB (about $0.63 per million writes, at 2+ writes per swipe a 30-minute endurance run would eat
  the lab budget; no aggregation); Cassandra/Scylla (fast writes, but counters are not idempotent and there is no
  ORDER BY across partitions or count-distinct, so the analytics would move into the app); Redis (great for
  leaderboards, but a weak system of record: no history, memory-bound); MySQL/InnoDB (clusters the table on the
  primary key, so UUID keys mean page splits; no unnest/data-modifying CTE).
- **Consistency:** one primary, so the database itself is strongly consistent (a committed swipe is visible to every
  read). The only staleness is the write-behind delay in front of it (below).

## Schema and indexes

| Table | Key | What it's for | Size at 68M swipes |
|---|---|---|---|
| `swipes` (event_id, ingest_ts, skier_id, resort_id, day_id, lift_id, vertical, ride_time) | `event_id` uuid | every swipe once (history); `event_id` is the idempotency key | 9 GB |
| `skier_day` (resort, day, skier, runs, vertical, last_ts) | (resort_id, day_id, skier_id) | Q1 totals, Q2, Q3, analytics | 190 MB, 1M rows |
| `active_skiers` (minute, resort_id, skiers bit(100000)) | (minute, resort_id) | Q4 | 10 rows per minute |
| `swipes_per_second` (second, resort_id, swipes) | (second, resort_id) | swipes per second/minute | 1 row per second and resort |

Indexes, and why:
- `swipes` primary key on a **time-ordered event_id** (the servers make UUIDv7-style ids: 48 bits of ms time first).
  Random UUIDs would put inserts all over a 2.7 GB index once it outgrows memory; time-ordered ones append at its
  right edge.
- `swipes (skier_id, resort_id, day_id, lift_id)`: Q1's favorite lift per resort/day as an index-only scan of the
  skier's entries (0.24 ms for a skier with ~680 swipes, at 68M rows). Measured against the alternatives at 68M:
  a plain `(skier_id)` index needed ~680 heap reads (300 ms, over the 200 ms target), and a `skier_lift` aggregate
  table grew to ~30M randomly-updated rows that pushed the disk to its IOPS limit (the write rate fell from 146K to
  28K/s). This index costs one entry per swipe and stayed cached (1.9 GB).
- `swipes` BRIN on `ingest_ts` (168 KB at 68M rows): time-range scans for ad-hoc questions, almost free to keep up.
  A btree `(ingest_ts, skier_id)` I first had for Q4 was 2.7 GB and still took 5 s for one minute's
  `count(DISTINCT)` (the sort spilled to disk): dropped.
- `skier_day`: no index on `vertical`. Q2 (top 100 of a resort/day) is a primary-key range scan of <= 100K rows plus a
  top-N sort: 23 ms at 68M swipes. Without an index on the column that changes, every update is a HOT update
  (fillfactor 80): no index writes. Plus `(skier_id)` for Q1/Q3 (<= 10 rows per skier and day).
- **Rollups instead of materialized views.** `swipes_per_second` and `active_skiers` are updated in the same statement
  as the raw insert, so they are always current (an incrementally maintained materialized view, no REFRESH). Q4 is
  `bit_count(bit_or(skiers))` over the window's minutes: exact, to the minute, under 4 ms for any window. Each batch
  ORs its skiers' bits in, and setting a bit twice changes nothing, so this rollup is idempotent too.
  Ceiling: skier IDs must be 1-100000 (one bit each, the client's range, checked by the server and the consumer);
  past that I'd split the bitmap by skier range (one row per range), or use HyperLogLog if an estimate is fine.
- **Every key includes the resort**, and each resort has one live writer, so writers don't wait on each other. The
  dead-letter replayer is a second writer, so every upsert locks its rows in key order (`ORDER BY`): the first outage
  test hit `deadlock detected` between the replayer and a live writer without it.
- Impact on writes: 511 bytes of WAL per swipe; 142K swipes/s sustained at 68M rows with the DB host's CPU at 78%
  and the disk 58% busy (load-tests/bench/3-scale68m-b1cov). At the pipeline's rate (~61-75K/s) the database host
  is at 30-42% CPU.

## Read your own writes: the stats API

`GET /skiers/{skierID}/stats` reads the database (the spec says "served from persisted data"): any server behind
the load balancer can answer, and the answer survives a consumer restart. The tradeoff is staleness: a swipe reaches
the database after the queue, the writer's buffer (up to FLUSH_MS = 100 ms) and the batch commit. Measured persist
lag (ingest -> commit) p50 ~70 ms, p99 ~125-155 ms at full load. A skier who reads right after a swipe almost never
sees it: the probe in the load client found the stats missing the new swipe in 98.5-100% of immediate reads (per client).

So the response says how fresh it is (`asOf`: the skier's newest swipe in it), and a caller that must see its own
swipe passes the eventId its POST returned: `GET /skiers/{id}/stats?after=<eventId>`. The server then looks that
eventId up by primary key every 50 ms (giving the connection back in between) until it is there, up to 1 s, and
says whether it waited and how long. The swipe's row and its aggregate updates commit in one transaction, so once the
row is there the stats include it. Measured: p50 ~100 ms of waiting, p99 ~150 ms, nothing missing after the wait
except while the database or the consumer was down (the wait gives up after 1 s and the answer says so).

Rejected: serving stats from the consumer's in-memory aggregate (fresh, but one node, gone on restart, and not
persisted data); a timestamp as the session token (it comes from different servers' clocks and different writers
commit at different times: the eventId is exact).

## Scaling, backup and recovery

- **Scale up first** (week 9): the write path ran at 2.3x the maximum ingest rate (201,971 written/s in the drain vs 86.0K/s) on one 2-core host. Next steps: a bigger
  instance; then shard by resort (every table and every writer is already partitioned by resort, so resorts 1-5 and
  6-10 on two databases needs no schema change; Q1/Q3/Q4 would ask both shards); a streaming read replica for the
  stats API (it already tolerates ~100 ms of staleness, a replica adds a few ms).
- **Retention:** partition `swipes` by day and drop old partitions; the aggregates are small.
- **Backup:** nightly `pg_basebackup` plus WAL archiving to S3 (point-in-time recovery), or EBS snapshots of the data
  volume. Restore: the base backup plus the WAL up to the wanted time.
- **Recovery after a crash:** Postgres replays its WAL (synchronous_commit stays on: a swipe is acked to RabbitMQ only
  after its batch commits, so a lost commit would lose swipes). A database outage loses nothing: the circuit breaker
  parks batches in a RabbitMQ dead-letter queue and a replayer writes them back (tested: Postgres stopped for 20 s at
  45K swipes/s, 1.16M swipes parked and replayed, every total equal, ingest unaffected). The consumer rebuilds its
  in-memory leaderboard from `skier_day` at startup (tested: kill -9 mid-run, leaderboard = database afterwards).
