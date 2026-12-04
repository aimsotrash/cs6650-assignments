# AI Usage Reflection — CS6650 Assignment 3

**AI tool:** Claude Code

Claude drafted this file from the session; I edited it and checked every claim against the logs.

## 1. How I used AI

I used Claude Code as a design, implementation-review, debugging, and analysis aid while extending my Assignment 2 SkiTrak message-driven service with PostgreSQL persistence and read APIs. This reflection summarizes AI-assisted work across the assignment. It does not claim that every activity described below appears in one conversation, or that AI independently implemented, ran, or validated the system.

I used AI to compare the Assignment 2 and Assignment 3 requirements, inspect the existing producer and consumer layout, reason through the database schema and write-behind path, examine outage and redelivery behavior, review deployment and storage scripts, interpret load-test and endurance results, and organize the LaTeX report.

The linked [Claude Code session transcript](transcripts/claude-code-session.md) records one repository-review session. It includes discussion of the server/client, consumer/database, monitoring scripts, test evidence, and report. It is not a complete record of all AI use during the assignment. The transcript is an edited Markdown rendering: hidden reasoning and tool output are omitted, and it has no per-message timestamps. Repository commits can corroborate when code and documentation changed, but they do not establish the timing or completeness of individual chat messages.

The work was not a greenfield rewrite. The existing producer, RabbitMQ routing, consumer-side aggregation, and WebSocket leaderboard remained the base. The main new problem was how to persist every swipe without putting PostgreSQL on the HTTP POST path or breaking the existing ordering and acknowledgement behavior.

The main areas of assistance were:

- **Assignment analysis and migration:** identifying which parts of Assignment 2 could stay in place and which parts needed to change for persisted swipe history, database-backed statistics, and analytics.
- **Database design:** comparing the query requirements with schema options; reviewing the `swipes`, `skier_day`, `active_skiers`, and `swipes_per_second` tables; and reasoning about primary keys, covering indexes, BRIN, rollups, and write amplification.
- **Write-behind persistence:** reviewing the per-resort `DbWriter` design, batch-size and flush-time settings, idempotent SQL, transaction boundaries, retry behavior, and the point at which a RabbitMQ delivery is safe to acknowledge.
- **Failure handling:** reasoning about the circuit breaker, `skitrak.db.dead` and `skitrak.db.bad`, replay behavior, duplicate deliveries, lock ordering, database outages, and consumer restarts.
- **Stats and metrics APIs:** reviewing the persisted-data contract for `GET /skiers/{id}/stats`, the `?after=<eventId>` read-your-own-writes option, HikariCP as a bulkhead, and the five-second cache for the heavier `/metrics` queries.
- **Deployment and storage:** reviewing PostgreSQL settings, the EC2 layout, RabbitMQ broker placement, the ALB, systemd services, monitoring, and the later decision to put PostgreSQL WAL on a separate EBS volume.
- **Testing and performance analysis:** comparing WriteBench runs, end-to-end throughput, read-your-own-writes probes, failure-injection runs, the November 30 throughput re-check, and the December 4 endurance experiments.
- **Report preparation:** organizing the architecture and database explanation, distinguishing short peak-throughput runs from endurance runs, and checking that the final report did not claim guarantees that the implementation or test evidence did not establish.

I used AI as a design and debugging aid, not as a substitute for implementation or testing. The benchmark and endurance figures below are reported from the assignment's run outputs and report. AI assistance helped review and interpret that evidence; the measurements themselves are not AI-generated. I checked recommendations against the Java and SQL code, deployment scripts, test folders, and report measurements rather than treating an explanation as proof that the system worked.

## 2. Suggestions I accepted

### 2.1 Keep PostgreSQL persistence out of the HTTP POST path

I kept the existing message-driven boundary from Assignment 2. `SkierServlet` publishes a persistent swipe message to the resort queue and returns HTTP 201 only after RabbitMQ confirms the publish. PostgreSQL is behind the consumer. This means a successful POST confirms broker acceptance; it does not mean the swipe has already been committed to the database.

**Where:** `server-v3/src/main/java/SkierServlet.java` and `consumer-v3/src/main/java/ConsumerApp.java`.

### 2.2 Use one idempotent statement for each write batch

I kept the batch insert pattern in which `DbWriter` sends arrays of swipe fields to PostgreSQL. The statement inserts rows into `swipes` with `ON CONFLICT (event_id) DO NOTHING`, then feeds only the rows returned by that insert into the aggregate upserts. The raw history and the query-facing aggregates therefore commit in one transaction. Replaying a batch with already-persisted event IDs does not add those swipes to the aggregates a second time.

The batch is flushed when it reaches the configured batch size or when the oldest buffered swipe reaches the flush interval. The final settings use a batch size of 1,000 and `FLUSH_MS=100`.

**Where:** `consumer-v3/src/main/java/DbWriter.java` and `deployment/consumer.env`.

### 2.3 Acknowledge RabbitMQ only after the batch is safe

I kept the acknowledgement boundary suggested by the write-behind design: the consumer does not acknowledge a swipe merely because it has been copied into an in-memory writer buffer. A delivery is acknowledged only after its batch commits, or after the batch has been confirmed in the database dead-letter queue so that it can be replayed later.

The writer retries failed database batches and shares a circuit breaker across writers. With the configured threshold reached, the breaker opens and writers stop repeatedly attempting database writes. Batches are parked in `skitrak.db.dead`; the replayer submits them after the database becomes available. The separate `skitrak.db.bad` queue keeps batches that cannot be decoded or repeatedly fail replay out of the normal loop.

**Where:** `DbWriter.java`, `CircuitBreaker.java`, `DbDeadLetters.java`, and `ConsumerPool.java`.

**Verification:** The fixed PostgreSQL-outage run parked and replayed 1,164,862 swipes during a 20-second outage, with zero dead letters. The fixed consumer-kill run recognized 2,419 redeliveries and reconciled the persisted total without losing swipes.

### 2.4 Use the event ID for read-your-own-writes

I kept the recommendation to use the exact `eventId` returned by the POST as the token for a read-your-own-writes request. A timestamp is not a reliable substitute because requests can reach different servers and different resort writers can commit in a different order. `GET /skiers/{id}/stats?after=<eventId>` checks the database for that exact ID, polling every 50 ms and releasing the connection between checks, for at most one second.

Once the event row exists, the associated `skier_day` aggregate is committed in the same transaction. The response reports whether the event was persisted and how long the server waited. Normal stats reads also include `asOf` so callers can see the newest activity represented in the result.

**Where:** `server-v3/src/main/java/SkierStats.java` and `SkierServlet.java`.

### 2.5 Bound the database read pool and cache expensive metrics briefly

I kept HikariCP for the ingest servers rather than allowing every request to create its own database connection. The configured pool has eight connections per server and a one-second connection wait; if the pool is exhausted, the endpoint returns a service-unavailable response rather than letting database contention consume all Tomcat request threads.

For `/metrics`, the live persisted swipe count and first/last persisted seconds are read on each call, because the load client polls them to see when the database has caught up. The heavier Q1–Q4 and analytics results are cached for five seconds per server, with `?fresh=1` to request a refresh.

**Where:** `server-v3/src/main/java/AppListener.java`, `MetricsServlet.java`, and `deployment/setenv.sh`.

### 2.6 Separate PostgreSQL WAL from the data volume

The December 4 deployment update adds a separate EBS volume for PostgreSQL WAL. The setup script locates the device by size rather than assuming that an EBS volume always appears under the same NVMe device name, checks that it is empty before formatting, mounts it at `/pgwal`, and moves `pg_wal` there through a symlink. The deployment script creates a 100 GB data volume and a separate WAL volume, each within the Learner Lab's 3,000 IOPS / 125 MB/s per-volume cap.

I kept this separation because WAL writes and data-file writes should not compete for the same volume. The later endurance run showed that this does not remove the data volume's own IOPS ceiling, so the result is a deployment improvement with a known remaining limit, not a claim that storage is no longer a bottleneck.

**Where:** `database/postgres-setup.sh`, `deployment/aws-setup.sh`, and `deployment/README.md`.

## 3. Suggestions I did not carry into the final implementation

### 3.1 Do not add a separately updated `skier_lift` aggregate table

I did not keep the `skier_lift` aggregate-table approach for the favorite-lift query. At 68M swipes, it grew to roughly 30M randomly updated rows and pushed the disk to its IOPS limit in the benchmark comparison. The selected design uses the covering index `swipes (skier_id, resort_id, day_id, lift_id)` instead. It adds one index entry per swipe but supports an index-only scan for the favorite-lift lookup.

**Where:** `database/schema.sql`, `database/README.md`, and `load-tests/bench/3-scale68m-*`.

### 3.2 Do not use a large timestamp B-tree plus `count(DISTINCT)` for Q4

The first Q4 design used a B-tree on `(ingest_ts, skier_id)` with `count(DISTINCT skier_id)`. At 68M swipes, the index was about 2.7 GB and the query took seconds for longer windows. I replaced it with the `active_skiers` bitmap rollup: one bitmap per minute and resort, combined with `bit_or` and counted with `bit_count`. It is exact for the supported whole-minute windows and setting the same bit twice is idempotent.

**Where:** `database/schema.sql`, `database/queries.sql`, and `MetricsServlet.java`.

### 3.3 Do not index the frequently updated `skier_day.vertical` column

I did not add an index on `vertical` just to make the leaderboard ordering appear simpler. The top-N query scans the resort/day primary-key range and sorts the bounded result. Leaving the changing `vertical` column unindexed allows updates to remain HOT when the page has room, avoiding an index update on every swipe batch.

### 3.4 Do not make the in-memory leaderboard the stats API's source of truth

The consumer's in-memory aggregation remains useful for the live leaderboard, but I did not use it to answer `/skiers/{id}/stats`. The API reads PostgreSQL so that either ingest server can answer and persisted results survive a consumer restart. The tradeoff is write-behind staleness, which is exposed through `asOf` and the optional event-ID wait rather than hidden.

### 3.5 Do not treat the RAID0 endurance experiment as the deployed disk layout

The December 4 `e4-endurance-30m` experiment striped the PostgreSQL data directory across three gp3 volumes and kept WAL on a separate volume. It was useful for testing whether more data-volume IOPS removed the queue growth observed in run 3, but it was not the deployed layout. It also relied on EC2 EBS burst capacity and was stopped after about 24 minutes, so I did not use it as evidence of a completed 30-minute or indefinite endurance run.

## 4. A decision I had to reason through

The main database decision was how to keep the raw event history and the data required by the assignment's queries current without making every query scan the entire `swipes` table.

The final schema separates raw history from small query-facing aggregates:

- `swipes` stores each accepted swipe once, keyed by its time-ordered `event_id`.
- `skier_day` stores runs, vertical, and last activity by resort, day, and skier. It supports skier stats, resorts visited, and the resort/day leaderboard.
- `active_skiers` stores a fixed-size bitmap for each minute and resort. Q4 combines those bitmaps to count unique skiers over a time window.
- `swipes_per_second` stores per-second counts for the analytics API.

The important part is that all four structures are updated from the rows newly inserted by the same batch statement. This avoids a situation where the raw swipe is committed but an aggregate update is not, or where a replay increments an aggregate twice. Each aggregate key includes the resort, and each resort has one live writer. The dead-letter replayer is another writer, however, so upserts are ordered by key to avoid the deadlock found during the initial outage test.

## 5. A place where I corrected an AI suggestion

The first throughput interpretation placed too much weight on RabbitMQ broker CPU and treated the roughly 70K swipes/s plateau as a possible broker limit. I did not keep that conclusion after the November 30 re-check. The re-check changed one part of the system at a time and showed that the one-JVM-per-client-host load generator was the first limit in the earlier runs. Two client JVMs per host reached 82,573 swipes/s overall / 85,967/s during the main phase when sending directly to the servers, and 77,954 / 81,023 through the warmed ALB, with zero failed swipes.

The December 4 endurance results added a separate qualification. The short pipeline re-check did not prove that the database could never become a bottleneck at larger table sizes. Run 3 reached about 88M rows before the single data volume reached its IOPS limit, even though WAL was on its own volume. The striped-data experiment showed improved behavior for the observed 24-minute window, but it was not the final deployment and used EBS burst capacity.

This changed the conclusion from one broad bottleneck claim into two test-specific findings: the original short-run ceiling was first limited by the load client, while long-running persistence at a larger table size could become data-volume-IOPS-limited.

## 6. Testing and performance evidence

The following values are from the Assignment 3 README/results and report, not target values or estimates:

- **WriteBench:** the batch sweep measured about 187K swipes/s with a batch size of 1,000 on the smaller test data. The covering-index design sustained 142,296 swipes/s at 68M rows in the scale test.
- **Pipeline backlog drain:** the consumer drained a 1.5M-message backlog into PostgreSQL at a peak of 201,971 written swipes/s (205,772 processed/s), about 2.3 times the 86.0K/s main-phase maximum from the later throughput re-check.
- **PostgreSQL outage:** the fixed 20-second outage run parked and replayed 1,164,862 swipes, with zero dead letters. The initial failing run exposed a lock-order deadlock between the replayer and a live writer; the final upserts lock their aggregate keys in order.
- **Consumer termination:** the fixed `kill -9` run recognized 2,419 redeliveries and persisted the swipes without loss. The initial failing run exposed a race in the redelivery check.
- **Read-your-own-writes:** immediate stats reads were stale in 69/69 baseline probes, 110/111 stress probes, and 15,325/15,325 endurance probes. The event-ID wait reduced the misses, but it is bounded at one second: the stress run had one miss in 111, and the endurance run had 253 misses in 15,325 when database lag exceeded the wait window.
- **Throughput re-check:** two JVMs per client host reached 82,573/s overall / 85,967/s main phase directly to the servers and 77,954/s / 81,023/s through the warmed ALB. Both runs used six million swipes and reported zero failed swipes.
- **Endurance run 1:** the earlier 100M run with two brokers persisted 100,015,325 swipes. Near 60M rows, continuous checkpoint activity and the original 3,000-IOPS gp3 volume caused a large backlog of about 1.89M messages. The database caught up after the clients finished; this was a storage/checkpoint configuration problem, not evidence of message loss.
- **Endurance run 2:** with three brokers and the corrected volume/WAL/checkpoint settings, the system sustained about 60.5K swipes/s for 28 minutes and persisted 100,016,350 swipes, with zero failed swipes and zero HTTP retries. The database caught up about 0.24 seconds after the last client finished.
- **Endurance run 3, December 4:** with two client JVMs per client host and a separate WAL volume, the system averaged about 71.2K swipes/s for 21 minutes. The data volume reached its IOPS limit at about 88M rows; queue depth grew to about 1.82M and the pre-set stop criteria halted the clients at about 24 minutes. The backlog drained in about 40 seconds; 102,696,503 swipes were persisted and there were zero dead letters. Client summary files were not retained because the clients were killed at the stop point, so the report uses broker and consumer measurements for the rate.
- **Striped-data experiment, December 4:** the `e4` test put the data directory on three gp3 volumes in RAID0 and kept WAL separate. It persisted 102,262,207 swipes over 1,425 seconds (about 71.8K/s), with ready queues at zero at every check. It was stopped after about 24 minutes; the RAID members were around 94% busy by 23.5 minutes. This was an exploratory layout, not the deployed configuration, and used EBS burst capacity.

These results separate correctness, throughput, and endurance. A short test with no failed swipes is not proof of long-term endurance; a fully persisted backlog after stopping clients is not proof that the consumer kept up during the entire run; and a database write benchmark is not the same as the full HTTP-to-RabbitMQ-to-consumer pipeline.

## 7. Limitations and takeaway

The stats API's read-your-own-writes option is deliberately bounded. It polls for at most one second, so a large database backlog or an outage can still produce `persisted: false`. Ordinary stats reads can be stale because the database is updated asynchronously. The live leaderboard and persisted stats have different freshness guarantees.

The `active_skiers` bitmap represents skier IDs 1–100,000; the current validation and schema depend on that range. PostgreSQL is one primary, not a sharded cluster or a read-replica deployment. Backup and point-in-time recovery are described in the design notes but were not exercised as part of these tests. The December 4 RAID0 experiment is not the submitted deployment and does not prove sustainable throughput once EBS burst capacity is depleted.

Overall, AI assistance was most useful for comparing design alternatives, making failure boundaries explicit, and checking whether a conclusion followed from the actual measurements. I still had to check whether a proposal matched the actual code, preserve the assignment's persistence and recovery constraints, and interpret the measurements rather than assuming that a busy broker, a successful POST, or a short throughput run explained the whole system.
