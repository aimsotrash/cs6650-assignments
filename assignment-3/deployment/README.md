# Deployment

Everything runs on EC2 in `us-west-2` (AWS Academy Learner Lab), Amazon Linux 2023, every host an **m8azn.large**
(2 cores at 5.0 GHz, 8 GB; the fastest `.large`, same as Assignment 2's final runs). The Learner Lab allows at most
9 instances and 32 vCPUs, sizes up to `.large`.

**All hosts are in `us-west-2b`.** The first launch in `us-west-2a` (Assignment 2's zone) failed with
`InsufficientInstanceCapacity` for m8azn.large, so everything goes in 2b: keep every later host in the same zone
(cross-zone traffic is slower and costs money).

## Scripts (run from `assignment-3/` on my laptop)

| Script | What it does |
|---|---|
| `bash deployment/aws-setup.sh <laptop public IP> <AZ> <role>...` | once: imports `~/.ssh/id_ed25519.pub` as key pair `cs6650-a3` and creates the security groups below; then launches one instance per role given (`broker`, `consumer`, `db`, `server`, `client`), named `cs6650-a3-<role>-<n>`. The db gets a 100 GB gp3 volume (default 5,000 IOPS / 156 MB/s), the rest 20 GB. Since late November 2026 the lab denies gp3 volumes above 3,000 IOPS / 125 MB/s, so launch the db with `DB_IOPS=3000 DB_THROUGHPUT=125`. |
| `bash deployment/fleet.sh list\|stop\|start [name...]` | lists the instances (state, public and private IPs) or stops/starts them. Stop everything after each test session; public IPs change on every start, so re-read them with `list`. |
| `bash load-tests/bench.sh <db IP> <bench IP> <name> [SETTING=value...]` | one WriteBench run with the DB and host monitors, results in `load-tests/bench/<name>/` |
| `bash deployment/alb-setup.sh <server instance id>...` | once: the internal ALB (HTTP :80 -> servers :8080, health check `/skitrak/health`, sticky sessions, idle timeout 120 s) |
| `bash load-tests/pipeline.sh <name> <alb\|server-N> <clients> <threads> <swipes> [KEEP=1] [HISTOGRAM=1]` | one end-to-end load test: empties the database and restarts the consumer, starts every monitor, runs the clients at the same time, collects everything in `load-tests/runs/<name>/` |

## Hosts (9, the Learner Lab maximum; 18 vCPUs)

Current topology: **3 brokers + 2 servers** (the first runs used 2 brokers + 3 servers; same 9-instance cap). `RABBIT_HOSTS` in `setenv.sh` and `consumer.env` lists all three brokers. How server-3 became broker-3: it was deregistered from the ALB target group, `tomcat` was disabled, the broker security group was attached, `rabbitmq-setup.sh` was run, and the instance was renamed `cs6650-a3-broker-3`.

| Host | What runs there |
|---|---|
| `cs6650-a3-db-1` | PostgreSQL 17 (`database/`), 100 GB gp3 for the data and a 90 GB gp3 for the WAL (`WAL_GB` in `postgres-setup.sh`), each at 3,000 IOPS / 125 MB/s: the lab now denies more per volume (and denied a 120 GB volume at launch) |
| `cs6650-a3-consumer-1` | consumer-v3 (`skitrak-consumer` systemd service); also the WriteBench host |
| `cs6650-a3-broker-1`, `-2`, `-3` | RabbitMQ (`rabbitmq-setup.sh`). Resort r's queue is on broker (r-1) % 3: resorts 1,4,7,10 on broker 1, 2,5,8 on broker 2, 3,6,9 on broker 3. Broker 1 also has the leaderboard backplane and the DB dead-letter queue `skitrak.db.dead` (and `skitrak.db.bad`) |
| `cs6650-a3-server-1`, `-2` | Tomcat 9 + server-v3 (`server-setup.sh`), behind the internal ALB `cs6650-a3-alb` |
| `cs6650-a3-client-1`, `-2` | the load client (`client.jar`); client-1 also runs `queue_monitor.py` for the brokers |

Order: database, brokers, consumer, servers, ALB, clients. Every service is enabled in systemd, so after the lab
stops and starts the instances everything comes back by itself (the consumer restarts until the brokers and the
database are up); only the public IPs change.

## Security groups (default VPC)

| Group | Inbound |
|---|---|
| `cs6650-a3-client-sg` | 22 from my laptop's IP |
| `cs6650-a3-alb-sg` | 80 from `client-sg` (the ALB is internal: clients reach it on private IPs, so the rule can name their group) |
| `cs6650-a3-server-sg` | 8080 from `alb-sg` and `client-sg`; 22 from my IP |
| `cs6650-a3-broker-sg` | 5672 from `server-sg` and `consumer-sg`; 15672 from my IP and `client-sg`; 22 from my IP |
| `cs6650-a3-consumer-sg` | 22 from my IP |
| `cs6650-a3-db-sg` | 5432 from `consumer-sg` and `server-sg`; 22 from my IP |

## Database host

Copy `database/`, `monitoring/db_monitor.py` and `monitoring/host_stats.sh` to the host, put the skitrak password in
`~/.dbpass` (mode 600), then:

```bash
export DB_PASS=$(cat .dbpass); sudo --preserve-env=DB_PASS bash database/postgres-setup.sh
```

PostgreSQL 17 from the Amazon Linux repositories, settings in `database/skitrak.conf` (included from
`postgresql.conf`), scram password login for `skitrak` from the VPC only, schema from `database/schema.sql`.
The service starts again by itself after the instance is stopped and started.

## Brokers

`sudo RABBIT_PASS=<password> bash rabbitmq-setup.sh` (Assignment 2's script): RabbitMQ from rabbitmq.com's
repositories, the management plugin, the `skitrak` user. The apps declare the exchanges and queues.

## Ingest servers

Fill in `setenv.sh` (broker and DB private IPs, passwords), copy it with `skitrak.war`, `tomcat.service` and
`server-setup.sh`, run `sudo bash server-setup.sh` (Corretto 11, Tomcat 9 in `/opt/tomcat9`, the systemd service
`tomcat`, the WAR). Health: `curl localhost:8080/skitrak/health`.

## Consumer host (also the WriteBench host)

```bash
sudo dnf install -y java-11-amazon-corretto-headless postgresql17
```

plus `consumer.jar`, `monitoring/host_stats.sh` and `~/db.env` (mode 600) with `DB_URL=jdbc:postgresql://<db private
IP>:5432/skitrak`, `DB_USER=skitrak`, `DB_PASS=...` (for WriteBench).

The consumer itself: fill in `consumer.env`, copy it with `consumer.jar`, `skitrak-consumer.service` and
`consumer-setup.sh`, run `sudo bash consumer-setup.sh`. Logs: `journalctl -u skitrak-consumer -f` (a line every 5 s);
health and the live leaderboard's totals: `curl localhost:8081/health`.

## Clients

`sudo dnf install -y java-11-amazon-corretto-headless`, copy `client.jar`, run
`java -XX:+UseParallelGC -jar client.jar http://<ALB DNS>/skitrak <threads> <swipes> <output folder> [10 histogram]`.
The ALB is new each time it's created: **warm it up** (a few minutes of steady load) before measuring, and start the
measured runs after it has scaled up, since the client resolves its name once (Assignment 2). In the re-check a new
ALB stayed at about 11.5K swipes/s for 6.5 minutes before it scaled.

**Run two client JVMs per client host** (2 x 128 threads each) for maximum-throughput runs: with one JVM per host the
client, not the pipeline, set the ~70K/s ceiling. `load-tests/recheck-2026-11-30/` has a `pipeline.sh` that does this
(`JVMS=2`, plus a `direct` target, client-N to server-N) and a `setup.sh` that sets up all 9 hosts in parallel.
