-- SkiTrak schema (PostgreSQL). Run as the skitrak user on the skitrak database:
--   psql -h DB_HOST -U skitrak -d skitrak -f schema.sql
--
-- one raw table (history, idempotent on event_id) and aggregates that the consumer's writers update in the
-- same statement as the raw insert (see consumer-v3 DbWriter.sql()). every query in queries.sql reads an aggregate
-- or an index, never a full scan of the raw table.

-- every swipe, once. columns ordered widest first so there is no alignment padding (64-byte tuples)
CREATE TABLE IF NOT EXISTS swipes (
  event_id  uuid        PRIMARY KEY,   -- idempotency key; time-ordered (UUIDv7 layout), so inserts land on the right edge
  ingest_ts timestamptz NOT NULL,      -- when the ingest server accepted the swipe
  skier_id  integer     NOT NULL,
  resort_id smallint    NOT NULL,
  day_id    smallint    NOT NULL,
  lift_id   smallint    NOT NULL,
  vertical  smallint    NOT NULL,
  ride_time smallint    NOT NULL       -- the client's "time" (minute of the day), kept as given
) WITH (
  -- insert-only table: vacuum every 1M new rows (not 20% of the table), so the visibility map stays current and
  -- Q1's favorite lift is answered from the swipes_skier_lift index alone (no heap reads)
  autovacuum_vacuum_insert_scale_factor = 0,
  autovacuum_vacuum_insert_threshold = 1000000
);

-- time ranges of the raw table (ad-hoc queries). BRIN keeps the min/max ingest_ts per block range: rows arrive in
-- time order, so it is tiny and costs almost nothing per insert. (a btree on (ingest_ts, skier_id) for Q4 was
-- 2.7 GB at 68M rows and still took 5 s for one minute's count(DISTINCT); Q4 now reads active_skiers)
CREATE INDEX IF NOT EXISTS swipes_ingest_brin ON swipes USING brin (ingest_ts);

-- a skier's runs and vertical per resort and day: the leaderboard (Q2), resorts visited (Q3), totals (Q1) and the
-- analytics. one writer per resort, so no two writers ever touch the same row.
-- fillfactor 80 + no index on the changing columns -> updates are HOT (no index writes, page-local)
CREATE TABLE IF NOT EXISTS skier_day (
  resort_id smallint    NOT NULL,
  day_id    smallint    NOT NULL,
  skier_id  integer     NOT NULL,
  runs      integer     NOT NULL,
  vertical  integer     NOT NULL,
  last_ts   timestamptz NOT NULL,
  PRIMARY KEY (resort_id, day_id, skier_id)   -- Q2 is a range scan of one resort/day (<= 100K rows) + top-N sort
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.05);

-- Q1 and Q3 look a skier up across resorts (<= 10 rows per day)
CREATE INDEX IF NOT EXISTS skier_day_skier ON skier_day (skier_id);

-- favorite lift per resort/day (Q1): one skier's swipes as an index-only scan (~680 entries for a skier at 68M
-- swipes, 0.2 ms). lift 5 at resort 1 and lift 5 at resort 2 are different lifts, so it groups by resort, day
-- and lift.
-- measured against the alternatives at 68M swipes (load-tests/bench/3-scale68m-*): a plain index on skier_id needed
-- ~680 heap reads (300 ms), and a skier_lift(skier, resort, day, lift) aggregate table grew to ~30M random-access rows
-- that pushed the disk to its IOPS limit (write rate fell from 146K to 28K swipes/s). this index costs one entry per
-- swipe and stayed in cache (1.9 GB at 68M swipes) at 142K swipes/s
CREATE INDEX IF NOT EXISTS swipes_skier_lift ON swipes (skier_id, resort_id, day_id, lift_id);

-- Q4 (unique skiers in a time window): which skiers swiped in each minute at each resort, as a bitmap (skier n is
-- bit n-1, skier IDs are 1..100000). the writers OR each batch's bitmap in; Q4 ORs the bitmaps of the window's
-- minutes and counts the bits: exact, any window of whole minutes, 10 rows per minute of window. setting a bit
-- twice changes nothing, so writing a batch again is harmless. the resort in the key keeps each row with one writer
CREATE TABLE IF NOT EXISTS active_skiers (
  minute    timestamptz  NOT NULL,
  resort_id smallint     NOT NULL,
  skiers    bit(100000)  NOT NULL,
  PRIMARY KEY (minute, resort_id)
) WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 100);   -- every update leaves a 12 KB dead copy

-- swipes per second (analytics), keyed by resort too so each writer only touches its own rows
CREATE TABLE IF NOT EXISTS swipes_per_second (
  second    timestamptz NOT NULL,
  resort_id smallint    NOT NULL,
  swipes    integer     NOT NULL,
  PRIMARY KEY (second, resort_id)
);

-- WriteBench variant B2 (SKIER_LIFT=true), the aggregate table the covering index above replaced:
--   CREATE TABLE skier_lift (skier_id integer, resort_id smallint, day_id smallint, lift_id smallint,
--     runs integer NOT NULL, PRIMARY KEY (skier_id, resort_id, day_id, lift_id)) WITH (fillfactor = 80);
