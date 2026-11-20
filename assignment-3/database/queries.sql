-- The core and analytics queries, for timing by hand (the server runs the same SQL for /stats and /metrics):
--   psql -h DB_HOST -U skitrak -d skitrak -v skier=42 -v resort=1 -v day=1 -f queries.sql
\timing on

-- Q1 skier's stats: runs, vertical and last activity per resort/day (totals are the sum), then the favorite lift
-- at each resort/day (index-only scan of swipes_skier_lift)
SELECT resort_id, day_id, runs, vertical, last_ts FROM skier_day WHERE skier_id = :skier;
SELECT DISTINCT ON (resort_id, day_id) resort_id, day_id, lift_id, count(*) AS runs FROM swipes WHERE skier_id = :skier
GROUP BY resort_id, day_id, lift_id ORDER BY resort_id, day_id, count(*) DESC, lift_id;

-- Q2 resort leaderboard for a day, top 100 by vertical
SELECT skier_id, vertical FROM skier_day WHERE resort_id = :resort AND day_id = :day
ORDER BY vertical DESC, skier_id LIMIT 100;

-- Q3 resorts a skier visited, with the last activity at each
SELECT resort_id, max(last_ts) AS last_ts FROM skier_day WHERE skier_id = :skier
GROUP BY resort_id ORDER BY last_ts DESC;

-- Q4 unique skiers in a time window (ingest time, whole minutes): the last 1, 5 and 60 minutes of data
SELECT max(minute) AS newest FROM active_skiers \gset
SELECT bit_count(bit_or(skiers)) FROM active_skiers WHERE minute > :'newest'::timestamptz - interval '1 minute';
SELECT bit_count(bit_or(skiers)) FROM active_skiers WHERE minute > :'newest'::timestamptz - interval '5 minutes';
SELECT bit_count(bit_or(skiers)) FROM active_skiers WHERE minute > :'newest'::timestamptz - interval '60 minutes';

-- analytics: swipes per second and per minute (peak and average)
SELECT max(n) AS peak_per_second, round(avg(n)) AS avg_per_second
FROM (SELECT second, sum(swipes) AS n FROM swipes_per_second GROUP BY second) s;
SELECT date_trunc('minute', second) AS minute, sum(swipes) FROM swipes_per_second GROUP BY 1 ORDER BY 1;

-- analytics: most active skiers (top 10 by vertical, all resorts and days)
SELECT skier_id, sum(vertical) AS vertical, sum(runs) AS runs FROM skier_day
GROUP BY skier_id ORDER BY vertical DESC, skier_id LIMIT 10;

-- analytics: most active resorts
SELECT resort_id, sum(runs) AS runs, count(*) AS skier_days, sum(vertical) AS vertical
FROM skier_day GROUP BY resort_id ORDER BY runs DESC;

-- analytics: participation, how many resorts (resort-days) each skier visited and how many runs skiers did (buckets of 10)
SELECT resorts, count(*) AS skiers FROM (SELECT skier_id, count(*) AS resorts FROM skier_day
GROUP BY skier_id) s GROUP BY resorts ORDER BY resorts;
SELECT runs / 10 * 10 AS runs_from, count(*) AS skiers FROM (SELECT skier_id, sum(runs) AS runs FROM skier_day
GROUP BY skier_id) s GROUP BY 1 ORDER BY 1;
