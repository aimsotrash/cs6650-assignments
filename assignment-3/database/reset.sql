-- empties every table between test runs (keeps the schema):
--   psql -h DB_HOST -U skitrak -d skitrak -f reset.sql
TRUNCATE swipes, skier_day, swipes_per_second, active_skiers;
VACUUM ANALYZE;
