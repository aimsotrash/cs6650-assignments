# /opt/tomcat9/bin/setenv.sh on every ingest server (catalina.sh reads it at startup; restart tomcat after a change)
# fill in the private IPs and the passwords; chmod 600
export RABBIT_HOST=BROKER1_PRIVATE_IP
# two brokers: the resorts are split between them (same list as the consumer's), the first one has the backplane
export RABBIT_HOSTS=BROKER1_PRIVATE_IP,BROKER2_PRIVATE_IP,BROKER3_PRIVATE_IP
export RABBIT_USER=skitrak
export RABBIT_PASS=CHANGE_ME
# channels in each broker's pool (one per concurrent publish; tomcat runs up to 200 request threads)
export CHANNEL_POOL_SIZE=64

# postgres, for /skiers/{id}/stats and /metrics (read only). DB_POOL_SIZE connections at most per server, and a
# request that can't get one within DB_WAIT_MS gets a 503 (the bulkhead that keeps slow reads off the swipe threads)
export DB_URL=jdbc:postgresql://DB_PRIVATE_IP:5432/skitrak
export DB_USER=skitrak
export DB_PASS=CHANGE_ME
export DB_POOL_SIZE=8
export DB_WAIT_MS=1000
# /stats?after=<eventId>: wait at most this long for the swipe to reach the database
export READ_YOUR_WRITES_WAIT_MS=1000
