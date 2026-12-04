#!/bin/bash
# sets up every host in parallel; logs in logs/<host>.log
cd "$(dirname "$0")"
A3=$(cd ../.. && pwd)
SSH="ssh -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o ServerAliveInterval=30"
SCP="scp -q -o StrictHostKeyChecking=accept-new"
ip() { awk -v n="cs6650-a3-$1" '$1==n {print $5}' hosts.txt; }
common() { $SCP $A3/monitoring/host_stats.sh percore.sh "ec2-user@$(ip $1):"; }
db() { h=db-1; common $h; $SCP -r $A3/database "ec2-user@$(ip $h):"; $SCP $A3/monitoring/db_monitor.py conf/dbpass "ec2-user@$(ip $h):";
  $SSH ec2-user@$(ip $h) "cd database && sudo DB_PASS=\"\$(cat ~/dbpass)\" WAL_GB=${WAL_GB:-90} bash postgres-setup.sh"; }
broker() { h=$1; common $h; $SCP $A3/deployment/rabbitmq-setup.sh conf/rabbitpass "ec2-user@$(ip $h):";
  $SSH ec2-user@$(ip $h) 'sudo RABBIT_PASS="$(cat ~/rabbitpass)" bash rabbitmq-setup.sh && rm ~/rabbitpass'; }
consumer() { h=consumer-1; common $h; $SCP $A3/consumer-v3/target/consumer.jar $A3/deployment/skitrak-consumer.service $A3/deployment/consumer-setup.sh conf/consumer.env "ec2-user@$(ip $h):";
  $SSH ec2-user@$(ip $h) 'sudo dnf install -y -q postgresql17 && sudo bash consumer-setup.sh'; }
server() { h=$1; common $h; $SCP $A3/server-v3/target/skitrak.war $A3/deployment/tomcat.service $A3/deployment/server-setup.sh conf/setenv.sh "ec2-user@$(ip $h):";
  $SSH ec2-user@$(ip $h) 'sudo bash server-setup.sh'; }
client() { h=$1; common $h; $SCP $A3/client/target/client.jar "ec2-user@$(ip $h):";
  [ $h = client-1 ] && $SCP $A3/monitoring/queue_monitor.py flow.py conf/rabbit.env "ec2-user@$(ip $h):";
  $SSH ec2-user@$(ip $h) 'sudo dnf install -y -q java-11-amazon-corretto-headless sysstat && java -version 2>&1 | head -1'; }
# wait for ssh everywhere
for h in $(awk '{sub("cs6650-a3-","",$1); print $1}' hosts.txt); do
  until $SSH ec2-user@$(ip $h) true 2>/dev/null; do sleep 5; done
done
echo "ssh up on all hosts"
case ${1:-all} in
  all)
    db > logs/db-1.log 2>&1 &
    for b in broker-1 broker-2 broker-3; do broker $b > logs/$b.log 2>&1 & done
    for c in client-1 client-2; do client $c > logs/$c.log 2>&1 & done
    wait
    echo "db, brokers, clients done"
    consumer > logs/consumer-1.log 2>&1 &
    for s in server-1 server-2; do server $s > logs/$s.log 2>&1 & done
    wait
    echo "consumer, servers done" ;;
  *) "$@" ;;
esac
