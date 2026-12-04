#!/bin/bash
# Installs PostgreSQL on the DB host (Amazon Linux 2023) and creates the skitrak user, database and schema.
# copy this folder (postgres-setup.sh, skitrak.conf, schema.sql) to the host, then:
#   sudo DB_PASS=<password for the skitrak user> bash postgres-setup.sh
# VPC_CIDR (default 172.31.0.0/16, the default VPC) is who may log in over the network; the security group narrows
# that to the consumer and the ingest servers. PG picks the major version (default 17).
# WAL_GB=<size>: the WAL goes on the extra EBS volume of that size from aws-setup.sh (found by size, since NVMe names
# follow no fixed order; used only if it's empty) at /pgwal, so WAL writes don't compete with the data files' writes
# (the lab caps each gp3 volume at 3000 IOPS / 125 MB/s)
set -euo pipefail
: "${DB_PASS:?set DB_PASS (password for the skitrak user)}"
PG=${PG:-17}
VPC_CIDR=${VPC_CIDR:-172.31.0.0/16}
cd "$(dirname "$0")"

dnf install -y "postgresql$PG-server" "postgresql$PG-contrib" sysstat
DATA=/var/lib/pgsql/data
bysize() { lsblk -dbnpo NAME,SIZE,TYPE | awk -v s=$(( $1 << 30 )) '$3 == "disk" && $2 == s {print $1}'; }
empty() { for d in "$@"; do if blkid "$d" > /dev/null; then echo "$d already has a filesystem, not touching it" >&2; exit 1; fi; done; }
WAL_DEV=${WAL_GB:+$(bysize "$WAL_GB")}
if [ ! -f $DATA/PG_VERSION ]; then
  postgresql-setup --initdb
fi
if [ -n "$WAL_DEV" ] && [ ! -L $DATA/pg_wal ]; then
  empty "$WAL_DEV"
  systemctl stop postgresql || true
  mkfs.xfs -q "$WAL_DEV"
  mkdir -p /pgwal
  echo "UUID=$(blkid -s UUID -o value "$WAL_DEV") /pgwal xfs defaults,noatime,nofail 0 2" >> /etc/fstab
  mount /pgwal
  mv $DATA/pg_wal /pgwal/pg_wal
  ln -s /pgwal/pg_wal $DATA/pg_wal
  chown -R postgres:postgres /pgwal
fi

cp skitrak.conf $DATA/skitrak.conf
# not every build has lz4; postgres -C checks the setting without starting the server
if ! sudo -u postgres postgres -D $DATA -C wal_compression -c wal_compression=lz4 > /dev/null 2>&1; then
  sed -i 's/^wal_compression = lz4/wal_compression = pglz/' $DATA/skitrak.conf
fi
grep -q "^include 'skitrak.conf'" $DATA/postgresql.conf || echo "include 'skitrak.conf'" >> $DATA/postgresql.conf
grep -q "^host skitrak skitrak" $DATA/pg_hba.conf || echo "host skitrak skitrak $VPC_CIDR scram-sha-256" >> $DATA/pg_hba.conf
chown postgres:postgres $DATA/skitrak.conf

systemctl enable postgresql
systemctl restart postgresql

# the password goes in as a psql variable (stdin script, so :'pass' is quoted for us), never on the command line
sudo -u postgres psql -v ON_ERROR_STOP=1 -v pass="$DB_PASS" <<'SQL'
SELECT 'CREATE ROLE skitrak LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'skitrak') \gexec
ALTER ROLE skitrak PASSWORD :'pass';
SELECT 'CREATE DATABASE skitrak OWNER skitrak' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'skitrak') \gexec
SQL
sudo -u postgres psql -v ON_ERROR_STOP=1 -d skitrak -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"
# lets skitrak read every pg_stat_* view (e.g. from WriteBench's host), without being a superuser
sudo -u postgres psql -v ON_ERROR_STOP=1 -d skitrak -c "GRANT pg_monitor TO skitrak"
# the tables belong to skitrak; the script goes in on stdin (postgres can't read ec2-user's home)
{ echo "SET ROLE skitrak;"; cat schema.sql; } | sudo -u postgres psql -v ON_ERROR_STOP=1 -d skitrak

sudo -u postgres psql -d skitrak -c "SHOW server_version" -c "SHOW shared_buffers" -c "SHOW wal_compression" -c '\dt'
