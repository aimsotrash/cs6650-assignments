#!/bin/bash
# Creates the security groups and the SSH key pair (once), then launches one EC2 instance per role given
# (run from my laptop, AWS CLI with the Learner Lab credentials):
#   bash deployment/aws-setup.sh <this laptop's public IP> <AZ> db consumer   (curl -s https://checkip.amazonaws.com)
#   bash deployment/aws-setup.sh <laptop IP> <AZ> broker server server client client
# roles: broker, consumer, db, server, client. every instance: Amazon Linux 2023 x86_64, m8azn.large (TYPE=...
# overrides), the AZ given (every host in the same one), default VPC, tagged Name=cs6650-a3-<role>-<n>, SSH key = my ~/.ssh/id_ed25519.pub.
# the db gets a 100 GB gp3 root volume for the data and a DB_WAL_GB (default 90, 0 = none; the lab denied a 120 GB volume
# at launch) gp3 volume for the WAL, both at DB_IOPS / DB_THROUGHPUT (default 3000 / 125 MB/s, the most the lab allows per
# volume), both deleted with the instance; everything else 20 GB. SSH only from the laptop IP. stop instances between tests: bash deployment/fleet.sh stop
set -euo pipefail
MY_IP=${1:?usage: aws-setup.sh <laptop public IP> <AZ, e.g. us-west-2b> [role...]}
AZ=${2:?availability zone, e.g. us-west-2b}
shift 2
export AWS_DEFAULT_REGION=us-west-2
TYPE=${TYPE:-m8azn.large}
DB_IOPS=${DB_IOPS:-3000}
DB_THROUGHPUT=${DB_THROUGHPUT:-125}
DB_WAL_GB=${DB_WAL_GB:-90}
KEY=cs6650-a3

VPC=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
SUBNET=$(aws ec2 describe-subnets --filters Name=vpc-id,Values=$VPC Name=availability-zone,Values=$AZ \
  Name=default-for-az,Values=true --query 'Subnets[0].SubnetId' --output text)
AMI=$(aws ec2 describe-images --owners amazon --filters 'Name=name,Values=al2023-ami-2023*-kernel-*-x86_64' \
  Name=state,Values=available --query 'sort_by(Images,&CreationDate)[-1].ImageId' --output text)
echo "VPC $VPC, subnet $SUBNET ($AZ), AMI $AMI, $TYPE"

aws ec2 describe-key-pairs --key-names $KEY > /dev/null 2>&1 ||
  aws ec2 import-key-pair --key-name $KEY --public-key-material "fileb://$HOME/.ssh/id_ed25519.pub" > /dev/null

# security group id by name, created if it doesn't exist yet
sg() {
  local id
  id=$(aws ec2 describe-security-groups --filters Name=vpc-id,Values=$VPC Name=group-name,Values="cs6650-a3-$1-sg" \
    --query 'SecurityGroups[0].GroupId' --output text)
  if [ "$id" = None ]; then
    id=$(aws ec2 create-security-group --group-name "cs6650-a3-$1-sg" --description "CS6650 A3 $1" --vpc-id $VPC \
      --query GroupId --output text)
  fi
  echo "$id"
}

# allow <sg> <port> <source: a CIDR or another security group id>; a rule that already exists is fine
allow() {
  local source out
  if [[ $3 == sg-* ]]; then source="UserIdGroupPairs=[{GroupId=$3}]"; else source="IpRanges=[{CidrIp=$3}]"; fi
  if ! out=$(aws ec2 authorize-security-group-ingress --group-id "$1" \
      --ip-permissions "IpProtocol=tcp,FromPort=$2,ToPort=$2,$source" 2>&1); then
    [[ $out == *InvalidPermission.Duplicate* ]] || { echo "$out" >&2; exit 1; }
  fi
}

CLIENT=$(sg client); ALB=$(sg alb); SERVER=$(sg server); BROKER=$(sg broker); CONSUMER=$(sg consumer); DB=$(sg db)
for g in $CLIENT $SERVER $BROKER $CONSUMER $DB; do allow "$g" 22 "$MY_IP/32"; done
allow "$ALB" 80 "$CLIENT"                                         # the ALB is internal: clients reach it on private IPs
allow "$SERVER" 8080 "$ALB"; allow "$SERVER" 8080 "$CLIENT"         # through the ALB, or a client straight to a server
allow "$BROKER" 5672 "$SERVER"; allow "$BROKER" 5672 "$CONSUMER"
allow "$BROKER" 15672 "$MY_IP/32"; allow "$BROKER" 15672 "$CLIENT"  # management UI / queue_monitor.py
allow "$DB" 5432 "$CONSUMER"; allow "$DB" 5432 "$SERVER"

declare -A GROUP=([broker]=$BROKER [consumer]=$CONSUMER [db]=$DB [server]=$SERVER [client]=$CLIENT)
for role in "$@"; do
  [ -n "${GROUP[$role]:-}" ] || { echo "unknown role $role" >&2; exit 1; }
  existing=$(aws ec2 describe-instances --filters "Name=tag:Name,Values=cs6650-a3-$role-*" \
    Name=instance-state-name,Values=pending,running,stopping,stopped --query 'length(Reservations[].Instances[])' --output text)
  n=$((existing + 1))
  disks=("DeviceName=/dev/xvda,Ebs={VolumeSize=20,VolumeType=gp3,DeleteOnTermination=true}")
  if [ "$role" = db ]; then
    disks=("DeviceName=/dev/xvda,Ebs={VolumeSize=100,VolumeType=gp3,Iops=$DB_IOPS,Throughput=$DB_THROUGHPUT,DeleteOnTermination=true}")
    [ "$DB_WAL_GB" -gt 0 ] && disks+=("DeviceName=/dev/sdf,Ebs={VolumeSize=$DB_WAL_GB,VolumeType=gp3,Iops=$DB_IOPS,Throughput=$DB_THROUGHPUT,DeleteOnTermination=true}")
  fi
  id=$(aws ec2 run-instances --image-id "$AMI" --instance-type "$TYPE" --key-name $KEY --subnet-id "$SUBNET" \
    --security-group-ids "${GROUP[$role]}" \
    --block-device-mappings "${disks[@]}" \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=cs6650-a3-$role-$n}]" \
    --query 'Instances[0].InstanceId' --output text)
  echo "launched cs6650-a3-$role-$n: $id"
done
if [ $# -gt 0 ]; then bash "$(dirname "$0")/fleet.sh" list; fi
