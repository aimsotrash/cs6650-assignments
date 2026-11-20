#!/bin/bash
# The assignment's EC2 instances (tagged cs6650-a3-*):
#   bash fleet.sh list              name, id, type, state, public and private IP
#   bash fleet.sh stop [name...]    stop all of them (or the ones named, e.g. cs6650-a3-db-1); do this after every test
#   bash fleet.sh start [name...]   start them again (public IPs change, private IPs stay)
set -euo pipefail
export AWS_DEFAULT_REGION=us-west-2
action=${1:-list}
shift || true
names=("${@:-cs6650-a3-*}")
filter="Name=tag:Name,Values=$(IFS=,; echo "${names[*]}")"

case $action in
  list)
    aws ec2 describe-instances --filters "$filter" Name=instance-state-name,Values=pending,running,stopping,stopped \
      --query 'Reservations[].Instances[].[Tags[?Key==`Name`]|[0].Value,InstanceId,InstanceType,State.Name,PublicIpAddress,PrivateIpAddress]' \
      --output text | sort ;;
  stop|start)
    ids=$(aws ec2 describe-instances --filters "$filter" Name=instance-state-name,Values=running,stopped,pending,stopping \
      --query 'Reservations[].Instances[].InstanceId' --output text)
    [ -n "$ids" ] || { echo "no instances"; exit 0; }
    # shellcheck disable=SC2086
    aws ec2 "$action-instances" --instance-ids $ids --query '*[].[InstanceId,CurrentState.Name]' --output text ;;
  *) echo "usage: fleet.sh list|stop|start [name...]" >&2; exit 1 ;;
esac
