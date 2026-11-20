#!/bin/bash
# Creates the Application Load Balancer in front of the ingest servers (run from my laptop, once):
#   bash deployment/alb-setup.sh <server instance id> [<server instance id> ...]
# more servers later: aws elbv2 register-targets --region us-west-2 --target-group-arn <tg arn> --targets Id=<id>
# Internal ALB (unlike Assignment 2's internet-facing one): its name resolves to private IPs, so the clients reach it
# inside the VPC and the ALB's security group can simply allow cs6650-a3-client-sg (aws-setup.sh made both groups).
# Same settings as Assignment 2 otherwise. Remember to warm it up before measuring (deployment/README.md).
set -euo pipefail
export AWS_DEFAULT_REGION=us-west-2
[ $# -gt 0 ] || { echo "usage: alb-setup.sh <server instance id>..." >&2; exit 1; }

VPC=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
# an ALB needs subnets in two zones: us-west-2b (where the hosts are) and us-west-2a
SUBNETS=$(aws ec2 describe-subnets --filters Name=vpc-id,Values=$VPC Name=default-for-az,Values=true \
  Name=availability-zone,Values=us-west-2a,us-west-2b --query 'Subnets[].SubnetId' --output text)
ALB_SG=$(aws ec2 describe-security-groups --filters Name=vpc-id,Values=$VPC Name=group-name,Values=cs6650-a3-alb-sg \
  --query 'SecurityGroups[0].GroupId' --output text)

# target group: the servers on 8080; health check GET /skitrak/health every 30 s, timeout 5 s, healthy 2, unhealthy 3
TG=$(aws elbv2 create-target-group --name cs6650-a3-tg --protocol HTTP --port 8080 --vpc-id $VPC \
  --target-type instance --health-check-path /skitrak/health --health-check-interval-seconds 30 \
  --health-check-timeout-seconds 5 --healthy-threshold-count 2 --unhealthy-threshold-count 3 \
  --query 'TargetGroups[0].TargetGroupArn' --output text)
# sticky sessions (WebSocket subscribers stay on their server): the ALB's own cookie, kept for a day
aws elbv2 modify-target-group-attributes --target-group-arn $TG --attributes \
  Key=stickiness.enabled,Value=true Key=stickiness.type,Value=lb_cookie \
  Key=stickiness.lb_cookie.duration_seconds,Value=86400 Key=deregistration_delay.timeout_seconds,Value=30 > /dev/null
TARGETS=""
for id in "$@"; do TARGETS="$TARGETS Id=$id"; done
# shellcheck disable=SC2086
aws elbv2 register-targets --target-group-arn $TG --targets $TARGETS

# shellcheck disable=SC2086
ALB=$(aws elbv2 create-load-balancer --name cs6650-a3-alb --type application --scheme internal \
  --subnets $SUBNETS --security-groups $ALB_SG --query 'LoadBalancers[0].LoadBalancerArn' --output text)
# idle timeout above 60 s so a quiet WebSocket connection isn't cut
aws elbv2 modify-load-balancer-attributes --load-balancer-arn $ALB \
  --attributes Key=idle_timeout.timeout_seconds,Value=120 > /dev/null
aws elbv2 create-listener --load-balancer-arn $ALB --protocol HTTP --port 80 \
  --default-actions Type=forward,TargetGroupArn=$TG > /dev/null

echo "target group: $TG"
echo "ALB DNS: $(aws elbv2 describe-load-balancers --load-balancer-arns $ALB --query 'LoadBalancers[0].DNSName' --output text)"
