#!/usr/bin/env bash
# Starts COUNT m7i.4xlarge instances (Amazon Linux 2023) in your own AWS account for SLIM: 1 agent machine, or the 4-VM
# reference cluster. Uses the AWS CLI with your credentials and region; nothing here is specific to the runs' account.
# Writes build/machines/GROUP/{ips,ips-private,instance-ids} (first = master): ips for ssh from your workstation,
# ips-private for one machine of the group's security group reaching another (scripts/measure.sh uses those).
# The security group allows ssh from your current IP and all traffic between its members (Flink, HDFS, Kafka).
# usage: KEY_NAME=my-key setup/aws-launch.sh GROUP COUNT [DISK_GB]      stop: setup/aws-launch.sh down GROUP
# env: KEY_NAME (an EC2 key pair; its private key is what cluster.sh uses as BS_VM_KEY), AWS_REGION (CLI default),
#      INSTANCE_TYPE (m7i.4xlarge), SG_NAME (slim-bench)
set -euo pipefail
REPO=$(cd "$(dirname "$0")/.." && pwd)
if [[ $1 == down ]]; then
  ids=$(cat $REPO/build/machines/$2/instance-ids); aws ec2 terminate-instances --instance-ids $ids > /dev/null; echo "terminating $ids"; exit 0
fi
G=$1; N=$2; DISK=${3:-300}; T=${INSTANCE_TYPE:-m7i.4xlarge}; SGN=${SG_NAME:-slim-bench}; O=$REPO/build/machines/$G; mkdir -p $O
: "${KEY_NAME:?set KEY_NAME to an EC2 key pair name}"
AMI=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 --query Parameter.Value --output text)
SG=$(aws ec2 describe-security-groups --filters Name=group-name,Values=$SGN --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || true)
if [[ -z $SG || $SG == None ]]; then
  SG=$(aws ec2 create-security-group --group-name $SGN --description "SLIM benchmark machines" --query GroupId --output text)
  aws ec2 authorize-security-group-ingress --group-id $SG --protocol tcp --port 22 --cidr "$(curl -s https://checkip.amazonaws.com)/32" > /dev/null
  aws ec2 authorize-security-group-ingress --group-id $SG --protocol -1 --source-group $SG > /dev/null
fi
ids=$(aws ec2 run-instances --image-id $AMI --instance-type $T --count $N --key-name $KEY_NAME --security-group-ids $SG \
  --block-device-mappings "DeviceName=/dev/xvda,Ebs={VolumeSize=$DISK,VolumeType=gp3}" \
  --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=slim-$G}]" --query 'Instances[].InstanceId' --output text)
echo $ids > $O/instance-ids
aws ec2 wait instance-running --instance-ids $ids
for i in $ids; do   # in launch order; private IPs for traffic inside the VPC (the security group admits its members by group)
  aws ec2 describe-instances --instance-ids $i --query 'Reservations[0].Instances[0].[PublicIpAddress,PrivateIpAddress]' --output text
done > $O/addresses
awk '{print $1}' $O/addresses > $O/ips; awk '{print $2}' $O/addresses > $O/ips-private
echo "$G: $N x $T running: $(tr '\n' ' ' < $O/ips) (ips in $O/ips; ssh ec2-user@IP with your key; about \$0.81/h each)"
