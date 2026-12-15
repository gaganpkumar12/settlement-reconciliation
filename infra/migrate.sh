#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")" && pwd)
cluster=$(terraform -chdir="$root" output -raw ecs_cluster)
task_definition=$(terraform -chdir="$root" output -raw migration_task)
network=$(terraform -chdir="$root" output -json task_network)
task=$(aws ecs run-task --cluster "$cluster" --launch-type FARGATE --task-definition "$task_definition"   --network-configuration "$network" --query 'tasks[0].taskArn' --output text)
[[ "$task" == arn:* ]] || { echo "ECS did not launch the migration task" >&2; exit 1; }
aws ecs wait tasks-stopped --cluster "$cluster" --tasks "$task"
result=$(aws ecs describe-tasks --cluster "$cluster" --tasks "$task" --query 'tasks[0].{arn:taskArn,container:containers[0].name,exitCode:containers[0].exitCode,reason:stoppedReason}' --output json)
printf '%s\n' "$result"
python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("exitCode")==0 else 1)' <<< "$result"
