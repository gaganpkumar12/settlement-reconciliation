#!/usr/bin/env bash
set -euo pipefail
: "${SETTLEMENT_PUBLIC_URL:?Set the approved HTTPS API origin}"
: "${SETTLEMENT_WRITE_TOKEN:?Set the API writer token}"
: "${SETTLEMENT_READ_TOKEN:?Set the finance token}"
: "${SETTLEMENT_REVIEW_TOKEN:?Set the reviewer token}"
[[ "$SETTLEMENT_PUBLIC_URL" == https://* ]] || { echo "AWS smoke requires HTTPS" >&2; exit 1; }
root=$(cd "$(dirname "$0")/.." && pwd)
bucket=$(terraform -chdir="$root/infra" output -raw evidence_bucket)
cluster=$(terraform -chdir="$root/infra" output -raw ecs_cluster)
dashboard=$(terraform -chdir="$root/infra" output -raw dashboard)
aws s3api get-bucket-versioning --bucket "$bucket" --query Status --output text | grep -qx Enabled
aws ecs describe-services --cluster "$cluster" --services $(terraform -chdir="$root/infra" output -json api_service_names | python3 -c 'import json,sys; print(*json.load(sys.stdin))')   --query 'services[].{service:serviceName,running:runningCount,rollout:deployments[0].rolloutState}'
aws cloudwatch get-dashboard --dashboard-name "$dashboard" --query DashboardBody --output text
for source in payment processor bank; do
  authority=$(printf '%s' "$source" | tr '[:lower:]' '[:upper:]')
  curl -fsS --max-time 35 -X POST "$SETTLEMENT_PUBLIC_URL/v1/imports?authority=$authority"     -H "Authorization: Bearer $SETTLEMENT_WRITE_TOKEN" -H "Idempotency-Key: smoke-tiny-$source"     -H 'Content-Type: application/octet-stream' --data-binary "@$root/fixtures/tiny/$source.jsonl"
  printf '\n'
done
for attempt in $(seq 1 60); do
  output=$(curl -sS --max-time 15 "$SETTLEMENT_PUBLIC_URL/v1/deposits/B-2/explanation" -H "Authorization: Bearer $SETTLEMENT_READ_TOKEN")
  if python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if d.get("leg_variance_cents")==-100 and d.get("freshness",{}).get("status")=="CURRENT" else 1)' <<< "$output"; then
    printf '%s\n' "$output"
    evidence=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["evidence"][0]["evidence_id"])' <<< "$output")
    forbidden=$(curl -sS -o /dev/null -w '%{http_code}' "$SETTLEMENT_PUBLIC_URL/v1/evidence/$evidence" -H "Authorization: Bearer $SETTLEMENT_READ_TOKEN")
    [[ "$forbidden" == 403 ]]
    curl -fsS "$SETTLEMENT_PUBLIC_URL/v1/evidence/$evidence" -H "Authorization: Bearer $SETTLEMENT_REVIEW_TOKEN" >/dev/null
    exit 0
  fi
  sleep 2
done
echo "The demo deposit did not catch up" >&2
exit 1
