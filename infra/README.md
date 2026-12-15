# AWS demo cell

This module provisions private RDS PostgreSQL, IAM-authenticated MSK Serverless, encrypted versioned S3, SQS and DLQs, ECR, distinct ECS task roles, CloudWatch and an HTTPS API load balancer. A single NAT gateway and Single-AZ RDS are the demo defaults. Set `multi_az=true` for the failover rehearsal.

Use a sandbox with an approved region, cost ceiling and teardown time. Terraform state contains generated database and API secrets. Store it in an encrypted, access-controlled backend. Supply an ACM certificate and approved API CIDRs.

```sh
cd infra
terraform init
terraform plan -var='region=YOUR_REGION' -out=demo.tfplan
terraform apply demo.tfplan
ecr=$(terraform output -raw ecr_url)
registry=$(printf '%s' "$ecr" | cut -d / -f 1)
repository=$(printf '%s' "$ecr" | cut -d / -f 2)
aws ecr get-login-password --region "$AWS_REGION" | docker login --username AWS --password-stdin "$registry"
docker buildx build --platform linux/arm64 -t "$ecr:YOUR_REVISION" --push ..
aws ecr describe-images --repository-name "$repository" --image-ids imageTag=YOUR_REVISION \
  --query 'imageDetails[0].imageDigest' --output text
```

Set `region`, `image_digest`, `certificate_arn` and `api_cidrs` in `demo.auto.tfvars`. Keep `deploy_services=false` through the runtime plan. The migration task runs Flyway, creates restricted PostgreSQL roles and creates the Kafka topic.

```sh
terraform plan -out=runtime.tfplan
terraform apply runtime.tfplan
./migrate.sh
terraform plan -var='deploy_services=true' -out=services.tfplan
terraform apply services.tfplan
```

Map the approved HTTPS hostname to the load balancer. Set `SETTLEMENT_PUBLIC_URL` and load the three API bearer tokens from Secrets Manager. Run `make smoke-aws` from the project root. Save the rollout and migration results, S3 versioning, SQS redrive policies, alarm history and the traced deposit output.

Scope a fault test to an isolated publisher. Confirm acknowledgment and the absent outbox marker independently before killing the task. Run the fault driver from an isolated runner in the VPC with the appropriate Kafka and database identity. Keep the barrier settings out of routine service configurations.

Before teardown, preserve the approved plan, immutable release digest, evidence manifest, RDS recovery evidence and cost export. By default, Terraform keeps a final RDS snapshot and refuses to remove nonempty evidence buckets. Inspect retained snapshots, versions, ECR images and logs after teardown.

- [MSK IAM access control](https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control.html)
- [ECS deployment circuit breaker](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/deployment-circuit-breaker.html)
- [RDS point-in-time restore](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_PIT.html)
