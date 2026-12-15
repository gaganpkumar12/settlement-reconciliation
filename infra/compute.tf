locals {
  workers    = toset(["api", "import", "publisher", "report"])
  task_names = setunion(local.workers, toset(["migration"]))
  runtime    = var.image_digest != null ? local.task_names : toset([])
  active     = var.deploy_services ? local.workers : toset([])
  token_keys = toset(["write-token", "read-token", "review-token"])
  secret_ids = setunion(local.workers, local.token_keys)
  ecr_image  = var.image_digest == null ? null : "${aws_ecr_repository.cell.repository_url}@${var.image_digest}"
  cluster    = aws_msk_serverless_cluster.cell.arn
  topic      = "settlement-${var.cell}"
  topic_arn  = "${replace(local.cluster, ":cluster/", ":topic/")}/${local.topic}"
  group_arn  = "${replace(local.cluster, ":cluster/", ":group/")}/settlement-${var.cell}-*"
  master     = aws_db_instance.cell.master_user_secret[0].secret_arn
}

resource "terraform_data" "verify_deployment" {
  lifecycle {
    precondition {
      condition     = !var.deploy_services || (var.image_digest != null && var.certificate_arn != null && length(var.api_cidrs) > 0)
      error_message = "Before enabling services, set the immutable image digest, a TLS certificate ARN, and allowed API CIDRs."
    }
  }
}
resource "random_password" "secret" {
  for_each = local.secret_ids
  length   = 42
  special  = false
}
resource "aws_secretsmanager_secret" "service" {
  for_each = local.secret_ids
  name     = "${var.name}/${each.key}"
}
resource "aws_secretsmanager_secret_version" "service" {
  for_each      = local.secret_ids
  secret_id     = aws_secretsmanager_secret.service[each.key].id
  secret_string = random_password.secret[each.key].result
}
resource "aws_ecs_cluster" "cell" {
  name = var.name
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}
resource "aws_cloudwatch_log_group" "task" {
  for_each          = local.task_names
  name              = "/settlement/${var.name}/${each.key}"
  retention_in_days = 14
}
data "aws_iam_policy_document" "ecs_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}
resource "aws_iam_role" "execution" {
  for_each           = local.task_names
  name               = "${var.name}-${each.key}-exec"
  assume_role_policy = data.aws_iam_policy_document.ecs_trust.json
}
resource "aws_iam_role_policy_attachment" "execution" {
  for_each   = local.task_names
  role       = aws_iam_role.execution[each.key].name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}
locals {
  secret_arns = { for profile in local.task_names : profile => (
    profile == "migration" ? concat([local.master], [for key in local.workers : aws_secretsmanager_secret.service[key].arn]) :
    profile == "api" ? concat([aws_secretsmanager_secret.service["api"].arn], [for key in local.token_keys : aws_secretsmanager_secret.service[key].arn]) :
    [aws_secretsmanager_secret.service[profile].arn]
  ) }
  raw_prefix = "${aws_s3_bucket.raw.arn}/${var.cell}/raw/*"
  task_rules = {
    api = [
      { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"], Resource = [local.raw_prefix] },
      { Effect = "Allow", Action = ["sqs:SendMessage"], Resource = [aws_sqs_queue.primary["import"].arn] }
    ]
    import = [
      { Effect = "Allow", Action = ["s3:GetObjectVersion"], Resource = [local.raw_prefix] },
      { Effect = "Allow", Action = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"], Resource = [aws_sqs_queue.primary["import"].arn] }
    ]
    publisher = [
      { Effect = "Allow", Action = ["kafka-cluster:Connect", "kafka-cluster:WriteDataIdempotently"], Resource = [local.cluster] },
      { Effect = "Allow", Action = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"], Resource = [local.topic_arn] },
      { Effect = "Allow", Action = ["sqs:SendMessage"], Resource = [aws_sqs_queue.primary["review"].arn] }
    ]
    report = [
      { Effect = "Allow", Action = ["kafka-cluster:Connect"], Resource = [local.cluster] },
      { Effect = "Allow", Action = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"], Resource = [local.topic_arn] },
      { Effect = "Allow", Action = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"], Resource = [local.group_arn] }
    ]
    migration = [
      { Effect = "Allow", Action = ["kafka-cluster:Connect"], Resource = [local.cluster] },
      { Effect = "Allow", Action = ["kafka-cluster:CreateTopic", "kafka-cluster:DescribeTopic"], Resource = [local.topic_arn] }
    ]
  }
}
resource "aws_iam_role_policy" "execution_secrets" {
  for_each = local.task_names
  role     = aws_iam_role.execution[each.key].name
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = local.secret_arns[each.key] }]
  })
}
resource "aws_iam_role" "task" {
  for_each           = local.task_names
  name               = "${var.name}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.ecs_trust.json
}
resource "aws_iam_role_policy" "task" {
  for_each = local.task_names
  role     = aws_iam_role.task[each.key].name
  policy   = jsonencode({ Version = "2012-10-17", Statement = local.task_rules[each.key] })
}

resource "aws_lb" "api" {
  count              = var.certificate_arn != null ? 1 : 0
  name               = "${var.name}-api"
  load_balancer_type = "application"
  subnets            = local.public_ids
  security_groups    = [aws_security_group.alb.id]
}
resource "aws_lb_target_group" "api" {
  count       = var.certificate_arn != null ? 1 : 0
  name        = "${var.name}-api"
  port        = 8080
  protocol    = "HTTP"
  vpc_id      = aws_vpc.cell.id
  target_type = "ip"
  health_check {
    path    = "/actuator/health"
    matcher = "200"
  }
}
resource "aws_lb_listener" "https" {
  count             = var.certificate_arn != null ? 1 : 0
  load_balancer_arn = aws_lb.api[0].arn
  port              = 443
  protocol          = "HTTPS"
  certificate_arn   = var.certificate_arn
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api[0].arn
  }
}

locals {
  shared_environment = {
    SETTLEMENT_CELL                 = var.cell
    SETTLEMENT_HTTP_BIND            = "0.0.0.0"
    SETTLEMENT_DATABASE_URL         = "jdbc:postgresql://${aws_db_instance.cell.address}:5432/settlement?sslmode=verify-full&sslrootcert=/app/rds-ca.pem"
    SETTLEMENT_KAFKA_BOOTSTRAP      = data.aws_msk_bootstrap_brokers.cell.bootstrap_brokers_sasl_iam
    SETTLEMENT_KAFKA_TOPIC          = local.topic
    SETTLEMENT_KAFKA_SECURITY       = "SASL_SSL"
    SETTLEMENT_KAFKA_SASL_MECHANISM = "AWS_MSK_IAM"
    SETTLEMENT_IMPORT_CHUNK         = "500"
    AWS_REGION                      = var.region
  }
  role_environment = {
    api       = { SETTLEMENT_S3_BUCKET = aws_s3_bucket.raw.id, SETTLEMENT_IMPORT_QUEUE = aws_sqs_queue.primary["import"].url }
    import    = { SETTLEMENT_S3_BUCKET = aws_s3_bucket.raw.id, SETTLEMENT_IMPORT_QUEUE = aws_sqs_queue.primary["import"].url }
    publisher = { SETTLEMENT_REVIEW_QUEUE = aws_sqs_queue.primary["review"].url }
    report    = {}
    migration = {}
  }
}
resource "aws_ecs_task_definition" "task" {
  for_each                 = local.runtime
  family                   = "${var.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  execution_role_arn       = aws_iam_role.execution[each.key].arn
  task_role_arn            = aws_iam_role.task[each.key].arn
  cpu                      = 512
  memory                   = 1024
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }
  container_definitions = jsonencode([{
    name         = "settlement"
    image        = local.ecr_image
    essential    = true
    command      = each.key == "migration" ? ["ops", "provision"] : ["--spring.profiles.active=${each.key}"]
    portMappings = each.key == "api" ? [{ containerPort = 8080, protocol = "tcp" }] : []
    environment = [for k, v in merge(local.shared_environment, local.role_environment[each.key], {
      SETTLEMENT_DATABASE_USER = each.key == "migration" ? aws_db_instance.cell.username : "settlement_${each.key}"
    }) : { name = k, value = v }]
    secrets = concat([
      {
        name      = "SETTLEMENT_DATABASE_PASSWORD"
        valueFrom = each.key == "migration" ? "${local.master}:password::" : aws_secretsmanager_secret.service[each.key].arn
      }
      ], each.key == "migration" ? [
      for profile in local.workers : { name = "SETTLEMENT_DB_ROLE_${upper(profile)}", valueFrom = aws_secretsmanager_secret.service[profile].arn }
      ] : [], each.key == "api" ? [
      for key in local.token_keys : { name = "SETTLEMENT_${upper(replace(key, "-", "_"))}", valueFrom = aws_secretsmanager_secret.service[key].arn }
    ] : [])
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.task[each.key].name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
  depends_on = [aws_secretsmanager_secret_version.service, aws_s3_bucket_versioning.raw]
}
resource "aws_ecs_service" "worker" {
  for_each        = local.active
  name            = "${var.name}-${each.key}"
  cluster         = aws_ecs_cluster.cell.id
  task_definition = aws_ecs_task_definition.task[each.key].arn
  launch_type     = "FARGATE"
  desired_count   = 1
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  network_configuration {
    subnets         = local.private_ids
    security_groups = [aws_security_group.tasks.id]
  }
  dynamic "load_balancer" {
    for_each = each.key == "api" ? [1] : []
    content {
      target_group_arn = aws_lb_target_group.api[0].arn
      container_name   = "settlement"
      container_port   = 8080
    }
  }
  lifecycle { ignore_changes = [desired_count] }
  depends_on = [terraform_data.verify_deployment, aws_lb_listener.https, aws_iam_role_policy.task, aws_iam_role_policy_attachment.execution]
}
resource "aws_appautoscaling_target" "workers" {
  for_each           = local.active
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${aws_ecs_cluster.cell.name}/${aws_ecs_service.worker[each.key].name}"
  min_capacity       = 1
  max_capacity       = var.max_service_tasks
}
resource "aws_appautoscaling_policy" "cpu" {
  for_each           = local.active
  name               = "${var.name}-${each.key}-cpu"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.workers[each.key].resource_id
  scalable_dimension = aws_appautoscaling_target.workers[each.key].scalable_dimension
  service_namespace  = aws_appautoscaling_target.workers[each.key].service_namespace
  target_tracking_scaling_policy_configuration {
    target_value       = 60
    scale_in_cooldown  = 120
    scale_out_cooldown = 45
    predefined_metric_specification { predefined_metric_type = "ECSServiceAverageCPUUtilization" }
  }
}
