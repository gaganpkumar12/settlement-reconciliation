locals {
  alarms = {
    outbox_lag_seconds    = 30
    import_lag_seconds    = 60
    report_lag_seconds    = 30
    unmatched_gross_cents = var.unmatched_cents_threshold
    review_age_seconds    = 86400
  }
}
resource "aws_cloudwatch_metric_alarm" "settlement" {
  for_each            = local.alarms
  alarm_name          = "${var.name}-${each.key}"
  namespace           = "Settlement"
  metric_name         = each.key
  dimensions          = { Cell = var.cell }
  comparison_operator = "GreaterThanThreshold"
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = each.value
  treat_missing_data  = "missing"
  alarm_actions       = var.alarm_actions
}
resource "aws_cloudwatch_metric_alarm" "dlq" {
  for_each            = local.queue_types
  alarm_name          = "${var.name}-${each.key}-dlq"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.dlq[each.key].name }
  comparison_operator = "GreaterThanThreshold"
  statistic           = "Maximum"
  threshold           = 0
  period              = 60
  evaluation_periods  = 2
  treat_missing_data  = "notBreaching"
  alarm_actions       = var.alarm_actions
}
resource "aws_cloudwatch_dashboard" "cell" {
  dashboard_name = var.name
  dashboard_body = jsonencode({
    widgets = [
      for i, metric in sort(keys(local.alarms)) : {
        type   = "metric"
        x      = (i % 3) * 8
        y      = floor(i / 3) * 6
        height = 6
        width  = 8
        properties = {
          title   = metric
          region  = var.region
          stat    = "Maximum"
          metrics = [["Settlement", metric, "Cell", var.cell]]
        }
      }
    ]
  })
}
output "ecr_url" { value = aws_ecr_repository.cell.repository_url }
output "ecs_cluster" { value = aws_ecs_cluster.cell.name }
output "migration_task" { value = try(aws_ecs_task_definition.task["migration"].arn, null) }
output "task_network" {
  value = { awsvpcConfiguration = { subnets = local.private_ids, securityGroups = [aws_security_group.tasks.id], assignPublicIp = "DISABLED" } }
}
output "evidence_bucket" { value = aws_s3_bucket.raw.id }
output "rds_identifier" { value = aws_db_instance.cell.identifier }
output "kafka_cluster_arn" { value = local.cluster }
output "alb_dns" { value = try(aws_lb.api[0].dns_name, null) }
output "dashboard" { value = aws_cloudwatch_dashboard.cell.dashboard_name }
output "api_service_names" { value = [for service in aws_ecs_service.worker : service.name] }
