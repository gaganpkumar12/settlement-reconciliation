resource "aws_s3_bucket" "raw" {
  bucket        = "${var.name}-${data.aws_caller_identity.current.account_id}-${var.region}-evidence"
  force_destroy = var.force_destroy_evidence
}
resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_policy" "raw" {
  bucket = aws_s3_bucket.raw.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Deny", Principal = "*", Action = "s3:*",
      Resource  = [aws_s3_bucket.raw.arn, "${aws_s3_bucket.raw.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
  depends_on = [aws_s3_bucket_public_access_block.raw]
}
locals {
  queue_types = toset(["import", "review"])
}
resource "aws_sqs_queue" "dlq" {
  for_each                  = local.queue_types
  name                      = "${var.name}-${each.key}-dlq"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
}
resource "aws_sqs_queue" "primary" {
  for_each                   = local.queue_types
  name                       = "${var.name}-${each.key}"
  message_retention_seconds  = 604800
  visibility_timeout_seconds = 300
  receive_wait_time_seconds  = 10
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq[each.key].arn
    maxReceiveCount     = 5
  })
}
resource "aws_sqs_queue_redrive_allow_policy" "scoped" {
  for_each  = local.queue_types
  queue_url = aws_sqs_queue.dlq[each.key].id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.primary[each.key].arn]
  })
}
resource "aws_db_subnet_group" "cell" {
  name       = var.name
  subnet_ids = local.private_ids
}
resource "aws_db_instance" "cell" {
  identifier                      = var.name
  engine                          = "postgres"
  engine_version                  = var.db_engine_version
  instance_class                  = var.db_class
  allocated_storage               = 30
  max_allocated_storage           = 150
  storage_type                    = "gp3"
  storage_encrypted               = true
  db_name                         = "settlement"
  username                        = "settlement_migration"
  manage_master_user_password     = true
  multi_az                        = var.multi_az
  publicly_accessible             = false
  backup_retention_period         = 7
  db_subnet_group_name            = aws_db_subnet_group.cell.name
  vpc_security_group_ids          = [aws_security_group.data.id]
  skip_final_snapshot             = false
  final_snapshot_identifier       = "${var.name}-final"
  enabled_cloudwatch_logs_exports = ["postgresql", "upgrade"]
}
resource "aws_msk_serverless_cluster" "cell" {
  cluster_name = var.name
  vpc_config {
    subnet_ids         = local.private_ids
    security_group_ids = [aws_security_group.broker.id]
  }
  client_authentication {
    sasl {
      iam { enabled = true }
    }
  }
}
data "aws_msk_bootstrap_brokers" "cell" {
  cluster_arn = aws_msk_serverless_cluster.cell.arn
}
resource "aws_ecr_repository" "cell" {
  name                 = var.name
  image_tag_mutability = "IMMUTABLE"
  force_delete         = var.force_destroy_evidence
  image_scanning_configuration { scan_on_push = true }
}
resource "aws_ecr_lifecycle_policy" "cell" {
  repository = aws_ecr_repository.cell.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1, description = "Expire old untagged builds",
      selection    = { tagStatus = "untagged", countType = "sinceImagePushed", countUnit = "days", countNumber = 30 },
      action       = { type = "expire" }
    }]
  })
}
