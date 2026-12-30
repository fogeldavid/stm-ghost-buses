terraform {
  required_version = ">= 1.6"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.4" }
  }
}

provider "aws" {
  region = var.region
}

data "aws_caller_identity" "me" {}

locals {
  name          = "stm-ghost-buses"
  parameter_arn = "arn:aws:ssm:${var.region}:${data.aws_caller_identity.me.account_id}:parameter"

  # One entry per Lambda. Everything below is created once for each.
  functions = {
    collector = {
      file        = "collector"
      schedule    = var.collector_schedule
      timeout     = 45
      memory      = 256
      environment = { STM_KEY_PARAMETER = var.stm_key_parameter }
    }
    schedule = {
      file        = "static_schedule"
      schedule    = "cron(0 9 * * ? *)" # 09:00 UTC, early morning in Montreal
      timeout     = 900                 # the download retries for up to 12 minutes
      memory      = 1769                # one full CPU, for compressing the 360 MB stop_times file
      environment = {}
    }
    databricks-copy = {
      file     = "databricks_copy"
      schedule = "cron(0 10 * * ? *)" # 10:00 UTC, then it starts the pipeline
      timeout  = 900
      memory   = 1769
      environment = {
        DATABRICKS_HOST      = var.databricks_host
        DATABRICKS_VOLUME    = var.databricks_volume
        DATABRICKS_PARAMETER = var.databricks_login_parameter
        DATABRICKS_JOB       = var.databricks_job
      }
    }
    pipeline-check = {
      file     = "databricks_copy"
      handler  = "check_handler"
      schedule = "cron(0 12 * * ? *)" # 12:00 UTC, two hours after the copy
      timeout  = 300
      memory   = 256
      environment = {
        DATABRICKS_HOST      = var.databricks_host
        DATABRICKS_PARAMETER = var.databricks_login_parameter
        DATABRICKS_JOB       = var.databricks_job
      }
    }
  }
}

# --- Storage: private bucket, raw files deleted after 14 days, schedules kept ---

resource "aws_s3_bucket" "data" {
  bucket = "${local.name}-${data.aws_caller_identity.me.account_id}"
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    id     = "expire-raw"
    status = "Enabled"
    filter { prefix = "raw/" }
    expiration { days = 14 }
  }

  rule {
    id     = "abort-unfinished-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
}

# --- Permissions: each Lambda can only touch its own part of the bucket ---

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda" {
  for_each           = local.functions
  name               = "${local.name}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

data "aws_iam_policy_document" "collector" {
  statement {
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.data.arn}/raw/*"]
  }
  statement {
    actions   = ["ssm:GetParameter"]
    resources = ["${local.parameter_arn}${var.stm_key_parameter}"]
  }
}

data "aws_iam_policy_document" "schedule" {
  statement {
    actions   = ["s3:PutObject", "s3:GetObject"]
    resources = ["${aws_s3_bucket.data.arn}/static/*"]
  }
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.data.arn]
  }
}

data "aws_iam_policy_document" "pipeline_check" {
  statement {
    actions   = ["ssm:GetParameter"]
    resources = ["${local.parameter_arn}${var.databricks_login_parameter}"]
  }
}

data "aws_iam_policy_document" "databricks_copy" {
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.data.arn}/raw/*", "${aws_s3_bucket.data.arn}/static/*"]
  }
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.data.arn]
  }
  statement {
    actions   = ["ssm:GetParameter"]
    resources = ["${local.parameter_arn}${var.databricks_login_parameter}"]
  }
}

resource "aws_iam_role_policy" "data" {
  for_each = {
    collector       = data.aws_iam_policy_document.collector.json
    schedule        = data.aws_iam_policy_document.schedule.json
    databricks-copy = data.aws_iam_policy_document.databricks_copy.json
    pipeline-check  = data.aws_iam_policy_document.pipeline_check.json
  }
  name   = "data-access"
  role   = aws_iam_role.lambda[each.key].id
  policy = each.value
}

resource "aws_iam_role_policy" "logs" {
  for_each = local.functions
  name     = "write-logs"
  role     = aws_iam_role.lambda[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
      Resource = "${aws_cloudwatch_log_group.lambda[each.key].arn}:*"
    }]
  })
}

# --- The Lambdas and their logs ---

resource "aws_cloudwatch_log_group" "lambda" {
  for_each          = local.functions
  name              = "/aws/lambda/${local.name}-${each.key}"
  retention_in_days = 14
}

data "archive_file" "lambda" {
  for_each    = local.functions
  type        = "zip"
  source_file = "${path.module}/../lambdas/${each.value.file}.py"
  output_path = "${path.module}/build/${each.key}.zip"
}

resource "aws_lambda_function" "this" {
  for_each         = local.functions
  function_name    = "${local.name}-${each.key}"
  role             = aws_iam_role.lambda[each.key].arn
  runtime          = "python3.13"
  architectures    = ["arm64"]
  handler          = "${each.value.file}.${try(each.value.handler, "handler")}"
  filename         = data.archive_file.lambda[each.key].output_path
  source_code_hash = data.archive_file.lambda[each.key].output_base64sha256
  timeout          = each.value.timeout
  memory_size      = each.value.memory

  environment {
    variables = merge({ BUCKET = aws_s3_bucket.data.bucket }, each.value.environment)
  }

  depends_on = [
    aws_cloudwatch_log_group.lambda,
    aws_iam_role_policy.data,
    aws_iam_role_policy.logs,
  ]
}

# A failed minute is not retried: the next run is already on its way.
resource "aws_lambda_function_event_invoke_config" "collector" {
  function_name          = aws_lambda_function.this["collector"].function_name
  maximum_retry_attempts = 0
}

# --- Schedules ---

resource "aws_cloudwatch_event_rule" "schedule" {
  for_each            = local.functions
  name                = "${local.name}-${each.key}"
  schedule_expression = each.value.schedule
}

resource "aws_cloudwatch_event_target" "schedule" {
  for_each = local.functions
  rule     = aws_cloudwatch_event_rule.schedule[each.key].name
  arn      = aws_lambda_function.this[each.key].arn
}

resource "aws_lambda_permission" "schedule" {
  for_each      = local.functions
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.this[each.key].function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.schedule[each.key].arn
}

# --- Email when a Lambda fails: days of lost data cannot be recovered ---

resource "aws_sns_topic" "alerts" {
  name = "${local.name}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_cloudwatch_metric_alarm" "collector_errors" {
  alarm_name          = "${local.name}-collector-errors"
  alarm_description   = "The collector failed at least 5 times in 15 minutes, or did not run"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.this["collector"].function_name }
  statistic           = "Sum"
  period              = 900
  evaluation_periods  = 1
  threshold           = 5
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "breaching" # no data means it is not running at all
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "schedule_errors" {
  alarm_name          = "${local.name}-schedule-errors"
  alarm_description   = "The daily schedule download failed"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.this["schedule"].function_name }
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "databricks_copy_errors" {
  alarm_name          = "${local.name}-databricks-copy-errors"
  alarm_description   = "The daily copy to Databricks failed, or the pipeline could not be started"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.this["databricks-copy"].function_name }
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "pipeline_check_errors" {
  alarm_name          = "${local.name}-pipeline-check-errors"
  alarm_description   = "The Databricks pipeline did not finish this morning"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.this["pipeline-check"].function_name }
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}
