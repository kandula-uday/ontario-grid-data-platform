resource "aws_s3_bucket" "artifacts" {
  bucket        = "volta-${data.aws_caller_identity.me.account_id}-artifacts"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true
}

resource "aws_emrserverless_application" "spark" {
  name          = "volta-spark"
  release_label = "emr-7.5.0"
  type          = "spark"

  maximum_capacity {            # hard cost cap
    cpu    = "2 vCPU"
    memory = "8 GB"
  }
  auto_stop_configuration {     # stop billing 5 min after the last job
    enabled              = true
    idle_timeout_minutes = 5
  }
}

# The identity the Spark job runs as. No keys anywhere.
data "aws_iam_policy_document" "emr_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_job" {
  name               = "volta-emr-job"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

resource "aws_iam_role_policy_attachment" "emr_lake" {
  role       = aws_iam_role.emr_job.name
  policy_arn = aws_iam_policy.lake_rw.arn        # same policy as the local user
}

data "aws_iam_policy_document" "emr_artifacts" {
  statement {
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.artifacts.arn]
  }
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.artifacts.arn}/jobs/*"]
  }
  statement {
    actions   = ["s3:PutObject", "s3:GetObject"]
    resources = ["${aws_s3_bucket.artifacts.arn}/logs/*"]
  }
}

resource "aws_iam_role_policy" "emr_artifacts" {
  name   = "artifacts-and-logs"
  role   = aws_iam_role.emr_job.id
  policy = data.aws_iam_policy_document.emr_artifacts.json
}

output "emr_app_id"   { value = aws_emrserverless_application.spark.id }
output "emr_role_arn" { value = aws_iam_role.emr_job.arn }
output "artifacts"    { value = aws_s3_bucket.artifacts.bucket }