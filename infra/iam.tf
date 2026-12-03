data "aws_iam_policy_document" "lake_rw" {
  statement {
    sid       = "ListLakeBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [for b in aws_s3_bucket.lake : b.arn]
  }
  statement {
    sid       = "ReadWriteLakeObjects"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [for b in aws_s3_bucket.lake : "${b.arn}/*"]
  }
}

resource "aws_iam_policy" "lake_rw" {
  name   = "volta-lake-rw"
  policy = data.aws_iam_policy_document.lake_rw.json
}

# Local Docker pipeline only. On AWS (EMR) we'll attach the same policy to a ROLE, with no keys.
resource "aws_iam_user" "pipeline_local" {
  name = "volta-pipeline-local"
}

resource "aws_iam_user_policy_attachment" "pipeline_local" {
  user       = aws_iam_user.pipeline_local.name
  policy_arn = aws_iam_policy.lake_rw.arn
}