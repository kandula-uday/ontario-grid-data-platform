output "lake_buckets" {
  value = { for k, b in aws_s3_bucket.lake : k => b.bucket }
}