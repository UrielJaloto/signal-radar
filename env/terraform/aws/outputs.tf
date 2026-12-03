output "bucket_name" {
  description = "Name of the raw archive bucket."
  value       = aws_s3_bucket.archive.bucket
}

output "archive_role_arn" {
  description = "ARN of the role assumed by the radar-archive service account."
  value       = aws_iam_role.archive.arn
}
