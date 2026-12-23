output "bucket" {
  value = aws_s3_bucket.data.bucket
}

output "functions" {
  value = { for name, function in aws_lambda_function.this : name => function.function_name }
}
