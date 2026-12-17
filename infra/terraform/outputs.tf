output "bucket" {
  value = aws_s3_bucket.lake.bucket
}

output "glue_jobs" {
  value = [for j in aws_glue_job.this : j.name]
}

output "comandos" {
  description = "Pasos para correr el pipeline en AWS"
  value       = <<-EOT
    aws s3 sync ../../data/bronze s3://${aws_s3_bucket.lake.bucket}/bronze
    aws glue start-job-run --job-name ${aws_glue_job.this["bronze_to_silver"].name}
    aws glue start-job-run --job-name ${aws_glue_job.this["silver_to_gold"].name}
    aws glue start-crawler --name ${aws_glue_crawler.gold.name}
    Luego consulta en Athena con el workgroup "fletelake" y la base "fletelake_gold".
  EOT
}
