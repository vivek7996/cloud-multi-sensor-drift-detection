output "alb_dns_name" {
  description = "DNS name of the Application Load Balancer exposing the FastAPI drift detection service"
  value       = aws_lb.main.dns_name
}

output "s3_bucket_name" {
  description = "Name of the S3 bucket archiving raw telemetry data"
  value       = aws_s3_bucket.telemetry_archive.id
}

output "kinesis_stream_arn" {
  description = "ARN of the Kinesis Data Stream for multi-sensor telemetry ingestion"
  value       = aws_kinesis_stream.telemetry_stream.arn
}

output "rds_endpoint" {
  description = "Connection endpoint for the private Amazon RDS PostgreSQL instance"
  value       = aws_db_instance.postgres.endpoint
}

output "ecs_cluster_name" {
  description = "Name of the ECS Fargate cluster"
  value       = aws_ecs_cluster.main.name
}

output "ecs_service_name" {
  description = "Name of the ECS Fargate service"
  value       = aws_ecs_service.api.name
}
