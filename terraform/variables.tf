variable "aws_region" {
  description = "AWS region for deploying the telemetry and drift detection platform"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be one of: dev, staging, prod."
  }
}

variable "vpc_cidr" {
  description = "CIDR block for the custom VPC"
  type        = string
  default     = "10.0.0.0/16"
}

variable "container_image_uri" {
  description = "ECR container image URI for the FastAPI drift detection service"
  type        = string
}

variable "ecs_desired_count" {
  description = "Desired number of ECS Fargate tasks"
  type        = number
  default     = 2
}

variable "kinesis_shard_count" {
  description = "Number of shards for the Kinesis telemetry data stream"
  type        = number
  default     = 2
}

variable "db_name" {
  description = "PostgreSQL database name for drift events and maintenance alerts"
  type        = string
  default     = "drift_telemetry"
}

variable "db_username" {
  description = "Master username for the RDS PostgreSQL instance"
  type        = string
  default     = "drift_admin"
  sensitive   = true
}

variable "db_password" {
  description = "Master password for the RDS PostgreSQL instance"
  type        = string
  sensitive   = true
}

variable "db_instance_class" {
  description = "RDS PostgreSQL instance class"
  type        = string
  default     = "db.t3.medium"
}
