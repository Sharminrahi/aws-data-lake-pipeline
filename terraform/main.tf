cat > terraform/main.tf << 'EOF'
terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.30"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

resource "aws_s3_bucket" "raw" {
  bucket        = "data-lake-${var.environment}-raw"
  force_destroy = true
}

resource "aws_s3_bucket" "curated" {
  bucket        = "data-lake-${var.environment}-curated"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "curated" {
  bucket                  = aws_s3_bucket.curated.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_glue_catalog_database" "this" {
  name = "data_lake_${var.environment}_db"
}

resource "aws_athena_workgroup" "this" {
  name = "data-lake-${var.environment}-workgroup"
  configuration {
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
  }
}

resource "aws_sns_topic" "alerts" {
  name = "data-lake-${var.environment}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}
EOF
