terraform {
  required_version = ">= 1.15"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.23" }
  }
  backend "s3" {
    bucket       = "bluesky-tfstate-e56aff3c"
    key          = "bluesky/terraform.tfstate"
    region       = "us-east-1"
    use_lockfile = true # stops two runs changing state at once
  }
}

provider "aws" {
  region = "us-east-1"
  default_tags {
    tags = { project = "bluesky-pipeline" }
  }
}

data "aws_caller_identity" "me" {}

locals {
  glue_arn = "arn:aws:glue:us-east-1:${data.aws_caller_identity.me.account_id}"
}

# data lake bucket
resource "aws_s3_bucket" "lake" {
  bucket        = "bluesky-lake-e56aff3c"
  force_destroy = true # lets terraform destroy remove it even with data inside
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# auto delete junk so it doesn't cost money
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
  }

  rule {
    id     = "abort-unfinished-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_glue_catalog_database" "bluesky" {
  name = "bluesky"
}

resource "aws_athena_workgroup" "bluesky" {
  name          = "bluesky"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 1073741824 # 1 GB
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }
  }
}

# only what the pipeline needs
resource "aws_iam_policy" "pipeline" {
  name = "bluesky-pipeline"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = aws_s3_bucket.lake.arn
      },
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
          "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"
        ]
        Resource = "${aws_s3_bucket.lake.arn}/*"
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
          "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable"
        ]
        Resource = [
          "${local.glue_arn}:catalog",
          "${local.glue_arn}:database/bluesky",
          "${local.glue_arn}:table/bluesky/*"
        ]
      }
    ]
  })
}

resource "aws_iam_role" "pipeline" {
  name = "bluesky-pipeline-ec2"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "pipeline" {
  role       = aws_iam_role.pipeline.name
  policy_arn = aws_iam_policy.pipeline.arn
}

output "lake_bucket" {
  value = aws_s3_bucket.lake.bucket
}