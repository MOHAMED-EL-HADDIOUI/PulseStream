# =============================================================================
# Storage: S3 bucket (Iceberg warehouse, Flink checkpoints, MLflow artifacts)
# and RDS Postgres (registry, quality, lineage, Iceberg JDBC catalog).
# Bucket name is suffixed with the account id (S3 names are global).
# =============================================================================

data "aws_caller_identity" "current" {}

# -- S3 -----------------------------------------------------------------------
resource "aws_s3_bucket" "this" {
  bucket = "pulse-stream-${data.aws_caller_identity.current.account_id}"

  tags = {
    Name = "pulse-stream-${data.aws_caller_identity.current.account_id}"
  }
}

resource "aws_s3_bucket_versioning" "this" {
  bucket = aws_s3_bucket.this.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "this" {
  bucket = aws_s3_bucket.this.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  bucket = aws_s3_bucket.this.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  bucket = aws_s3_bucket.this.id

  # Expire old noncurrent object versions (Iceberg rewrites files often;
  # versioning keeps history for recovery but not forever).
  rule {
    id     = "expire-noncurrent"
    status = "Enabled"

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  # Transition infrequently-accessed objects to cheaper storage.
  rule {
    id     = "ia-transition"
    status = "Enabled"

    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }
  }
}

# -- RDS Postgres ---------------------------------------------------------------
resource "aws_db_subnet_group" "this" {
  name       = "${var.project}-db-subnets"
  subnet_ids = aws_subnet.private[*].id

  tags = {
    Name = "${var.project}-db-subnets"
  }
}

resource "aws_security_group" "rds" {
  name        = "${var.project}-rds-sg"
  description = "Postgres access from within the VPC"
  vpc_id      = aws_vpc.this.id

  ingress {
    description = "Postgres from VPC clients"
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.project}-rds-sg"
  }
}

resource "random_password" "rds" {
  length  = 24
  special = false
}

resource "aws_db_instance" "this" {
  identifier = "${var.project}-postgres"

  engine         = "postgres"
  engine_version = "16"
  instance_class = var.db_instance_class

  allocated_storage     = 20
  max_allocated_storage = 100

  db_name  = "pulsestream"
  username = var.db_username
  password = random_password.rds.result

  multi_az            = var.db_multi_az
  db_subnet_group_name   = aws_db_subnet_group.this.name
  vpc_security_group_ids = [aws_security_group.rds.id]
  publicly_accessible    = false

  backup_retention_period = 7
  deletion_protection     = false
  skip_final_snapshot     = true

  # Export Postgres + upgrade activity to CloudWatch Logs so connection
  # failures, schema migrations and failover events are auditable.
  enabled_cloudwatch_logs_exports = ["postgresql", "upgrade"]

  tags = {
    Name = "${var.project}-postgres"
  }
}
