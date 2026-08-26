# =============================================================================
# Amazon MSK -- 3-broker Kafka replacing the single-node KRaft from
# infra/k8s/base. Brokers sit in the private subnets (one per AZ when
# broker count >= 2); clients reach them via the TLS bootstrap string that
# this module outputs (wire it into KAFKA_BOOTSTRAP_SERVERS).
# =============================================================================

resource "aws_security_group" "msk" {
  name        = "${var.project}-msk-sg"
  description = "MSK broker access from within the VPC"
  vpc_id      = aws_vpc.this.id

  ingress {
    description = "Kafka TLS clients from the VPC"
    from_port   = 9094
    to_port     = 9094
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }

  ingress {
    description = "Kafka plaintext (in-VPC, IAM-free dev access)"
    from_port   = 9092
    to_port     = 9092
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
    Name = "${var.project}-msk-sg"
  }
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "${var.project}-kafka"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = var.kafka_broker_count

  broker_node_group_info {
    instance_type   = var.kafka_broker_instance_type
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.msk.id]

    storage_info {
      ebs_storage_info {
        volume_size = var.kafka_broker_volume_size
      }
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT"
      in_cluster    = true
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }

  tags = {
    Name = "${var.project}-kafka"
  }
}

# KMS key dedicated to the MSK broker logs (customer-managed encryption,
# per the security baseline -- the AWS-managed CMK is not sufficient here).
resource "aws_kms_key" "msk_log_group" {
  description         = "Encrypts the ${var.project} MSK broker CloudWatch log group"
  enable_key_rotation = true

  tags = {
    Name = "${var.project}-msk-logs-key"
  }
}

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/${var.project}-kafka"
  retention_in_days = 14
  kms_key_id        = aws_kms_key.msk_log_group.arn

  tags = {
    Name = "${var.project}-msk-logs"
  }
}
