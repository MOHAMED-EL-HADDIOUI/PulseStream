variable "region" {
  description = "AWS region for all resources."
  type        = string
  default     = "us-east-1"
}

variable "project" {
  description = "Project tag applied to every resource via provider default_tags."
  type        = string
  default     = "pulsestream"
}

variable "vpc_cidr" {
  description = "CIDR block for the VPC (split into 2 public + 2 private subnets)."
  type        = string
  default     = "10.42.0.0/16"
}

variable "eks_cluster_version" {
  description = "Kubernetes version for the EKS control plane."
  type        = string
  default     = "1.30"
}

variable "node_instance_types" {
  description = "Instance types for the EKS managed node group."
  type        = list(string)
  default     = ["m5.large"]
}

variable "node_group_desired_size" {
  description = "Desired number of worker nodes."
  type        = number
  default     = 3
}

variable "node_group_min_size" {
  description = "Minimum number of worker nodes."
  type        = number
  default     = 2
}

variable "node_group_max_size" {
  description = "Maximum number of worker nodes."
  type        = number
  default     = 6
}

variable "kafka_broker_count" {
  description = "Number of MSK brokers (the platform contract assumes 3 in production)."
  type        = number
  default     = 3
}

variable "kafka_broker_instance_type" {
  description = "MSK broker instance type."
  type        = string
  default     = "kafka.m5.large"
}

variable "kafka_broker_volume_size" {
  description = "EBS storage per MSK broker, in GB."
  type        = number
  default     = 100
}

variable "kafka_version" {
  description = "MSK Apache Kafka version."
  type        = string
  default     = "3.6.x"
}

variable "db_instance_class" {
  description = "RDS Postgres instance class."
  type        = string
  default     = "db.t3.medium"
}

variable "db_multi_az" {
  description = "Enable Multi-AZ for RDS (doubles the RDS cost; off by default)."
  type        = bool
  default     = false
}

variable "db_username" {
  description = "Master username for RDS Postgres. Password is auto-generated (see README)."
  type        = string
  default     = "pulse"
}
