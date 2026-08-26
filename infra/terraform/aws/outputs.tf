output "eks_cluster_endpoint" {
  description = "EKS API endpoint. Use with: aws eks update-kubeconfig --name <cluster>"
  value       = aws_eks_cluster.this.endpoint
}

output "eks_cluster_name" {
  description = "EKS cluster name."
  value       = aws_eks_cluster.this.name
}

output "eks_oidc_issuer_url" {
  description = "OIDC issuer URL -- use it to configure IRSA for pod-level S3 access."
  value       = aws_eks_cluster.this.identity[0].oidc[0].issuer
}

output "s3_bucket_name" {
  description = "S3 bucket for the Iceberg warehouse / Flink checkpoints / MLflow artifacts."
  value       = aws_s3_bucket.this.bucket
}

output "msk_bootstrap_brokers_tls" {
  description = "MSK TLS bootstrap brokers -- set as KAFKA_BOOTSTRAP_SERVERS in k8s/helm."
  value       = aws_msk_cluster.this.bootstrap_brokers_tls
}

output "msk_bootstrap_brokers" {
  description = "MSK plaintext bootstrap brokers (in-VPC only)."
  value       = aws_msk_cluster.this.bootstrap_brokers
}

output "rds_endpoint" {
  description = "RDS Postgres endpoint (host:port)."
  value       = aws_db_instance.this.endpoint
}

output "rds_password" {
  description = "Auto-generated RDS master password."
  value       = random_password.rds.result
  sensitive   = true
}
