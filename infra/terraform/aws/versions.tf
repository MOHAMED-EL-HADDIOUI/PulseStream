# =============================================================================
# PulseStream AWS reference infrastructure -- provider/version pins.
# REFERENCE IMPLEMENTATION: real, valid HCL, but review instance sizes and
# counts (and the cost) before applying. See README.md in this directory.
# =============================================================================
terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project   = var.project
      ManagedBy = "terraform"
    }
  }
}
