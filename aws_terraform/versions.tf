# aws-terraform/versions.tf
terraform {
  required_version = ">= 1.5.7"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.9"
    }
    # kubernetes = {
    #   source = "hashicorp/kubernetes"
    # }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.13"
    }
    cloudinit = {
      source  = "hashicorp/cloudinit"
      version = "~> 2.3"
    }
  }
}