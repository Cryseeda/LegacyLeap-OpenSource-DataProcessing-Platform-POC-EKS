# aws-terraform/variables.tf
variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "cluster_name" {
  description = "EKS cluster name"
  type        = string
  default     = "legacy-leap-data-platform"
}

variable "environment" {
  description = "Environment label"
  type        = string
  default     = "legacyleap-dataplatform-dev"
}

variable "node_instance_types" {
  description = "EC2 instance types for EKS nodes"
  type        = list(string)
  default     = ["t3.xlarge"]
}

variable "min_size" {
  description = "Minimum number of nodes"
  type        = number
  default     = 2
}

variable "max_size" {
  description = "Maximum number of nodes"
  type        = number
  default     = 8
}

variable "desired_size" {
  description = "Desired number of nodes"
  type        = number
  default     = 2
}