# aws-terraform/01-eks-cluster.tf
provider "aws" {
  region = var.aws_region
}

provider "cloudinit" {}

# VPC for EKS (public-only)
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 6.0"

  name = "${var.cluster_name}-vpc"
  cidr = "10.0.0.0/16"

  azs            = ["${var.aws_region}a", "${var.aws_region}b", "${var.aws_region}c"]
  public_subnets = ["10.0.101.0/24", "10.0.102.0/24", "10.0.103.0/24"]
  private_subnets = ["10.0.1.0/24", "10.0.2.0/24", "10.0.3.0/24"]

  enable_nat_gateway   = true
  single_nat_gateway = true
  enable_vpn_gateway   = false
  enable_dns_hostnames = true
  enable_dns_support   = true

  # map_public_ip_on_launch = true

  tags = {
    "kubernetes.io/cluster/${var.cluster_name}" = "shared"
    Environment = var.environment
  }

  public_subnet_tags = {
    "kubernetes.io/cluster/${var.cluster_name}" = "shared"
    "kubernetes.io/role/elb" = "1"
    Environment = var.environment
  }

  private_subnet_tags = {
    "kubernetes.io/cluster/${var.cluster_name}" = "shared"
    "kubernetes.io/role/internal-elb" = "1"
    Environment = var.environment
  }

}

# EKS Cluster
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 21.0"

  name    = var.cluster_name
  kubernetes_version = "1.33"

  addons = {
    coredns                = {}
    eks-pod-identity-agent = {
      before_compute = true
    }
    kube-proxy             = {}
    vpc-cni                = {
      before_compute = true
    }
    aws-ebs-csi-driver = {
      most_recent              = true
      service_account_role_arn = module.ebs_csi_irsa.arn
      resolve_conflicts_on_create = "OVERWRITE"
      resolve_conflicts_on_update = "OVERWRITE"
    }

  }

  create_cloudwatch_log_group = false

  vpc_id                         = module.vpc.vpc_id
  subnet_ids                     = module.vpc.private_subnets

  endpoint_public_access = true
  endpoint_private_access = true

  enable_cluster_creator_admin_permissions = true

  # EKS Managed Node Groups
  eks_managed_node_groups = {
    lldpng1 = {
      name = "lldpng1"
      ami_type = "BOTTLEROCKET_x86_64"
      instance_types = var.node_instance_types
      capacity_type  = "ON_DEMAND"
      min_size     = var.min_size
      max_size     = var.max_size
      desired_size = var.desired_size
      disk_size = 50
      labels = {
        env = var.environment
      }
      
      tags = {
      "k8s.io/cluster-autoscaler/enabled"                 = "true"
      "k8s.io/cluster-autoscaler/${var.cluster_name}"     = "owned"
    }

    }
  }

  tags = {
    Environment = var.environment
  }
}

data "aws_iam_policy" "ca_policy" {
  arn = "arn:aws:iam::aws:policy/AutoScalingFullAccess"
}

module "cluster_autoscaler_irsa" {
  source = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts"

  name = "legacy-leap-data-platform-cas"
  oidc_providers = {
    eks = {
      provider_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:oidc-provider/oidc.eks.us-east-1.amazonaws.com/id/12DF5BBEAF68BFB349CFC59EDC56E330"
      namespace_service_accounts = ["kube-system:cluster-autoscaler"]
    }
  }
  policies = {
    autoscaling = data.aws_iam_policy.ca_policy.arn
  }
  tags = { Environment = var.environment }
}


# # S3 Bucket
# module "s3_bucket" {
#   source = "terraform-aws-modules/s3-bucket/aws"

#   bucket = "legacyleap-dataplatform-dev-loki-chunks"
#   acl    = "private"

#   control_object_ownership = true
#   object_ownership         = "ObjectWriter"

#   versioning = {
#     enabled = false
#   }

#   tags = {
#     Environment = var.environment
#   }

# }

module "iam_policy" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-policy"

  name        = "loki-s3-access"
  path        = "/"
  description = "policy for loki access to s3 buckets"

  policy = <<-EOF
    {
  "Version": "2012-10-17",
  "Statement": [
    {
      "Action": ["s3:ListBucket"],
      "Effect": "Allow",
      "Resource": ["arn:aws:s3:::legacyleap-data-platform"]
    },
    {
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Effect": "Allow",
      "Resource": ["arn:aws:s3:::legacyleap-data-platform/*"]
    }
  ]
}
  EOF

  tags = {
    Environment = var.environment
  }
}

data "aws_caller_identity" "current" {}

# IAM role for EKS service account (IRSA) to assume, with policy attached
module "loki_irsa_role" {
  source = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts"

  name = "loki-gcp-ksa-irsa"

  # Attach existing policy created by module "iam_policy"
  policies = {
    s3_policy = module.iam_policy.arn
  }

  oidc_providers = {
    this = {
      # EKS cluster OIDC provider ARN
      provider_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:oidc-provider/oidc.eks.us-east-1.amazonaws.com/id/12DF5BBEAF68BFB349CFC59EDC56E330"

      # who can assume the role to this service account in namespace
      namespace_service_accounts = [
        "monitoring:loki-gcp-ksa",
        "default:spark-operator-spark",
        "monitoring:spark-history-server-sa"
      ]
    }
  }

  tags = {
    Environment = var.environment
  }
}

# Attach the AWS-managed policy for the EBS CSI driver
data "aws_iam_policy" "ebs_csi" {
  arn = "arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy"
}

# IRSA role for the EBS CSI controller service account
module "ebs_csi_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts"

  name = "${var.cluster_name}-ebs-csi"

  oidc_providers = {
    eks = {
      provider_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:oidc-provider/oidc.eks.us-east-1.amazonaws.com/id/12DF5BBEAF68BFB349CFC59EDC56E330"
      namespace_service_accounts = [
        "kube-system:ebs-csi-controller-sa"
      ]
    }
  }

  policies = {
    ebs_policy = data.aws_iam_policy.ebs_csi.arn
  }

  tags = {
    Environment = var.environment
  }
}