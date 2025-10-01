# aws-terraform/terraform.tfvars
aws_region = "us-east-1"
cluster_name = "legacy-leap-data-platform"
environment = "legacyleap-dataplatform-dev"
node_instance_types = ["t3.xlarge"]
min_size = 2
max_size = 8
desired_size = 2