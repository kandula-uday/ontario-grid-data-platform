terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
  backend "s3" {
    bucket       = "volta-tfstate-095288717189"
    key          = "volta/terraform.tfstate"
    region       = "ca-central-1"
    encrypt      = true
    use_lockfile = true # S3-native state locking, no DynamoDB needed
  }
}

provider "aws" {
  region = "ca-central-1"
  default_tags {
    tags = { project = "volta", managed_by = "terraform" }
  }
}