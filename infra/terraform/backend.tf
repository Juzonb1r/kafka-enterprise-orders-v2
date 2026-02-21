terraform {
  backend "s3" {
    bucket         = "kafka-enterprise-orders-tfstate"
    key            = "terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "kafka-enterprise-orders-lock"
    encrypt        = true
  }
}
