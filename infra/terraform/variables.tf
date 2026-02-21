variable "producer_image" { type = string }

variable "confluent_bootstrap_servers" { type = string }
variable "confluent_api_key" { type = string }
variable "confluent_api_secret" { type = string }

variable "kafka_topic" {
  type    = string
  default = "orders"
}


variable "analytics_image" { type = string }
variable "fraud_image" { type = string }
variable "payment_image" { type = string }
