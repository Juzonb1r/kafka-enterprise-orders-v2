# -------------------------
# Shared env for Confluent
# -------------------------
locals {
  kafka_env = [
    { name = "KAFKA_BROKER", value = var.confluent_bootstrap_servers },
    { name = "ORDERS_TOPIC", value = var.kafka_topic },
    { name = "KAFKA_SECURITY_PROTOCOL", value = "SASL_SSL" },
    { name = "KAFKA_SASL_MECHANISM", value = "PLAIN" },
    { name = "KAFKA_USERNAME", value = var.confluent_api_key },
    { name = "KAFKA_PASSWORD", value = var.confluent_api_secret },
  ]
}

# =========================
# Analytics service
# =========================
resource "aws_cloudwatch_log_group" "analytics" {
  name              = "/ecs/analytics"
  retention_in_days = 3
}

resource "aws_ecs_task_definition" "analytics" {
  family                   = "analytics-consumer"
  requires_compatibilities = ["EC2"]
  network_mode             = "bridge"
  cpu                      = "128"
  memory                   = "256"
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn

  container_definitions = jsonencode([
    {
      name      = "analytics"
      image     = var.analytics_image
      essential = true

      environment = concat(local.kafka_env, [
        { name = "ANALYTICS_PRINT_EVERY", value = "10" }
      ])

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.analytics.name
          awslogs-region        = "us-east-1"
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "analytics" {
  name            = "analytics-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.analytics.arn
  desired_count   = 1

  capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.asg_provider.name
    weight            = 1
    base              = 0
  }
}

# =========================
# Fraud service
# =========================
resource "aws_cloudwatch_log_group" "fraud" {
  name              = "/ecs/fraud"
  retention_in_days = 3
}

resource "aws_ecs_task_definition" "fraud" {
  family                   = "fraud-consumer"
  requires_compatibilities = ["EC2"]
  network_mode             = "bridge"
  cpu                      = "128"
  memory                   = "256"
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn

  container_definitions = jsonencode([
    {
      name      = "fraud"
      image     = var.fraud_image
      essential = true

      environment = concat(local.kafka_env, [
        { name = "FRAUD_AMOUNT_THRESHOLD", value = "400" },
        { name = "FRAUD_RISKY_COUNTRIES", value = "RU,FR,BR" }
      ])

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.fraud.name
          awslogs-region        = "us-east-1"
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "fraud" {
  name            = "fraud-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.fraud.arn
  desired_count   = 1

  capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.asg_provider.name
    weight            = 1
    base              = 0
  }
}

# =========================
# Payment service
# =========================
resource "aws_cloudwatch_log_group" "payment" {
  name              = "/ecs/payment"
  retention_in_days = 3
}

resource "aws_ecs_task_definition" "payment" {
  family                   = "payment-consumer"
  requires_compatibilities = ["EC2"]
  network_mode             = "bridge"
  cpu                      = "128"
  memory                   = "256"
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn

  container_definitions = jsonencode([
    {
      name      = "payment"
      image     = var.payment_image
      essential = true

      environment = concat(local.kafka_env, [
        { name = "PAYMENTS_TOPIC", value = "payments" }
      ])

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.payment.name
          awslogs-region        = "us-east-1"
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "payment" {
  name            = "payment-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.payment.arn
  desired_count   = 1

  capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.asg_provider.name
    weight            = 1
    base              = 0
  }
}
