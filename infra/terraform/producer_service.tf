resource "aws_cloudwatch_log_group" "producer" {
  name              = "/ecs/producer"
  retention_in_days = 3
}

resource "aws_ecs_task_definition" "producer" {
  family                   = "order-producer"
  requires_compatibilities = ["EC2"]
  network_mode             = "bridge"
  cpu                      = "128"
  memory                   = "256"
  execution_role_arn       = aws_iam_role.ecs_task_execution_role.arn

  container_definitions = jsonencode([
    {
      name      = "producer"
      image     = var.producer_image
      essential = true

      environment = [
        { name = "KAFKA_BROKER", value = var.confluent_bootstrap_servers },
        { name = "ORDERS_TOPIC", value = var.kafka_topic },
        { name = "ORDER_PRODUCER_INTERVAL_SECONDS", value = "3" },

        { name = "KAFKA_SECURITY_PROTOCOL", value = "SASL_SSL" },
        { name = "KAFKA_SASL_MECHANISM", value = "PLAIN" },
        { name = "KAFKA_USERNAME", value = var.confluent_api_key },
        { name = "KAFKA_PASSWORD", value = var.confluent_api_secret }
      ]

      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.producer.name
          awslogs-region        = "us-east-1"
          awslogs-stream-prefix = "ecs"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "producer" {
  name            = "producer-service"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.producer.arn
  desired_count   = 1

  capacity_provider_strategy {
    capacity_provider = aws_ecs_capacity_provider.asg_provider.name
    weight            = 1
    base              = 1
  }
}
