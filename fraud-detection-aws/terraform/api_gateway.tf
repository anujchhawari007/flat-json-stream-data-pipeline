# ── REST API Gateway: POST /transactions ─────────────────────────────────────
resource "aws_api_gateway_rest_api" "fraud" {
  name        = "${local.name_prefix}-api"
  description = "Real-Time Fraud Detection API"

  endpoint_configuration {
    types = ["REGIONAL"]
  }

  tags = local.common_tags
}

resource "aws_api_gateway_resource" "transactions" {
  rest_api_id = aws_api_gateway_rest_api.fraud.id
  parent_id   = aws_api_gateway_rest_api.fraud.root_resource_id
  path_part   = "transactions"
}

resource "aws_api_gateway_method" "post_transaction" {
  rest_api_id   = aws_api_gateway_rest_api.fraud.id
  resource_id   = aws_api_gateway_resource.transactions.id
  http_method   = "POST"
  authorization = "NONE"
}

resource "aws_api_gateway_integration" "ingestion_lambda" {
  rest_api_id             = aws_api_gateway_rest_api.fraud.id
  resource_id             = aws_api_gateway_resource.transactions.id
  http_method             = aws_api_gateway_method.post_transaction.http_method
  integration_http_method = "POST"
  type                    = "AWS_PROXY"
  uri                     = aws_lambda_function.ingestion_handler.invoke_arn
}

resource "aws_api_gateway_deployment" "fraud" {
  rest_api_id = aws_api_gateway_rest_api.fraud.id

  depends_on = [aws_api_gateway_integration.ingestion_lambda]

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_cloudwatch_log_group" "apigw" {
  name              = "/aws/api-gateway/${local.name_prefix}"
  retention_in_days = 30
  kms_key_id        = aws_kms_key.fraud.arn
  tags              = local.common_tags
}

resource "aws_api_gateway_stage" "fraud" {
  deployment_id = aws_api_gateway_deployment.fraud.id
  rest_api_id   = aws_api_gateway_rest_api.fraud.id
  stage_name    = var.environment

  access_log_settings {
    destination_arn = aws_cloudwatch_log_group.apigw.arn
  }

  tags = local.common_tags
}

resource "aws_api_gateway_method_settings" "fraud" {
  rest_api_id = aws_api_gateway_rest_api.fraud.id
  stage_name  = aws_api_gateway_stage.fraud.stage_name
  method_path = "*/*"

  settings {
    throttling_burst_limit = 5000
    throttling_rate_limit  = 2000
    metrics_enabled        = true
    logging_level          = "INFO"
  }
}
