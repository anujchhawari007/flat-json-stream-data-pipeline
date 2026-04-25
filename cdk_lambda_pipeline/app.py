#!/usr/bin/env python3
"""
app.py — CDK Application Entry Point
--------------------------------------
Instantiates the JSON pipeline CDK stack. All configuration is driven via
cdk.json context variables — no hardcoded resource names or AWS account IDs.

Common usage:
    # Deploy with defaults from cdk.json
    cdk deploy

    # Override context variables at deploy time
    cdk deploy --context environment=staging --context alert_email=team@acme.com

    # Preview changes before deploying
    cdk diff

    # Synthesize CloudFormation template (no deploy)
    cdk synth

    # Destroy the stack (preserves S3 buckets due to RemovalPolicy.RETAIN)
    cdk destroy

Prerequisites:
    pip install -r requirements.txt
    npm install -g aws-cdk        # CDK CLI
    cdk bootstrap aws://ACCOUNT_ID/REGION   # first time only per account/region
"""
import os

import aws_cdk as cdk

from stacks.json_pipeline_stack import JsonPipelineStack

app = cdk.App()

# Read the target AWS account and region.
# CDK_DEFAULT_ACCOUNT and CDK_DEFAULT_REGION are set automatically by the CDK
# CLI based on the current AWS CLI profile / environment variables.
# They can be overridden via --context aws_account=123456789012 at synth time.
account = (
    app.node.try_get_context("aws_account")
    or os.environ.get("CDK_DEFAULT_ACCOUNT")
)
region = (
    app.node.try_get_context("aws_region")
    or os.environ.get("CDK_DEFAULT_REGION", "us-east-1")
)

JsonPipelineStack(
    app,
    "JsonCdkPipelineStack",
    env=cdk.Environment(account=account, region=region),
    description=(
        "Production-grade JSON transformation pipeline: "
        "S3 → SQS → Lambda → S3 with DLQ management (CDK/Python)"
    ),
)

app.synth()
