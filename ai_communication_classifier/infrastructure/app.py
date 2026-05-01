#!/usr/bin/env python3
"""CDK application entry point."""
import aws_cdk as cdk
from stack import CommunicationClassifierStack

app = cdk.App()

CommunicationClassifierStack(
    app,
    "CommunicationClassifierStack",
    env=cdk.Environment(
        account=app.node.try_get_context("account"),
        region=app.node.try_get_context("region") or "us-east-1",
    ),
)

app.synth()
