"""End-to-end health checks against a live deployed AWS stack.

Disabled by default. Set DEPLOYED=true (and optional stack resource overrides)
to verify the deployed v5.0 serverless architecture in AWS.
"""
from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import pytest

pytestmark = pytest.mark.e2e


@pytest.mark.skipif(
    not os.environ.get("DEPLOYED"),
    reason="set DEPLOYED=true to run e2e tests against a live stack",
)
def test_pipeline_health() -> None:
    """Verify live DynamoDB tables, Athena v3 workgroup, and Lambda error metrics."""
    import boto3

    orders_table = os.environ.get("ORDERS_TABLE_NAME", "")
    workgroup_name = os.environ.get("ATHENA_WORKGROUP", "ghn-analytics")
    processor_fn = os.environ.get("PROCESSOR_FUNCTION_NAME", "")

    athena = boto3.client("athena")
    wg = athena.get_work_group(WorkGroup=workgroup_name)["WorkGroup"]
    assert wg["State"] == "ENABLED", f"Athena workgroup {workgroup_name} is not ENABLED"

    if orders_table:
        ddb = boto3.client("dynamodb")
        table_status = ddb.describe_table(TableName=orders_table)["Table"]["TableStatus"]
        assert table_status == "ACTIVE", f"DynamoDB table {orders_table} is {table_status}"

    if processor_fn:
        cloudwatch = boto3.client("cloudwatch")
        end_time = datetime.now(UTC)
        start_time = end_time - timedelta(hours=1)
        response = cloudwatch.get_metric_statistics(
            Namespace="AWS/Lambda",
            MetricName="Errors",
            Dimensions=[{"Name": "FunctionName", "Value": processor_fn}],
            StartTime=start_time,
            EndTime=end_time,
            Period=300,
            Statistics=["Sum"],
        )
        total_errors = sum(float(dp.get("Sum", 0.0)) for dp in response.get("Datapoints", []))
        assert total_errors == 0.0, f"Processor Lambda reported {total_errors} error(s) in last hour"
