"""CDK and SQL loader tests for AnalyticsStack."""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_load_athena_sql_strips_local_catalog_and_comments() -> None:
    sql_dir = ROOT / "sql"
    for filename in (
        "02_merge_order_events.sql",
        "03_merge_orders.sql",
        "07_refresh_gold_kpis.sql",
        "09_refresh_shop_daily_kpis.sql",
        "10_refresh_route_kpis.sql",
    ):
        raw = (sql_dir / filename).read_text(encoding="utf-8")
        lines = [line for line in raw.splitlines() if not line.strip().startswith("--")]
        athena_sql = (
            "\n".join(lines)
            .strip()
            .rstrip(";")
            .replace("iceberg.ghn_analytics.", "ghn_analytics.")
            .replace("iceberg.bronze_staging.", "bronze_staging.")
        )
        assert "iceberg." not in athena_sql
        assert not athena_sql.endswith(";")
        assert "MERGE INTO ghn_analytics." in athena_sql


def test_analytics_stack_synthesizes_athena_and_step_functions() -> None:
    if shutil.which("node") is None:
        pytest.skip("Node.js is required for AWS CDK jsii synthesis")

    from aws_cdk import App, Environment
    from aws_cdk.assertions import Match, Template

    if str(ROOT / "cdk") not in sys.path:
        sys.path.insert(0, str(ROOT / "cdk"))

    from stacks.analytics_stack import AnalyticsStack
    from stacks.base_stack import BaseStack

    processor_dir = ROOT / "build" / "lambda-processor"
    created_placeholder = False
    if not processor_dir.is_dir():
        processor_dir.mkdir(parents=True, exist_ok=True)
        (processor_dir / "bronze_projector.py").write_text("", encoding="utf-8")
        created_placeholder = True

    try:
        app = App()
        env = Environment(account="111111111111", region="ap-southeast-1")
        base = BaseStack(app, "test-base", with_vpc=False, env=env)
        analytics = AnalyticsStack(app, "test-analytics", base=base, env=env)

        template = Template.from_stack(analytics)
        base_template = Template.from_stack(base)
        base_template.resource_count_is("AWS::S3::Bucket", 3)
        base_template.has_resource_properties(
            "AWS::S3::Bucket",
            {"LifecycleConfiguration": {"Rules": Match.array_with([
                Match.object_like({"Id": "raw-expiry", "Prefix": "raw/", "ExpirationInDays": 365}),
            ])}},
        )

        template.resource_count_is("AWS::Glue::Database", 2)
        template.has_resource_properties(
            "AWS::Athena::WorkGroup",
            {
                "Name": "ghn-analytics",
                "WorkGroupConfiguration": {
                    "EngineVersion": {"SelectedEngineVersion": "Athena engine version 3"}
                },
            },
        )
        template.has_resource_properties(
            "AWS::Lambda::Function",
            {"Handler": "bronze_projector.lambda_handler"},
        )
        template.resource_count_is("AWS::StepFunctions::StateMachine", 2)
        # The Athena L2 used to grant object access to every bucket and Glue deletes.
        for policy in template.find_resources("AWS::IAM::Policy").values():
            for statement in policy["Properties"]["PolicyDocument"]["Statement"]:
                if statement["Effect"] != "Allow":
                    continue
                actions = statement["Action"]
                if isinstance(actions, str):
                    actions = [actions]
                assert not {"glue:DeleteDatabase", "glue:DeleteTable", "s3:CreateBucket"}.intersection(actions)
                if any(action.startswith("s3:") for action in actions):
                    assert statement["Resource"] != "*"
        template.resource_count_is("AWS::Events::Rule", 2)
        template.has_resource_properties(
            "AWS::Events::Rule",
            {"ScheduleExpression": "cron(0 19 * * ? *)", "State": "DISABLED"},
        )
        template.has_resource_properties(
            "AWS::Events::Rule",
            {"ScheduleExpression": "cron(15 0-18,20-23 * * ? *)"},
        )
        # QuickSight least-privilege BI role: Gold tables only, zero raw/orders PII access.
        template.has_resource_properties(
            "AWS::IAM::Role",
            {
                "AssumeRolePolicyDocument": {
                    "Statement": Match.array_with([
                        Match.object_like({
                            "Action": "sts:AssumeRole",
                            "Effect": "Allow",
                            "Principal": {"Service": "quicksight.amazonaws.com"},
                        })
                    ])
                }
            },
        )
        qs_policies = [
            pol for logical_id, pol in template.find_resources("AWS::IAM::Policy").items()
            if "QuickSightBiRole" in logical_id
        ]
        assert len(qs_policies) == 1
        qs_policy_str = str(qs_policies[0])
        for gold_table in ("delivery_kpis", "shop_daily_kpis", "route_kpis"):
            assert f"iceberg/ghn_analytics/{gold_table}/*" in qs_policy_str
            assert f"/{gold_table}" in qs_policy_str
        assert "AnalyticsDatabase" in qs_policy_str
        assert "kms:Decrypt" in qs_policy_str
        assert "athena:GetQueryResults" in qs_policy_str
        assert "iceberg/ghn_analytics/orders/" not in qs_policy_str
        assert "/orders" not in qs_policy_str
        assert "raw/*" not in qs_policy_str
        assert "QuickSightBiRoleArn" in template.to_json()["Outputs"]
    finally:
        if created_placeholder:
            shutil.rmtree(processor_dir, ignore_errors=True)
