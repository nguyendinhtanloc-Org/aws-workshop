"""Tests for Member 5's MonitoringStack (CloudWatch Dashboard, 6 Alarms, SNS, Budget)."""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_monitoring_stack_defines_dashboard_six_alarms_and_budget() -> None:
    """Verify MonitoringStack source declares every required operational safeguard."""
    source = (ROOT / "cdk" / "stacks" / "monitoring_stack.py").read_text(encoding="utf-8")

    assert 'dashboard_name="GHN-Pipeline-Ops"' in source
    for alarm_name in (
        "ProcessingDLQNotEmpty",
        "IngestDLQNotEmpty",
        "WebhookDLQNotEmpty",
        "ProcessorErrors",
        "WebhookApi5xx",
        "WebhookQueueOldestMessage",
        "CurationStateMachineFailed",
        "MaintenanceStateMachineFailed",
    ):
        assert f'"{alarm_name}"' in source, f"Missing required alarm {alarm_name}"

    assert '"SNS:Publish"' in source
    assert "cloudwatch.amazonaws.com" in source
    assert "amount=65" in source
    assert 'unit="USD"' in source
    assert "threshold=80" in source

    base_source = (ROOT / "cdk" / "stacks" / "base_stack.py").read_text(encoding="utf-8")
    assert "{self.stack_name}-raw-{Aws.ACCOUNT_ID}" in base_source
    assert "{self.stack_name}-curated-{Aws.ACCOUNT_ID}" in base_source

    ingestion_source = (ROOT / "cdk" / "stacks" / "ingestion_stack.py").read_text(encoding="utf-8")
    assert '"WebhookSecretArn"' in ingestion_source
    assert '"WebhookDLQUrl"' in ingestion_source


def test_monitoring_stack_synthesizes_cloudformation_resources() -> None:
    """Synthesize MonitoringStack via CDK assertions when Node.js is available."""
    if shutil.which("node") is None:
        pytest.skip("Node.js is required for AWS CDK jsii synthesis")

    ingestor_dir = ROOT / "build" / "lambda-ingestor"
    processor_dir = ROOT / "build" / "lambda-processor"
    created_dirs: list[Path] = []
    for pkg_dir in (ingestor_dir, processor_dir):
        if not pkg_dir.is_dir():
            pkg_dir.mkdir(parents=True, exist_ok=True)
            (pkg_dir / "handler.py").write_text("def lambda_handler(e, c): return {}\n", encoding="utf-8")
            created_dirs.append(pkg_dir)

    try:
        from aws_cdk import App, Environment
        from aws_cdk.assertions import Template

        if str(ROOT / "cdk") not in sys.path:
            sys.path.insert(0, str(ROOT / "cdk"))

        from stacks.analytics_stack import AnalyticsStack
        from stacks.base_stack import BaseStack
        from stacks.ingestion_stack import IngestionStack
        from stacks.monitoring_stack import MonitoringStack
        from stacks.processing_stack import ProcessingStack

        app = App(context={"alert_email": "ops@example.com"})
        env = Environment(account="111111111111", region="ap-southeast-1")
        base = BaseStack(app, "test-base", with_vpc=False, env=env)
        ingestion = IngestionStack(app, "test-ingestion", base=base, env=env)
        processing = ProcessingStack(
            app, "test-processing", base=base, webhook_queue=ingestion.webhook_queue, env=env
        )
        analytics = AnalyticsStack(app, "test-analytics", base=base, env=env)
        monitoring = MonitoringStack(
            app,
            "test-monitoring",
            base=base,
            ingestion=ingestion,
            processing=processing,
            analytics=analytics,
            env=env,
        )

        template = Template.from_stack(monitoring)
        template.resource_count_is("AWS::CloudWatch::Dashboard", 1)
        template.has_resource_properties(
            "AWS::CloudWatch::Dashboard",
            {"DashboardName": "GHN-Pipeline-Ops"},
        )
        template.resource_count_is("AWS::CloudWatch::Alarm", 12)
        template.resource_count_is("AWS::SNS::Topic", 1)
        template.resource_count_is("AWS::SNS::Subscription", 1)
        template.resource_count_is("AWS::Budgets::Budget", 1)
        template.has_resource_properties(
            "AWS::Budgets::Budget",
            {
                "Budget": {
                    "BudgetLimit": {"Amount": 65, "Unit": "USD"},
                    "BudgetType": "COST",
                    "TimeUnit": "MONTHLY",
                }
            },
        )
    finally:
        for pkg_dir in created_dirs:
            shutil.rmtree(pkg_dir, ignore_errors=True)
