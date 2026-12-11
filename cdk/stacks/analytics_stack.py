"""Analytics stack: Glue Data Catalog, Athena v3 workgroup, and Step Functions orchestration.

Silver/Gold curation runs as Athena Engine v3 Iceberg SQL (sql/02, 03, 07)
orchestrated by Step Functions + EventBridge, with daily 02:00 ICT maintenance
(sql/04 OPTIMIZE/VACUUM) isolated in its own non-overlapping window to avoid
Iceberg OCC commit conflicts.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

from aws_cdk import Aws, CfnOutput, Duration, Fn, Stack
from aws_cdk import aws_athena as athena
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_glue as glue
from aws_cdk import aws_iam as iam
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from cdk_constructs.lambda_function import PipelineLambdaFunction
from constructs import Construct

from stacks.base_stack import BaseStack

_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT / "src"))

from shared.lakehouse import render_sql  # noqa: E402


def _load_athena_sql(filename: str) -> str:
    return render_sql((_ROOT / "sql" / filename).read_text(encoding="utf-8"), "athena")


class AnalyticsStack(Stack):
    """Hosts the Glue catalog, Athena v3 workgroup, and Iceberg orchestration state machines."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        base: BaseStack,
        **props: Any,
    ) -> None:
        super().__init__(scope, construct_id, **props)

        schedules_enabled = str(self.node.try_get_context("lakehouse_schedules") or "false").lower() == "true"

        # --- Glue catalog databases ------------------------------------------
        self.database = glue.CfnDatabase(
            self,
            "AnalyticsDatabase",
            catalog_id=Fn.ref("AWS::AccountId"),
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="ghn_analytics",
                description="GHN logistics analytics - silver and gold Iceberg tables",
            ),
        )
        self.staging_database = glue.CfnDatabase(
            self,
            "StagingDatabase",
            catalog_id=Fn.ref("AWS::AccountId"),
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="bronze_staging",
                description="GHN logistics staging - normalized orders input for Silver merges",
            ),
        )

        # --- Athena v3 workgroup ---------------------------------------------
        self.workgroup = athena.CfnWorkGroup(
            self,
            "AnalyticsWorkgroup",
            name="ghn-analytics",
            state="ENABLED",
            recursive_delete_option=False,
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                enforce_work_group_configuration=True,
                publish_cloud_watch_metrics_enabled=True,
                bytes_scanned_cutoff_per_query=1024 * 1024 * 1024 * 10,  # 10 GB
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{base.athena_results_bucket.bucket_name}/athena-results/",
                    encryption_configuration=athena.CfnWorkGroup.EncryptionConfigurationProperty(
                        encryption_option="SSE_S3"
                    ),
                ),
                engine_version=athena.CfnWorkGroup.EngineVersionProperty(
                    selected_engine_version="Athena engine version 3"
                ),
            ),
        )

        # --- Step Functions: Silver/Gold curation workflow -------------------
        self.bronze_projector = PipelineLambdaFunction(
            self,
            "BronzeProjector",
            code_path="build/lambda-processor",
            handler="bronze_projector.lambda_handler",
            timeout=Duration.minutes(5),
            memory_size=512,
            reserved_concurrent_executions=2,
            log_retention=base.log_retention,
            environment={
                "RAW_BUCKET_NAME": base.raw_bucket.bucket_name,
                "ATHENA_WORKGROUP": self.workgroup.ref,
            },
        )
        base.raw_bucket.grant_read(self.bronze_projector, "raw/*")
        self._grant_athena_permissions(
            self.bronze_projector, base,
            write_paths=("bronze/normalized_orders",),
            write_tables=("bronze_staging/normalized_orders",),
        )

        project_staging = tasks.LambdaInvoke(
            self,
            "ProjectRawToStaging",
            lambda_function=self.bronze_projector,
            payload_response_only=True,
        )
        merge_events = self._athena_step(
            "MergeOrderEvents", _load_athena_sql("02_merge_order_events.sql")
        )
        merge_orders = self._athena_step(
            "MergeOrders", _load_athena_sql("03_merge_orders.sql")
        )
        refresh_gold = self._athena_step(
            "RefreshGoldKpis", _load_athena_sql("07_refresh_gold_kpis.sql")
        )
        refresh_shop_kpis = self._athena_step(
            "RefreshShopDailyKpis", _load_athena_sql("09_refresh_shop_daily_kpis.sql")
        )
        refresh_route_kpis = self._athena_step(
            "RefreshRouteKpis", _load_athena_sql("10_refresh_route_kpis.sql")
        )

        self.curation_state_machine = sfn.StateMachine(
            self,
            "LakehouseCurationStateMachine",
            definition_body=sfn.DefinitionBody.from_chainable(
                project_staging.next(merge_events)
                .next(merge_orders)
                .next(refresh_gold)
                .next(refresh_shop_kpis)
                .next(refresh_route_kpis)
            ),
            timeout=Duration.minutes(30),
        )
        base.raw_bucket.grant_read(self.curation_state_machine, "bronze/normalized_orders/*")
        base.raw_bucket.grant_read(self.curation_state_machine, "silver/dimensions/*")
        self._grant_athena_permissions(
            self.curation_state_machine, base,
            write_paths=("silver/order_events", "silver/orders", "gold"),
            write_tables=tuple(
                f"ghn_analytics/{name}" for name in (
                    "order_events", "orders", "delivery_kpis", "shop_daily_kpis", "route_kpis",
                )
            ),
            read_tables=(
                "bronze_staging/normalized_orders", "ghn_analytics/dim_shops",
                "ghn_analytics/dim_provinces", "ghn_analytics/dim_services",
            ),
        )

        # Hourly curation at :15, skipping 19:00 UTC (02:00 ICT) to avoid maintenance OCC conflicts.
        self.curation_schedule = events.Rule(
            self,
            "LakehouseCurationSchedule",
            enabled=schedules_enabled,
            schedule=events.Schedule.cron(minute="15", hour="0-18,20-23"),
            description="Hourly Silver/Gold Iceberg MERGE outside the 02:00 ICT maintenance window",
        )
        self.curation_schedule.add_target(
            targets.SfnStateMachine(self.curation_state_machine)
        )

        # --- Step Functions: Daily Iceberg maintenance (02:00 ICT) -----------
        optimize_orders = self._athena_step(
            "OptimizeOrders",
            "OPTIMIZE ghn_analytics.orders REWRITE DATA USING BIN_PACK",
        )
        optimize_events = self._athena_step(
            "OptimizeOrderEvents",
            "OPTIMIZE ghn_analytics.order_events REWRITE DATA USING BIN_PACK",
        )
        vacuum_orders = self._athena_step("VacuumOrders", "VACUUM ghn_analytics.orders")
        vacuum_events = self._athena_step(
            "VacuumOrderEvents", "VACUUM ghn_analytics.order_events"
        )

        self.maintenance_state_machine = sfn.StateMachine(
            self,
            "LakehouseMaintenanceStateMachine",
            definition_body=sfn.DefinitionBody.from_chainable(
                optimize_orders.next(optimize_events)
                .next(vacuum_orders)
                .next(vacuum_events)
            ),
            timeout=Duration.minutes(30),
        )
        self._grant_athena_permissions(
            self.maintenance_state_machine, base,
            write_paths=("silver/order_events", "silver/orders"),
            write_tables=("ghn_analytics/order_events", "ghn_analytics/orders"),
            vacuum=True,
        )

        self.maintenance_schedule = events.Rule(
            self,
            "LakehouseMaintenanceSchedule",
            enabled=schedules_enabled,
            schedule=events.Schedule.cron(minute="0", hour="19"),
            description="Daily Iceberg OPTIMIZE and VACUUM at 02:00 Asia/Ho_Chi_Minh (19:00 UTC)",
        )
        self.maintenance_schedule.add_target(
            targets.SfnStateMachine(self.maintenance_state_machine)
        )

        CfnOutput(self, "GlueDatabaseName", value=self.database.ref)
        CfnOutput(self, "StagingDatabaseName", value=self.staging_database.ref)
        CfnOutput(self, "AthenaWorkgroup", value=self.workgroup.ref)
        CfnOutput(
            self,
            "CurationStateMachineArn",
            value=self.curation_state_machine.state_machine_arn,
        )
        CfnOutput(
            self,
            "MaintenanceStateMachineArn",
            value=self.maintenance_state_machine.state_machine_arn,
        )

    def _athena_step(self, step_id: str, query_string: str) -> sfn.CustomState:
        # Keep the optimized integration without the L2's wildcard S3 and Glue delete grants.
        return sfn.CustomState(
            self,
            step_id,
            state_json={
                "Type": "Task",
                "Resource": f"arn:{Aws.PARTITION}:states:::athena:startQueryExecution.sync",
                "Parameters": {
                    "QueryString": query_string,
                    "WorkGroup": self.workgroup.ref,
                    "QueryExecutionContext": {"Database": self.database.ref},
                },
            },
        )

    def _grant_athena_permissions(
        self, grantee: iam.IGrantable, base: BaseStack, *,
        write_paths: tuple[str, ...], write_tables: tuple[str, ...],
        read_tables: tuple[str, ...] = (), vacuum: bool = False,
    ) -> None:
        """Grant S3, Glue Data Catalog, and Athena workgroup permissions."""
        for path in write_paths:
            base.raw_bucket.grant_read(grantee, f"{path}/*")
            base.raw_bucket.grant_put(grantee, f"{path}/*")
            if vacuum:
                base.raw_bucket.grant_delete(grantee, f"{path}/*")
        base.athena_results_bucket.grant_read(grantee, "athena-results/*")
        base.athena_results_bucket.grant_put(grantee, "athena-results/*")

        glue_arn = f"arn:{self.partition}:glue:{self.region}:{self.account}"
        if read_tables:
            read_databases = sorted({table.split("/")[0] for table in read_tables})
            iam.Grant.add_to_principal(
                grantee=grantee,
                actions=["glue:GetDatabase", "glue:GetTable"],
                resource_arns=[
                    f"{glue_arn}:catalog",
                    *(f"{glue_arn}:database/{name}" for name in read_databases),
                    *(f"{glue_arn}:table/{name}" for name in read_tables),
                ],
            )
        write_databases = sorted({table.split("/")[0] for table in write_tables})
        iam.Grant.add_to_principal(
            grantee=grantee,
            actions=["glue:GetDatabase", "glue:GetTable", "glue:UpdateTable"],
            resource_arns=[
                f"{glue_arn}:catalog",
                *(f"{glue_arn}:database/{name}" for name in write_databases),
                *(f"{glue_arn}:table/{name}" for name in write_tables),
            ],
        )
        athena_arn = f"arn:{self.partition}:athena:{self.region}:{self.account}"
        iam.Grant.add_to_principal(
            grantee=grantee,
            actions=["athena:GetDataCatalog"],
            resource_arns=[f"{athena_arn}:datacatalog/AwsDataCatalog"],
        )
        iam.Grant.add_to_principal(
            grantee=grantee,
            actions=[
                "athena:StartQueryExecution",
                "athena:StopQueryExecution",
                "athena:GetQueryExecution",
                "athena:GetWorkGroup",
            ],
            resource_arns=[
                f"{athena_arn}:workgroup/{self.workgroup.ref}"
            ],
        )
