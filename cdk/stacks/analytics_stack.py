"""Analytics stack: Glue Data Catalog, Athena v3 workgroup, and Step Functions orchestration.

Silver/Gold curation runs as Athena Engine v3 Iceberg SQL (sql/02, 03, 07)
orchestrated by Step Functions + EventBridge, with daily 02:00 ICT maintenance
(sql/04 OPTIMIZE/VACUUM) isolated in its own non-overlapping window to avoid
Iceberg OCC commit conflicts.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from aws_cdk import CfnOutput, Duration, Fn, Stack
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

_SQL_DIR = Path(__file__).resolve().parents[2] / "sql"


def _load_athena_sql(filename: str) -> str:
    """Read a SQL file, strip local Trino prefix, and inject rolling partition pruning."""
    raw = (_SQL_DIR / filename).read_text(encoding="utf-8")
    lines = [line for line in raw.splitlines() if not line.strip().startswith("--")]
    sql = "\n".join(lines).strip().rstrip(";")
    sql = sql.replace("iceberg.ghn_analytics.", "ghn_analytics.").replace(
        "iceberg.bronze_staging.", "bronze_staging."
    )
    window = "current_date - INTERVAL '14' DAY"
    if "WHERE 1 = 1" in sql:
        sql = sql.replace("WHERE 1 = 1", f"WHERE o.created_date >= {window}", 1)
    elif "FROM bronze_staging.normalized_orders n" in sql:
        sql = sql.replace(
            "FROM bronze_staging.normalized_orders n",
            f"FROM bronze_staging.normalized_orders n WHERE n.created_date >= {window}",
            1,
        )
    elif "FROM bronze_staging.normalized_orders" in sql:
        sql = sql.replace(
            "FROM bronze_staging.normalized_orders",
            f"FROM bronze_staging.normalized_orders WHERE created_date >= {window}",
            1,
        )
    elif "FROM ghn_analytics.orders\n        GROUP BY created_date" in sql:
        sql = sql.replace(
            "FROM ghn_analytics.orders\n        GROUP BY created_date",
            f"FROM ghn_analytics.orders\n        WHERE created_date >= {window}\n        GROUP BY created_date",
            1,
        )
    return sql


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
                "CURATED_BUCKET_NAME": base.curated_bucket.bucket_name,
                "ATHENA_WORKGROUP": "ghn-analytics",
            },
        )
        self._grant_athena_permissions(self.bronze_projector, base)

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
        self._grant_athena_permissions(self.curation_state_machine, base)

        # Hourly curation at :15, skipping 19:00 UTC (02:00 ICT) to avoid maintenance OCC conflicts.
        self.curation_schedule = events.Rule(
            self,
            "LakehouseCurationSchedule",
            schedule=events.Schedule.cron(minute="15", hour="0-18,20-23"),
            description="Hourly Silver/Gold Iceberg MERGE outside the 02:00 ICT maintenance window",
        )
        self.curation_schedule.add_target(
            targets.SfnStateMachine(self.curation_state_machine)
        )

        # --- Step Functions: Daily Iceberg maintenance (02:00 ICT) -----------
        prune_staging = self._athena_step(
            "PruneBronzeStaging",
            "DELETE FROM bronze_staging.normalized_orders "
            "WHERE ingest_time < current_timestamp - INTERVAL '7' DAY",
        )
        prune_quarantine = self._athena_step(
            "PruneQuarantineRecords",
            "DELETE FROM bronze_staging.quarantine_records "
            "WHERE ingest_time < current_timestamp - INTERVAL '30' DAY",
        )
        maintenance_steps: list[tasks.AthenaStartQueryExecution] = [
            prune_staging,
            prune_quarantine,
        ]
        for step_prefix, table_name in (
            ("Staging", "bronze_staging.normalized_orders"),
            ("Quarantine", "bronze_staging.quarantine_records"),
            ("Orders", "ghn_analytics.orders"),
            ("OrderEvents", "ghn_analytics.order_events"),
            ("DeliveryKpis", "ghn_analytics.delivery_kpis"),
            ("ShopDailyKpis", "ghn_analytics.shop_daily_kpis"),
            ("RouteKpis", "ghn_analytics.route_kpis"),
        ):
            maintenance_steps.append(
                self._athena_step(
                    f"Optimize{step_prefix}",
                    f"OPTIMIZE {table_name} REWRITE DATA USING BIN_PACK",
                )
            )
            maintenance_steps.append(
                self._athena_step(f"Vacuum{step_prefix}", f"VACUUM {table_name}")
            )

        chain = sfn.Chain.start(maintenance_steps[0])
        for nxt in maintenance_steps[1:]:
            chain = chain.next(nxt)

        self.maintenance_state_machine = sfn.StateMachine(
            self,
            "LakehouseMaintenanceStateMachine",
            definition_body=sfn.DefinitionBody.from_chainable(chain),
            timeout=Duration.minutes(30),
        )
        self._grant_athena_permissions(self.maintenance_state_machine, base)

        self.maintenance_schedule = events.Rule(
            self,
            "LakehouseMaintenanceSchedule",
            schedule=events.Schedule.cron(minute="0", hour="19"),
            description="Daily Iceberg OPTIMIZE and VACUUM at 02:00 Asia/Ho_Chi_Minh (19:00 UTC)",
        )
        self.maintenance_schedule.add_target(
            targets.SfnStateMachine(self.maintenance_state_machine)
        )

        CfnOutput(self, "GlueDatabaseName", value="ghn_analytics")
        CfnOutput(self, "AthenaWorkgroup", value="ghn-analytics")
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

    def _athena_step(self, step_id: str, query_string: str) -> tasks.AthenaStartQueryExecution:
        """Create a synchronous Athena v3 query step with transient-error retry."""
        step = tasks.AthenaStartQueryExecution(
            self,
            step_id,
            query_string=query_string,
            work_group="ghn-analytics",
            query_execution_context=tasks.QueryExecutionContext(
                database_name="ghn_analytics"
            ),
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
        )
        step.add_retry(
            errors=[
                "Athena.TooManyRequestsException",
                "Athena.InternalServerException",
                "States.TaskFailed",
            ],
            interval=Duration.seconds(10),
            max_attempts=2,
            backoff_rate=2.0,
        )
        return step

    def _grant_athena_permissions(
        self, grantee: iam.IGrantable, base: BaseStack
    ) -> None:
        """Grant S3, Glue Data Catalog, and Athena workgroup permissions."""
        base.curated_bucket.grant_read_write(grantee)
        base.athena_results_bucket.grant_read_write(grantee)
        base.raw_bucket.grant_read(grantee)
        iam.Grant.add_to_principal(
            grantee=grantee,
            actions=[
                "glue:CreateDatabase",
                "glue:GetDatabase",
                "glue:GetDatabases",
                "glue:CreateTable",
                "glue:GetTable",
                "glue:GetTables",
                "glue:UpdateTable",
                "glue:GetPartition",
                "glue:GetPartitions",
                "glue:BatchCreatePartition",
            ],
            resource_arns=[
                f"arn:aws:glue:{self.region}:{self.account}:catalog",
                f"arn:aws:glue:{self.region}:{self.account}:database/ghn_analytics",
                f"arn:aws:glue:{self.region}:{self.account}:database/bronze_staging",
                f"arn:aws:glue:{self.region}:{self.account}:table/ghn_analytics/*",
                f"arn:aws:glue:{self.region}:{self.account}:table/bronze_staging/*",
            ],
        )
        iam.Grant.add_to_principal(
            grantee=grantee,
            actions=[
                "athena:StartQueryExecution",
                "athena:StopQueryExecution",
                "athena:GetQueryExecution",
                "athena:GetQueryResults",
            ],
            resource_arns=[
                f"arn:aws:athena:{self.region}:{self.account}:workgroup/ghn-analytics"
            ],
        )
