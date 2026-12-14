"""Single stack for the PoC, so one `cdk deploy` / `cdk destroy` covers everything."""

from __future__ import annotations

from pathlib import Path

from aws_cdk import CfnOutput, RemovalPolicy, Stack, Tags
from constructs import Construct

from .config import PocConfig
from .dashboard import DashboardAccess
from .mwaa import Orchestrator
from .network import Network
from .redshift import Warehouse
from .storage import Storage


class ObservabilityPocStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, *, config: PocConfig, repo_root: Path, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)
        Tags.of(self).add("project", "data-pipeline-observability-poc")

        removal_policy = RemovalPolicy.DESTROY if config.removal_policy == "destroy" else RemovalPolicy.RETAIN

        network = Network(self, "Network", cidr=config.vpc_cidr, availability_zones=config.availability_zones)
        storage = Storage(self, "Storage", removal_policy=removal_policy)
        warehouse = Warehouse(
            self,
            "Warehouse",
            namespace_name=config.redshift_namespace,
            workgroup_name=config.redshift_workgroup,
            database_name=config.redshift_database,
            base_capacity=config.redshift_base_capacity,
            max_capacity=config.redshift_max_capacity,
            subnets=network.redshift_subnets,
            security_group=network.redshift_security_group,
            bronze_bucket=storage.bronze_bucket,
            removal_policy=removal_policy,
        )
        orchestrator = Orchestrator(
            self,
            "Orchestrator",
            config=config,
            repo_root=repo_root,
            subnets=network.mwaa_subnets,
            security_group=network.mwaa_security_group,
            mwaa_bucket=storage.mwaa_bucket,
            source_bucket=storage.source_bucket,
            bronze_bucket=storage.bronze_bucket,
            artifacts_bucket=storage.artifacts_bucket,
            warehouse=warehouse,
        )

        outputs = {
            "MwaaEnvironmentName": config.mwaa_environment_name,
            "MwaaWebserverUrl": orchestrator.environment.attr_webserver_url,
            "MwaaExecutionRoleName": orchestrator.execution_role.role_name,
            "MwaaTaskLogGroupArn": orchestrator.environment.attr_logging_configuration_task_logs_cloud_watch_log_group_arn,
            "MwaaBucketName": storage.mwaa_bucket.bucket_name,
            "SourceBucketName": storage.source_bucket.bucket_name,
            "BronzeBucketName": storage.bronze_bucket.bucket_name,
            "ArtifactsBucketName": storage.artifacts_bucket.bucket_name,
            "RedshiftWorkgroupName": config.redshift_workgroup,
            "RedshiftNamespaceName": config.redshift_namespace,
            "RedshiftDatabaseName": config.redshift_database,
            "RedshiftEndpoint": warehouse.endpoint_address,
            "RedshiftCopyRoleArn": warehouse.copy_role.role_arn,
            "BedrockModelId": config.bedrock_model_id,
        }
        if config.quicksight_enabled:
            dashboard = DashboardAccess(
                self,
                "Dashboard",
                name_prefix=config.mwaa_environment_name,
                vpc=network.vpc,
                subnets=network.mwaa_subnets,
                redshift_security_group=network.redshift_security_group,
                removal_policy=removal_policy,
            )
            outputs["QuickSightVpcConnectionArn"] = dashboard.vpc_connection.attr_arn
            outputs["QuickSightReaderSecretArn"] = dashboard.reader_secret.secret_arn
        for output_id, value in outputs.items():
            CfnOutput(self, output_id, value=value)
