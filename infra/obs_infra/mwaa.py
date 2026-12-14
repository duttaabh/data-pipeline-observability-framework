"""MWAA environment, its execution role, and the files it loads from S3."""

from __future__ import annotations

from pathlib import Path

from aws_cdk import ArnFormat, Stack
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_mwaa as mwaa
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_s3_deployment as s3deploy
from aws_cdk import custom_resources as cr
from constructs import Construct

from .config import PocConfig
from .python_packages import build_mwaa_python_artifacts, file_digest
from .redshift import Warehouse

DAGS_PREFIX = "dags"
MWAA_FILES_PREFIX = "mwaa"
STARTUP_SCRIPT_KEY = f"{MWAA_FILES_PREFIX}/startup.sh"
PLUGINS_KEY = f"{MWAA_FILES_PREFIX}/plugins.zip"
REQUIREMENTS_KEY = f"{MWAA_FILES_PREFIX}/requirements.txt"

# Local build output that must never be uploaded with the DAGs.
DAG_UPLOAD_EXCLUDES = ["**/__pycache__/**", "**/*.pyc", "**/target/**", "**/logs/**", "**/dbt_packages/**"]


class Orchestrator(Construct):
    """MWAA environment running the pipeline DAGs.

    Settings DAGs need (Redshift workgroup, Bedrock model, bucket names) are passed as
    custom Airflow configuration options in the "obs" section. MWAA exposes them to every
    task as environment variables named AIRFLOW__OBS__<KEY>.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        config: PocConfig,
        repo_root: Path,
        subnets: list[ec2.ISubnet],
        security_group: ec2.ISecurityGroup,
        mwaa_bucket: s3.IBucket,
        source_bucket: s3.IBucket,
        bronze_bucket: s3.IBucket,
        artifacts_bucket: s3.IBucket,
        warehouse: Warehouse,
    ) -> None:
        super().__init__(scope, construct_id)
        stack = Stack.of(self)
        env_name = config.mwaa_environment_name

        self.execution_role = self._execution_role(
            stack, env_name, mwaa_bucket, source_bucket, bronze_bucket, artifacts_bucket, warehouse, config
        )

        dags_deployment = s3deploy.BucketDeployment(
            self,
            "DeployDags",
            sources=[s3deploy.Source.asset(str(repo_root / "dags"), exclude=DAG_UPLOAD_EXCLUDES)],
            destination_bucket=mwaa_bucket,
            destination_key_prefix=f"{DAGS_PREFIX}/",
            prune=True,
        )
        # obs_sdk is built into a wheel, shipped in plugins.zip and installed from requirements.txt.
        python_artifacts = build_mwaa_python_artifacts(
            repo_root / "sdk",
            repo_root / "infra" / "build" / "mwaa",
            airflow_version=config.airflow_version,
            python_version=config.mwaa_python_version,
        )
        mwaa_files_deployment = s3deploy.BucketDeployment(
            self,
            "DeployMwaaFiles",
            sources=[
                s3deploy.Source.asset(str(repo_root / "mwaa")),
                s3deploy.Source.asset(str(python_artifacts.directory)),
            ],
            destination_bucket=mwaa_bucket,
            destination_key_prefix=f"{MWAA_FILES_PREFIX}/",
            prune=True,
        )
        startup_script_version, plugins_version, requirements_version = (
            self._s3_object_version(
                construct_id,
                bucket=mwaa_bucket,
                key=key,
                content_digest=file_digest(local_file),
                after=mwaa_files_deployment,
            )
            for construct_id, key, local_file in (
                ("StartupScriptVersion", STARTUP_SCRIPT_KEY, repo_root / STARTUP_SCRIPT_KEY),
                ("PluginsVersion", PLUGINS_KEY, python_artifacts.plugins_zip),
                ("RequirementsVersion", REQUIREMENTS_KEY, python_artifacts.requirements_txt),
            )
        )

        self.environment = mwaa.CfnEnvironment(
            self,
            "Environment",
            name=env_name,
            airflow_version=config.airflow_version,
            environment_class=config.mwaa_environment_class,
            execution_role_arn=self.execution_role.role_arn,
            source_bucket_arn=mwaa_bucket.bucket_arn,
            dag_s3_path=DAGS_PREFIX,
            startup_script_s3_path=STARTUP_SCRIPT_KEY,
            startup_script_s3_object_version=startup_script_version,
            plugins_s3_path=PLUGINS_KEY,
            plugins_s3_object_version=plugins_version,
            requirements_s3_path=REQUIREMENTS_KEY,
            requirements_s3_object_version=requirements_version,
            network_configuration=mwaa.CfnEnvironment.NetworkConfigurationProperty(
                subnet_ids=[subnet.subnet_id for subnet in subnets],
                security_group_ids=[security_group.security_group_id],
            ),
            webserver_access_mode=config.mwaa_webserver_access_mode,
            min_workers=config.mwaa_min_workers,
            max_workers=config.mwaa_max_workers,
            logging_configuration=mwaa.CfnEnvironment.LoggingConfigurationProperty(
                dag_processing_logs=_log_config("WARNING"),
                scheduler_logs=_log_config("WARNING"),
                task_logs=_log_config("INFO"),
                webserver_logs=_log_config("WARNING"),
                worker_logs=_log_config("WARNING"),
            ),
            airflow_configuration_options={
                "obs.aws_region": stack.region,
                "obs.mwaa_environment_name": env_name,
                "obs.redshift_workgroup": warehouse.workgroup_name,
                "obs.redshift_database": warehouse.database_name,
                "obs.redshift_host": warehouse.endpoint_address,
                "obs.bedrock_model_id": config.bedrock_model_id,
                "obs.source_bucket": source_bucket.bucket_name,
                "obs.bronze_bucket": bronze_bucket.bucket_name,
                "obs.artifacts_bucket": artifacts_bucket.bucket_name,
                "obs.orders_rows_per_day": str(config.orders_rows_per_day),
                "obs.orders_backfill_days": str(config.orders_backfill_days),
            },
        )
        # The role's policies must exist before MWAA validates the role, and the DAGs
        # should be in S3 before the scheduler starts.
        self.environment.node.add_dependency(self.execution_role)
        self.environment.node.add_dependency(dags_deployment)

    def _execution_role(
        self,
        stack: Stack,
        env_name: str,
        mwaa_bucket: s3.IBucket,
        source_bucket: s3.IBucket,
        bronze_bucket: s3.IBucket,
        artifacts_bucket: s3.IBucket,
        warehouse: Warehouse,
        config: PocConfig,
    ) -> iam.Role:
        role = iam.Role(
            self,
            "ExecutionRole",
            # A fixed lowercase name gives a predictable Redshift database user,
            # "IAMR:<role name>", for the setup script's grants.
            role_name=f"{env_name}-mwaa-execution",
            assumed_by=iam.CompositePrincipal(
                iam.ServicePrincipal("airflow.amazonaws.com"),
                iam.ServicePrincipal("airflow-env.amazonaws.com"),
            ),
            description=f"Execution role for MWAA environment {env_name}",
        )

        # Baseline MWAA permissions (AWS-owned key variant of the documented policy).
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["airflow:PublishMetrics"],
                resources=[stack.format_arn(service="airflow", resource="environment", resource_name=env_name)],
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                effect=iam.Effect.DENY,
                actions=["s3:ListAllMyBuckets"],
                resources=[mwaa_bucket.bucket_arn, mwaa_bucket.arn_for_objects("*")],
            )
        )
        mwaa_bucket.grant_read(role)
        role.add_to_policy(iam.PolicyStatement(actions=["s3:GetAccountPublicAccessBlock"], resources=["*"]))
        role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "logs:CreateLogStream",
                    "logs:CreateLogGroup",
                    "logs:PutLogEvents",
                    "logs:GetLogEvents",
                    "logs:GetLogRecord",
                    "logs:GetLogGroupFields",
                    "logs:GetQueryResults",
                    "logs:DescribeLogStreams",
                ],
                resources=[
                    stack.format_arn(
                        service="logs",
                        resource="log-group",
                        resource_name=f"airflow-{env_name}-*",
                        arn_format=ArnFormat.COLON_RESOURCE_NAME,
                    )
                ],
            )
        )
        role.add_to_policy(iam.PolicyStatement(actions=["logs:DescribeLogGroups"], resources=["*"]))
        role.add_to_policy(iam.PolicyStatement(actions=["cloudwatch:PutMetricData"], resources=["*"]))
        role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "sqs:ChangeMessageVisibility",
                    "sqs:DeleteMessage",
                    "sqs:GetQueueAttributes",
                    "sqs:GetQueueUrl",
                    "sqs:ReceiveMessage",
                    "sqs:SendMessage",
                ],
                resources=[f"arn:{stack.partition}:sqs:{stack.region}:*:airflow-celery-*"],
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["kms:Decrypt", "kms:DescribeKey", "kms:GenerateDataKey*", "kms:Encrypt"],
                not_resources=[f"arn:{stack.partition}:kms:*:{stack.account}:key/*"],
                conditions={"StringLike": {"kms:ViaService": [f"sqs.{stack.region}.amazonaws.com"]}},
            )
        )

        # Pipeline data. Write access to the source bucket is only for the simulated source
        # system (orders_source_generator); a real pipeline would only read its sources.
        source_bucket.grant_read_write(role)
        bronze_bucket.grant_read_write(role)
        artifacts_bucket.grant_read_write(role)

        # Redshift: Data API (SDK, SQL tasks) and IAM credentials (dbt).
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["redshift-data:ExecuteStatement", "redshift-data:BatchExecuteStatement"],
                resources=[warehouse.workgroup_arn],
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "redshift-data:DescribeStatement",
                    "redshift-data:GetStatementResult",
                    "redshift-data:GetStatementResultV2",
                    "redshift-data:CancelStatement",
                    "redshift-data:ListStatements",
                ],
                resources=["*"],
                conditions={"StringEquals": {"redshift-data:statement-owner-iam-userid": "${aws:userid}"}},
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["redshift-serverless:GetCredentials", "redshift-serverless:GetWorkgroup"],
                resources=[warehouse.workgroup_arn],
            )
        )

        # Bedrock on-demand inference for the AI validator.
        bedrock_resources = [
            f"arn:{stack.partition}:bedrock:*::foundation-model/{config.bedrock_foundation_model_id}"
        ]
        if config.uses_inference_profile:
            bedrock_resources.append(
                stack.format_arn(
                    service="bedrock", resource="inference-profile", resource_name=config.bedrock_model_id
                )
            )
        role.add_to_policy(iam.PolicyStatement(actions=["bedrock:InvokeModel"], resources=bedrock_resources))

        return role

    def _s3_object_version(
        self,
        construct_id: str,
        *,
        bucket: s3.IBucket,
        key: str,
        content_digest: str,
        after: Construct,
    ) -> str:
        """Return the S3 version ID of an uploaded file.

        MWAA only picks up a new startup script, plugins.zip or requirements.txt when the
        environment is given the file's new S3 version ID. The lookup reruns whenever the file's
        content changes, so `cdk deploy` passes the new version to MWAA.
        """
        digest = content_digest[:16]
        lookup = cr.AwsCustomResource(
            self,
            construct_id,
            on_update=cr.AwsSdkCall(
                service="S3",
                action="headObject",
                parameters={"Bucket": bucket.bucket_name, "Key": key},
                physical_resource_id=cr.PhysicalResourceId.of(f"{key}@{digest}"),
            ),
            policy=cr.AwsCustomResourcePolicy.from_statements(
                [
                    iam.PolicyStatement(
                        actions=["s3:GetObject", "s3:GetObjectVersion"],
                        resources=[bucket.arn_for_objects(key)],
                    )
                ]
            ),
            install_latest_aws_sdk=False,
        )
        lookup.node.add_dependency(after)
        return lookup.get_response_field("VersionId")


def _log_config(level: str) -> mwaa.CfnEnvironment.ModuleLoggingConfigurationProperty:
    return mwaa.CfnEnvironment.ModuleLoggingConfigurationProperty(enabled=True, log_level=level)
