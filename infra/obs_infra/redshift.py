"""Redshift Serverless namespace and workgroup."""

from __future__ import annotations

from aws_cdk import RemovalPolicy
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_redshiftserverless as redshiftserverless
from aws_cdk import aws_s3 as s3
from constructs import Construct

ADMIN_USERNAME = "obsadmin"


class Warehouse(Construct):
    """Holds silver/gold data and the observability schemas (obs, dq).

    The admin password is generated and stored by Redshift in Secrets Manager
    (manage_admin_password). Pipelines connect with IAM instead: the MWAA execution
    role becomes database user "IAMR:<role name>".
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        namespace_name: str,
        workgroup_name: str,
        database_name: str,
        base_capacity: int,
        max_capacity: int,
        subnets: list[ec2.ISubnet],
        security_group: ec2.ISecurityGroup,
        bronze_bucket: s3.IBucket,
        removal_policy: RemovalPolicy,
    ) -> None:
        super().__init__(scope, construct_id)

        # Role Redshift assumes for COPY from the bronze bucket (used from Phase 3).
        self.copy_role = iam.Role(
            self,
            "CopyRole",
            assumed_by=iam.CompositePrincipal(
                iam.ServicePrincipal("redshift.amazonaws.com"),
                iam.ServicePrincipal("redshift-serverless.amazonaws.com"),
            ),
            description="Lets Redshift Serverless read bronze data for COPY",
        )
        bronze_bucket.grant_read(self.copy_role)

        self.namespace = redshiftserverless.CfnNamespace(
            self,
            "Namespace",
            namespace_name=namespace_name,
            db_name=database_name,
            admin_username=ADMIN_USERNAME,
            manage_admin_password=True,
            iam_roles=[self.copy_role.role_arn],
            default_iam_role_arn=self.copy_role.role_arn,
            log_exports=["userlog", "connectionlog"],
        )
        self.namespace.apply_removal_policy(removal_policy)

        self.workgroup = redshiftserverless.CfnWorkgroup(
            self,
            "Workgroup",
            workgroup_name=workgroup_name,
            namespace_name=namespace_name,
            base_capacity=base_capacity,
            max_capacity=max_capacity,
            subnet_ids=[subnet.subnet_id for subnet in subnets],
            security_group_ids=[security_group.security_group_id],
            publicly_accessible=False,
            enhanced_vpc_routing=False,
            config_parameters=[
                redshiftserverless.CfnWorkgroup.ConfigParameterProperty(
                    parameter_key="require_ssl", parameter_value="true"
                ),
            ],
        )
        self.workgroup.node.add_dependency(self.namespace)
        self.workgroup.apply_removal_policy(removal_policy)

        self.workgroup_name = workgroup_name
        self.database_name = database_name
        self.workgroup_arn = self.workgroup.attr_workgroup_workgroup_arn
        self.endpoint_address = self.workgroup.attr_workgroup_endpoint_address
