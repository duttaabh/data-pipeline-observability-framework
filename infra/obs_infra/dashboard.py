"""What QuickSight needs to query the dashboard views in the private Redshift workgroup.

- A QuickSight VPC connection in two private subnets, with its own security group that may
  only reach Redshift on 5439 (and Redshift's security group allows it in).
- An IAM role QuickSight assumes to create the connection's network interfaces.
- A Secrets Manager secret with the credentials of a read-only database user. Its password is
  generated here; `scripts/warehouse.py setup` creates the user (role obs_reader, SELECT on the
  obs.dash_* views only) and `scripts/dashboard.py` passes the credentials to QuickSight.

The data source, datasets and dashboard are created by scripts/dashboard.py, so the password
never appears in a CloudFormation template.
"""

from __future__ import annotations

import json
from collections.abc import Sequence

from aws_cdk import RemovalPolicy, Stack
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_quicksight as quicksight
from aws_cdk import aws_secretsmanager as secretsmanager
from constructs import Construct

from .network import REDSHIFT_PORT

READER_USERNAME = "quicksight_reader"


class DashboardAccess(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        name_prefix: str,
        vpc: ec2.IVpc,
        subnets: Sequence[ec2.ISubnet],
        redshift_security_group: ec2.SecurityGroup,
        removal_policy: RemovalPolicy,
    ) -> None:
        super().__init__(scope, construct_id)
        stack = Stack.of(self)

        self.security_group = ec2.SecurityGroup(
            self,
            "QuickSightSecurityGroup",
            vpc=vpc,
            description="QuickSight VPC connection: Redshift only",
            allow_all_outbound=False,
        )
        self.security_group.add_egress_rule(redshift_security_group, ec2.Port.tcp(REDSHIFT_PORT), "QuickSight to Redshift")
        redshift_security_group.add_ingress_rule(self.security_group, ec2.Port.tcp(REDSHIFT_PORT), "QuickSight dashboards")

        self.vpc_connection_role = iam.Role(
            self,
            "VpcConnectionRole",
            assumed_by=iam.ServicePrincipal("quicksight.amazonaws.com"),
            description="Lets QuickSight manage the network interfaces of its VPC connection to Redshift",
        )
        policy = iam.Policy(
            self,
            "VpcConnectionPolicy",
            statements=[
                iam.PolicyStatement(
                    actions=[
                        "ec2:CreateNetworkInterface",
                        "ec2:ModifyNetworkInterfaceAttribute",
                        "ec2:DeleteNetworkInterface",
                        "ec2:DescribeSubnets",
                        "ec2:DescribeSecurityGroups",
                    ],
                    resources=["*"],  # ENI actions don't support resource-level scoping at creation
                )
            ],
        )
        policy.attach_to_role(self.vpc_connection_role)

        self.vpc_connection_id = f"{name_prefix}-redshift"
        self.vpc_connection = quicksight.CfnVPCConnection(
            self,
            "VpcConnection",
            aws_account_id=stack.account,
            vpc_connection_id=self.vpc_connection_id,
            name=f"{name_prefix} Redshift",
            role_arn=self.vpc_connection_role.role_arn,
            security_group_ids=[self.security_group.security_group_id],
            subnet_ids=[subnet.subnet_id for subnet in subnets],
        )
        self.vpc_connection.node.add_dependency(policy)

        self.reader_secret = secretsmanager.Secret(
            self,
            "ReaderSecret",
            secret_name=f"{name_prefix}/quicksight-reader",
            description="Read-only Redshift user for the QuickSight dashboards (obs.dash_* views)",
            generate_secret_string=secretsmanager.SecretStringGenerator(
                secret_string_template=json.dumps({"username": READER_USERNAME}),
                generate_string_key="password",
                password_length=32,
                # Redshift passwords can't contain ' " \\ / @ or spaces.
                exclude_characters="'\"\\/@ `",
                require_each_included_type=True,
            ),
        )
        self.reader_secret.apply_removal_policy(removal_policy)
