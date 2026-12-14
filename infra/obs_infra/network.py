"""VPC and security groups shared by MWAA and Redshift Serverless."""

from __future__ import annotations

from aws_cdk import aws_ec2 as ec2
from constructs import Construct

REDSHIFT_PORT = 5439


class Network(Construct):
    """A VPC with one NAT gateway, private subnets in 3 AZs and an S3 gateway endpoint.

    MWAA uses the first two private subnets (it requires exactly two). Redshift Serverless
    uses all three (it requires three subnets in three AZs).
    """

    def __init__(self, scope: Construct, construct_id: str, *, cidr: str, availability_zones: tuple[str, ...]) -> None:
        super().__init__(scope, construct_id)

        self.vpc = ec2.Vpc(
            self,
            "Vpc",
            ip_addresses=ec2.IpAddresses.cidr(cidr),
            availability_zones=list(availability_zones),
            nat_gateways=1,
            subnet_configuration=[
                ec2.SubnetConfiguration(name="public", subnet_type=ec2.SubnetType.PUBLIC, cidr_mask=24),
                ec2.SubnetConfiguration(
                    name="private", subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS, cidr_mask=20
                ),
            ],
            gateway_endpoints={
                "S3": ec2.GatewayVpcEndpointOptions(service=ec2.GatewayVpcEndpointAwsService.S3),
            },
        )

        self.mwaa_subnets: list[ec2.ISubnet] = self.vpc.private_subnets[:2]
        self.redshift_subnets: list[ec2.ISubnet] = self.vpc.private_subnets[:3]

        self.mwaa_security_group = ec2.SecurityGroup(
            self,
            "MwaaSecurityGroup",
            vpc=self.vpc,
            description="MWAA environment (self-referencing rule required by MWAA)",
            allow_all_outbound=True,
        )
        self.mwaa_security_group.add_ingress_rule(
            self.mwaa_security_group, ec2.Port.all_traffic(), "MWAA components talk to each other"
        )

        self.redshift_security_group = ec2.SecurityGroup(
            self,
            "RedshiftSecurityGroup",
            vpc=self.vpc,
            description="Redshift Serverless workgroup",
            allow_all_outbound=True,
        )
        self.redshift_security_group.add_ingress_rule(
            self.mwaa_security_group, ec2.Port.tcp(REDSHIFT_PORT), "dbt on MWAA workers"
        )
