"""Assertions on the synthesized CloudFormation template (no AWS calls)."""

from __future__ import annotations

import json
from pathlib import Path

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from obs_infra.config import PocConfig
from obs_infra.stack import ObservabilityPocStack

INFRA_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = INFRA_DIR.parent


def _context(**overrides) -> dict:
    """cdk.json context plus a region (which normally comes from deploy.env) and overrides."""
    context = json.loads((INFRA_DIR / "cdk.json").read_text())["context"]
    context["obs:region"] = "us-east-1"
    context.update({f"obs:{key}": value for key, value in overrides.items()})
    return {key: value for key, value in context.items() if value is not None}


def _template(**overrides) -> Template:
    app = cdk.App(context=_context(**overrides))
    config = PocConfig.from_context(app.node)
    stack = ObservabilityPocStack(
        app,
        "TestStack",
        config=config,
        repo_root=REPO_ROOT,
        env=cdk.Environment(account="111122223333", region=config.region),
    )
    return Template.from_stack(stack)


@pytest.fixture(scope="module")
def template() -> Template:
    return _template()


def _execution_role_statements(template: Template) -> list[dict]:
    """Policy statements attached to the MWAA execution role."""
    roles = template.find_resources(
        "AWS::IAM::Role",
        {"Properties": {"AssumeRolePolicyDocument": {"Statement": Match.array_with([Match.object_like({"Principal": {"Service": "airflow.amazonaws.com"}})])}}},
    )
    assert len(roles) == 1, f"expected one MWAA execution role, found {list(roles)}"
    (role_id,) = roles
    statements: list[dict] = []
    for policy in template.find_resources("AWS::IAM::Policy").values():
        if {"Ref": role_id} in policy["Properties"]["Roles"]:
            statements.extend(policy["Properties"]["PolicyDocument"]["Statement"])
    return statements


def _actions(statement: dict) -> list[str]:
    actions = statement.get("Action", [])
    return [actions] if isinstance(actions, str) else actions


def test_mwaa_environment(template: Template) -> None:
    template.has_resource_properties(
        "AWS::MWAA::Environment",
        {
            "Name": "obs-poc",
            "AirflowVersion": "3.3.1",
            "EnvironmentClass": "mw1.small",
            "DagS3Path": "dags",
            "StartupScriptS3Path": "mwaa/startup.sh",
            "StartupScriptS3ObjectVersion": Match.any_value(),
            "PluginsS3Path": "mwaa/plugins.zip",
            "PluginsS3ObjectVersion": Match.any_value(),
            "RequirementsS3Path": "mwaa/requirements.txt",
            "RequirementsS3ObjectVersion": Match.any_value(),
            "WebserverAccessMode": "PUBLIC_ONLY",
            "NetworkConfiguration": {"SubnetIds": Match.any_value(), "SecurityGroupIds": Match.any_value()},
            "LoggingConfiguration": Match.object_like(
                {"TaskLogs": {"Enabled": True, "LogLevel": "INFO"}}
            ),
            "AirflowConfigurationOptions": Match.object_like(
                {
                    "obs.aws_region": "us-east-1",
                    "obs.mwaa_environment_name": "obs-poc",
                    "obs.redshift_workgroup": "obs-poc",
                    "obs.redshift_database": "analytics",
                    "obs.bedrock_model_id": "us.anthropic.claude-sonnet-5-5",
                    "obs.redshift_host": Match.any_value(),
                    "obs.orders_rows_per_day": "10000000",
                    "obs.orders_backfill_days": "7",
                }
            ),
        },
    )
    env = next(iter(template.find_resources("AWS::MWAA::Environment").values()))
    assert len(env["Properties"]["NetworkConfiguration"]["SubnetIds"]) == 2


def test_execution_role_has_a_fixed_name_for_the_redshift_user(template: Template) -> None:
    template.has_resource_properties(
        "AWS::IAM::Role",
        {
            "RoleName": "obs-poc-mwaa-execution",
            "AssumeRolePolicyDocument": {
                "Statement": Match.array_with([Match.object_like({"Principal": {"Service": "airflow.amazonaws.com"}})])
            },
        },
    )


def test_redshift_workgroup_is_private_with_three_subnets(template: Template) -> None:
    template.has_resource_properties(
        "AWS::RedshiftServerless::Workgroup",
        {
            "WorkgroupName": "obs-poc",
            "NamespaceName": "obs-poc",
            "BaseCapacity": 8,
            "MaxCapacity": 16,
            "PubliclyAccessible": False,
        },
    )
    workgroup = next(iter(template.find_resources("AWS::RedshiftServerless::Workgroup").values()))
    assert len(workgroup["Properties"]["SubnetIds"]) == 3
    template.has_resource_properties(
        "AWS::RedshiftServerless::Namespace",
        {"NamespaceName": "obs-poc", "DbName": "analytics", "ManageAdminPassword": True},
    )


def test_redshift_only_reachable_from_mwaa(template: Template) -> None:
    template.has_resource_properties(
        "AWS::EC2::SecurityGroupIngress",
        {"IpProtocol": "tcp", "FromPort": 5439, "ToPort": 5439, "SourceSecurityGroupId": Match.any_value()},
    )
    for ingress in template.find_resources("AWS::EC2::SecurityGroupIngress").values():
        assert "CidrIp" not in ingress["Properties"], "no CIDR-based ingress expected"


def test_buckets_are_private_and_mwaa_bucket_is_versioned(template: Template) -> None:
    buckets = template.find_resources("AWS::S3::Bucket")
    assert len(buckets) == 4
    for bucket in buckets.values():
        assert bucket["Properties"]["PublicAccessBlockConfiguration"] == {
            "BlockPublicAcls": True,
            "BlockPublicPolicy": True,
            "IgnorePublicAcls": True,
            "RestrictPublicBuckets": True,
        }
    versioned = [b for b in buckets.values() if b["Properties"].get("VersioningConfiguration", {}).get("Status") == "Enabled"]
    assert len(versioned) == 1


def test_buckets_retained_by_default_and_destroyable_on_request(template: Template) -> None:
    for bucket in template.find_resources("AWS::S3::Bucket").values():
        assert bucket["DeletionPolicy"] == "Retain"
    destroy = _template(removalPolicy="destroy")
    for bucket in destroy.find_resources("AWS::S3::Bucket").values():
        assert bucket["DeletionPolicy"] == "Delete"


def test_bedrock_permission_is_scoped_to_the_configured_model(template: Template) -> None:
    statements = [s for s in _execution_role_statements(template) if "bedrock:InvokeModel" in _actions(s)]
    assert len(statements) == 1
    resources = json.dumps(statements[0]["Resource"])
    assert "foundation-model/anthropic.claude-sonnet-5-5" in resources
    assert "inference-profile/us.anthropic.claude-sonnet-5-5" in resources
    assert '"*"' not in resources


def test_redshift_permissions_are_scoped_to_the_workgroup(template: Template) -> None:
    statements = _execution_role_statements(template)
    execute = [s for s in statements if "redshift-data:ExecuteStatement" in _actions(s)]
    assert len(execute) == 1 and execute[0]["Resource"] != "*"
    credentials = [s for s in statements if "redshift-serverless:GetCredentials" in _actions(s)]
    assert len(credentials) == 1 and credentials[0]["Resource"] != "*"
    owner_only = [s for s in statements if "redshift-data:GetStatementResult" in _actions(s)]
    assert owner_only[0]["Condition"]["StringEquals"]["redshift-data:statement-owner-iam-userid"] == "${aws:userid}"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"availabilityZones": ["us-east-1a", "us-east-1b"]}, "at least 3 AZs"),
        ({"mwaaEnvironmentClass": "mw1.tiny"}, "mwaaEnvironmentClass"),
        ({"redshiftBaseCapacity": 2}, "redshiftBaseCapacity must be 4"),
        ({"redshiftBaseCapacity": 12}, "redshiftBaseCapacity must be 4"),
        ({"redshiftBaseCapacity": 16, "redshiftMaxCapacity": 8}, "redshiftMaxCapacity must be between"),
        ({"ordersRowsPerDay": 0}, "ordersRowsPerDay"),
        ({"ordersBackfillDays": 365}, "ordersBackfillDays"),
        ({"removalPolicy": "keep"}, "removalPolicy"),
    ],
)
def test_invalid_config_is_rejected(overrides: dict, message: str) -> None:
    app = cdk.App(context=_context(**overrides))
    with pytest.raises(ValueError, match=message):
        PocConfig.from_context(app.node)


def test_capacity_and_volume_are_configurable() -> None:
    template = _template(redshiftBaseCapacity=4, redshiftMaxCapacity=8, ordersRowsPerDay=50000, ordersBackfillDays=2)
    template.has_resource_properties("AWS::RedshiftServerless::Workgroup", {"BaseCapacity": 4, "MaxCapacity": 8})
    template.has_resource_properties(
        "AWS::MWAA::Environment",
        {
            "AirflowConfigurationOptions": Match.object_like(
                {"obs.orders_rows_per_day": "50000", "obs.orders_backfill_days": "2"}
            )
        },
    )


def test_region_comes_from_the_environment_and_azs_from_the_region() -> None:
    app = cdk.App(context=_context(region=None))
    config = PocConfig.from_context(app.node, environ={"AWS_REGION": "us-east-2", "CDK_DEFAULT_REGION": "eu-west-1"})
    assert config.region == "us-east-2"
    assert config.availability_zones == ("us-east-2a", "us-east-2b", "us-east-2c")

    config = PocConfig.from_context(app.node, environ={"CDK_DEFAULT_REGION": "us-west-2"})
    assert config.region == "us-west-2"


def test_context_region_and_azs_override_the_environment() -> None:
    app = cdk.App(context=_context(region="us-east-2", availabilityZones="us-east-2b,us-east-2c,us-east-2a"))
    config = PocConfig.from_context(app.node, environ={"AWS_REGION": "us-west-2"})
    assert config.region == "us-east-2"
    assert config.availability_zones == ("us-east-2b", "us-east-2c", "us-east-2a")


def test_missing_region_is_reported() -> None:
    app = cdk.App(context=_context(region=None))
    with pytest.raises(ValueError, match="No AWS region set"):
        PocConfig.from_context(app.node, environ={})


def test_stack_deploys_to_the_configured_region() -> None:
    template = _template(region="us-east-2")
    template.has_resource_properties(
        "AWS::MWAA::Environment", {"AirflowConfigurationOptions": Match.object_like({"obs.aws_region": "us-east-2"})}
    )
    subnets = template.find_resources("AWS::EC2::Subnet")
    assert {s["Properties"]["AvailabilityZone"] for s in subnets.values()} == {"us-east-2a", "us-east-2b", "us-east-2c"}


def test_foundation_model_id_is_derived_from_inference_profile() -> None:
    app = cdk.App(context=_context(bedrockModelId="global.anthropic.claude-sonnet-5-5"))
    assert PocConfig.from_context(app.node).bedrock_foundation_model_id == "anthropic.claude-sonnet-5-5"
    app = cdk.App(context=_context(bedrockModelId="anthropic.claude-sonnet-5-5"))
    config = PocConfig.from_context(app.node)
    assert config.bedrock_foundation_model_id == "anthropic.claude-sonnet-5-5"
    assert not config.uses_inference_profile


def test_quicksight_reaches_only_redshift_through_its_vpc_connection(template: Template) -> None:
    (connection,) = template.find_resources("AWS::QuickSight::VPCConnection").values()
    props = connection["Properties"]
    assert props["VPCConnectionId"] == "obs-poc-redshift" and len(props["SubnetIds"]) == 2
    groups = template.find_resources("AWS::EC2::SecurityGroup", {"Properties": {"GroupDescription": "QuickSight VPC connection: Redshift only"}})
    ((group_id, _),) = groups.items()
    egress = template.find_resources("AWS::EC2::SecurityGroupEgress")
    assert [e["Properties"]["FromPort"] for e in egress.values() if e["Properties"]["GroupId"] == {"Fn::GetAtt": [group_id, "GroupId"]}] == [5439]
    ingress = [i["Properties"] for i in template.find_resources("AWS::EC2::SecurityGroupIngress").values()
               if i["Properties"].get("SourceSecurityGroupId") == {"Fn::GetAtt": [group_id, "GroupId"]}]
    assert [(i["FromPort"], i["ToPort"]) for i in ingress] == [(5439, 5439)]
    role = template.find_resources("AWS::IAM::Role", {"Properties": {"AssumeRolePolicyDocument": {"Statement": Match.array_with([
        Match.object_like({"Principal": {"Service": "quicksight.amazonaws.com"}})])}}})
    assert len(role) == 1


def test_quicksight_reader_password_is_generated_not_in_the_template(template: Template) -> None:
    (secret,) = template.find_resources("AWS::SecretsManager::Secret").values()
    generated = secret["Properties"]["GenerateSecretString"]
    assert json.loads(generated["SecretStringTemplate"]) == {"username": "quicksight_reader"}
    assert generated["GenerateStringKey"] == "password" and "@" in generated["ExcludeCharacters"]
    assert secret["DeletionPolicy"] == "Retain"
    outputs = template.find_outputs("*")
    assert {"QuickSightVpcConnectionArn", "QuickSightReaderSecretArn"} <= set(outputs)


def test_quicksight_can_be_turned_off() -> None:
    template = _template(quicksightEnabled=False)
    assert not template.find_resources("AWS::QuickSight::VPCConnection")
    assert not template.find_resources("AWS::SecretsManager::Secret")
