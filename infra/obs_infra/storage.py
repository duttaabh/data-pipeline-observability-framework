"""S3 buckets for MWAA files, pipeline data and run artifacts."""

from __future__ import annotations

from aws_cdk import RemovalPolicy
from aws_cdk import aws_s3 as s3
from constructs import Construct


class Storage(Construct):
    """Private, encrypted, TLS-only buckets.

    - mwaa_bucket: DAGs, dbt project, startup script (MWAA requires versioning).
    - source_bucket: simulated source system files.
    - bronze_bucket: raw landed data, partitioned by run date.
    - artifacts_bucket: dbt logs and artifacts, AI validator transcripts.
    """

    def __init__(self, scope: Construct, construct_id: str, *, removal_policy: RemovalPolicy) -> None:
        super().__init__(scope, construct_id)
        self._removal_policy = removal_policy

        self.mwaa_bucket = self._bucket("MwaaBucket", versioned=True)
        self.source_bucket = self._bucket("SourceBucket")
        self.bronze_bucket = self._bucket("BronzeBucket")
        self.artifacts_bucket = self._bucket("ArtifactsBucket")

    def _bucket(self, construct_id: str, *, versioned: bool = False) -> s3.Bucket:
        return s3.Bucket(
            self,
            construct_id,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            encryption=s3.BucketEncryption.S3_MANAGED,
            enforce_ssl=True,
            object_ownership=s3.ObjectOwnership.BUCKET_OWNER_ENFORCED,
            versioned=versioned,
            removal_policy=self._removal_policy,
            auto_delete_objects=self._removal_policy == RemovalPolicy.DESTROY,
        )
