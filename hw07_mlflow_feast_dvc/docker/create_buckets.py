"""Initialize the two local S3 buckets after MinIO is ready."""

import os
from time import sleep
from urllib.error import URLError
from urllib.request import urlopen

import boto3
from botocore.exceptions import ClientError


def create_buckets():
    endpoint = os.environ["MLFLOW_S3_ENDPOINT_URL"]
    for attempt in range(30):
        try:
            with urlopen(endpoint + "/minio/health/ready", timeout=2):
                break
        except URLError:
            if attempt == 29:
                raise
            sleep(2)

    s3 = boto3.client("s3", endpoint_url=endpoint)
    for name in ("mlflow-artifacts", "dvc-storage"):
        try:
            s3.create_bucket(Bucket=name)
        except ClientError as error:
            if error.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                raise


if __name__ == "__main__":
    create_buckets()
