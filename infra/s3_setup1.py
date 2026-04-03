import boto3
from botocore.exceptions import ClientError

BUCKET_NAME = "nyc-taxi-pipeline-udip"
REGION = "ap-south-1"

s3 = boto3.client("s3", region_name=REGION)


def create_bucket():
    try:
        if REGION == "us-east-1":
            s3.create_bucket(Bucket=BUCKET_NAME)
        else:
            s3.create_bucket(
                Bucket=BUCKET_NAME,
                CreateBucketConfiguration={"LocationConstraint": REGION}
            )
        print(f"Bucket created: {BUCKET_NAME}")
    except ClientError as e:
        print(f"Bucket creation failed: {e}")


def create_folder_structure():
    
    prefixes = [
        "landing/yellow/",
        "bronze/yellow/",
        "silver/yellow/",
        "gold/daily_revenue_by_zone/",
        "gold/hourly_trip_volume/",
        "gold/vendor_comparison/",
        "quarantine/yellow/",
        "glue-scripts/",          # Glue job scripts live here
        "glue-temp/",             # Glue uses this for shuffle/spill
        "athena-results/",        # Athena query results
    ]
    for prefix in prefixes:
        s3.put_object(Bucket=BUCKET_NAME, Key=prefix)
        print(f"  Created prefix: {prefix}")


def enable_versioning():
    """
    Versioning gives you an audit trail — required for production pipelines.
    Only enable on landing and bronze (raw data) — not silver/gold,
    since those are always regenerated from bronze.
    """
    s3.put_bucket_versioning(
        Bucket=BUCKET_NAME,
        VersioningConfiguration={"Status": "Enabled"}
    )
    print("Versioning enabled on bucket")


def set_lifecycle_policy():
    """
    Cost control:
    - landing/ : delete after 30 days (already moved to bronze)
    - quarantine/ : move to Glacier after 90 days
    """
    policy = {
        "Rules": [
            {
                "ID": "expire-landing",
                "Status": "Enabled",
                "Filter": {"Prefix": "landing/"},
                "Expiration": {"Days": 30}
            },
            {
                "ID": "archive-quarantine",
                "Status": "Enabled",
                "Filter": {"Prefix": "quarantine/"},
                "Transitions": [
                    {"Days": 90, "StorageClass": "GLACIER"}
                ]
            }
        ]
    }
    s3.put_bucket_lifecycle_configuration(
        Bucket=BUCKET_NAME,
        LifecycleConfiguration=policy
    )
    print("Lifecycle policy applied")


def block_public_access():
    """Never allow public access on a data lake bucket."""
    s3.put_public_access_block(
        Bucket=BUCKET_NAME,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": True
        }
    )
    print("Public access blocked")


if __name__ == "__main__":
    create_bucket()
    create_folder_structure()
    enable_versioning()
    set_lifecycle_policy()
    block_public_access()
    print(f"\nS3 setup complete. Bucket: {BUCKET_NAME}")