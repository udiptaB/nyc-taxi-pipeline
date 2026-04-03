import boto3
import json
from botocore.exceptions import ClientError

BUCKET_NAME = "nyc-taxi-pipeline-udip"
ACCOUNT_ID = boto3.client("sts").get_caller_identity()["Account"]
REGION = "ap-south-1"

iam = boto3.client("iam")

# Trust policy — allows Glue service to assume these roles
GLUE_TRUST_POLICY = json.dumps({
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {"Service": "glue.amazonaws.com"},
            "Action": "sts:AssumeRole"
        }
    ]
})


def create_role(role_name, description):
    try:
        resp = iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=GLUE_TRUST_POLICY,
            Description=description
        )
        # All Glue jobs need this AWS-managed policy for basic Glue operations
        iam.attach_role_policy(
            RoleName=role_name,
            PolicyArn="arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
        )
        print(f"Role created: {role_name}")
        return resp["Role"]["Arn"]
    except ClientError as e:
        if e.response["Error"]["Code"] == "EntityAlreadyExists":
            print(f"Role already exists: {role_name}")
            return f"arn:aws:iam::{ACCOUNT_ID}:role/{role_name}"
        raise


def attach_inline_policy(role_name, policy_name, policy_doc):
    iam.put_role_policy(
        RoleName=role_name,
        PolicyName=policy_name,
        PolicyDocument=json.dumps(policy_doc)
    )
    print(f"  Policy attached: {policy_name} → {role_name}")


# ─── Bronze Job Role ───────────────────────────────────────────────
# Reads from landing/, writes to bronze/, reads glue-scripts/
def setup_bronze_role():
    role_name = "nyc-taxi-glue-bronze-role"
    create_role(role_name, "Glue role for bronze ingest job")

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "ReadLanding",
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:ListBucket"],
                "Resource": [
                    f"arn:aws:s3:::{BUCKET_NAME}",
                    f"arn:aws:s3:::{BUCKET_NAME}/landing/*",
                    f"arn:aws:s3:::{BUCKET_NAME}/glue-scripts/*"
                ]
            },
            {
                "Sid": "WriteBronze",
                "Effect": "Allow",
                "Action": ["s3:PutObject", "s3:DeleteObject"],
                "Resource": f"arn:aws:s3:::{BUCKET_NAME}/bronze/*"
            },
            {
                "Sid": "GlueTempAccess",
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                "Resource": f"arn:aws:s3:::{BUCKET_NAME}/glue-temp/*"
            }
        ]
    }
    attach_inline_policy(role_name, "bronze-s3-policy", policy)


# ─── Silver Job Role ────────────────────────────────────────────────
# Reads bronze/, writes silver/ and quarantine/
# Also needs Glue Data Catalog access for schema registration
def setup_silver_role():
    role_name = "nyc-taxi-glue-silver-role"
    create_role(role_name, "Glue role for silver transform job")

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "ReadBronze",
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:ListBucket"],
                "Resource": [
                    f"arn:aws:s3:::{BUCKET_NAME}",
                    f"arn:aws:s3:::{BUCKET_NAME}/bronze/*",
                    f"arn:aws:s3:::{BUCKET_NAME}/glue-scripts/*"
                ]
            },
            {
                "Sid": "WriteSilverAndQuarantine",
                "Effect": "Allow",
                "Action": ["s3:PutObject", "s3:DeleteObject"],
                "Resource": [
                    f"arn:aws:s3:::{BUCKET_NAME}/silver/*",
                    f"arn:aws:s3:::{BUCKET_NAME}/quarantine/*"
                ]
            },
            {
                "Sid": "GlueTempAccess",
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                "Resource": f"arn:aws:s3:::{BUCKET_NAME}/glue-temp/*"
            },
            {
                "Sid": "DynamoDBWatermark",
                "Effect": "Allow",
                "Action": [
                    "dynamodb:GetItem",
                    "dynamodb:PutItem",
                    "dynamodb:UpdateItem"
                ],
                "Resource": f"arn:aws:dynamodb:{REGION}:{ACCOUNT_ID}:table/nyc-taxi-watermark"
            }
        ]
    }
    attach_inline_policy(role_name, "silver-s3-dynamo-policy", policy)


# ─── Gold Job Role ──────────────────────────────────────────────────
# Reads silver/, writes gold/
def setup_gold_role():
    role_name = "nyc-taxi-glue-gold-role"
    create_role(role_name, "Glue role for gold aggregation job")

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "ReadSilver",
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:ListBucket"],
                "Resource": [
                    f"arn:aws:s3:::{BUCKET_NAME}",
                    f"arn:aws:s3:::{BUCKET_NAME}/silver/*",
                    f"arn:aws:s3:::{BUCKET_NAME}/glue-scripts/*"
                ]
            },
            {
                "Sid": "WriteGold",
                "Effect": "Allow",
                "Action": ["s3:PutObject", "s3:DeleteObject"],
                "Resource": f"arn:aws:s3:::{BUCKET_NAME}/gold/*"
            },
            {
                "Sid": "GlueTempAccess",
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                "Resource": f"arn:aws:s3:::{BUCKET_NAME}/glue-temp/*"
            },
            {
                "Sid": "DynamoDBWatermark",
                "Effect": "Allow",
                "Action": ["dynamodb:GetItem", "dynamodb:PutItem"],
                "Resource": f"arn:aws:dynamodb:{REGION}:{ACCOUNT_ID}:table/nyc-taxi-watermark"
            }
        ]
    }
    attach_inline_policy(role_name, "gold-s3-dynamo-policy", policy)

def setup_stepfunctions_role():
    """
    Step Functions needs permission to:
    - Start Glue jobs
    - Publish to SNS on failure
    - Write CloudWatch logs
    """
    role_name = "nyc-taxi-stepfunctions-role"

    sf_trust_policy = json.dumps({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect":    "Allow",
            "Principal": {"Service": "states.amazonaws.com"},
            "Action":    "sts:AssumeRole"
        }]
    })

    try:
        iam.create_role(
            RoleName                 = role_name,
            AssumeRolePolicyDocument = sf_trust_policy,
            Description              = "Role for NYC Taxi Step Functions state machine"
        )
        print(f"Role created: {role_name}")
    except ClientError as e:
        if e.response["Error"]["Code"] == "EntityAlreadyExists":
            print(f"Role exists: {role_name}")
        else:
            raise

    account_id = boto3.client("sts").get_caller_identity()["Account"]
    sns_arn    = f"arn:aws:sns:{REGION}:{account_id}:nyc-taxi-pipeline-alerts"

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid":    "StartGlueJobs",
                "Effect": "Allow",
                "Action": [
                    "glue:StartJobRun",
                    "glue:GetJobRun",
                    "glue:GetJobRuns",
                    "glue:BatchStopJobRun"
                ],
                "Resource": f"arn:aws:glue:{REGION}:{account_id}:job/nyc-taxi-*"
            },
            {
                "Sid":      "PublishAlerts",
                "Effect":   "Allow",
                "Action":   "sns:Publish",
                "Resource": sns_arn
            },
            {
                "Sid":    "CloudWatchLogs",
                "Effect": "Allow",
                "Action": [
                    "logs:CreateLogGroup",
                    "logs:CreateLogDelivery",
                    "logs:PutLogEvents",
                    "logs:GetLogDelivery",
                    "logs:UpdateLogDelivery",
                    "logs:DescribeLogGroups"
                ],
                "Resource": "*"
            }
        ]
    }

    attach_inline_policy(role_name, "stepfunctions-execution-policy", policy)


if __name__ == "__main__":
    setup_bronze_role()
    setup_silver_role()
    setup_gold_role()
    setup_stepfunctions_role()
    print("\nIAM setup complete.")