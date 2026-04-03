import boto3

REGION   = "ap-south-1"
EMAIL    = "udi.bordoloi@gmail.com"

sns = boto3.client("sns", region_name=REGION)


def create_alert_topic():
    resp = sns.create_topic(Name="nyc-taxi-pipeline-alerts")
    arn  = resp["TopicArn"]
    print(f"SNS topic created: {arn}")

    # Subscribe your email — you'll get a confirmation email
    sns.subscribe(
        TopicArn = arn,
        Protocol = "email",
        Endpoint = EMAIL
    )
    print(f"Subscription sent to {EMAIL} — confirm the email before testing")
    return arn


if __name__ == "__main__":
    create_alert_topic()