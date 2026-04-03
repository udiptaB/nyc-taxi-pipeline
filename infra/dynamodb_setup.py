import boto3
from botocore.exceptions import ClientError

REGION = "ap-south-1"
TABLE_NAME = "nyc-taxi-watermark"

ddb = boto3.client("dynamodb", region_name=REGION)


def create_watermark_table():
    try:
        ddb.create_table(
            TableName=TABLE_NAME,
            KeySchema=[
                {"AttributeName": "pipeline", "KeyType": "HASH"}
            ],
            AttributeDefinitions=[
                {"AttributeName": "pipeline", "AttributeType": "S"}
            ],
            BillingMode="PAY_PER_REQUEST"   # no capacity planning needed
        )
        print(f"Table created: {TABLE_NAME}")

        # Wait until table is active before seeding
        waiter = ddb.get_waiter("table_exists")
        waiter.wait(TableName=TABLE_NAME)
        print("Table is active")

    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceInUseException":
            print(f"Table already exists: {TABLE_NAME}")
        else:
            raise


def seed_initial_watermark():
    """
    Set the starting point for the pipeline.
    The Bronze job will process all months AFTER this value.
    Set to 2023-12 so the first run picks up 2024-01.
    """
    ddb_resource = boto3.resource("dynamodb", region_name=REGION)
    table = ddb_resource.Table(TABLE_NAME)

    table.put_item(Item={
        "pipeline": "yellow-taxi-bronze",
        "last_processed_month": "2023-12",
        "status": "initialized"
    })
    table.put_item(Item={
        "pipeline": "yellow-taxi-silver",
        "last_processed_month": "2023-12",
        "status": "initialized"
    })
    table.put_item(Item={
        "pipeline": "yellow-taxi-gold",
        "last_processed_month": "2023-12",
        "status": "initialized"
    })
    print("Watermarks seeded with starting month: 2023-12")


if __name__ == "__main__":
    create_watermark_table()
    seed_initial_watermark()