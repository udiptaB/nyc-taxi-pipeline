import urllib.request
import tempfile
import boto3
import os

BUCKET_NAME = "nyc-taxi-pipeline-udip"
REGION = "ap-south-1"

# TLC publishes Parquet directly now — cleaner than CSV
FILES = [
    {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet",
        "s3_key": "landing/yellow/yr=2024/mon=01/yellow_tripdata_2024-01.parquet",
        "local": os.path.join(tempfile.gettempdir(), "yellow_2024_01.parquet")
    },
    {
        "url": "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-02.parquet",
        "s3_key": "landing/yellow/yr=2024/mon=02/yellow_tripdata_2024-02.parquet",
        "local": os.path.join(tempfile.gettempdir(), "yellow_2024_02.parquet")
    }
]

s3 = boto3.client("s3", region_name=REGION)


def download_and_upload(file_info):
    print(f"Downloading: {file_info['url']}")
    urllib.request.urlretrieve(file_info["url"], file_info["local"])
    size_mb = os.path.getsize(file_info["local"]) / (1024 * 1024)
    print(f"  Downloaded: {size_mb:.1f} MB")

    print(f"  Uploading to s3://{BUCKET_NAME}/{file_info['s3_key']}")
    s3.upload_file(file_info["local"], BUCKET_NAME, file_info["s3_key"])
    print(f"  Upload complete")

    os.remove(file_info["local"])


if __name__ == "__main__":
    for f in FILES:
        download_and_upload(f)
    print("\nLanding zone ready. Files in S3:")
    for f in FILES:
        print(f"  s3://{BUCKET_NAME}/{f['s3_key']}")