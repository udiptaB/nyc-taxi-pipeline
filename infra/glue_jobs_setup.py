import boto3

BUCKET = "nyc-taxi-pipeline-udip"
REGION = "ap-south-1"

glue = boto3.client("glue", region_name=REGION)


def create_bronze_job():
    """
    Python Shell job — no Spark cluster.
    0.0625 DPU = minimum, cheapest option.
    """
    try:
        glue.create_job(
            Name        = "nyc-taxi-bronze-ingest",
            Description = "Copies raw NYC taxi Parquet from landing to bronze, registers Glue partitions",
            Role        = "nyc-taxi-glue-bronze-role",
            Command     = {
                "Name":           "pythonshell",
                "ScriptLocation": f"s3://{BUCKET}/glue-scripts/bronze_ingest.py",
                "PythonVersion":  "3"
            },
            DefaultArguments = {
                "--job-language":              "python",
                "--enable-job-insights":       "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--TempDir": f"s3://{BUCKET}/glue-temp/"
            },
            MaxCapacity = 0.0625,   # Python Shell minimum DPU
            Timeout     = 60,       # minutes — kills hung job automatically
            Tags        = {
                "project": "nyc-taxi-pipeline",
                "layer":   "bronze"
            }
        )
        print("Glue job created: nyc-taxi-bronze-ingest")

    except glue.exceptions.IdempotentParameterMismatchException:
        print("Job already exists: nyc-taxi-bronze-ingest")
    except Exception as e:
        print(f"Error: {e}")
        raise

def create_silver_job():
    """
    Spark job — needs more DPU than bronze.
    G.1X = 4 vCPU, 16GB RAM per worker. 2 workers = enough for 700MB Parquet.
    WorkerType G.1X with 2 workers costs ~$0.44/hour.
    """
    try:
        glue.create_job(
            Name        = "nyc-taxi-silver-transform",
            Description = "Validates, deduplicates, and converts bronze to silver Parquet",
            Role        = "nyc-taxi-glue-silver-role",
            Command     = {
                "Name":           "glueetl",
                "ScriptLocation": f"s3://{BUCKET}/glue-scripts/silver_transform.py",
                "PythonVersion":  "3"
            },
            DefaultArguments = {
                "--job-language":                    "python",
                "--enable-job-insights":             "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-glue-datacatalog":         "true",
                "--TempDir": f"s3://{BUCKET}/glue-temp/"
            },
            GlueVersion  = "4.0",
            WorkerType   = "G.1X",
            NumberOfWorkers = 2,
            Timeout      = 60,
            Tags         = {
                "project": "nyc-taxi-pipeline",
                "layer":   "silver"
            }
        )
        print("Glue job created: nyc-taxi-silver-transform")

    except Exception as e:
        print(f"Error creating silver job: {e}")
        raise

def create_gold_job():
    try:
        glue.create_job(
            Name        = "nyc-taxi-gold-aggregate",
            Description = "Builds business-level Gold aggregations from Silver",
            Role        = "nyc-taxi-glue-gold-role",
            Command     = {
                "Name":           "glueetl",
                "ScriptLocation": f"s3://{BUCKET}/glue-scripts/gold_aggregate.py",
                "PythonVersion":  "3"
            },
            DefaultArguments = {
                "--job-language":                     "python",
                "--enable-job-insights":              "true",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-glue-datacatalog":          "true",
                "--TempDir": f"s3://{BUCKET}/glue-temp/"
            },
            GlueVersion     = "5.1",
            WorkerType      = "G.1X",
            NumberOfWorkers = 2,
            Timeout         = 60,
            Tags            = {
                "project": "nyc-taxi-pipeline",
                "layer":   "gold"
            }
        )
        print("Glue job created: nyc-taxi-gold-aggregate")
    except Exception as e:
        print(f"Error: {e}")
        raise


if __name__ == "__main__":
#    create_bronze_job()
#    create_silver_job()
    create_gold_job()