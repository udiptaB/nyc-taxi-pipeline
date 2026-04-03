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

if __name__ == "__main__":
    create_silver_job()