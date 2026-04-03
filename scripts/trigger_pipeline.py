import boto3
import json
import time

REGION = "ap-south-1"

sf  = boto3.client("stepfunctions", region_name=REGION)
sts = boto3.client("sts",           region_name=REGION)

account_id  = sts.get_caller_identity()["Account"]
sm_arn      = f"arn:aws:states:{REGION}:{account_id}:stateMachine:nyc-taxi-pipeline"
sns_arn     = f"arn:aws:sns:{REGION}:{account_id}:nyc-taxi-pipeline-alerts"


def trigger_and_monitor():
    print("Starting pipeline execution...")

    resp = sf.start_execution(
        stateMachineArn = sm_arn,
        name            = f"manual-run-{int(time.time())}",
        input           = json.dumps({"sns_topic_arn": sns_arn})
    )
    exec_arn = resp["executionArn"]
    print(f"Execution started: {exec_arn}")
    print("Monitoring (polling every 30s)...\n")

    while True:
        status = sf.describe_execution(executionArn=exec_arn)
        state  = status["status"]
        print(f"  [{time.strftime('%H:%M:%S')}] Status: {state}")

        if state == "RUNNING":
            # Show which Glue job is currently active
            history = sf.get_execution_history(
                executionArn    = exec_arn,
                reverseOrder    = True,
                maxResults      = 5
            )
            for event in history["events"]:
                etype = event["type"]
                if "StateEntered" in etype:
                    print(f"    Current state: {event['stateEnteredEventDetails']['name']}")
                    break

            time.sleep(30)

        elif state == "SUCCEEDED":
            print("\nPipeline completed successfully.")
            break

        elif state in ("FAILED", "TIMED_OUT", "ABORTED"):
            print(f"\nPipeline {state}.")
            if "cause" in status:
                print(f"Cause: {status['cause']}")
            break


if __name__ == "__main__":
    trigger_and_monitor()