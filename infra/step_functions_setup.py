import boto3
import json

REGION = "ap-south-1"

sf  = boto3.client("stepfunctions", region_name=REGION)
sts = boto3.client("sts",           region_name=REGION)
sns = boto3.client("sns",           region_name=REGION)


def get_account_id():
    return sts.get_caller_identity()["Account"]


def get_sns_arn():
    account_id = get_account_id()
    return f"arn:aws:sns:{REGION}:{account_id}:nyc-taxi-pipeline-alerts"


def get_role_arn():
    account_id = get_account_id()
    return f"arn:aws:iam::{account_id}:role/nyc-taxi-stepfunctions-role"


def deploy_state_machine():
    with open("infra/step_functions/state_machine.json") as f:
        definition = f.read()

    role_arn = get_role_arn()
    name     = "nyc-taxi-pipeline"

    # Check if already exists
    existing = sf.list_state_machines()["stateMachines"]
    match    = next((m for m in existing if m["name"] == name), None)

    if match:
        sf.update_state_machine(
            stateMachineArn = match["stateMachineArn"],
            definition      = definition,
            roleArn         = role_arn
        )
        print(f"State machine updated: {match['stateMachineArn']}")
        return match["stateMachineArn"]
    else:
        resp = sf.create_state_machine(
            name       = name,
            definition = definition,
            roleArn    = role_arn,
            type       = "STANDARD",
            loggingConfiguration = {
                "level":                  "ERROR",
                "includeExecutionData":    True,
                "destinations": [{
                    "cloudWatchLogsLogGroup": {
                        "logGroupArn": create_log_group()
                    }
                }]
            }
        )
        print(f"State machine created: {resp['stateMachineArn']}")
        return resp["stateMachineArn"]


def create_log_group():
    """Creates CloudWatch log group for Step Functions execution logs."""
    logs    = boto3.client("logs", region_name=REGION)
    name    = "/aws/states/nyc-taxi-pipeline"
    account = get_account_id()

    try:
        logs.create_log_group(logGroupName=name)
        print(f"Log group created: {name}")
    except logs.exceptions.ResourceAlreadyExistsException:
        print(f"Log group exists: {name}")

    return f"arn:aws:logs:{REGION}:{account}:log-group:{name}:*"


def create_eventbridge_schedule(state_machine_arn):
    """
    Schedules the pipeline to run on the 5th of every month at 02:00 UTC.
    Gives the 1st-4th for the previous month's data to be fully available
    in the TLC dataset before we pull it.
    """
    events      = boto3.client("events", region_name=REGION)
    account_id  = get_account_id()
    role_arn    = f"arn:aws:iam::{account_id}:role/nyc-taxi-stepfunctions-role"
    sns_arn     = get_sns_arn()

    # Input passes the SNS ARN into the state machine execution
    # so the NotifyFailure state can publish to the right topic
    execution_input = json.dumps({"sns_topic_arn": sns_arn})

    rule_name = "nyc-taxi-pipeline-monthly"

    events.put_rule(
        Name               = rule_name,
        ScheduleExpression = "cron(0 2 5 * ? *)",   # 02:00 UTC on 5th of month
        State              = "ENABLED",
        Description        = "Monthly trigger for NYC Taxi Pipeline"
    )

    events.put_targets(
        Rule    = rule_name,
        Targets = [{
            "Id":      "nyc-taxi-sfn-target",
            "Arn":     state_machine_arn,
            "RoleArn": role_arn,
            "Input":   execution_input
        }]
    )

    print(f"EventBridge rule created: {rule_name}")
    print("Pipeline will run on the 5th of every month at 02:00 UTC")


if __name__ == "__main__":
    sm_arn = deploy_state_machine()
    create_eventbridge_schedule(sm_arn)
    print(f"\nStep Functions setup complete.")
    print(f"State machine ARN: {sm_arn}")