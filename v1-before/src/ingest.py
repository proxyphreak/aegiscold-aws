import json
import os
import boto3

# Anti-pattern: clients initialized inside handler or without retry/backoff tuning
dynamodb = boto3.resource("dynamodb")
sns = boto3.client("sns")
s3 = boto3.client("s3")

TABLE_NAME = os.environ.get("TABLE_NAME", "aegiscold-v1-telemetry")
ALERT_TOPIC_ARN = os.environ.get("ALERT_TOPIC_ARN", "")
AUDIT_BUCKET = os.environ.get("AUDIT_BUCKET", "")

SAFE_MIN_TEMP_C = 2.0
SAFE_MAX_TEMP_C = 8.0


def lambda_handler(event, context):
    """
    AegisCold v1 (Before):
    Synchronous ingestion with no authentication, no idempotency,
    no buffering/DLQ, and blocking downstream calls.
    """
    try:
        body = json.loads(event.get("body") or "{}")
        clinic_id = body["clinic_id"]
        timestamp = body["timestamp"]
        temp_c = float(body["temp_c"])
        battery_pct = float(body.get("battery_pct", 100.0))

        # Blocking DynamoDB write (throttles at 5 WCU during reconnect storms)
        table = dynamodb.Table(TABLE_NAME)
        table.put_item(
            Item={
                "clinic_id": clinic_id,
                "timestamp": timestamp,
                "temp_c": str(temp_c),
                "battery_pct": str(battery_pct),
                "status": "EXCURSION" if (temp_c < SAFE_MIN_TEMP_C or temp_c > SAFE_MAX_TEMP_C) else "OK",
            }
        )

        # Blocking S3 write per single event (high cost & latency)
        if AUDIT_BUCKET:
            s3.put_object(
                Bucket=AUDIT_BUCKET,
                Key=f"raw/{clinic_id}/{timestamp}.json",
                Body=json.dumps(body),
            )

        # Duplicate alert storm: every retry or duplicate packet fires a new SNS alert
        if temp_c < SAFE_MIN_TEMP_C or temp_c > SAFE_MAX_TEMP_C:
            if ALERT_TOPIC_ARN:
                sns.publish(
                    TopicArn=ALERT_TOPIC_ARN,
                    Subject=f"COLD CHAIN ALERT: {clinic_id}",
                    Message=f"Temperature {temp_c}C out of safe range (2C-8C) at {timestamp}",
                )

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "recorded", "clinic_id": clinic_id}),
        }

    except Exception as exc:
        # Failure means telemetry packet is permanently lost (no DLQ!)
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(exc)}),
        }
