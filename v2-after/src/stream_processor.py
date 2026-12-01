import json
import os
import time
import boto3
from botocore.exceptions import ClientError

dynamodb = boto3.resource("dynamodb")
events = boto3.client("events")

TABLE_NAME = os.environ.get("TABLE_NAME", "aegiscold-v2-telemetry")
SAFE_MIN_TEMP_C = 2.0
SAFE_MAX_TEMP_C = 8.0
TTL_DAYS = 90


def process_record(record_body: str, table) -> None:
    """
    Idempotently writes telemetry to DynamoDB using conditional PutItem.
    Emits an EventBridge excursion event only on first-time insertion.
    """
    payload = json.loads(record_body)
    clinic_id = str(payload["clinic_id"])
    timestamp = str(payload["timestamp"])
    temp_c = float(payload["temp_c"])
    battery_pct = float(payload.get("battery_pct", 100.0))
    is_excursion = temp_c < SAFE_MIN_TEMP_C or temp_c > SAFE_MAX_TEMP_C
    ttl_epoch = int(time.time()) + (TTL_DAYS * 86400)

    try:
        table.put_item(
            Item={
                "pk": f"CLINIC#{clinic_id}",
                "sk": f"TS#{timestamp}",
                "temp_c": str(temp_c),
                "battery_pct": str(battery_pct),
                "status": "EXCURSION" if is_excursion else "OK",
                "ttl": ttl_epoch,
            },
            ConditionExpression="attribute_not_exists(pk) AND attribute_not_exists(sk)",
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            # Idempotent hit: already processed, skip duplicate alert!
            return
        raise

    if is_excursion:
        events.put_events(
            Entries=[
                {
                    "Source": "aegiscold.processor",
                    "DetailType": "ColdChainExcursion",
                    "Detail": json.dumps(
                        {
                            "clinic_id": clinic_id,
                            "timestamp": timestamp,
                            "temp_c": temp_c,
                            "battery_pct": battery_pct,
                            "safe_range": [SAFE_MIN_TEMP_C, SAFE_MAX_TEMP_C],
                        }
                    ),
                }
            ]
        )


def lambda_handler(event, context):
    """
    AegisCold v2 Batch Processor:
    Processes SQS batches with partial batch failure reporting so healthy records
    commit while only failed records retry or route to the DLQ.
    """
    table = dynamodb.Table(TABLE_NAME)
    batch_item_failures = []

    for record in event.get("Records", []):
        message_id = record.get("messageId", "unknown")
        try:
            process_record(record["body"], table)
        except Exception:
            batch_item_failures.append({"itemIdentifier": message_id})

    return {"batchItemFailures": batch_item_failures}
