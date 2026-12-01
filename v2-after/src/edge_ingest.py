import hashlib
import hmac
import json
import os
import boto3

sqs = boto3.client("sqs")
QUEUE_URL = os.environ.get("QUEUE_URL", "")
HMAC_SECRET = os.environ.get("HMAC_SECRET", "aegiscold-demo-hmac-secret-2026").encode("utf-8")


def verify_signature(raw_body: str, provided_sig: str) -> bool:
    """Constant-time HMAC-SHA256 verification to block spoofed sensor packets."""
    if not provided_sig:
        return False
    expected = hmac.new(HMAC_SECRET, raw_body.encode("utf-8"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, provided_sig.lower())


def lambda_handler(event, context):
    """
    AegisCold v2 Edge Receiver:
    1. Verifies HMAC-SHA256 signature.
    2. Validates required telemetry fields.
    3. Buffers immediately into SQS FIFO with clinic-level ordering & deduplication.
    """
    raw_body = event.get("body") or "{}"
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    signature = headers.get("x-aegis-signature", "")

    if not verify_signature(raw_body, signature):
        return {
            "statusCode": 401,
            "body": json.dumps({"error": "Invalid or missing HMAC signature"}),
        }

    try:
        payload = json.loads(raw_body)
        clinic_id = str(payload["clinic_id"])
        timestamp = str(payload["timestamp"])
        temp_c = float(payload["temp_c"])
    except (KeyError, ValueError, TypeError) as exc:
        return {
            "statusCode": 400,
            "body": json.dumps({"error": f"Invalid telemetry payload: {exc}"}),
        }

    dedup_id = hashlib.sha256(f"{clinic_id}:{timestamp}".encode("utf-8")).hexdigest()

    if QUEUE_URL:
        sqs.send_message(
            QueueUrl=QUEUE_URL,
            MessageBody=raw_body,
            MessageGroupId=clinic_id,
            MessageDeduplicationId=dedup_id,
        )

    return {
        "statusCode": 202,
        "body": json.dumps(
            {
                "status": "accepted",
                "clinic_id": clinic_id,
                "deduplication_id": dedup_id,
            }
        ),
    }
