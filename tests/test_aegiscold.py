import hashlib
import hmac
import importlib.util
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "simulator"))
from aws_stub import ensure_aws_sdk_or_stub  # noqa: E402

ensure_aws_sdk_or_stub()
from botocore.exceptions import ClientError  # noqa: E402

HMAC_SECRET = b"aegiscold-demo-hmac-secret-2026"


def load_module(name: str, file_path: Path):
    spec = importlib.util.spec_from_file_location(name, str(file_path))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class TestAegisCold(unittest.TestCase):
    def test_v2_rejects_unsigned_payload(self):
        v2_edge = load_module("test_v2_edge", ROOT / "v2-after" / "src" / "edge_ingest.py")
        resp = v2_edge.lambda_handler({"body": json.dumps({"clinic_id": "C1", "timestamp": "2026-12-01T00:00:00Z", "temp_c": 4.2}), "headers": {}}, None)
        self.assertEqual(resp["statusCode"], 401)

    def test_v2_accepts_signed_payload_and_deduplicates(self):
        v2_edge = load_module("test_v2_edge_ok", ROOT / "v2-after" / "src" / "edge_ingest.py")
        v2_edge.sqs = MagicMock()
        v2_edge.QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123/q.fifo"
        body = json.dumps({"clinic_id": "CLINIC-1", "timestamp": "2026-12-01T00:00:00Z", "temp_c": 9.8})
        sig = hmac.new(HMAC_SECRET, body.encode("utf-8"), hashlib.sha256).hexdigest()

        resp = v2_edge.lambda_handler({"body": body, "headers": {"X-Aegis-Signature": sig}}, None)
        self.assertEqual(resp["statusCode"], 202)
        v2_edge.sqs.send_message.assert_called_once()
        kwargs = v2_edge.sqs.send_message.call_args.kwargs
        self.assertEqual(kwargs["MessageGroupId"], "CLINIC-1")

    def test_v2_processor_idempotency_and_partial_batch_failure(self):
        v2_proc = load_module("test_v2_proc", ROOT / "v2-after" / "src" / "stream_processor.py")
        seen = set()
        emitted = []

        class MockTable:
            def put_item(self, Item, ConditionExpression=None):
                key = (Item["pk"], Item["sk"])
                if key in seen:
                    raise ClientError({"Error": {"Code": "ConditionalCheckFailedException", "Message": "Dup"}}, "PutItem")
                seen.add(key)

        v2_proc.dynamodb = MagicMock()
        v2_proc.dynamodb.Table.return_value = MockTable()
        v2_proc.events = MagicMock()
        v2_proc.events.put_events.side_effect = lambda **kw: emitted.extend(kw["Entries"])

        excursion_pkt = json.dumps({"clinic_id": "C9", "timestamp": "2026-12-01T01:00:00Z", "temp_c": 11.4})
        bad_pkt = "not-json"

        res = v2_proc.lambda_handler(
            {
                "Records": [
                    {"messageId": "m1", "body": excursion_pkt},
                    {"messageId": "m2", "body": excursion_pkt},  # duplicate
                    {"messageId": "m3", "body": bad_pkt},        # poison pill
                ]
            },
            None,
        )
        # Only 1 EventBridge alert emitted despite 2 identical records, and only m3 reported failed
        self.assertEqual(len(emitted), 1)
        self.assertEqual(res["batchItemFailures"], [{"itemIdentifier": "m3"}])


if __name__ == "__main__":
    unittest.main()
