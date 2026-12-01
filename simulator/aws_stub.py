"""Lightweight fallback stubs for boto3/botocore when running locally without AWS SDK installed."""
import sys
import types
from unittest.mock import MagicMock


def ensure_aws_sdk_or_stub():
    try:
        import boto3  # noqa: F401
        from botocore.exceptions import ClientError  # noqa: F401
        return
    except ImportError:
        pass

    class ClientError(Exception):
        def __init__(self, error_response, operation_name):
            self.response = error_response
            self.operation_name = operation_name
            super().__init__(f"{operation_name}: {error_response}")

    boto3_mod = types.ModuleType("boto3")
    boto3_mod.resource = MagicMock()
    boto3_mod.client = MagicMock()

    botocore_mod = types.ModuleType("botocore")
    botocore_exc = types.ModuleType("botocore.exceptions")
    botocore_exc.ClientError = ClientError
    botocore_mod.exceptions = botocore_exc

    sys.modules["boto3"] = boto3_mod
    sys.modules["botocore"] = botocore_mod
    sys.modules["botocore.exceptions"] = botocore_exc
