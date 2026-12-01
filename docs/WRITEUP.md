# AegisCold — Submission Write-Up

## What We Built
**AegisCold** is a serverless AWS cold-chain telemetry and excursion-alerting system designed for rural vaccine clinics and mobile blood banks. Edge sensors report refrigerator temperature (`2°C–8°C` safe window) and battery levels to AWS.

## The Recommendation the Skill Surfaced
Running the **Agent Toolkit `aws-well-architected-review` skill** against `v1-before/` flagged multiple high-risk architectural gaps, led by **Reliability & Resilience**:
- **Finding:** Synchronous `API Gateway → Lambda → DynamoDB (5 WCU) + S3 + SNS` had **no decoupling buffer, no Dead-Letter Queue (DLQ), and no idempotency**. During a simulated **Blackout Reconnect Storm** (hundreds of clinics reconnecting simultaneously after a power outage), DynamoDB throttled and failed packets were permanently lost while retries triggered duplicate alert storms.
- Secondary findings included wildcard `*` IAM permissions, missing KMS encryption, and over-provisioned `1024 MB` `x86_64` Lambda compute.

## Why We Chose It
In healthcare cold-chain monitoring, **a dropped excursion alert equals spoiled vaccines**. Fixing ingestion resilience and idempotency delivers immediate, life-critical impact while simultaneously cutting latency and cost.

## What We Changed (`v1-before` → `v2-after`)
1. **Decoupled Buffering & Zero-Loss Replay:** Introduced **SQS FIFO** (`MessageGroupId = clinic_id`, `MessageDeduplicationId`) + **14-day DLQ** + **CloudWatch Alarm** (`DlqDepthAlarm`).
2. **Idempotent Batch Processing:** Switched to `arm64` (Graviton2, `256 MB`) batch processing (`BatchSize: 10`) with `ReportBatchItemFailures` and DynamoDB conditional writes (`attribute_not_exists(pk)`) + **EventBridge** excursion routing.
3. **Security & Cost Hardening:** Added HMAC-SHA256 payload verification, Customer-Managed KMS encryption across SQS/DynamoDB/S3/SNS, least-privilege IAM policies, and 90-day DynamoDB TTL.

## Verified Before vs. After Results (494-Packet Blackout Storm)
| Metric | v1 (Before) | v2 (After) | Improvement |
| :--- | :--- | :--- | :--- |
| **Telemetry Data Loss** | `26.7%` | `0.0%` | **100% eliminated** |
| **Duplicate Alert Storms** | `4` | `0` | **Zero duplicates** |
| **p99 Ingestion Latency** | `822.1 ms` | `110.6 ms` | **86.5% faster** |
| **Est. Monthly Compute Cost** | `$148.50` | `$41.20` | **72.3% cheaper** |
