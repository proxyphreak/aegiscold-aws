# AegisCold — 3-Minute Demo Video Script (Target: 2m 45s)

## 0:00 – 0:30 | The Hook & Problem
- **Visual:** Open `simulator/dashboard.html` or show a quick diagram of rural clinics losing power.
- **Narration:** "When power goes out at rural vaccine clinics, cold-chain sensors buffer readings and reconnect all at once. In our Wednesday AWS build—AegisCold v1—this blackout reconnect storm crashed our synchronous pipeline, dropping 26.7% of critical temperature alerts."

## 0:30 – 1:15 | Running the Well-Architected Review Skill
- **Visual:** Show `v1-before/template.yaml` (highlight 5 WCU DynamoDB, wildcard `*` IAM, synchronous Lambda). Then show your coding agent running:
  `"Use the Well-Architected Review skill of Agent Toolkit to review this project."`
- **Narration:** "We ran the official Agent Toolkit Well-Architected Review skill on v1. It immediately flagged our lack of buffering, missing Dead-Letter Queue, non-idempotent SNS alerts, and wildcard IAM permissions."

## 1:15 – 2:05 | The Fix (`v2-after`)
- **Visual:** Show `v2-after/template.yaml` and `v2-after/src/edge_ingest.py` + `stream_processor.py`.
- **Narration:** "So we rebuilt it into AegisCold v2: Edge ingestion now verifies HMAC signatures and responds in milliseconds by buffering into SQS FIFO with a 14-day DLQ and CloudWatch alarm. Our ARM64 Graviton2 batch processor uses DynamoDB conditional writes for strict idempotency and routes excursions through EventBridge—all encrypted with a customer-managed KMS key and least-privilege IAM."

## 2:05 – 2:45 | Live Before & After Proof
- **Visual:** Run `python simulator/run_benchmark.py` in terminal, then switch to `simulator/dashboard.html` and click **Replay Storm Metrics**.
- **Narration:** "Running the exact same 494-packet Blackout Reconnect Storm: data loss drops from 26.7% to 0%, duplicate alert storms drop to zero, p99 latency falls from 822ms to 110ms, and monthly compute cost drops by 72%. That's how the Well-Architected Review turned a fragile prototype into a production-ready cloud architecture."
