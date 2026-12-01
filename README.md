# AegisCold — Autonomous Vaccine & Blood-Bank Cold-Chain Guardian (AWS)

A serverless, event-driven cold-chain telemetry & excursion-alerting platform built on AWS to prevent vaccine and blood-bank spoilage during power blackouts and network reconnection storms.

This repository is structured to demonstrate a **before-and-after** architectural transformation guided by the **Agent Toolkit `aws-well-architected-review` skill**:

- [`v1-before/`](./v1-before) — Initial Wednesday prototype: synchronous API Gateway → Lambda → DynamoDB with broad IAM permissions, no buffering, no Dead-Letter Queue, no idempotency, and no payload authentication.
- [`v2-after/`](./v2-after) — Monday Well-Architected build: decoupled API Gateway → SQS FIFO → Batch ARM64 Lambda → DynamoDB + EventBridge + DLQ + KMS encryption + HMAC verification + least-privilege IAM.
- [`simulator/`](./simulator) — Reproducible **Blackout Reconnect Storm** chaos benchmark & live interactive dashboard comparing `v1-before` vs `v2-after`.
- [`docs/`](./docs) — Hackathon submission write-up, 3-minute video script, and exact `aws-well-architected-review` skill instructions.

## Quick Start

### 1. Run the Chaos Benchmark & Live Dashboard (Local, Zero AWS Cost)
```bash
cd simulator
python run_benchmark.py
```
Then open `simulator/dashboard.html` (or run `python serve_dashboard.py`) to view the interactive Before vs. After comparison.

### 2. Run the Official Agent Toolkit Well-Architected Review Skill
See [`docs/WELL_ARCHITECTED_GUIDE.md`](./docs/WELL_ARCHITECTED_GUIDE.md) for the exact command to install the AWS Agent Toolkit skill and run:
> `"Use the Well-Architected Review skill of Agent Toolkit to review this project."`

### 3. Deploy to AWS (AWS SAM)
```bash
# Deploy v1 (Before)
cd v1-before && sam build && sam deploy --guided

# Deploy v2 (After)
cd v2-after && sam build && sam deploy --guided
```
