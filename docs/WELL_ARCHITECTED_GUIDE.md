# How to Run the Official Agent Toolkit Well-Architected Review Skill

The hackathon requires running the **official `aws-well-architected-review` skill from Agent Toolkit** (not a generic AI code review).

## Step 1: Install Agent Toolkit for AWS
If you haven't installed the Agent Toolkit for AWS yet, configure it for your coding agent (Kiro, Claude Code, Codex, etc.):
```bash
aws configure agent-toolkit
```
*(Or follow the setup instructions in the official AWS Builder article linked in the hackathon prompt.)*

## Step 2: Run the Review on `v1-before/`
Open your coding agent inside the `aegiscold-aws/v1-before` directory and use this exact prompt:

```text
Use the Well-Architected Review skill of Agent Toolkit to review this project.
```

## Step 3: Expected Critical Findings (Already Addressed in `v2-after/`)
1. **Reliability (REL05 / REL06):** Synchronous API Gateway → Lambda → DynamoDB (5 WCU) + S3 with no SQS buffer, no Dead-Letter Queue, and no idempotency drops telemetry during blackout reconnect storms.
2. **Security (SEC03 / SEC08 / SEC09):** Wildcard `*` IAM policy (`dynamodb:*`, `sns:*`, `s3:*`), unencrypted DynamoDB/S3, and unauthenticated webhook ingestion.
3. **Cost & Performance (COST06 / PERF02):** Over-provisioned 1024 MB `x86_64` Lambda performing per-event synchronous S3 writes and no DynamoDB TTL.
