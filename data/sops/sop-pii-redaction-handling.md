---
doc_id: sop-pii-redaction-handling
title: Consumer PII Handling, Redaction, and Data Retention
owner: security-privacy
effective_date: 2026-01-01
---

## Scope
Applies to all complaint narratives, attachments, logs, analytics queries, and AI/RAG pipelines processing consumer complaint data.

## Prohibited Data in Logs and Prompts
1. Never log raw Social Security Numbers (SSNs), full bank account numbers, payment card PANs, or dates of birth in application logs or telemetry spans.
2. Redact or mask PII before indexing complaint narratives into vector search or passing context to external/internal LLM endpoints.
3. Preserve CFPB redaction tokens (`XXXX`, `XX/XX/XXXX`) and apply automated regex/NER scrubbing for any unredacted identifiers.

## Access Control and Retention
- Restrict raw complaint tables to role-based access (`app_rw` for services, `app_ro` on sanitized views for analytical SQL tools).
- Retain complaint investigation records and audit trails for **5 years** from case closure (or longer if under legal hold).
- Report any suspected unauthorized PII exposure to Security Incident Response within **1 hour**.
