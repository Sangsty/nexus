# ADR-0004: Local-first infrastructure, cloud-ready by configuration

**Status:** Accepted · **Date:** 2026-12-03

## Context
A student project can't run EKS, MSK and managed Postgres continuously without real cost, but the
project must demonstrate Kubernetes, Terraform and cloud storage.

## Decision
- **Storage:** S3 API everywhere; MinIO locally, AWS S3 in the cloud, switched by `NEXUS_S3_ENDPOINT_URL`.
- **Kubernetes:** manifests run on `kind` locally; autoscaling demonstrated there.
- **Terraform:** provisions the S3 bucket + IAM (free tier) for real; EKS module written and `plan`-validated,
  applied only for a short demo window and destroyed.
- **LLM:** provider interface with `openai`, `ollama` (local) and `fake` implementations.

## Consequences
Everything is reproducible with `make up` and costs nothing by default; the cloud path is real, not hypothetical.
