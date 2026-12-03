# ADR-0004: Local-first infrastructure, cloud-ready by configuration

**Status:** Accepted · **Date:** 2026-12-03

## Context
A student project can't run EKS, MSK and managed Postgres continuously without real cost, but the
project must demonstrate Kubernetes, Terraform and cloud storage.

## Decision
- **Storage:** S3 API everywhere; SeaweedFS locally, AWS S3 in the cloud, switched by `NEXUS_S3_ENDPOINT_URL`.
  The gateway creates its bucket on startup (idempotent, retries until the store is reachable),
  so no init container or startup ordering is needed.
- **Kubernetes:** manifests run on `kind` locally; autoscaling demonstrated there.
- **Terraform:** provisions the S3 bucket + IAM (free tier) for real; EKS module written and `plan`-validated,
  applied only for a short demo window and destroyed.
- **LLM:** provider interface with `openai`, `ollama` (local) and `fake` implementations.

## Consequences
Everything is reproducible with `make up` and costs nothing by default; the cloud path is real, not hypothetical.

## Amendment (2026-12-03): MinIO replaced by SeaweedFS
MinIO was the original local S3 server. MinIO Inc. deleted its community images from Docker Hub and
closed anonymous pulls on quay.io in September 2026, so `docker compose up` failed with
`pull access denied for minio/minio`. SeaweedFS (Apache-2.0, actively maintained) replaces it.
Because the application only depends on the S3 API, the swap needed no application-code changes
beyond the bucket bootstrap. Lesson recorded: pin image versions and prefer actively maintained projects.
