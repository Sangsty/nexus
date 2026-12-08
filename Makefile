.PHONY: infra up down logs test lint fmt migrate test-extractor chaos-worker test-ai eval-rag chaos-llm load obs test-dashboard dashboard-dev

infra:            ## start dependencies only (Postgres, Kafka, SeaweedFS (S3), Redis, Qdrant)
	docker compose up -d

up:               ## start everything, including gateway + outbox relay
	docker compose --profile app up -d --build

down:
	docker compose --profile app down

logs:
	docker compose --profile app logs -f gateway outbox-relay

test:
	cd services/gateway && python -m pytest -q

lint:
	cd services/gateway && ruff check . && ruff format --check .

fmt:
	cd services/gateway && ruff format . && ruff check --fix .

migrate:
	cd services/gateway && alembic upgrade head

test-extractor:   ## Go tests in Docker; also refreshes go.sum
	docker run --rm -v "$(CURDIR)/services/extractor:/src" -w /src golang:1.26 sh -c "go mod tidy && go vet ./... && go test -race ./..."

chaos-worker:     ## SIGKILL an extractor mid-batch and verify effectively-once processing
	python bench/chaos/worker_crash.py --tasks 60 --replicas 3

chaos-llm:        ## Cut the worker off from Ollama mid-batch; verify retries + fallback recover every task
	python bench/chaos/llm_outage.py --tasks 8 --outage 45

test-ai:          ## AI worker tests (fake LLM, in-memory Qdrant)
	cd services/ai-worker && python -m pytest -q

eval-rag:         ## RAG accuracy + latency through the API (stack + Ollama running)
	python bench/e2e/rag_eval.py

test-dashboard:   ## Dashboard: type-check + unit/component tests
	cd services/dashboard && npm ci && npm run typecheck && npm test

dashboard-dev:    ## Dashboard dev server on :5173 (proxies /api to the gateway on :8000)
	cd services/dashboard && npm install && npm run dev

load:             ## Throughput + latency through the API (fake model, rate limit off; see bench/load/load_test.py)
	python bench/load/load_test.py --tasks 200

obs:              ## Start the stack plus Prometheus + Grafana (Grafana http://localhost:3001)
	docker compose --profile app --profile obs up -d
