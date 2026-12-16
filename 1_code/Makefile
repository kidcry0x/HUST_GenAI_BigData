# WikiPulse - developer entry points.  `make help` lists the targets.
# Windows: GNU make + Git Bash (docs/setup.md "Phần mềm cần cài thêm"); recipes use bash.
SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

# Project Python env (scripts/setup_env.ps1 creates ../.conda/wikipulse), else whatever `python` is.
ifeq ($(OS),Windows_NT)
  VENV_PY := ../.conda/wikipulse/python.exe
else
  VENV_PY := ../.conda/wikipulse/bin/python
endif
PYTHON  ?= $(if $(wildcard $(VENV_PY)),$(VENV_PY),python)
COMPOSE ?= docker compose
FLOWS   := $(COMPOSE) exec -T flows

# load test (Locust, headless) against the model-server
LOCUSTFILE ?= tests/load/locustfile.py
LOAD_HOST  ?= http://localhost:18000
LOAD_USERS ?= 50
LOAD_RATE  ?= 10
LOAD_TIME  ?= 2m

.PHONY: help setup lint format typecheck test test-integration test-e2e cov \
        up up-full down logs ps train bootstrap-data drift load-test \
        k8s-up k8s-deploy k8s-down k8s-sync chaos-ingestor chaos-malformed chaos-bad-model \
        chaos-model-server chaos-oversized chaos-all report slides demo-up demo-urls demo-down \
        demo-domain demo-panel nuke

help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# ---------------------------------------------------------------- dev environment
setup: ## Install the package + dev tools into the project env, install git hooks
	$(PYTHON) -m pip install -c requirements.lock -e ".[dev]"
	$(PYTHON) -m pre_commit install
	@test -f .env || { cp .env.example .env; echo "created .env from .env.example"; }

lint: ## ruff check + format check
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

format: ## Auto-fix lint issues and format the code
	$(PYTHON) -m ruff check --fix .
	$(PYTHON) -m ruff format .

typecheck: ## mypy (files configured in pyproject.toml)
	$(PYTHON) -m mypy

test: ## Unit/data/model tests (no Docker needed)
	$(PYTHON) -m pytest

test-integration: ## Integration tests with Testcontainers (needs Docker)
	$(PYTHON) -m pytest -m integration

test-e2e: ## End-to-end tests against the running Compose stack (make up first)
	$(PYTHON) -m pytest -m e2e

cov: ## Unit tests with coverage report + gate (fail_under in pyproject.toml)
	$(PYTHON) -m pytest --cov --cov-report=term-missing --cov-report=html

# ---------------------------------------------------------------- Phase 1: Docker Compose
up: ## Start the core stack (Kafka, DBs, MLflow, Prefect, services, Prometheus/Grafana/Tempo)
	@test -f .env || cp .env.example .env
	$(COMPOSE) --profile core up -d --build

up-full: ## Start everything (core + Loki, Alloy, Evidently UI)
	@test -f .env || cp .env.example .env
	$(COMPOSE) --profile full up -d --build

down: ## Stop the stack (volumes are kept; `make down V=1` also deletes them)
	$(COMPOSE) --profile full down $(if $(V),-v,)

logs: ## Follow logs (S=<service> for one service)
	$(COMPOSE) logs -f --tail=100 $(S)

ps: ## Status of the containers
	$(COMPOSE) --profile full ps

bootstrap-data: ## Build the first training set from the RecentChanges API (flow build-dataset)
	$(FLOWS) prefect deployment run build-dataset/manual --param source=rc_api --watch

train: ## Train + gate + promote (flow train, in the flows container)
	$(FLOWS) prefect deployment run train/manual --watch

drift: ## Run the drift check now (flow drift-check)
	$(FLOWS) prefect deployment run drift-check/hourly --watch

load-test: ## Locust headless load test of the model-server (LOAD_USERS, LOAD_TIME, LOAD_HOST)
	@test -f $(LOCUSTFILE) || { echo "missing $(LOCUSTFILE)"; exit 1; }
	@mkdir -p .cache/locust
	$(PYTHON) -m locust -f $(LOCUSTFILE) --headless -u $(LOAD_USERS) -r $(LOAD_RATE) -t $(LOAD_TIME) \
	  --host $(LOAD_HOST) --csv .cache/locust/model-server --html .cache/locust/model-server.html

# ---------------------------------------------------------------- Phase 2: Kubernetes (kind)
k8s-sync: ## Regenerate the k8s copies of rules/dashboards/init.sql (scripts/sync_k8s_assets.py)
	$(PYTHON) scripts/sync_k8s_assets.py

k8s-up: ## Create the kind cluster and install platform + app (scripts/kind_up.sh)
	bash scripts/kind_up.sh

k8s-deploy: k8s-sync ## Build, load and apply the app with local images (scripts/k8s_deploy.sh)
	bash scripts/k8s_deploy.sh

k8s-down: ## Delete the kind cluster
	bash scripts/kind_down.sh

chaos-ingestor: ## Chaos: delete the edit-ingestor pod, print MTTR (TARGET=compose for Compose)
	bash scripts/chaos/delete-ingestor-pod.sh

chaos-malformed: ## Chaos: inject malformed events into wiki.edits.raw, print MTTR
	bash scripts/chaos/inject-malformed-events.sh

chaos-bad-model: ## Chaos: deploy a bad model version -> canary abort + rollback, print MTTR
	bash scripts/chaos/deploy-bad-model.sh

chaos-model-server: ## Chaos: kill all model-server pods -> fallbacks -> recovery, print MTTR
	bash scripts/chaos/kill-model-server.sh

chaos-oversized: ## Chaos: inject records near / above Kafka's 1 MB limit into wiki.edits.raw, print MTTR
	bash scripts/chaos/inject-oversized-events.sh

chaos-all: chaos-ingestor chaos-malformed chaos-model-server chaos-bad-model ## All chaos experiments in a row

# ---------------------------------------------------------------- documents (TeX Live, latexmk)
report: ## Build ../3_report/BaoCao.pdf
	cd ../3_report && latexmk BaoCao.tex

slides: ## Build ../4_slides/WikiPulse_slides.pdf and its PowerPoint copy WikiPulse_slides.pptx
	cd ../4_slides && latexmk WikiPulse_slides.tex
	$(PYTHON) scripts/slides_pptx.py ../4_slides/WikiPulse_slides.pdf

# ---------------------------------------------------------------- public demo + cleanup (docs/demo.md)
demo-up: ## Public demo: login gateway + Cloudflare quick tunnels, prints the links
	bash scripts/demo.sh up

demo-urls: ## Print the current public demo links (they change after a restart)
	bash scripts/demo.sh urls

demo-down: ## Stop the public demo (the stack keeps running)
	bash scripts/demo.sh down

demo-domain: ## Public demo on the team's own domain (named tunnel, fixed subdomains; docs/demo.md)
	bash scripts/demo.sh domain

demo-panel: ## Buttons for the five bad-day scenarios at /kich-ban of the portal (docs/demo-scenarios.md)
	$(PYTHON) scripts/demo_panel.py

nuke: ## Delete everything WikiPulse put in Docker (containers, volumes, images, kind cluster)
	bash scripts/nuke.sh
