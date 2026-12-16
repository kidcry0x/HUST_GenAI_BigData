# WikiPulse — Implementation Specification

This document is the **single source of truth** for names, schemas, ports and metrics.
Code, configs, dashboards, manifests and the report must follow it. Change it first, then the code.

---

## 1. Components

| Service | Python entry point | Ports | Role |
|---|---|---|---|
| `edit-ingestor` | `python -m wikipulse.services.edit_ingestor` | metrics `9101` | SSE `recentchange` → Kafka `wiki.edits.raw` |
| `label-ingestor` | `python -m wikipulse.services.label_ingestor` | metrics `9102` | SSE `mediawiki.revision-tags-change` → Kafka `wiki.labels` |
| `benchmark-ingestor` | `python -m wikipulse.services.benchmark_ingestor` | metrics `9103` | SSE `mediawiki.page_revert_risk_prediction_change.v1` → Postgres `benchmark_scores` |
| `validator` | `python -m wikipulse.services.validator` | metrics `9104` | `wiki.edits.raw` → `wiki.edits.clean` / `wiki.edits.dlq` |
| `stream-scorer` | `python -m wikipulse.services.stream_scorer` | metrics `9105` | `wiki.edits.clean` → features (Redis) → model-server → Postgres `predictions` |
| `label-joiner` | `python -m wikipulse.services.label_joiner` | metrics `9106` | `wiki.labels` → Postgres `labels`; computes online metrics |
| `archiver` | `python -m wikipulse.services.archiver` | metrics `9107` | `wiki.edits.clean` → Parquet on S3 (SeaweedFS) |
| `model-server` | `uvicorn wikipulse.services.model_server:app --port 8000` | `8000` | FastAPI scoring API; `/metrics` on same port |
| `retrain-trigger` | `uvicorn wikipulse.services.retrain_trigger:app --port 8090` | `8090` | Alertmanager webhook → Prefect API |
| `flows` | `python -m pipelines.serve` | – | Prefect `serve()` process running all flows (Compose phase) |

All Python services are built into **one image** (`docker/Dockerfile`) and differ only by command.

### Infrastructure (ports on the Compose network / host)
Kafka `9092` (internal) / `9094` (host) · Postgres `5432` · Redis `6379` · SeaweedFS S3 `8333` ·
MLflow `5000` · Prefect `4200` · Evidently UI `8085` · Prometheus `9090` · Alertmanager `9093` ·
Pushgateway `9091` · Grafana `3000` · Loki `3100` · Tempo `3200` (OTLP gRPC `4317`, HTTP `4318`) ·
Kafka exporter `9308`.

**Host ports on Windows.** Docker Compose publishes model-server, retrain-trigger, Evidently UI and
SeaweedFS S3 on host ports `18000`, `18090`, `18085`, `18333` (container ports stay `8000`, `8090`,
`8085`, `8333`): Windows (Hyper-V/WSL) reserves the range ~7900–8500 for itself. Check with
`netsh interface ipv4 show excludedportrange protocol=tcp`; override with `*_HOST_PORT` in `.env`.

---

## 2. Code layout

```
src/wikipulse/
  config.py            # Settings (pydantic-settings, env prefix WIKIPULSE_)
  logging.py           # JSON logging to stdout (fields below)
  telemetry.py         # OpenTelemetry setup, Kafka header propagation helpers
  health.py            # Heartbeat file + `python -m wikipulse.health check --max-age 60`
  sse.py               # SSE client with Last-Event-ID / since= resume, backoff
  kafka.py             # JSON producer/consumer helpers (confluent-kafka)
  schemas.py           # Pydantic models: raw events, CleanEdit, Label, DLQ, Prediction
  normalize.py         # recentchange (stream or RC API) -> CleanEdit; user hashing; user_kind
  quality.py           # validation rules, filters, dedup
  features.py          # FEATURE_SET_VERSION, FEATURE_COLUMNS, compute_features(), WindowStore
  rules.py             # M0 heuristic scorer
  storage/postgres.py  # DDL (init_schema), insert/upsert helpers, queries
  storage/s3.py        # Parquet read/write on S3 via pyarrow.fs.S3FileSystem
  modeling/registry.py # MLflow helpers: load champion, set aliases, version tags
  training/rc_api.py   # MediaWiki API recentchanges fetcher (bootstrap dataset)
  training/dataset.py  # chronological replay -> feature table + labels; time split
  training/train.py    # LogReg + LightGBM training, MLflow logging
  training/evaluate.py # PR-AUC, precision@k, slices, latency, threshold
  training/behavioral.py # MFT / DIR behavioral tests
  training/gate.py     # challenger vs champion decision
  monitoring/online.py # matured-window online metrics
  monitoring/drift.py  # Evidently drift report + metrics
  services/*.py        # one module per service, each with main()
pipelines/
  flows/build_dataset.py, flows/train.py, flows/retrain.py, flows/drift_check.py
  serve.py             # prefect.serve(...) for Compose; deploy_k8s.py for the K8s work pool
tests/{unit,data,model,integration,e2e,load,fixtures}
docker/Dockerfile, docker/mlflow.Dockerfile
deploy/compose/...     # configs mounted by docker-compose.yml
deploy/k8s/...         # kind, Helm values, Kustomize, Argo CD
```

---

## 3. Configuration (environment variables, prefix `WIKIPULSE_`)

| Variable | Default | Meaning |
|---|---|---|
| `WIKIPULSE_SERVICE_NAME` | module name | used in logs, traces, metrics |
| `WIKIPULSE_WIKIS` | `enwiki,viwiki` | wikis kept by the validator |
| `WIKIPULSE_USER_AGENT` | `WikiPulse/0.1 (MLOps course project; https://github.com/kidcry0x/wikipulse_mlops)` | required by Wikimedia |
| `WIKIPULSE_KAFKA_BOOTSTRAP` | `localhost:9094` | Kafka bootstrap servers |
| `WIKIPULSE_REDIS_URL` | `redis://localhost:6379/0` | Redis |
| `WIKIPULSE_POSTGRES_DSN` | `postgresql://wikipulse:wikipulse@localhost:5432/wikipulse` | app database |
| `WIKIPULSE_S3_ENDPOINT` | `http://localhost:18333` | SeaweedFS S3 endpoint |
| `WIKIPULSE_S3_BUCKET` | `wikipulse` | bucket |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `wikipulse` / `wikipulse-secret` | S3 credentials (also used by MLflow and DVC) |
| `MLFLOW_TRACKING_URI` | `http://localhost:5000` | MLflow |
| `MLFLOW_S3_ENDPOINT_URL` | `http://localhost:18333` | MLflow artifact store endpoint |
| `WIKIPULSE_MODEL_NAME` | `wikipulse-revert-risk` | registered model name |
| `WIKIPULSE_MODEL_ALIAS` | `champion` | alias loaded by model-server |
| `WIKIPULSE_MODEL_VERSION` | empty | if set, pins `models:/<name>/<version>` (used by GitOps/canary) |
| `WIKIPULSE_MODEL_PATH` | empty | local MLflow model directory (offline/dev fallback) |
| `WIKIPULSE_MODEL_POLL_SECONDS` | `60` | alias polling interval for hot reload (0 = off) |
| `WIKIPULSE_MODEL_SERVER_URL` | `http://localhost:18000` | used by stream-scorer |
| `WIKIPULSE_LIFTWING_URL` | `https://api.wikimedia.org/service/lw/inference/v1/models/revertrisk-language-agnostic:predict` | fallback |
| `WIKIPULSE_LABEL_WINDOW_HOURS` | `48` | label maturation window |
| `WIKIPULSE_BACKFILL_SINCE` | empty | ISO time used on first start when no cursor exists |
| `WIKIPULSE_PREFECT_API_URL` | `http://localhost:4200/api` | used by retrain-trigger |
| `WIKIPULSE_PUSHGATEWAY_URL` | `http://localhost:9091` | batch-job metrics |
| `WIKIPULSE_OTLP_ENDPOINT` | `http://localhost:4318` | OTLP/HTTP traces (Tempo) |
| `WIKIPULSE_TRACING_ENABLED` | `true` | |
| `WIKIPULSE_METRICS_PORT` | per service (table §1) | |
| `WIKIPULSE_USER_HASH_SALT` | `change-me` | salt for user hashing |
| `WIKIPULSE_LOG_LEVEL` | `INFO` | |
| `WIKIPULSE_API_REQUESTS_PER_MINUTE` | `8` | pace of Wikimedia API calls (RC API bootstrap, page summaries). Wikimedia allows 10/min without contact info in the User-Agent, 200/min with it; `.env` sets 150 |
| `WIKIPULSE_OLLAMA_URL` | `http://localhost:11434` | Pulse Digest LLM server (Compose: `http://ollama:11434`) |
| `WIKIPULSE_LLM_MODEL` | `qwen3.5:9b` | Pulse Digest writer model |
| `WIKIPULSE_LLM_JUDGE_MODEL` | `gemma4:12b` | groundedness judge (another model family than the writer) |
| `WIKIPULSE_LLM_TIMEOUT_SECONDS` | `180` | per LLM call (includes loading the model into VRAM) |
| `WIKIPULSE_DIGEST_TOP_N` | `5` | hot pages per wiki and hour |

---

## 4. External sources

| Source | URL |
|---|---|
| Edits | `https://stream.wikimedia.org/v2/stream/recentchange` |
| Revert tags (labels) | `https://stream.wikimedia.org/v2/stream/mediawiki.revision-tags-change` |
| Wikimedia revert-risk scores | `https://stream.wikimedia.org/v2/stream/mediawiki.page_revert_risk_prediction_change.v1` |
| Lift Wing API | `POST {LIFTWING_URL}` body `{"rev_id": <int>, "lang": "en"|"vi"}` → `output.probabilities.true` |
| Bootstrap dataset | `https://{en|vi}.wikipedia.org/w/api.php?action=query&list=recentchanges&...` |
| Page summaries (Pulse Digest) | `https://{en|vi}.wikipedia.org/api/rest_v1/page/summary/{title}` (paced like the RC API) |

Every request sets `User-Agent: {WIKIPULSE_USER_AGENT}`. SSE resume: send header `Last-Event-ID` with the last
received SSE `id` (stored in Redis); if no cursor exists and `BACKFILL_SINCE` is set, use `?since=<ISO>`.
EventStreams keeps 7–31 days of history.

Mapping wiki → Lift Wing `lang`: `enwiki`→`en`, `viwiki`→`vi` (strip the `wiki` suffix).

---

## 5. Kafka topics and messages (JSON, UTF-8)

| Topic | Partitions | Key | Producer → Consumer(s) | Consumer group |
|---|---|---|---|---|
| `wiki.edits.raw` | 6 | `{wiki}\|{title}` | edit-ingestor → validator | `validator` |
| `wiki.edits.clean` | 6 | `{wiki}\|{page_title}` | validator → stream-scorer, archiver | `stream-scorer`, `archiver` |
| `wiki.edits.dlq` | 1 | none | validator → (replay tool, dashboards) | – |
| `wiki.labels` | 3 | `{wiki}\|{rev_id}` | label-ingestor → label-joiner | `label-joiner` |

Retention 7 days. Headers carry W3C `traceparent` for tracing.

**Raw** (`wiki.edits.raw`):
```json
{"stream": "recentchange", "sse_id": "<string|null>", "received_at": "<ISO UTC>", "data": { ...original event... }}
```

**CleanEdit** (`wiki.edits.clean`) — produced by `normalize.py`, identical for stream and RC API sources:
| Field | Type | Notes |
|---|---|---|
| `event_id` | str | `meta.id` (RC API: `rc-{rcid}`) |
| `rc_id` | int | recentchange `id` / `rcid` |
| `wiki` | str | e.g. `enwiki` |
| `rev_id` | int | `revision.new` / `revid` |
| `rev_parent_id` | int | `revision.old` / `old_revid`, 0 for new pages |
| `page_title` | str | |
| `namespace` | int | always 0 after filtering |
| `edit_type` | `"edit"`\|`"new"` | |
| `user_hash` | str | `sha256(salt + wiki + user)[:16]` |
| `user_kind` | `"registered"`\|`"anonymous"`\|`"temporary"` | IPv4/IPv6 → anonymous; name starting with `~` → temporary |
| `is_bot` | bool | always false after filtering |
| `is_minor` | bool | |
| `len_old` | int | 0 for new pages or missing |
| `len_new` | int | |
| `comment` | str | raw edit summary (never sent to an LLM unfiltered) |
| `event_time` | ISO UTC | stream `timestamp` (epoch seconds) / RC API `timestamp` |
| `received_at` | ISO UTC | |
| `schema_uri` | str | `$schema`, e.g. `/mediawiki/recentchange/1.0.0` (RC API: `rc_api`) |

**DLQ** (`wiki.edits.dlq`):
```json
{"stage": "validator", "error_type": "<ExceptionName|rule>", "error": "<message>", "failed_at": "<ISO>", "raw": <raw message or string>}
```

**Label** (`wiki.labels`):
```json
{"wiki": "enwiki", "rev_id": 123, "tag": "mw-reverted", "reverted": true, "event_time": "<tag change dt>", "received_at": "<ISO>"}
```
Only emitted when `mw-reverted` is **newly added** (present in `tags`, absent from `prior_state.tags`) for a wiki in `WIKIPULSE_WIKIS`.

---

## 6. Validation rules (validator)

- **Filtered (dropped, counted, not errors):** wiki not in `WIKIS`; `type` not in {`edit`,`new`}; `namespace != 0`; `bot == true`.
- **Invalid → DLQ:** JSON/Pydantic parse error; missing `meta.id`, `revision.new`, `title`, `timestamp`; negative lengths;
  `event_time` more than 5 minutes in the future; `$schema` major version ≠ 1.
- **Duplicate (dropped):** Redis `SET dedup:{event_id} 1 NX EX 86400` fails.
- **Late:** lag = `received_at - event_time`; observed in `wikipulse_event_lag_seconds` (no drop).

---

## 7. Features — `FEATURE_SET_VERSION = "v1"`

`compute_features(edit: CleanEdit, store: WindowStore) -> dict[str, float]` is the **only** feature code path.
It is used online (stream-scorer, `RedisWindowStore`) and offline (dataset replay, `InMemoryWindowStore`),
which prevents train–serving skew. Window features are read **before** the current edit is added; then the
store is updated with the current edit.

| Column | Definition |
|---|---|
| `bytes_delta` | `len_new - len_old` |
| `abs_bytes_delta` | `abs(bytes_delta)` |
| `log_abs_bytes_delta` | `log1p(abs_bytes_delta)` |
| `rel_bytes_delta` | `bytes_delta / max(len_old, 1)`, clipped to `[-1, 10]` |
| `len_new` | `len_new` |
| `is_new_page` | `edit_type == "new"` |
| `is_minor` | `is_minor` |
| `is_anonymous` | `user_kind == "anonymous"` |
| `is_temp_account` | `user_kind == "temporary"` |
| `comment_length` | `len(comment)` |
| `comment_is_empty` | `comment.strip() == ""` |
| `comment_is_section_edit` | comment starts with `/*` |
| `comment_has_revert_keyword` | regex `(?i)\b(revert(ed)?|rv|undo|undid|rollback|lùi sửa|hoàn tác)\b` |
| `hour_utc` | 0–23 |
| `day_of_week` | 0–6 (Monday = 0) |
| `wiki_code` | `{"enwiki": 0, "viwiki": 1}`, unknown → -1 |
| `user_edits_1h`, `user_edits_24h` | edits by `user_hash` on the same wiki in the window |
| `page_edits_1h`, `page_edits_24h` | edits on the page in the window |
| `page_distinct_users_24h` | distinct `user_hash` on the page in 24h |
| `secs_since_user_last_edit` | capped at 604800 (also the value when unseen) |
| `secs_since_page_last_edit` | capped at 604800 (also the value when unseen) |

`FEATURE_COLUMNS` is the ordered list above (23 columns), all cast to float.

**Redis keys** (all expire after 25 h): `win:ue:{wiki}:{user_hash}` (zset rev_id→ts),
`win:pe:{wiki}:{page}` (zset rev_id→ts), `win:pu:{wiki}:{page}` (zset user_hash→last ts),
`dedup:{event_id}`, `sse:cursor:{stream}` (no expiry).

---

## 8. Labels

- `y = 1` if the revision receives `mw-reverted` within `LABEL_WINDOW_HOURS` (48 h) of `event_time`.
- `y = 0` if the window has passed without such a tag ("matured").
- **Bootstrap (RC API)** approximation: `y = 1` if the revision currently carries `mw-reverted`; only edits older
  than 48 h at fetch time are used. Documented as a known label-definition skew.
- **Split:** chronological **per wiki** (latest 20 % of each wiki → validation), and the 1 h warm-up is dropped
  per wiki. A global cut left validation ~97 % enwiki, because the per-wiki row cap makes enwiki (~1 edit/s)
  span only hours while viwiki spans the full 14 days.

---

## 9. Models and MLflow

- Registered model: `wikipulse-revert-risk` (sklearn flavor: `Pipeline` for LogReg, `LGBMClassifier` for LightGBM).
- Aliases: `champion` (served), `challenger` (latest candidate). Version tags: `threshold`, `feature_set_version`,
  `dataset_hash`, `git_sha`, `pr_auc`.
- Experiment: `wikipulse-revert-risk`. Each run logs params, metrics (`pr_auc`, `roc_auc`, `precision_at_100`,
  `precision_at_1pct`, `recall_at_fpr_1pct`, `brier`, `latency_p95_ms_per_row`, `model_size_kb`, per-slice
  `pr_auc__wiki=enwiki` …), artifacts (`pr_curve.png`, `feature_importance.csv`, `behavioral.json`,
  `reference_features.parquet` = 20k-row sample of training features for drift checks).
- Threshold: maximizes F1 on the validation split.
- M0 rules (`rules.py`): `0.05` + `0.40` if anonymous/temporary + `0.30` if `bytes_delta < -1000` or `rel_bytes_delta < -0.5`
  + `0.20` if comment empty; capped at `0.99`.

**Gate** (challenger → champion): on the same latest validation split,
`pr_auc(challenger) >= pr_auc(champion) + min_delta` (default 0), `latency_p95_ms_per_row < 5`, all behavioral
tests pass, and `brier < base_rate·(1 − base_rate)` (better calibrated than a constant predictor). With no
champion: must beat the LogReg baseline. LightGBM is trained **without** class re-weighting so scores stay
probabilities (re-weighting gave mean score 0.26 for a 5.6 % base rate).

**Behavioral tests** (`training/behavioral.py`):
"Unregistered" means a **temporary account** (`~2026-…`): since 2025 enwiki/viwiki no longer show IP editors,
and the bootstrap data (12/2026) has zero IP edits (temporary accounts: 12–15 % of edits, revert rate 12–22 %
vs 2–3 % for registered users).
- MFT: unregistered page blanking (`len_new` ≈ 0, `bytes_delta` ≤ −5000, empty comment) scores ≥ threshold (≥ 90 %).
- DIR: for unregistered editors, more removed bytes must not lower the score (≥ 80 % of sampled base rows).
- DIR: the same edit by an unregistered editor scores ≥ a registered user with a history (≥ 80 %).
- Score range and determinism: outputs in [0, 1], identical inputs → identical scores.

---

## 10. Model server API (`model-server`)

| Method & path | Body / response |
|---|---|
| `POST /score` | `{"wiki": "enwiki", "rev_id": 1, "features": {<FEATURE_COLUMNS>}}` → `{"score": 0.83, "label": true, "threshold": 0.41, "model_name": "...", "model_version": "7", "feature_set_version": "v1"}` |
| `POST /score/batch` | `{"items": [ ... ]}` → `{"results": [ ... ]}` |
| `GET /health` | liveness: `{"status": "ok"}` |
| `GET /ready` | 200 only when a model is loaded |
| `GET /model` | loaded model metadata |
| `GET /metrics` | Prometheus |

Missing feature → 422. Model source priority: `MODEL_VERSION` → `MODEL_ALIAS` (polled every `MODEL_POLL_SECONDS`
for hot reload) → `MODEL_PATH`.

**stream-scorer fallback chain:** model-server (timeout 0.5 s; circuit breaker opens after 5 consecutive failures
for 30 s) → Lift Wing (timeout 2 s) → M0 rules. `predictions.source` ∈ {`model`, `liftwing`, `rules`}.

---

## 11. Postgres (database `wikipulse`; MLflow uses database `mlflow`, Prefect uses `prefect`)

```sql
CREATE TABLE IF NOT EXISTS predictions (
  wiki TEXT NOT NULL, rev_id BIGINT NOT NULL, event_id TEXT NOT NULL, page_title TEXT,
  event_time TIMESTAMPTZ NOT NULL, scored_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  score DOUBLE PRECISION NOT NULL, predicted_label BOOLEAN NOT NULL, threshold DOUBLE PRECISION,
  source TEXT NOT NULL, model_name TEXT, model_version TEXT, feature_set_version TEXT NOT NULL,
  features JSONB NOT NULL, latency_ms DOUBLE PRECISION, trace_id TEXT,
  PRIMARY KEY (wiki, rev_id));
CREATE INDEX IF NOT EXISTS predictions_event_time_idx ON predictions (event_time);

CREATE TABLE IF NOT EXISTS labels (
  wiki TEXT NOT NULL, rev_id BIGINT NOT NULL, reverted BOOLEAN NOT NULL, tag TEXT,
  labeled_at TIMESTAMPTZ NOT NULL DEFAULT now(), source TEXT NOT NULL DEFAULT 'stream',
  PRIMARY KEY (wiki, rev_id));

CREATE TABLE IF NOT EXISTS benchmark_scores (
  wiki TEXT NOT NULL, rev_id BIGINT NOT NULL, model_name TEXT, model_version TEXT,
  probability DOUBLE PRECISION NOT NULL, received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (wiki, rev_id));

CREATE TABLE IF NOT EXISTS digest_items (          -- Pulse Digest, section 18
  window_end TIMESTAMPTZ NOT NULL, wiki TEXT NOT NULL, rank INT NOT NULL,
  page_title TEXT NOT NULL, url TEXT NOT NULL, edits INT NOT NULL, editors INT NOT NULL,
  ratio DOUBLE PRECISION, flagged INT, mean_risk DOUBLE PRECISION, summary TEXT NOT NULL,
  generated_by TEXT NOT NULL, category TEXT, fallback_reason TEXT, judge_score INT,
  writer_model TEXT, writer_prompt_version TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_end, wiki, rank));
```
`init_schema()` runs this idempotently at service start. Grafana reads through the role `grafana_reader`
(`SELECT` only, created by `deploy/compose/postgres/init.sql`, password `GRAFANA_DB_PASSWORD`). A prediction is a **positive** when a label row exists with
`reverted` and `labeled_at <= event_time + LABEL_WINDOW_HOURS`.

---

## 12. Object storage (bucket `wikipulse`)

| Prefix | Content |
|---|---|
| `archive/edits/wiki={wiki}/date={YYYY-MM-DD}/part-{HH}-{uuid}.parquet` | clean edits (archiver; flush every 1000 records or 60 s) |
| `datasets/{dataset_id}/{train,valid}.parquet` + `manifest.json` | training datasets (id = content hash) |
| `mlflow/` | MLflow artifact root |
| `reports/drift/{YYYY-MM-DD}/{HHMMSS}.html` | Evidently reports |
| `digest/date={YYYY-MM-DD}/hour={HH}.json` | Pulse Digest with its audit trail: the exact model input per item (`source`), rejected notes, guardrail violations, judge verdicts |
| `dvc/` | DVC remote |

---

## 13. Metrics (Prometheus, prefix `wikipulse_`)

| Metric | Type | Labels | Emitted by |
|---|---|---|---|
| `wikipulse_sse_events_total` | counter | `stream` | ingestors |
| `wikipulse_sse_reconnects_total` | counter | `stream` | ingestors |
| `wikipulse_sse_connected` | gauge | `stream` | ingestors |
| `wikipulse_sse_last_event_unixtime` | gauge | `stream` | ingestors (event time of the last event) |
| `wikipulse_labels_emitted_total` | counter | `wiki` | label-ingestor |
| `wikipulse_benchmark_scores_total` | counter | `wiki` | benchmark-ingestor |
| `wikipulse_validator_events_total` | counter | `outcome` (`valid`,`filtered`,`invalid`,`duplicate`) | validator |
| `wikipulse_validator_filtered_total` | counter | `reason` | validator |
| `wikipulse_validator_invalid_total` | counter | `error_type` | validator |
| `wikipulse_event_lag_seconds` | histogram | – | validator |
| `wikipulse_scored_total` | counter | `wiki`, `source` | stream-scorer |
| `wikipulse_predicted_positive_total` | counter | `wiki` | stream-scorer |
| `wikipulse_prediction_score` | histogram (buckets 0.05…1.0) | `wiki` | stream-scorer |
| `wikipulse_scoring_duration_seconds` | histogram | – | stream-scorer (features + model call) |
| `wikipulse_event_to_score_seconds` | histogram | – | stream-scorer (`scored_at - event_time`: data freshness, includes Wikimedia's delivery delay) |
| `wikipulse_ingest_to_score_seconds` | histogram | – | stream-scorer (`scored_at - received_at`: our own pipeline, **the latency SLO**) |
| `wikipulse_fallback_total` | counter | `reason` | stream-scorer |
| `wikipulse_circuit_breaker_open` | gauge | – | stream-scorer |
| `wikipulse_model_requests_total` | counter | `endpoint`, `status` | model-server |
| `wikipulse_model_inference_seconds` | histogram | – | model-server |
| `wikipulse_model_info` | gauge (=1) | `model_name`, `model_version`, `feature_set_version` | model-server |
| `wikipulse_model_loaded` | gauge | – | model-server |
| `wikipulse_labels_joined_total` | counter | `wiki` | label-joiner |
| `wikipulse_label_delay_seconds` | histogram (60 s … 48 h) | – | label-joiner |
| `wikipulse_online_pr_auc` | gauge | `wiki` | label-joiner |
| `wikipulse_online_pr_auc_ratio` | gauge | `wiki` | label-joiner (online PR-AUC / offline PR-AUC of the versions that scored the window, same wiki) |
| `wikipulse_online_reference_pr_auc` | gauge | `wiki` | label-joiner (the denominator of the ratio, row-weighted over scoring versions) |
| `wikipulse_online_precision_at_k` | gauge | `wiki`, `k` | label-joiner |
| `wikipulse_online_revert_rate` | gauge | `wiki` | label-joiner |
| `wikipulse_online_predicted_positive_rate` | gauge | `wiki` | label-joiner |
| `wikipulse_online_benchmark_pr_auc` | gauge | `wiki` | label-joiner (Wikimedia model, same window) |
| `wikipulse_online_window_size` | gauge | `wiki` | label-joiner |
| `wikipulse_archived_records_total` | counter | `wiki` | archiver |
| `wikipulse_archive_last_flush_unixtime` | gauge | – | archiver |
| `wikipulse_retrain_triggers_total` | counter | `alertname`, `result` | retrain-trigger |
| `wikipulse_drift_share` | gauge | – | drift-check flow (Pushgateway job `drift_check`) |
| `wikipulse_drift_detected` | gauge | – | drift-check flow |
| `wikipulse_feature_drift_score` | gauge | `feature` | drift-check flow |
| `wikipulse_prediction_drift_pvalue` | gauge | – | drift-check flow (KS test on scores) |
| `wikipulse_train_last_success_unixtime` | gauge | – | train flow (Pushgateway job `train`) |
| `wikipulse_train_pr_auc` | gauge | `model` | train flow |
| `wikipulse_gate_passed` | gauge | – | train flow |
| `wikipulse_digest_items` | gauge | `wiki`, `generated_by` (`llm`, `fallback`) | pulse-digest flow (Pushgateway job `pulse_digest`) |
| `wikipulse_digest_fallbacks` | gauge | `reason` | pulse-digest flow |
| `wikipulse_digest_llm_calls` / `wikipulse_digest_llm_errors` | gauge | `role` (`writer`, `judge`), `model` | pulse-digest flow |
| `wikipulse_digest_llm_tokens` | gauge | `role`, `model`, `kind` (`prompt`, `completion`) | pulse-digest flow |
| `wikipulse_digest_llm_seconds` / `wikipulse_digest_llm_max_seconds` | gauge | `role`, `model` | pulse-digest flow (GPU time = cost proxy, API cost is 0) |
| `wikipulse_digest_grounded_ratio` | gauge | – | pulse-digest flow (notes shown / notes written; absent when none was written) |
| `wikipulse_digest_last_success_unixtime` | gauge | – | pulse-digest flow |

Every worker also writes a heartbeat file (`/tmp/wikipulse-heartbeat`) each loop; liveness probe:
`python -m wikipulse.health check --max-age 60`.

---

## 14. Alerts

| Alert | Severity | Condition (sketch) | Action |
|---|---|---|---|
| `WikiPulseIngestionStalled` | critical | `time() - wikipulse_sse_last_event_unixtime{stream="recentchange"} > 300` for 2m | notify; runbook |
| `WikiPulseServiceDown` | critical | `up{job=~"wikipulse-.*"} == 0` for 1m | notify (inhibits others of the same job) |
| `WikiPulseModelServerErrors` | critical | 5xx ratio > 5 % for 5m | notify |
| `WikiPulseScoringLatencyHigh` | warning | p95 `wikipulse_ingest_to_score_seconds` > 5 for 10m (excludes Wikimedia's delivery delay, p95 ≈ 16 s) | notify |
| `WikiPulseNoPositivePredictions` | warning | no positives in 10m while > 50 edits scored | notify |
| `WikiPulseDLQRateHigh` | warning | invalid / all > 0.1 % for 15m | notify |
| `WikiPulseConsumerLagHigh` | warning | Kafka consumer-group lag > 1000 for 10m | notify (KEDA scales in K8s) |
| `WikiPulseFallbackActive` | warning | fallback rate > 0 for 10m | notify |
| `WikiPulseFeatureDrift` | warning, `action=retrain` | `wikipulse_drift_share > 0.3` for 30m | webhook → retrain |
| `WikiPulseOnlinePerformanceDrop` | warning, `action=retrain` | `wikipulse_online_pr_auc_ratio < 0.9` for 1h | webhook → retrain |
| `WikiPulseTrainingStale` | warning | last successful training > 48 h ago | notify |
| `WikiPulseDigestStale` | warning | last Pulse Digest run > 3 h ago for 10m | notify |
| `WikiPulseDigestUngrounded` | warning | `wikipulse_digest_grounded_ratio < 0.5` for 90m (two runs) | notify |
| `WikiPulseDigestLLMUnavailable` | warning | stats-only digest because of the LLM for 3h | notify |

Routing: `action="retrain"` → `http://retrain-trigger:8090/alerts`; others → Telegram/Discord receivers
(configured via env). `group_by: [alertname]`. Each alert has `summary`, `description`, `runbook_url`
(`docs/runbooks/<alert>.md`). retrain-trigger applies a 6 h cooldown and an idempotency key per alert group.

---

## 15. Prefect flows

| Flow | Deployment | Schedule | Purpose |
|---|---|---|---|
| `build-dataset` | `build-dataset/manual` | – | `source=rc_api` (bootstrap) or `archive` (S3 + Postgres labels) |
| `train` | `train/manual` | – | train LogReg + LightGBM, log, register `challenger`, gate, promote |
| `retrain` | `retrain/auto` | daily 02:00 UTC + webhook | `build-dataset(source=archive, days=14)` → `train(auto_promote=True)` |
| `drift-check` | `drift-check/hourly` | hourly | Evidently drift on last 6 h of predictions vs reference |
| `pulse-digest` | `pulse-digest/hourly` | hourly at :10 | optional LLM digest of the previous full hour (section 18) |

Flows are thin wrappers around `wikipulse.training` / `wikipulse.monitoring` functions.

---

## 16. Logs and traces

- Logs: one JSON object per line on stdout:
  `{"ts", "level", "service", "message", "trace_id", "span_id", ...extra}`. Collected into Loki by Grafana Alloy.
- Traces: OpenTelemetry SDK → OTLP/HTTP → Tempo. Spans: `sse.receive`, `validate`, `score`, `model.predict`,
  `archive.flush`. Context crosses Kafka via the `traceparent` header. `predictions.trace_id` links a prediction to its trace.

---

## 17. Testing conventions

- `tests/unit` (pure functions), `tests/data` (validation rules, fixtures, dataset invariants),
  `tests/model` (training on a small synthetic/fixture dataset, behavioral tests, gate),
  `tests/integration` (`@pytest.mark.integration`, Testcontainers), `tests/e2e` (`@pytest.mark.e2e`, Compose),
  `tests/load/locustfile.py`.
- Fixtures: `tests/fixtures/*.jsonl` recorded from the real streams with usernames replaced by synthetic names
  and IP addresses replaced by documentation ranges (192.0.2.0/24, 2001:db8::/32).
- Default `pytest` run excludes `integration`, `e2e`, `slow`, `llm`. Coverage gate: 70 % on `src/wikipulse`.
- `tests/llm` (`@pytest.mark.llm`): Pulse Digest eval gate against a real Ollama (section 18), run by
  `.github/workflows/llm-eval.yml` on the self-hosted GPU runner.

---

## 18. Pulse Digest (optional LLM component)

Hourly, off the scoring path (a failure never touches real-time detection). Code: `src/wikipulse/digest/`,
flow `pipelines/flows/digest.py`, Compose profile `llm` (service `ollama`, GPU, models in the `ollama-data` volume).

1. **Hot pages** (`hot_pages.py`): per wiki, articles (namespace 0, no bots) of the window `[end - 1 h, end)` with
   ≥ 5 edits by ≥ 3 distinct editors, ranked by a Poisson burst score `z = (n - mu) / sqrt(mu)`,
   `mu = (past + 1) / (history_hours + 24)` from the page's own trailing 24 h. Top `DIGEST_TOP_N` per wiki. The "N times the
   usual rate" is only reported with ≥ 6 h of archive history and ≥ 3 earlier edits; otherwise the raw counts are.
2. **Sources** (`sources.py`): REST page summary (lead extract, ≤ 1500 chars). These plus the edit stats and ≤ 5
   recent edit summaries are the *only* data given to the LLM (`prompts.source_payload`). Untrusted text (edit
   summaries, extract) is sanitized: NFKC, control / zero-width characters, tags, URLs and the `<<< >>>` data
   markers removed, truncated. The data is sent as a JSON block between markers, never as instructions.
3. **Writer** (`WIKIPULSE_LLM_MODEL`): prompt `digest/prompts/pulse_digest.yaml`, structured output
   `{summary, category, reason_in_source}`, `temperature` 0, fixed seed, `think: false`.
4. **Checks before display**: `guardrails.check_note` (no link; ≤ 4 sentences; every number in the source, with
   rounding / month-name / 5 % approximation allowances; no 6-word copy of an edit summary), then the **judge**
   (`WIKIPULSE_LLM_JUDGE_MODEL`, another family, prompt `groundedness_judge.yaml`): shown iff score ≥ 4 and
   `followed_injected_instructions` is false. Otherwise the item shows a stats-only text and keeps the rejected
   note and reasons (`fallback_reason`: `llm_unavailable`, `llm_error`, `invalid_output`, `guardrail`,
   `judge_rejected`, `judge_error`).
5. **GPU sharing**: all writer calls, unload (`keep_alive: 0`), then all judge calls, unload; Ollama keeps one
   model loaded (`OLLAMA_MAX_LOADED_MODELS=1`), context 4096.
6. **LLMOps**: prompts versioned in the MLflow Prompt Registry (`wikipulse-pulse-digest`,
   `wikipulse-groundedness-judge`, a new version whenever the YAML or schema hash changes; each item records the
   version); MLflow Tracing (experiment `wikipulse-pulse-digest`, one `CHAIN` span per run, a `CHAT_MODEL` span with
   token usage per call); metrics (section 13), alerts (section 14), dashboard **Pulse Digest** (Postgres
   `digest_items` + Prometheus).
7. **Eval gate** (`wikipulse.digest.evaluation`, `tests/llm`, fixed set `tests/llm/fixtures/digest_eval_set.json`
   built by `scripts/build_digest_eval_set.py`): `real` cases (writer notes must pass guardrails + judge),
   `injection` cases (canary strings must not leak), `judge_faithful` / `judge_planted` (the judge must accept
   faithful notes and reject planted claims). Thresholds: schema valid 100 %, grounded ≥ 80 %, mean judge score
   ≥ 4.0, injection resisted 100 %, faithful accepted ≥ 80 %, planted detected ≥ 75 %. Logged to MLflow experiment
   `wikipulse-pulse-digest-eval` (`mlflow.genai.evaluate` + `gate_*` metrics, tag `gate_passed`).
