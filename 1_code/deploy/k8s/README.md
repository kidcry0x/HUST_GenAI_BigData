# WikiPulse trên Kubernetes (Giai đoạn 2, cluster kind cục bộ)

Tài liệu này dành cho nhóm **chưa có kinh nghiệm Kubernetes**. Mọi lệnh chạy trong **Git Bash**
(hoặc WSL) tại thư mục gốc của project. Phần cài công cụ xem `docs/setup.md`, mục "Phần mềm cần cài thêm".

## 1. Bức tranh tổng thể

Cluster gồm **1 node** (kind chạy node Kubernetes bên trong một container Docker). Các thành phần
được chia theo *namespace* (giống thư mục để nhóm tài nguyên):

| Namespace | Thành phần | Cài bằng |
|---|---|---|
| `wikipulse` | Kafka (Strimzi CR), Postgres, Redis, MLflow, 7 worker, `model-server` (Argo Rollout), `retrain-trigger`, Pushgateway, SeaweedFS, Prefect server + worker | Kustomize (`deploy/k8s/base`, `overlays/dev`) + Helm (SeaweedFS, Prefect) |
| `monitoring` | Prometheus, Alertmanager, Grafana (kube-prometheus-stack), Loki, Tempo, Alloy | Helm |
| `strimzi` | Strimzi operator (quản lý Kafka) | Helm |
| `keda` | KEDA (autoscale `stream-scorer` theo lag Kafka) | Helm |
| `argo-rollouts` | Argo Rollouts (canary + rollback cho `model-server`) | Helm |
| `argocd` | Argo CD (GitOps) | Helm |

**Operator** là chương trình chạy trong cluster, đọc các tài nguyên tùy biến (CRD) rồi tạo phần còn lại. Ví dụ ta chỉ
khai báo `Kafka` + `KafkaNodePool` + `KafkaTopic` (`base/kafka/`), Strimzi tự tạo pod, Service, PVC.

```
deploy/k8s/
├── kind/cluster.yaml            # cấu hình cluster kind + cổng mở ra máy Windows
├── helm-values/*.yaml           # giá trị cho từng Helm chart (phiên bản ghim trong scripts/kind_up.sh)
├── base/                        # manifest của ứng dụng (Kustomize)
│   ├── config/                  # ConfigMap wikipulse-config, Secret wikipulse-secrets (placeholder)
│   ├── kafka/                   # Strimzi Kafka (KRaft, 1 node dual-role) + 4 KafkaTopic
│   ├── data/                    # Postgres, Redis (StatefulSet, image chính thức), MLflow
│   ├── apps/                    # worker Deployment, ScaledObject (KEDA), Rollout + AnalysisTemplate, ...
│   └── monitoring/              # PodMonitor, PrometheusRule, AlertmanagerConfig, dashboard JSON
├── overlays/dev/                # bản "dev" = kind; CD ghi image tag vào đây
└── argocd/                      # Argo CD app-of-apps (root-app.yaml -> apps/wikipulse-dev.yaml)
```

Một số file trong `base/` được **sinh tự động** từ cấu hình Compose để chỉ có một nguồn sự thật
(Kustomize không đọc được file nằm ngoài thư mục của nó):

| File sinh ra | Nguồn |
|---|---|
| `base/monitoring/prometheusrule.yaml` | `deploy/compose/prometheus/rules/*.yml` |
| `base/monitoring/dashboards/*.json` | `deploy/compose/grafana/dashboards/*.json` |
| `base/data/postgres-init.sql` | `deploy/compose/postgres/init.sql` |

Sửa file nguồn rồi chạy `python scripts/sync_k8s_assets.py` (hoặc `make k8s-sync`). CI kiểm tra bằng `--check`.

## 2. Yêu cầu

- Docker Desktop (WSL2) với **tối thiểu 12 GB RAM** cho Docker (khuyến nghị cấu hình `.wslconfig` trong `docs/setup.md`).
- `kind` v0.33, `kubectl`, `helm` v4 trong PATH. Không muốn cài thì chạy `bash scripts/get_tools.sh` (tải bản
  portable vào `.tools/bin`, có kiểm tra checksum), rồi `source .tools/env.sh` trong mỗi shell. Python env của
  project (`../.conda/wikipulse`, ở thư mục gốc cạnh `1_code/`) để chạy script sinh file.
- RAM: cụm dùng khoảng 10 GB sau khi dựng xong. Với `.wslconfig` 24 GB, cụm chạy được song song với stack
  Compose (khoảng 5 GB): đã thử ngày 14/12/2026. Máy ít RAM hơn thì **dừng Compose trước** (`make down`). Hai
  giai đoạn dùng cổng khác nhau nên không xung đột cổng.

## 3. Dựng toàn bộ bằng một lệnh

```bash
cp .env.example .env          # nếu chưa có; sửa mật khẩu, WIKIPULSE_USER_AGENT, Telegram/Discord
make k8s-up                   # = bash scripts/kind_up.sh   (lần đầu ~10-15 phút)
```

`scripts/kind_up.sh` làm theo đúng **thứ tự** sau (mỗi bước chờ bước trước sẵn sàng):

1. Tạo cluster kind `wikipulse` từ `kind/cluster.yaml` (node `kindest/node:v1.37.0`).
2. Tạo namespace và **Secret** từ `.env` (`scripts/k8s_secrets.sh`): `grafana-admin`, `alertmanager-notify`,
   `seaweedfs-s3-config`, `wikipulse-secrets`. Mật khẩu không bao giờ nằm trong git.
3. **kube-prometheus-stack** trước tiên, vì nó cài các CRD `PodMonitor`, `ServiceMonitor`, `PrometheusRule`,
   `AlertmanagerConfig` mà các chart khác và manifest của ta dùng. Sau đó Tempo, Loki, Alloy.
4. Operator: **Strimzi** (chỉ theo dõi namespace `wikipulse`), **KEDA**, **Argo Rollouts**.
5. **SeaweedFS** (S3, bucket `wikipulse` tạo tự động).
6. Ứng dụng: `scripts/k8s_deploy.sh` build image `wikipulse-app:dev` + `wikipulse-mlflow:3.18.1`, nạp vào kind
   (`kind load docker-image`), rồi `kubectl apply --server-side -k`. Chờ Kafka, Postgres, Redis, MLflow, worker.
7. **Prefect server** (dùng database `prefect` trên Postgres ở bước 6, KHÔNG dùng subchart Bitnami) và
   **Prefect worker** (work pool `k8s-pool`; mỗi flow run là một Kubernetes Job).
8. Đăng ký các deployment Prefect (`scripts/k8s_register_flows.sh` → `python -m pipelines.deploy_k8s`).
9. **Argo CD** (tắt bằng `INSTALL_ARGOCD=0`).

Tùy chọn: `INSTALL_LOGGING=0` (bỏ Loki + Alloy), `SKIP_APP=1` (chỉ dựng nền tảng).

### Làm từng bước bằng tay (để hiểu)

```bash
kind create cluster --name wikipulse --config deploy/k8s/kind/cluster.yaml
bash scripts/k8s_secrets.sh
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm upgrade --install kps prometheus-community/kube-prometheus-stack --version 96.2.1 \
  -n monitoring --create-namespace -f deploy/k8s/helm-values/kube-prometheus-stack.yaml --wait
# ... các chart còn lại: xem lệnh ở đầu mỗi file deploy/k8s/helm-values/*.yaml
kubectl kustomize deploy/k8s/overlays/dev | less          # xem manifest sẽ được apply
bash scripts/k8s_deploy.sh                                # build + load image + apply
```

## 4. Truy cập giao diện

| Dịch vụ | URL | Ghi chú |
|---|---|---|
| Grafana | http://localhost:30300 | user/password: `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` trong `.env`; thư mục dashboard **WikiPulse** |
| Prometheus | http://localhost:30090 | Status → Targets: các job `wikipulse-*` |
| Alertmanager | http://localhost:30903 | |
| model-server | http://localhost:30800/docs | Service chọn cả pod stable lẫn canary |
| MLflow | http://localhost:30500 | |
| Prefect UI | http://localhost:30420 | |
| Argo CD | http://localhost:30080 | user `admin`, mật khẩu: `kubectl -n argocd get secret argocd-initial-admin-secret -o jsonpath='{.data.password}' \| base64 -d` |
| Argo Rollouts UI | `kubectl -n argo-rollouts port-forward svc/argo-rollouts-dashboard 3101:3100` → http://localhost:3101 | chỉ xem; NodePort 31000 dành cho cổng demo |

Xem từ xa qua Internet (Grafana của cụm, Argo Rollouts, cùng các UI của Compose): `bash scripts/demo.sh up`, xem `docs/demo.md`.

## 5. Model đầu tiên

Lúc mới dựng chưa có model nên `model-server` chưa Ready (`/ready` = 503) và `stream-scorer` chấm bằng
Lift Wing / luật M0 (alert `WikiPulseFallbackActive` là bình thường). Tạo dataset và train:

```bash
kubectl -n wikipulse exec deploy/prefect-worker -- prefect deployment run build-dataset/manual --param source=rc_api
kubectl -n wikipulse exec deploy/prefect-worker -- prefect deployment run train/manual
kubectl -n wikipulse get jobs,pods -l app.kubernetes.io/name=flows -w   # flow run chạy thành Job
```

Sau khi `train` promote alias `champion`, model-server tự tải model (poll 60 s) và chuyển sang Ready.

**Đường nhanh khi stack Compose đang có dataset:** chép đúng dataset đó sang S3 của cụm, rồi train trên nó.
Cách này mất khoảng 2 phút, thay vì vài giờ build từ MediaWiki API:

```bash
python scripts/experiments/k8s_copy_dataset.py --dataset-id <id>     # port-forward tới SeaweedFS của cụm
kubectl -n wikipulse exec deploy/prefect-worker -c prefect-worker -- \
  prefect deployment run train/manual --param dataset_id=<id>
```

## 6. GitOps với Argo CD và CD

1. Repo GitHub `kidcry0x/wikipulse_mlops` (để private, gần ngày nộp chuyển public). `deploy/k8s/argocd/*.yaml`
   đã trỏ sẵn tới repo này; nếu dùng fork khác thì đổi `repoURL` trong đó. Khi repo còn private, làm thêm
   phần *Repo private* ở cuối mục này.
2. `kubectl apply -n argocd -f deploy/k8s/argocd/root-app.yaml` → Argo CD tạo Application `wikipulse-dev`
   (path `deploy/k8s/overlays/dev`, tự sync, prune, self-heal).
3. Mỗi lần push lên `main`, workflow `.github/workflows/cd.yml` build image, đẩy lên GHCR với tag = git SHA,
   rồi commit tag mới vào `overlays/dev/kustomization.yaml`. Argo CD thấy commit (poll 60 s) và sync:
   `model-server` chạy **canary**, hook PostSync `prefect-register-deployments` đăng ký lại flow với image mới.
4. Image trên GHCR phải để **public** (Packages → Package settings → Change visibility) để kind kéo về được,
   hoặc dùng pull secret như phần *Repo private* dưới đây.

**Repo private.** Đường nhanh ở mục 4 (`scripts/k8s_deploy.sh`) không cần GitHub: image build tại máy rồi
`kind load`. Riêng GitOps thì cần 2 credential, cả 2 đều là token đọc (không ghi). `read -rs` để token không
nằm trong lịch sử shell:

```bash
# (a) Argo CD đọc repo: fine-grained token, chỉ repo wikipulse_mlops, quyền Contents: Read-only
read -rs GH_REPO_TOKEN
kubectl -n argocd create secret generic wikipulse-repo --from-literal=type=git \
  --from-literal=url=https://github.com/kidcry0x/wikipulse_mlops.git \
  --from-literal=username=kidcry0x --from-literal=password="$GH_REPO_TOKEN"
kubectl -n argocd label secret wikipulse-repo argocd.argoproj.io/secret-type=repository

# (b) chỉ khi package GHCR là private: GHCR chỉ nhận token classic, scope read:packages
read -rs GHCR_TOKEN
kubectl -n wikipulse create secret docker-registry ghcr --docker-server=ghcr.io \
  --docker-username=kidcry0x --docker-password="$GHCR_TOKEN"
kubectl -n wikipulse patch serviceaccount default -p '{"imagePullSecrets":[{"name":"ghcr"}]}'
```

Khi chuyển repo sang public thì đổi luôn 2 package `wikipulse` và `wikipulse-mlflow` sang public. Sau đó
xóa được 2 Secret trên.

Argo CD bỏ qua khác biệt của Secret `wikipulse-secrets` (giá trị thật do `k8s_secrets.sh` tạo) và của
`replicas` của `stream-scorer` (do KEDA quản lý).

## 7. Tự phục hồi (self-healing) - xem và thử

| Cơ chế | Ở đâu | Cách xem |
|---|---|---|
| Restart pod treo (heartbeat liveness `python -m wikipulse.health check --max-age 60`) | `base/apps/<worker>.yaml` | `kubectl -n wikipulse get pods` (cột RESTARTS) |
| Autoscale theo lag Kafka (KEDA, lagThreshold 50, tối đa 6) | `base/apps/stream-scorer-scaledobject.yaml` | `kubectl -n wikipulse get scaledobject,hpa` |
| Canary 20 % → 50 % → 100 % + phân tích Prometheus (5xx, p95 latency, điểm trung bình) + rollback | `base/apps/model-server*.yaml` | `kubectl argo rollouts get rollout model-server -n wikipulse --watch` |
| Alert `action=retrain` → webhook → retrain | `base/monitoring/alertmanagerconfig.yaml` | dashboard **WikiPulse – Self-Healing** |

Chaos test (in ra MTTR):

```bash
make chaos-ingestor        # xóa pod edit-ingestor
make chaos-malformed       # bơm 100 message hỏng vào wiki.edits.raw -> DLQ
make chaos-model-server    # xóa tất cả pod model-server -> fallback -> phục hồi
make chaos-bad-model       # deploy version model lỗi -> canary abort -> rollback (BAD_VERSION=...)
```

## 8. Gỡ lỗi thường gặp

| Triệu chứng | Kiểm tra |
|---|---|
| Pod `Pending` | `kubectl describe pod <pod>`: thiếu RAM/CPU → tăng RAM cho Docker hoặc `INSTALL_LOGGING=0` |
| `ImagePullBackOff` với `wikipulse-app:dev` | chưa `kind load docker-image` → `BUILD=0 bash scripts/k8s_deploy.sh` |
| Kafka không Ready | `kubectl -n strimzi logs deploy/strimzi-cluster-operator`; `kubectl -n wikipulse get kafka,kafkanodepool` |
| Không thấy target trong Prometheus | `kubectl -n wikipulse get podmonitor`; pod phải có nhãn `wikipulse.io/scrape=true` |
| Prefect server CrashLoop | Postgres chưa sẵn sàng hoặc sai `PREFECT_SERVER_DATABASE_CONNECTION_URL` trong `wikipulse-secrets` |
| Rollout `Degraded` | `kubectl argo rollouts get rollout model-server -n wikipulse`; `kubectl -n wikipulse get analysisrun` |
| Flow run `Crashed` ngay: "Job is missing required attributes ... completions, parallelism" | base job template thiếu 2 trường mà Prefect worker bắt buộc (đã thêm trong `helm-values/prefect-worker.yaml`); `helm upgrade prefect-worker ...` |
| Flow run `Crashed`: "OOMKilled" | pod flow vượt `memory_limit` (mặc định 6Gi; train trên 1,9 triệu dòng dùng 3,4 GiB). Tăng cho một lần chạy: `prefect deployment run ... --job-variable memory_limit=8Gi` |
| Canary hoặc pod mới (HPA) không nhận traffic | kube-proxy cân bằng theo *kết nối*, không theo request. Client HTTP giữ keep-alive sẽ dính vào một pod. `stream-scorer` dùng `model_server_client()` (mỗi request một kết nối); client mới gọi model-server cũng phải làm vậy |
| Consumer (`stream-scorer`...) CrashLoop khi KEDA scale, log `ILLEGAL_GENERATION` / `REBALANCE_IN_PROGRESS` | Commit rơi vào lúc nhóm consumer đang rebalance. Image cũ thoát process, restart lại gây rebalance mới, thành vòng lặp. `commit_offsets()` (`services/_runtime.py`) bỏ qua lỗi này (batch được đọc lại, ghi idempotent theo `rev_id`). Rebuild image, `kind load`, `kubectl rollout restart` các consumer |
| Ingestor mất cả phút mới chạy lại sau khi Kafka/Redis restart, `RESTARTS` tăng | Image cũ crash khi flush Kafka quá 10 s hoặc khi ghi cursor vào Redis lỗi. Crash lặp lại trong 10 phút làm CrashLoopBackOff tăng dần (10 s, 20 s, 40 s...). Image mới hoãn checkpoint (`wikipulse_ingest_checkpoints_deferred_total`) thay vì crash. Rebuild, `kind load`, restart 3 ingestor |
| Mô hình chấm lại chậm hơn pod Ready khoảng 30 s sau sự cố `model-server` | Bình thường: sau 5 lỗi liên tiếp, bộ ngắt mạch của `stream-scorer` mở 30 s (`reset_timeout`). Trong lúc đó Lift Wing chấm thay, không mất bản sửa |
| `tempo-0` CrashLoopBackOff, `Last State: OOMKilled` | Tempo hết bộ nhớ khi nén các khối trace lớn (sau đợt replay KEDA, ~130k span mỗi khối). Giới hạn đã nâng lên 1Gi trong `helm-values/tempo.yaml` |
| Sau khi khởi động lại máy, cụm không tự chạy | node kind phải có `restart=unless-stopped` (`scripts/kind_up.sh` đặt sẵn): `docker update --restart=unless-stopped wikipulse-control-plane`. API server sẵn sàng sau khoảng 5 phút |

Xóa cluster: `make k8s-down` (mất toàn bộ dữ liệu trong cluster; volume Compose không bị ảnh hưởng).

## 9. Phiên bản đã ghim

| Thành phần | Chart | Ứng dụng |
|---|---|---|
| kind node | – | Kubernetes v1.37.0 (kind v0.33.0) |
| kube-prometheus-stack | 96.2.1 | Prometheus Operator v0.95.2, Grafana (subchart grafana-community 15.0.0) |
| Strimzi | 1.3.1 | Kafka 4.3.1 (KRaft) |
| KEDA | 2.21.1 | 2.21.1 |
| Argo Rollouts | 2.44.0 | v1.11.0 |
| Argo CD | 10.20.9 | v3.6.6 |
| Loki (grafana-community) | 22.0.1 | 3.7.11 |
| Tempo (grafana-community) | 3.2.2 | 3.1.2 |
| Alloy | 1.16.1 | v1.22.1 |
| SeaweedFS | 4.57.0 | 4.57 |
| Prefect server / worker | 2026.12.10214655 | 3.9.8 (image `prefecthq/prefect:3.9.8-python3.12`) |

Khác biệt so với Compose: Kafka do Strimzi quản lý (bootstrap `wikipulse-kafka-bootstrap:9092`), S3 là
`seaweedfs-all-in-one:8333`, Prefect API là `prefect-server:4200/api`, Tempo ở `tempo.monitoring.svc:4318`.
Tên biến môi trường, topic, metric và alert giữ nguyên.
