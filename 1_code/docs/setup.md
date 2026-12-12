# Hướng dẫn cài đặt và chạy WikiPulse

Máy tham chiếu: Windows 11, 64 GB RAM, Docker Desktop (WSL2). Lệnh `make`, `bash scripts/...` chạy từ thư mục
`1_code/` trong **Git Bash** (hoặc WSL); lệnh `winget`/`scoop` chạy trong **PowerShell**.

Nguyên tắc chung: **dữ liệu, model, cache đều nằm trong thư mục project** (đã có trong `.gitignore`):

| Thư mục | Nội dung |
|---|---|
| `../.conda/wikipulse/` | Python env của project, ở thư mục gốc cạnh `1_code/` (tạo bởi `scripts/setup_env.ps1`) |
| `.cache/`, `.tools/` | cache pip/conda, temp, kết quả Locust, manifest tạm của `k8s_deploy.sh`; công cụ Kubernetes portable |
| `../2_results/` | kết quả thí nghiệm (`2_results/experiments`, đánh giá LLM `2_results/llm-eval`), dữ liệu lớn trong `2_results/data` |
| `data/` | dữ liệu DVC (raw/interim/processed) |
| Docker volume `wikipulse_*` | dữ liệu Kafka, Postgres, SeaweedFS, Prometheus..., model LLM của Ollama (`wikipulse_ollama-data`, ~15 GB) của Compose. Các volume nằm trong disk image của Docker Desktop; máy nhóm đã chuyển disk image sang ổ E: (SSD), xem mục 1.3 |

---

## 1. Phần mềm

### 1.1 Đã có sẵn trên máy

Docker Desktop 29.9 (WSL2 backend), kubectl (có sẵn kustomize), git, conda, TeX Live 2026 (latexmk), Node.js.

### 1.2 Phần mềm cần cài thêm

**Cách nhanh nhất, không cần cài và không cần quyền admin:** `bash scripts/get_tools.sh`. Script tải kind, kubectl, helm, kubeconform và kubectl-argo-rollouts dưới dạng file chạy độc lập vào `.tools/bin` của project (đã gitignore). Mỗi file đều được kiểm tra checksum do dự án gốc công bố. Sau đó, trong mỗi shell mới chạy `source .tools/env.sh`: lệnh này thêm PATH, và đặt `KUBECONFIG` cùng thư mục cache của Helm vào trong `.tools/`, nên không ghi gì vào ổ C:.

Nếu muốn cài vào hệ thống thì chạy các lệnh dưới đây trong PowerShell (winget có sẵn trên Windows 11). Phiên bản ghi trong bảng là bản đã dùng để kiểm thử; bản mới hơn cùng major vẫn dùng được.

| Công cụ | Dùng cho | Lệnh cài | Phiên bản |
|---|---|---|---|
| kind | cluster Kubernetes cục bộ (GĐ2) | `winget install --id Kubernetes.kind -e` | v0.33.0 |
| Helm | cài các chart (GĐ2) | `winget install --id Helm.Helm -e` | v4.3.3 |
| kubeconform | kiểm tra manifest (như CI) | `scoop install kubeconform` *(hoặc tải `kubeconform-windows-amd64.zip` từ GitHub releases yannh/kubeconform)* | v0.8.0 |
| GNU make | chạy `Makefile` | `winget install --id ezwinports.make -e` *(hoặc `scoop install make`, hoặc dùng make trong WSL: `sudo apt install make`)* | 4.4 |
| GitHub CLI `gh` | tạo repo, xem workflow, đăng ký runner | `winget install --id GitHub.cli -e` | v2.107.0 |
| kubectl-argo-rollouts *(tùy chọn)* | `kubectl argo rollouts get rollout ...` | tải `kubectl-argo-rollouts-windows-amd64` từ GitHub releases argoproj/argo-rollouts (v1.11.0), đổi tên thành `kubectl-argo-rollouts.exe`, đặt vào thư mục trong PATH | v1.11.0 |
| cloudflared *(tùy chọn)* | chia sẻ Grafana/demo ra Internet không cần mở port | `winget install --id Cloudflare.cloudflared -e` | mới nhất |
| Tailscale *(tùy chọn)* | xem Grafana/Prefect/MLflow từ xa, xem `docs/remote-access.md` | `winget install --id Tailscale.Tailscale -e` | mới nhất |

Scoop (nếu chưa có) - cài vào ổ D: để không chiếm ổ C:

```powershell
$env:SCOOP = "D:\Tools\scoop"; [Environment]::SetEnvironmentVariable("SCOOP", $env:SCOOP, "User")
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
irm get.scoop.sh | iex
```

**Ollama (Pulse Digest, tùy chọn): không cần cài lên Windows.** Ollama chạy thành container `ollama` (image `ollama/ollama:0.40.22`, profile `llm`, có GPU qua NVIDIA Container Toolkit của Docker Desktop). Model nằm trong volume Docker, không nằm trên ổ C:.

```bash
docker compose --profile llm up -d ollama          # server LLM, chỉ lắng nghe 127.0.0.1:11434
docker compose --profile llm up ollama-pull        # tải qwen3.5:9b (6,6 GB) + gemma4:12b (8,0 GB), một lần
docker compose exec ollama ollama list
```

Model chỉ nằm trong VRAM khi digest chạy (khoảng 30 giây mỗi giờ) và được giải phóng ngay sau đó. Nếu cần nhường GPU cho việc khác: `docker compose stop ollama`. Khi đó digest tự chuyển sang bản chỉ có số liệu (cảnh báo `WikiPulseDigestLLMUnavailable` sau 3 giờ, có thể silence).

Kiểm tra sau khi cài:

```bash
kind version; helm version; kubeconform -v; make --version; gh --version; kubectl version --client
```

### 1.3 Cấu hình WSL2 / Docker Desktop

Tạo file `%UserProfile%\.wslconfig` (giới hạn RAM cho WSL2, mặc định WSL lấy tới 50 % RAM):

```ini
[wsl2]
memory=24GB                         # máy 64 GB: Windows (GPU, IDE) vẫn còn ~39 GB
swap=8GB
swapFile=E:\\Docker\\wsl-swap.vhdx   # mặc định nằm trong %Temp% trên ổ C:

[experimental]
autoMemoryReclaim=gradual           # trả bộ nhớ đệm lại cho Windows khi VM rảnh
```

Đây là cấu hình đang dùng trên máy tham chiếu. Áp dụng bằng `docker desktop stop`, rồi `wsl --shutdown`,
rồi `docker desktop start`. Các container có `restart: unless-stopped` tự chạy lại. Kiểm tra bằng
`docker info --format '{{.MemTotal}}'` (≈ 23,5 GiB). Trong Docker Desktop → *Settings → Resources → Advanced →
Disk image location* chọn một thư mục ngoài ổ C: (máy tham chiếu: `E:\Docker\DockerDesktopWSL`).

Ngân sách RAM: Compose profile `core` có tổng memory limit ≈ 9,2 GB (`full` ≈ 10,1 GB); cluster kind cần
≈ 10-12 GB. **Không chạy cả hai cùng lúc** nếu Docker có dưới 24 GB.

---

## 2. Môi trường Python (một lần)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\setup_env.ps1
```

Script tạo `..\.conda\wikipulse` (Python 3.12) và cài `wikipulse[dev]`. Sau đó trong Git Bash:

```bash
make setup        # pip install -e .[dev] + pre-commit install + tạo .env từ .env.example
make lint typecheck test
```

---

## 3. Giai đoạn 1: Docker Compose

### 3.1 Cấu hình `.env`

```bash
cp .env.example .env
```

Sửa ít nhất:

- `WIKIPULSE_USER_AGENT`: Wikimedia yêu cầu User-Agent có thông tin liên hệ (URL repo hoặc email nhóm).
- `WIKIPULSE_USER_HASH_SALT`, `POSTGRES_PASSWORD`, `GRAFANA_ADMIN_PASSWORD`.
- `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `DISCORD_WEBHOOK_URL` (để trống giá trị placeholder thì Alertmanager vẫn chạy, chỉ gửi thất bại).
- Nếu đổi `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` thì phải sửa giống hệt trong `deploy/compose/seaweedfs/s3.json`.

### 3.2 Khởi động

```bash
make up            # profile core: Kafka, Postgres, Redis, SeaweedFS, MLflow, Prefect, 9 service, flows,
                   # Prometheus, Alertmanager, Pushgateway, Grafana, Tempo, kafka-exporter
make up-full       # thêm Loki + Alloy (log) và Evidently UI
make ps            # trạng thái + healthcheck
make logs S=edit-ingestor
```

Lần đầu build image `wikipulse-app:dev` và `wikipulse-mlflow:3.18.1` mất vài phút.

| Giao diện | URL |
|---|---|
| Grafana (dashboard WikiPulse) | http://localhost:3000 |
| Prometheus / Alertmanager / Pushgateway | http://localhost:9090 · http://localhost:9093 · http://localhost:9091 |
| MLflow | http://localhost:5000 |
| Prefect UI | http://localhost:4200 |
| model-server (Swagger) | http://localhost:18000/docs |
| Evidently UI (profile full) | http://localhost:18085 |
| Kafka từ máy host | `localhost:9094` |

### 3.3 Dữ liệu và model đầu tiên

```bash
make bootstrap-data   # flow build-dataset (source=rc_api): lấy lịch sử từ RecentChanges API
make train            # flow train: LogReg + LightGBM, gate, promote alias champion
make drift            # chạy drift-check ngay (bình thường chạy mỗi giờ)
```

Trước khi có model, `stream-scorer` dùng Lift Wing / luật M0 (alert `WikiPulseFallbackActive` là bình thường).

### 3.4 Kiểm thử

```bash
make test               # unit/data/model (không cần Docker)
make test-integration   # Testcontainers (cần Docker)
make test-e2e           # với stack đang chạy
make cov                # coverage, ngưỡng 70 %
make load-test          # Locust headless vào model-server (tests/load/locustfile.py)
TARGET=compose bash scripts/chaos/delete-ingestor-pod.sh    # chaos trên Compose, in MTTR
```

Dừng: `make down` (giữ dữ liệu) · `make down V=1` (xóa luôn volume).

---

## 4. Giai đoạn 2: Kubernetes (kind)

Chi tiết từng bước, giải thích và gỡ lỗi: **`deploy/k8s/README.md`**. Tóm tắt:

```bash
make down                 # giải phóng RAM của Compose
make k8s-up               # cluster kind + toàn bộ chart + app (scripts/kind_up.sh)
kubectl -n wikipulse get pods
make k8s-deploy           # sau khi sửa code: build lại, nạp image vào kind, apply
make chaos-bad-model      # demo canary + rollback, in MTTR
make k8s-down             # xóa cluster
```

GitOps (sau khi đẩy repo lên GitHub `kidcry0x/wikipulse_mlops`): chạy
`kubectl apply -n argocd -f deploy/k8s/argocd/root-app.yaml`; từ đó mỗi lần merge vào `main`, workflow CD
build image lên GHCR, cập nhật tag trong `deploy/k8s/overlays/dev` và Argo CD tự đồng bộ.

---

## 5. CI/CD (GitHub Actions)

| Workflow | Khi nào | Nội dung |
|---|---|---|
| `ci.yml` | mỗi PR, push `main` | ruff, mypy, pytest + coverage ≥ 70 %, integration (Testcontainers), build image, kiểm tra Compose/Prometheus/Alertmanager/Alloy, kubeconform + helm lint |
| `cd.yml` | push `main` | build + push GHCR (tag = git SHA), commit tag vào `deploy/k8s/overlays/dev` |
| `e2e.yml` | hằng đêm + chạy tay | smoke test Compose (hoặc kind khi chọn `target=kind`) |
| `llm-eval.yml` | push `main` (đổi prompt/digest) + chạy tay | eval Pulse Digest trên self-hosted runner `[self-hosted, gpu]`; **không bao giờ chạy cho pull request** |

Self-hosted runner có GPU (tùy chọn): GitHub → *Settings → Actions → Runners → New self-hosted runner*, thêm
nhãn `gpu`. Đặt thư mục làm việc của runner trên ổ D:. Repo sẽ chuyển public trước ngày nộp, nên KHÔNG bật
workflow nào khác chạy trên runner này.

Repo đang private: GitHub Actions dùng hạn mức của gói Free (khoảng 2.000 phút Linux/tháng). Một lần push
tốn khoảng 15–20 phút (CI + CD), `e2e.yml` chạy hằng đêm tốn thêm. Nếu sắp hết, tắt tạm workflow E2E:
tab *Actions → E2E → … → Disable workflow*. Repo public thì không tính phút.

Kiểm tra cục bộ giống CI (không cần cluster):

```bash
python scripts/sync_k8s_assets.py --check
kubectl kustomize deploy/k8s/overlays/dev | kubeconform -strict -summary -ignore-missing-schemas \
  -schema-location default \
  -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
docker compose --env-file .env.example config -q
pre-commit run --all-files
```
