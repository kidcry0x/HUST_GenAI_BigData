# Nghiên cứu & đề xuất đề tài — Đồ án môn Vận hành hệ thống học máy (MLOps)

> Tổng hợp từ 4 hướng nghiên cứu song song (rubric chấm điểm, dataset/model ML, ý tưởng GenAI/LLMOps, công cụ & môi trường), cập nhật ngày 08/12/2026.
> Nguyên tắc chọn: **đề tài nặng phần vận hành** — model chỉ cần "đủ tốt", điểm nằm ở pipeline, tự động hóa, giám sát và vòng lặp retrain.

---

## 1. Một đồ án MLOps điểm cao cần gì

### 1.1 Rubric tham khảo cụ thể nhất: DataTalksClub MLOps Zoomcamp (tối đa 33 điểm)

| Tiêu chí | Điểm | Điều kiện để đạt tối đa |
|---|---|---|
| Mô tả bài toán | 0/1/2 | Mô tả rõ vấn đề, mục tiêu |
| Cloud | 0/2/4 | Chạy trên cloud **và** có IaC (Terraform); chỉ local/LocalStack/K8s = 2 |
| Experiment tracking + model registry | 0/2/4 | Dùng **cả hai** |
| Workflow orchestration | 0/2/4 | Pipeline được deploy đầy đủ (Prefect/Airflow…) |
| Deployment | 0/2/4 | Container hóa, deploy được lên cloud |
| Monitoring | 0/2/4 | Có **cảnh báo hoặc workflow có điều kiện** (retrain, đổi model) — chỉ tính metric thì 2/4 |
| Reproducibility | 0/2/4 | Chạy được theo hướng dẫn, pin version mọi dependency |
| Best practices | tối đa 7 | Unit test (1), integration test (1), linter/formatter (1), Makefile (1), pre-commit (1), CI/CD (2) |

Nguồn: https://github.com/DataTalksClub/mlops-zoomcamp/blob/main/07-project/README.md

### 1.2 Checklist theo vòng đời (M = bắt buộc để điểm cao, B = điểm cộng)

- **Dữ liệu:** M — dataset thật, có lineage; pipeline chạy không cần tương tác; versioning (DVC); validation (schema, phát hiện drift). B — feature store, streaming (Kafka).
- **Huấn luyện / thực nghiệm:** M — script + config (không train trong notebook); baseline + ≥2 model; so sánh cả accuracy lẫn chi phí train, latency, kích thước model; experiment tracking + registry; chỉ đăng ký model khi qua quality gate. B — hyperparameter sweep.
- **CI/CD/CT:** M — pipeline train được orchestrate; test code + data + model; lint, Makefile, pre-commit, CI mỗi lần push. B — PR tự chạy eval và comment kết quả; staging/canary/production.
- **Serving:** M — API container hóa, có test API. B — load test (p50/p95), chuyển model không downtime, A/B hoặc canary.
- **Monitoring:** M — giám sát **3 lớp**: sức khỏe service, chất lượng model, drift dữ liệu; có dashboard; có alert. B — truy vết mỗi prediction về model version + data version; thu thập feedback.
- **Retraining:** M (mức cao) — retrain tự động theo lịch hoặc theo drift → gate → redeploy. B — rollback tự động.
- **Hạ tầng / tái lập:** M — pin dependency, Docker/Compose, hướng dẫn chạy rõ. B — cloud + Terraform; Kubernetes.
- **Tài liệu:** M — README chi tiết, sơ đồ kiến trúc, model card + dataset card. B — trang docs, báo cáo post-mortem.

### 1.3 Điều phân biệt đồ án xuất sắc và trung bình

- **Không rubric nào cho điểm accuracy.** DTU MLOps: "dùng công cụ một cách có ý nghĩa", ưu tiên model đơn giản chạy được.
- **Vòng lặp phải khép kín:** metric tính ra mà không kích hoạt gì → chỉ nửa điểm.
- **Đi xa hơn bài lab:** chỉ "chép ví dụ rồi sửa chút" bị xếp loại trung bình.
- Lỗi hay gặp: chỉ monitor CPU/RAM; "drift monitoring" trên một file CSV tĩnh không có luồng dữ liệu; bỏ qua độ trễ của nhãn; không pin version; train trong notebook; khai checklist nhưng không làm thật; một người ôm hết.

### 1.4 Đề tài/dataset phù hợp để "khoe" MLOps

1. Có **mốc thời gian** → phát lại thành luồng, drift xảy ra tự nhiên (mùa vụ, sự kiện).
2. **Nhãn đến trễ** (mô phỏng được) → giám sát hiệu năng thật, không chỉ drift đầu vào.
3. **Retrain rẻ** (vài phút trên CPU) → demo được vòng lặp trực tiếp.
4. Nguồn thật, license rõ ràng, tải về được.
5. Có use case/demo cho người dùng rõ ràng.

Mục tiêu đề xuất: đạt **MLOps level 1 của Google** (continuous training có validation, metadata, trigger) + CI cho pipeline.

---

## 2. Bảng so sánh các ứng viên (xếp theo mức độ "nặng vận hành")

Điểm 1–5. **VH** = giá trị trình diễn vận hành, **KT** = khả thi, **MỚI** = độ mới/nổi bật.

| # | Đề tài | Dữ liệu | VH | KT | MỚI | Nhận xét |
|---|---|---|---|---|---|---|
| **A** | **Dự báo PM2.5 Hà Nội 24h tới** | Open-Meteo Air Quality (CAMS) + thời tiết ERA5, 2022→nay, dữ liệu live | **5** | 4 | 5 | Duy nhất có **dữ liệu live thật** → ingest/validate/retrain chạy thật; nhãn đến trễ tự nhiên (24h); drift mùa khô–mùa mưa, Tết; retrain vài giây |
| **B** | Ước tính giá BĐS Việt Nam | `tinixai/vietnam-real-estates` (3,5 triệu tin, 6/2025–3/2026) | 5 | 4 | 5 | Drift giá thật + **"cú sốc schema"** từ sáp nhập tỉnh 7/2025 (63→34 tỉnh, bỏ cấp huyện) → demo data contract; nhưng dữ liệu tĩnh, phải replay |
| **C** | Kiểm duyệt bình luận: PhoBERT/ViSoBERT + LLM dự phòng | UIT-ViHSD (~33k bình luận, MIT) | 5 | 4 | 4 | Đủ vòng train→registry→drift→retrain + giám sát chi phí LLM; drift phải mô phỏng (teencode) |
| D | RAG văn bản luật + eval gate trong CI | Zalo legal retrieval (61k điều luật, 818 truy vấn có nhãn) | 5 | 4 | 3 | LLMOps mạnh nhất, nhưng dễ sa đà vào tinh chỉnh chất lượng câu trả lời |
| E | NYC Taxi thời gian/giá chuyến | TLC parquet theo tháng | 5 | 5 | 2 | An toàn, có concept drift thật (phí tắc đường 1/2025), nhưng **quá phổ biến** (Zoomcamp còn cấm dùng) |
| F | Phát hiện gian lận IEEE-CIS | Kaggle, 590k giao dịch theo thời gian | 4 | 4 | 3 | Nhãn trễ (chargeback) hay; cột ẩn danh khó giải thích |
| G | Phát hiện xâm nhập CIC-IDS2017 | UNB, 5 ngày lưu lượng mạng | 4 | 3 | 3 | Mỗi ngày một kiểu tấn công mới; dataset có lỗi nhãn đã biết |
| H | Phân tích cảm xúc UIT-VSFC | 16k câu phản hồi sinh viên | 3 | 5 | 4 | Không có timestamp, license "unknown" |
| ✗ | LoRA fine-tune LLM y tế | ViHealthQA… | 5 | 3 | 3 | **Loại**: tốn GPU, lệch trọng tâm vận hành |
| ✗ | Dự báo cổ phiếu VN (vnstock) | — | — | — | — | **Loại**: API đổi license, bản cũ ngừng hoạt động 10/11/2026 |

---

## 3. ĐỀ XUẤT CHÍNH — A: Hệ thống dự báo PM2.5 Hà Nội vận hành liên tục

**Tên gợi ý:** *HanoiAir-MLOps* — hệ thống dự báo nồng độ bụi mịn PM2.5 tại Hà Nội cho 24 giờ tới, tự động thu thập dữ liệu, giám sát và tự huấn luyện lại.

**Vì sao chọn:**
- Là đề tài duy nhất mà hệ thống **thực sự chạy như production**: dữ liệu mới về mỗi giờ, không phải giả lập.
- **Nhãn đến trễ tự nhiên:** dự báo lúc t, giá trị thật về sau 1–24h → giám sát MAE **thật** trên Grafana (điểm mà phần lớn đồ án phải giả lập).
- **Drift xảy ra đúng lúc làm đồ án:** 12/2026–2/2027 là cao điểm mùa khô/ô nhiễm ở Hà Nội, có Tết Nguyên đán → model train trên dữ liệu cũ sẽ lệch, kích hoạt retrain.
- Retrain chỉ mất vài giây–vài phút trên CPU → demo vòng lặp trực tiếp trước giảng viên.
- Gắn với vấn đề thực tế của Hà Nội, dễ trình bày, dễ làm demo (dashboard + cảnh báo Telegram).

**Đã kiểm tra (08/12/2026):** Open-Meteo Air Quality API trả dữ liệu PM2.5/PM10 theo giờ cho Hà Nội, từ 08/2022 đến hiện tại, không cần API key.

### A. Mục tiêu tổng thể
Xây dựng hệ thống ML đạt MLOps level 1: pipeline thu thập → kiểm tra → version hóa dữ liệu → huấn luyện → đánh giá/gate → đăng ký model → đóng gói → triển khai → giám sát 3 lớp → cảnh báo → tự động retrain và promote model, chạy liên tục trên dữ liệu chất lượng không khí thật của Hà Nội.

### B. Framework và cách tích hợp
| Thành phần | Công cụ (version theo PyPI/GitHub 08/12/2026) | Vai trò |
|---|---|---|
| Orchestration | Prefect 3.x | Flow ingest theo giờ, flow train/eval, flow drift; deployment chạy theo lịch hoặc webhook |
| Data versioning | DVC 3.67 + MinIO (S3 remote) | Snapshot dữ liệu theo ngày, gắn hash data vào mỗi run |
| Data validation | Pandera (hoặc Great Expectations Core) | Schema, khoảng giá trị, thiếu dữ liệu, **độ tươi (freshness)** |
| Experiment tracking + registry | MLflow 3.x (pin version) + Postgres | Log params/metrics/artifacts, git SHA, data hash; alias `@champion` / `@challenger` |
| Model | LightGBM, scikit-learn (+ tùy chọn neuralforecast) | Xem mục D |
| Serving | FastAPI (Docker) | `/forecast`, `/health`, `/metrics`; load `models:/pm25@champion` |
| Monitoring | Prometheus + Grafana, Evidently 0.7.x | Latency/lỗi/số request; MAE thật khi nhãn về; drift report; alert rule |
| CI/CD | GitHub Actions + GHCR | Lint (ruff), test, build image, push, deploy |
| Hạ tầng | Docker Compose; tùy chọn Terraform cho VM cloud | Tái lập toàn bộ hệ thống bằng 1 lệnh |
| Chất lượng code | pre-commit, Makefile, pytest | Theo rubric best practices |

**Luồng tích hợp end-to-end:**
1. **Push/PR** → GitHub Actions: lint, unit test, test dữ liệu (Pandera trên mẫu fixture), build thử Docker.
2. **Ingest mỗi giờ** (Prefect): gọi Open-Meteo → validate → ghi Postgres/MinIO; snapshot hằng ngày bằng DVC. Nếu API lỗi/dữ liệu không tươi → alert + serving chuyển sang model dự phòng (persistence).
3. **Train** (theo lịch tuần, khi có alert, hoặc khi merge vào main): `dvc pull` → validate → train → backtest → log MLflow → đăng ký version mới với alias `@challenger`.
4. **Gate:** challenger tốt hơn champion trên cửa sổ backtest gần nhất → chuyển alias `@champion`.
5. **Build & deploy:** Actions build image serving (tag = git SHA + model version) → GHCR → `docker compose pull && up -d`; health check thất bại → rollback.
6. **Giám sát:** API xuất `/metrics` → Prometheus → Grafana. Prediction lưu Postgres; flow join prediction với giá trị thật khi về → MAE theo giờ/ngày.
7. **Drift:** flow Evidently chạy định kỳ, so cửa sổ gần đây với dữ liệu tham chiếu → xuất drift share thành metric Prometheus.
8. **Alert → retrain:** Grafana alert (drift vượt ngưỡng hoặc MAE tăng) → webhook → chạy Prefect deployment train → quay lại bước 3.

### C. Dữ liệu
- **Chính:** Open-Meteo Air Quality API (dữ liệu CAMS): PM2.5, PM10, NO₂, O₃, SO₂, CO theo giờ từ 08/2022, độ phân giải ~45 km; miễn phí, không cần key, dùng phi thương mại. https://open-meteo.com/en/docs/air-quality-api
- **Đặc trưng thời tiết:** Open-Meteo Historical Weather (ERA5) + Forecast API: nhiệt độ, độ ẩm, gió, mưa. https://open-meteo.com/en/docs/historical-weather-api
- **Tùy chọn (nhãn tốt hơn):** OpenAQ v3, dữ liệu trạm đo thật (cần tạo API key miễn phí; **chưa kiểm tra** Hà Nội có những trạm nào). https://docs.openaq.org
- **Chia dữ liệu:** train 08/2022–12/2024; phát lại 2025–2026 ở tốc độ nhanh (ví dụ 1 ngày = 1 phút) để demo nhiều chu kỳ drift/retrain; song song chạy **chế độ live** từ khi hệ thống lên.
- **Lưu ý:** CAMS là output của mô hình khí quyển, nên nếu dùng làm nhãn thì ta đang "dự báo một dự báo". Nên dùng dữ liệu trạm OpenAQ làm nhãn nếu có; nếu không, ghi rõ hạn chế này (trọng tâm đồ án là vận hành, không phải độ chính xác khoa học).

### D. Mô hình
- **Baseline:** persistence / seasonal-naive (giá trị cùng giờ ngày hôm trước).
- **Chính:** LightGBM với lag features (1–24h, rolling mean), giờ/thứ/tháng, đặc trưng thời tiết.
- **So sánh thêm (tùy chọn):** N-HiTS (thư viện neuralforecast) — so sánh cả sai số, thời gian train, latency, kích thước model (theo yêu cầu kiểu CMU).

### Môi trường
- Laptop Windows + Docker Desktop (WSL2), RAM 16 GB là đủ cho stack Compose (ước tính stack dùng 4–6 GB).
- GitHub Actions (miễn phí với repo public), GHCR.
- **Cần 1 máy chạy 24/7 cho chế độ live:** VM cloud miễn phí (Oracle Always Free ARM 2 OCPU/12 GB — cần build image multi-arch; hoặc AWS Free plan / Azure for Students $100) + Terraform để lấy điểm "cloud + IaC". Nếu không có, vẫn demo đầy đủ bằng chế độ replay.
- Điểm cộng (nếu còn thời gian): Kubernetes cục bộ (kind) + KServe hoặc Argo CD (GitOps).

### Kịch bản demo vận hành (gợi ý)
1. Mở Grafana: latency, số request, MAE thật theo ngày, drift share.
2. Bật replay giai đoạn chuyển mùa → drift share tăng, MAE tăng → alert bắn → Prefect tự train challenger → gate → alias `@champion` đổi → serving nạp model mới → MAE giảm.
3. Tắt nguồn dữ liệu (giả lập API sập) → check freshness fail → alert → serving chuyển sang model dự phòng.
4. Mở một PR làm hỏng feature → CI fail, không merge được.
5. Truy vết một prediction bất kỳ → model version → run MLflow → data version DVC → commit git.

### Phân công gợi ý (nhóm 4 người; nhóm 3 người thì gộp vai 3 và 4)
1. **Data engineer:** ingest, validation, DVC, replay.
2. **ML engineer:** pipeline train/eval, MLflow, gate, backtest.
3. **Platform/DevOps:** FastAPI, Docker, CI/CD, deploy, Terraform.
4. **Monitoring:** Prometheus/Grafana/Evidently, alert, trigger retrain.

### Rủi ro & cách xử lý
| Rủi ro | Xử lý |
|---|---|
| Nhãn CAMS không phải đo thật | Dùng OpenAQ nếu có trạm; nếu không, nêu rõ hạn chế |
| Không có máy chạy 24/7 | Cloud free tier, hoặc chỉ demo chế độ replay |
| Open-Meteo đổi điều khoản/giới hạn | Cache dữ liệu lịch sử trong DVC ngay từ đầu |
| Bài toán "quá nhỏ" | Mở rộng nhiều thành phố (HN, HCM, Đà Nẵng) → nhiều model, nhiều pipeline, serving nhiều model |

---

## 4. Phương án dự phòng

### B. Ước tính giá bất động sản Việt Nam
- **Dữ liệu:** https://huggingface.co/datasets/tinixai/vietnam-real-estates — 3.500.744 tin, 1,67 GB parquet, 19 cột (`published_at`, giá, diện tích, số phòng, tỉnh/huyện/xã, mô tả); 6/2025–3/2026; Hà Nội ~1,14 triệu dòng; CC BY-NC 4.0 (dùng học thuật được); không rõ cào từ trang nào.
- **Model:** Ridge trên log(giá) → LightGBM/CatBoost; tùy chọn embedding PhoBERT cho mô tả.
- **Câu chuyện vận hành:** replay theo tháng; giá Hà Nội tăng mạnh (drift thật); **sáp nhập tỉnh 1/7/2025** làm địa chỉ kiểu mới không khớp schema → demo data contract, chuẩn hóa địa chỉ, cảnh báo schema drift.
- **Điểm yếu:** dữ liệu đã đóng băng (không live); giá rao bán ≠ giá giao dịch.

### C. Kiểm duyệt bình luận tiếng Việt: PhoBERT/ViSoBERT + LLM dự phòng
- **Dữ liệu:** https://huggingface.co/datasets/sonlam1102/vihsd (~33k bình luận CLEAN/OFFENSIVE/HATE, MIT, cần đăng nhập HF).
- **Model:** TF-IDF + LinearSVC → `vinai/phobert-base-v2` hoặc `uitnlp/visobert` (AGPL, dùng nghiên cứu); câu nào model không chắc → chuyển LLM (Qwen3.5-4B qua Ollama hoặc API).
- **Câu chuyện vận hành:** Grafana theo dõi tỉ lệ chuyển LLM, chi phí, p95 latency, tỉ lệ bất đồng; stream "học kỳ mới" nhiều teencode → cảnh báo chi phí → nhãn LLM + review trong Label Studio → retrain → tỉ lệ chuyển LLM giảm.
- **Phù hợp nếu** nhóm muốn có chút GenAI (thư mục môn nằm trong chương trình GenAI). Điểm yếu: drift phải mô phỏng; cần T4 để fine-tune (Kaggle/Colab).

### D. RAG văn bản luật + eval gate (nếu môn yêu cầu GenAI)
- **Dữ liệu:** https://huggingface.co/datasets/GreenNode/zalo-ai-legal-text-retrieval-vn (61,4k điều luật, 818 truy vấn có nhãn, MIT).
- **Câu chuyện vận hành:** PR đổi chunk size/prompt → CI tính Recall@10, MRR (miễn phí, không cần LLM) + faithfulness → chặn merge nếu giảm. Rủi ro: dễ sa đà vào chất lượng câu trả lời.

---

## 5. Tình trạng công cụ (12/2026) — nên dùng / nên tránh

**Nên dùng (đang được phát triển, giấy phép mở):** MLflow 3.x (pin version vì bản mới cần `mlflow db upgrade`), Prefect 3, Airflow 3.4, Dagster, ZenML, FastAPI, Evidently 0.7 (OSS có UI tự host), Prometheus, Grafana, Pandera, Great Expectations Core, Feast, Label Studio, KServe 0.21, Argo CD.

**Dùng được nhưng lưu ý:**
- DVC: lakeFS mua lại (11/2025), repo chuyển sang `treeverse/dvc`, vẫn có commit nhưng 8 tháng chưa ra bản mới.
- BentoML: Modular mua lại (2/2026), ra bản chậm hơn → ưu tiên FastAPI.
- Langfuse: ClickHouse mua lại, vẫn MIT nhưng tự host rất nặng (>20 GB RAM) → dùng Phoenix hoặc MLflow tracing.
- TGI: đang ở chế độ bảo trì → dùng vLLM (cần WSL2) hoặc Ollama.
- Kubeflow đầy đủ cần ~16 GB RAM / 8 core → chỉ dùng KFP standalone hoặc ZenML nếu muốn K8s.

**Nên tránh:**
- MinIO (bản community): ngừng phát hành image từ 10/2025, chuyển sang chế độ bảo trì 12/2025, bị archive năm 2026, còn CVE chưa vá → thay bằng SeaweedFS (Apache-2.0).
- Image và Helm chart Bitnami: từ 08/2025 phần lớn image có version chuyển sang trả phí (Bitnami Secure Images); image cũ chuyển sang `bitnamilegacy`, không còn cập nhật → dùng image và chart chính thức của từng dự án.
- Seldon Core: giấy phép BSL 1.1 (chỉ free khi không dùng production), bị TrueFoundry mua lại.
- WhyLabs: đã đóng nền tảng sau khi Apple mua lại.
- NannyML: không cập nhật từ 7/2025.
- SageMaker Studio Lab: ngừng nhận người dùng mới từ 30/7/2026.
- Hugging Face Spaces bản free không còn chạy Docker/Gradio thông thường (cần PRO) → demo bằng Render (free, ngủ sau 15 phút không dùng) hoặc chạy cục bộ.
- Tín dụng DigitalOcean $200 trong GitHub Student Pack đã kết thúc 31/7/2026.

**Môi trường cloud cho sinh viên:** Azure for Students $100/12 tháng (không có GPU); GCP $300/90 ngày (không có GPU); AWS Free plan $100–200/6 tháng; Oracle Always Free ARM 2 OCPU/12 GB. GPU miễn phí: Kaggle (~30 giờ/tuần, số liệu cộng đồng), Colab.

---

## 6. Đánh giá đề tài nhóm đề xuất: WikiPulse

**Tên gốc:** *WikiPulse: A Self-Healing, Data Quality–Aware Streaming Platform for Wikipedia Edit Analytics on Kubernetes*

**Nhận xét:** theo tên gốc, đây là đề tài **DataOps/platform (data engineering), không có ML**. Đề bài yêu cầu chọn model và nêu mục D "các mô hình dự kiến sử dụng", nên cần thêm một model làm trung tâm. Nguồn dữ liệu thì rất hợp để làm MLOps.

**Đã kiểm tra trực tiếp (08/12/2026):**
- `stream.wikimedia.org/v2/stream/recentchange` (SSE, không cần key): ~23 sự kiện/giây trên toàn bộ các wiki. Trường dữ liệu: `type`, `namespace`, `title`, `user`, `bot`, `minor`, `patrolled`, `length.old/new`, `revision.old/new`, `comment`, `wiki`, `timestamp`, `meta.id`, `$schema`.
- **Nhãn đến trễ dưới dạng stream:** `mediawiki.revision-tags-change` phát sự kiện khi một bản sửa bị gắn tag `mw-reverted` / `mw-rollback` / `mw-undo` / `mw-manual-revert` (bắt được 15 sự kiện như vậy trong 40 giây).
- **Lưu lượng:** viwiki có ~1.160 lượt sửa bài (không phải bot) trong 24h, tức chưa tới 1 lượt/phút, ~3,6% đã bị revert ngay trong ngày. enwiki ~1 lượt/giây → nên dùng enwiki (+ viwiki) để demo đủ tải.
- **Model của Wikimedia để so sánh:** Lift Wing `revertrisk-language-agnostic` gọi được không cần đăng nhập, trả xác suất cho cả viwiki. Wikimedia cũng phát stream `mediawiki.page_revert_risk_prediction_change.v1`.
- **Dữ liệu lịch sử có nhãn:** MediaWiki history dumps có các trường `revision_is_identity_reverted`, `revision_seconds_to_identity_revert`.

**Đề xuất chỉnh:** đặt ML vào trung tâm → *WikiPulse: A Self-Healing, Data Quality–Aware Streaming MLOps Platform for Real-Time Wikipedia Revert-Risk Prediction on Kubernetes*
- **Model chính:** dự đoán một bản sửa có bị revert không (phát hiện phá hoại). Baseline LogReg → LightGBM trên đặc trưng metadata + đặc trưng cửa sổ trượt (số lần sửa của user/trang trong 1h…); tùy chọn đặc trưng văn bản từ diff. So sánh shadow với model Lift Wing của Wikimedia. Metric: PR-AUC, precision@k.
- **Thêm (tùy chọn):** phát hiện bất thường lưu lượng sửa (chiến tranh sửa đổi, tin nóng); LLM tóm tắt trang "hot" mỗi giờ.
- **Self-healing:** nối lại SSE từ `Last-Event-ID`; khử trùng lặp theo `meta.id`; kiểm tra schema + hàng đợi lỗi (DLQ); probes/HPA/KEDA theo consumer lag; model sập → dùng điểm Lift Wing hoặc luật dự phòng; PR-AUC online giảm/drift → tự retrain; canary model mới + tự rollback.
- **Rủi ro:** hạ tầng nặng (Kafka + K8s, cần 16–32 GB RAM và 1 người vững K8s); nhãn nhiễu (revert ≠ luôn là phá hoại → gọi là "revert-risk"); phải đặt User-Agent mô tả rõ theo chính sách Wikimedia; không xây hồ sơ từng người sửa.
- **Lộ trình giảm rủi ro:** giai đoạn 1 chạy Docker Compose (Apache Kafka KRaft 1 node, consumer Python, không dùng Flink/Spark); giai đoạn 2 chuyển sang kind + Strimzi + KEDA + Argo CD/Argo Rollouts (serving bằng FastAPI, không dùng KServe).
- **Đã chốt (08/12/2026):** dùng Apache Kafka (KRaft) thay cho Redpanda; xem chi tiết kiến trúc trong `README.md`.

---

## 7. Nguồn chính

- Rubric & khóa học: https://github.com/DataTalksClub/mlops-zoomcamp/blob/main/07-project/README.md · https://github.com/mlip-cmu/s2025/blob/main/assignments/project.md · https://ffund.github.io/ml-sys-ops/docs/project.html · https://github.com/SkafteNicki/dtu_mlops · https://github.com/GokuMohandas/Made-With-ML · https://madewithml.com/courses/mlops/monitoring/
- Mức độ trưởng thành MLOps: https://docs.cloud.google.com/architecture/mlops-continuous-delivery-and-automation-pipelines-in-machine-learning · https://learn.microsoft.com/en-us/azure/architecture/ai-ml/guide/mlops-maturity-model
- Repo mẫu: https://github.com/paultongyoo/churn-model-evaluation-platform · https://github.com/eeeds/employees-attrition-mlops · https://github.com/aaalexlit/capitalbikeshare-mlops
- Ví dụ drift theo mùa: https://www.evidentlyai.com/blog/tutorial-1-model-analytics-in-production
- Dữ liệu: https://open-meteo.com/en/docs/air-quality-api · https://open-meteo.com/en/docs/historical-weather-api · https://docs.openaq.org · https://huggingface.co/datasets/tinixai/vietnam-real-estates · https://huggingface.co/datasets/sonlam1102/vihsd · https://huggingface.co/datasets/GreenNode/zalo-ai-legal-text-retrieval-vn · https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page · https://www.kaggle.com/competitions/ieee-fraud-detection · https://www.unb.ca/cic/datasets/ids-2017.html
- Model: https://huggingface.co/vinai/phobert-base-v2 · https://huggingface.co/uitnlp/visobert · https://huggingface.co/Qwen/Qwen3.5-9B
- Công cụ: https://mlflow.org/releases/3 · https://lakefs.io/blog/lakefs-acquires-dvc/ · https://modular.com/blog/bentoml-joins-modular · https://seldon.io/resources/licensing-faqs · https://docs.evidentlyai.com/faq/oss_vs_cloud · https://github.com/whylabs/whylabs-oss · https://kserve.github.io/website/ · https://langfuse.com/self-hosting/configuration/scaling
- Môi trường: https://docs.docker.com/desktop/setup/install/windows-install/ · https://docs.oracle.com/en-us/iaas/Content/FreeTier/resourceref.htm · https://huggingface.co/docs/hub/en/spaces-overview · https://render.com/docs/free · https://docs.aws.amazon.com/sagemaker/latest/dg/studio-lab-availability-change.html

**Chưa kiểm chứng:** danh sách trạm OpenAQ ở Hà Nội; hạn mức Kaggle/Colab hiện tại; ngày áp dụng hạn mức Oracle mới; các ước tính RAM/thời gian train là ước lượng, chưa đo.
