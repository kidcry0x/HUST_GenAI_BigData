# WikiPulse

**Self-Healing MLOps for Real-Time Wikipedia Vandalism Detection**

*Hệ thống MLOps tự phục hồi phát hiện chỉnh sửa phá hoại trên Wikipedia theo thời gian thực*

> Đồ án cuối kỳ môn **Vận hành hệ thống học máy (MLOps)**. Repository: <https://github.com/kidcry0x/wikipulse_mlops>
> Trạng thái: giai đoạn 1 (Docker Compose) chạy đầu–cuối trên dữ liệu thật từ 13/12/2026; giai đoạn 2 (cụm kind: Strimzi, KEDA, Argo Rollouts) chạy song song từ 14/12/2026, kết quả thí nghiệm ở chương 5 của báo cáo. Hướng dẫn cài đặt: [`docs/setup.md`](docs/setup.md).
> Xem trực tiếp qua Internet: `bash scripts/demo.sh up` ([`docs/demo.md`](docs/demo.md)). Gỡ sạch sau môn học: `bash scripts/nuke.sh`.

## Thành viên nhóm

| Họ và tên | MSSV | Vai trò chính |
|---|---|---|
| … | … | Data & Streaming: ingest, kiểm tra chất lượng dữ liệu, Kafka |
| … | … | ML: đặc trưng, huấn luyện, đánh giá, MLflow |
| … | … | Platform: Docker, Kubernetes, CI/CD, GitOps |
| … | … | Monitoring & SRE: Prometheus/Grafana, drift, self-healing |

## Tóm tắt đề xuất

| Hạng mục | Lựa chọn |
|---|---|
| **Bài toán** | Chấm điểm theo thời gian thực xác suất một bản sửa trên Wikipedia sẽ bị hoàn tác (revert-risk), để xếp hàng ưu tiên cho người tuần tra phát hiện phá hoại |
| **Dataset** | Luồng sự kiện trực tiếp Wikimedia EventStreams (`recentchange`, `revision-tags-change`) cho enwiki + viwiki; dữ liệu lịch sử MediaWiki History Dumps |
| **Model** | Baseline luật + Logistic Regression → **LightGBM** trên đặc trưng metadata và đặc trưng cửa sổ trượt; benchmark với model revert-risk của Wikimedia (Lift Wing) |
| **Môi trường** | Giai đoạn 1: Docker Compose. Giai đoạn 2: Kubernetes cục bộ (kind). CI/CD bằng GitHub Actions |
| **Framework chính** | **MLflow** (vòng đời model) + **Prefect** (điều phối pipeline), trên nền **Apache Kafka** (streaming) và **Kubernetes** (vận hành) |

---

## A. Mục tiêu tổng thể

### Bối cảnh
Wikipedia nhận hàng chục sự kiện chỉnh sửa mỗi giây trên toàn bộ các phiên bản ngôn ngữ (đo thực tế ngày 08/12/2026: ~23 sự kiện/giây trên luồng `recentchange`; enwiki ~1 lượt sửa bài viết không phải bot mỗi giây; viwiki ~1.160 lượt mỗi ngày). Một phần các bản sửa là phá hoại hoặc sai, và sẽ bị cộng đồng hoàn tác. Một model chấm điểm rủi ro theo thời gian thực giúp người tuần tra ưu tiên xem xét đúng bản sửa.

### Mục tiêu
Trọng tâm của đồ án là **vận hành**: xây dựng một hệ thống ML chạy liên tục trên dữ liệu thật, đạt **MLOps level 1** (continuous training có validation, metadata và trigger tự động), cụ thể:

1. **Ingest liên tục, chịu lỗi:** thu nhận luồng sự kiện trực tiếp, tự kết nối lại và đọc tiếp từ vị trí cuối (`Last-Event-ID` / `since`), không mất và không trùng dữ liệu.
2. **Nhận biết chất lượng dữ liệu:** kiểm tra schema, khử trùng lặp, xử lý sự kiện đến trễ/sai thứ tự, hàng đợi lỗi (DLQ) và phát lại; chất lượng dữ liệu được đo và hiển thị như một metric hạng nhất.
3. **Vòng đời model đầy đủ:** huấn luyện tái lập được, theo dõi thí nghiệm, model registry, quality gate, triển khai canary, tự động rollback.
4. **Giám sát 3 lớp:** hệ thống (consumer lag, latency, lỗi), dữ liệu (drift, chất lượng), model (PR-AUC/precision@k **online** nhờ nhãn đến trễ, so sánh với model của Wikimedia).
5. **Tự phục hồi (self-healing) ở cả 3 tầng:**
   - hạ tầng: probes, tự khởi động lại, tự co giãn theo lag;
   - dữ liệu: DLQ, tự backfill khi nguồn phục hồi;
   - model: fallback khi model lỗi, tự retrain khi hiệu năng giảm, tự rollback khi bản mới tệ hơn.
6. **Tái lập và tự động hóa:** dựng toàn bộ hệ thống bằng một lệnh; mọi thay đổi triển khai đi qua Git (GitOps).

### Không thuộc phạm vi
- Không đặt mục tiêu vượt model của Wikimedia. Model của họ chỉ là mốc so sánh.
- Hệ thống **chỉ đọc**: không tự động hoàn tác hay chỉnh sửa gì trên Wikipedia.

### Tiêu chí thành công (mục tiêu sẽ đo và báo cáo)
| Tiêu chí | Mục tiêu |
|---|---|
| Độ trễ xử lý của hệ thống, từ lúc nhận sự kiện đến lúc có điểm (p95) | < 5 giây (không tính độ trễ giao sự kiện của Wikimedia, đo được p95 ≈ 16 s) |
| Thời gian phục hồi khi pod ingest bị xóa | < 60 giây, không mất sự kiện |
| Pipeline retrain đầu–cuối (dữ liệu → model được đăng ký) | < 15 phút trên CPU |
| Model chính so với baseline Logistic Regression | PR-AUC cao hơn trên cùng cửa sổ đánh giá |
| Model lỗi được triển khai | Canary tự hủy và rollback, không cần người can thiệp |

---

## B. Framework và cách tích hợp

### Framework cốt lõi
WikiPulse lấy **hai framework MLOps làm trung tâm**; các công cụ khác tích hợp xoay quanh chúng.

| Framework | Vai trò | Lý do chọn |
|---|---|---|
| **MLflow 3** | Vòng đời model: experiment tracking, model registry (alias `@champion` / `@challenger`). Với Pulse Digest: Prompt Registry, Tracing, GenAI evaluate | Mã nguồn mở (Apache-2.0), tự host được; một công cụ dùng chung cho cả ML cổ điển lẫn LLM |
| **Prefect 3** | Điều phối pipeline: train, eval/gate, kiểm tra drift, chốt nhãn đã chín, backfill, Pulse Digest | Viết thuần Python, nhẹ; cùng một code chạy được trên Docker Compose và Kubernetes (Kubernetes work pool) |

Hai framework này chạy trên nền hạ tầng **Apache Kafka** (truyền dữ liệu streaming) và **Kubernetes** (triển khai, tự phục hồi, GitOps).

**Các điểm tích hợp chính:**
- **Prefect ↔ MLflow:** mỗi flow huấn luyện mở một MLflow run; log params, metrics, artifacts, git SHA và hash dữ liệu DVC; flow gate so sánh challenger với champion rồi chuyển alias.
- **MLflow → serving:** `model-server` nạp `models:/wikipulse-revert-risk@champion`; mỗi prediction lưu kèm `model_version`.
- **Kafka → Prefect:** `archiver` ghi dữ liệu từ Kafka ra kho S3 SeaweedFS (Parquet, version bằng DVC); các flow Prefect đọc từ đó, không đọc trực tiếp Kafka.
- **Giám sát → Prefect:** Alertmanager gửi webhook tới một service nhỏ; service này gọi Prefect API để tạo lượt chạy từ deployment `retrain`.
- **CI/CD → Prefect, Kubernetes:** merge vào `main` thì GitHub Actions build image, đăng ký lại các deployment Prefect và cập nhật manifest để Argo CD đồng bộ.

### Công cụ
| Lớp | Công cụ | Giai đoạn |
|---|---|---|
| Message broker | Apache Kafka (KRaft). Compose: 1 node; K8s: Strimzi operator | 1, 2 |
| Xử lý luồng | Các service Python (consumer/producer Kafka); Redis cho đặc trưng cửa sổ trượt và khử trùng lặp | 1 |
| Chất lượng dữ liệu | JSON Schema của Wikimedia cho từng sự kiện; Pandera cho bảng dữ liệu batch; topic DLQ | 1 |
| Lưu trữ | SeaweedFS (S3 API, Apache-2.0; thay MinIO đã ngừng phát triển): dữ liệu thô dạng Parquet, DVC remote, MLflow artifacts. PostgreSQL: predictions, labels, metadata MLflow/Prefect | 1 |
| Version dữ liệu | DVC | 1 |
| Orchestration | Prefect 3: flow huấn luyện, đánh giá, drift, backfill. Ở K8s, mỗi flow chạy thành một Job | 1, 2 |
| Experiment tracking & registry | MLflow 3, alias `@champion` / `@challenger` | 1 |
| Huấn luyện | scikit-learn, LightGBM | 1 |
| Serving | FastAPI `model-server` (nạp `models:/wikipulse-revert-risk@champion`) | 1 |
| Giám sát (metrics) | Prometheus, Grafana, Alertmanager (kube-prometheus-stack ở K8s), Evidently | 1, 2 |
| Logs & traces | OpenTelemetry; Loki (logs), Tempo (traces), xem chung trên Grafana | 1, 2 |
| Tự co giãn | KEDA Kafka scaler (scale theo consumer lag) | 2 |
| Triển khai dần | Argo Rollouts: canary + AnalysisTemplate truy vấn Prometheus; chia traffic theo số replica, không cần service mesh | 2 |
| GitOps | Argo CD | 2 |
| Kubernetes cục bộ | kind + Helm | 2 |
| CI/CD & chất lượng code | GitHub Actions, GitHub Container Registry, pre-commit, ruff, mypy, Makefile | 1 |
| Kiểm thử | pytest (+ pytest-cov, Hypothesis), Testcontainers, FastAPI TestClient, Locust; helm lint, kubeconform, Chaos Mesh ở GĐ2 | 1, 2 |
| LLM (tùy chọn) | *Pulse Digest*: Ollama trong Docker (GPU) chạy Qwen3.5 9B (viết) + Gemma 4 12B (giám khảo); MLflow Prompt Registry, MLflow Tracing, MLflow GenAI evaluate | 3 |
| Tùy chọn khác | Chaos Mesh, Terraform cho VM cloud chạy 24/7 | 3 |

### Kiến trúc

```mermaid
flowchart LR
  ES1["EventStreams<br/>recentchange"] --> I1["edit-ingestor"]
  ES2["EventStreams<br/>revision-tags-change"] --> I2["label-ingestor"]
  I1 --> RAW[("Kafka<br/>edits.raw")]
  RAW --> V["validator<br/>schema · dedup · late events"]
  V -->|hợp lệ| CLEAN[("Kafka<br/>edits.clean")]
  V -->|lỗi| DLQ[("Kafka<br/>dlq")]
  CLEAN --> SC["stream-scorer<br/>KEDA scale theo lag"]
  SC -->|đọc/ghi đặc trưng| R[("Redis")]
  SC -->|HTTP| MS["model-server<br/>Argo Rollouts canary"]
  SC -.->|fallback| LW["Lift Wing<br/>revert-risk API"]
  SC --> PG[("PostgreSQL<br/>predictions")]
  I2 --> LAB[("Kafka<br/>labels")]
  LAB --> LJ["label-joiner"]
  LJ --> PG
  CLEAN --> ARC["archiver"]
  ARC --> S3[("SeaweedFS S3 + DVC")]
  S3 --> TR["Prefect<br/>train · eval · gate"]
  PG --> TR
  TR --> MLF["MLflow<br/>tracking + registry"]
  MLF --> GIT["Git commit<br/>model version"]
  GIT --> ACD["Argo CD"]
  ACD --> MS
  SC --> MON["Prometheus · Grafana<br/>Evidently"]
  MS --> MON
  PG --> MON
  MON -->|alert: drift / PR-AUC giảm| TR
  CLEAN -.->|tùy chọn| DIG["Pulse Digest<br/>anomaly + LLM, mỗi giờ"]
```

### Luồng hoạt động
1. **Luồng chấm điểm (online)**
   - `edit-ingestor` đọc SSE `recentchange` (lọc enwiki + viwiki, `type=edit`, namespace bài viết) và ghi vào Kafka, lưu `Last-Event-ID` để đọc tiếp khi khởi động lại.
   - `validator` kiểm tra schema, khử trùng lặp theo `meta.id`, gắn cờ sự kiện trễ; sự kiện lỗi chuyển sang DLQ.
   - `stream-scorer` tính đặc trưng cửa sổ trượt (Redis), gọi `model-server`, ghi kết quả vào PostgreSQL.
2. **Luồng nhãn (đến trễ)**
   - `label-ingestor` đọc `revision-tags-change`; khi một bản sửa bị gắn tag `mw-reverted` thì phát nhãn dương.
   - `label-joiner` ghép nhãn với prediction theo `rev_id`. Prediction quá 48 giờ không bị revert được coi là nhãn âm ("đã chín").
   - Từ đó tính PR-AUC và precision@k online.
3. **Luồng huấn luyện**
   - `archiver` ghi dữ liệu sạch ra Parquet trên SeaweedFS (S3); DVC chụp snapshot theo ngày.
   - Flow Prefect: lấy snapshot → validate → train → đánh giá trên cửa sổ gần nhất → log MLflow (params, metrics, git SHA, hash dữ liệu DVC) → đăng ký version mới `@challenger`.
   - **Gate:** challenger chỉ được đề cử nếu PR-AUC ≥ champion + δ và latency trong ngân sách.
4. **Luồng triển khai (GitOps)**
   - CI build image và đẩy lên GHCR.
   - Model được đề cử → pipeline commit version model mới vào `deploy/` → Argo CD đồng bộ → Argo Rollouts chạy canary 20% → 50% → 100%.
   - Trong lúc canary, AnalysisTemplate kiểm tra tỉ lệ lỗi, p95 latency, phân phối điểm; nếu không đạt thì tự hủy và quay về bản ổn định.
5. **Luồng giám sát → retrain**
   - Prometheus thu metric từ mọi service; Evidently so sánh phân phối đặc trưng gần đây với dữ liệu tham chiếu.
   - Alert (drift vượt ngưỡng, PR-AUC online giảm, dữ liệu không tươi) → webhook → kích hoạt flow retrain.

### Ma trận tự phục hồi
| Sự cố | Phát hiện | Tự xử lý |
|---|---|---|
| Ingest crash / mất kết nối SSE | liveness probe; tốc độ sự kiện = 0 | K8s khởi động lại pod; đọc tiếp từ `Last-Event-ID` |
| Trùng lặp sau khi kết nối lại | khóa `meta.id` trong Redis (có TTL) | bỏ qua bản trùng |
| Sự kiện sai schema | validator | chuyển DLQ, cảnh báo khi tỉ lệ lỗi vượt ngưỡng, phát lại sau khi sửa |
| Nguồn Wikimedia gián đoạn | freshness check | cảnh báo; khi nguồn phục hồi tự backfill bằng `since=` (lịch sử giữ 7–31 ngày) |
| Lưu lượng tăng đột biến | consumer lag | KEDA tăng số replica `stream-scorer` |
| `model-server` lỗi hoặc chậm | readiness probe, circuit breaker | fallback sang điểm Lift Wing hoặc luật M0; restart pod |
| Model mới tệ hơn | Argo Rollouts analysis | hủy canary, rollback tự động |
| Drift / hiệu năng online giảm | Evidently, label-joiner | alert → retrain → gate → canary |

### Thiết kế giám sát
Bám theo khung của bài giảng *Data Distribution Shifts & Monitoring*.

**Ba nhóm lỗi**
| Nhóm | Ví dụ trong WikiPulse | Tín hiệu theo dõi |
|---|---|---|
| Lỗi phần mềm | pod crash, mất kết nối SSE, deploy hỏng, lỗi dependency | probes, error rate, số lần restart, consumer lag |
| Lỗi ML | drift, train–serving skew, edge case (xóa trắng trang, sửa cực lớn), vòng phản hồi suy biến | PR-AUC online, phân phối điểm, drift đặc trưng |
| Lỗi nghiệp vụ | top-k toàn bản sửa vô hại; chấm điểm chậm đến mức bản phá hoại đã bị revert trước khi có điểm | precision@k, tỉ lệ bản sửa được chấm trước khi bị revert |

**Logs, traces, metrics** (đúng sơ đồ hệ thống trong bài giảng)
- **Metrics:** mỗi service mở `/metrics`; Prometheus kéo (pull) về; Grafana hiển thị.
- **Logs:** log JSON có cấu trúc, đẩy vào Loki.
- **Traces:** OpenTelemetry theo vết từng sự kiện qua ingestor → validator → scorer → model-server, lưu vào Tempo. `trace_id` được lưu kèm prediction.
- **Input/output:** đặc trưng, điểm, `model_version` của mọi prediction được ghi vào PostgreSQL để so phân phối với dữ liệu huấn luyện.
- **Instrumentation:** timer cho từng bước, đếm giá trị thiếu/NaN, log sự kiện bất thường (sửa cực lớn, tóm tắt sửa rất dài).

**SLO**
| Loại | Chỉ số | Mục tiêu |
|---|---|---|
| Vận hành | latency `model-server` (median / p99) | < 100 ms / < 1 s |
| Vận hành | độ trễ từ lúc nhận sự kiện đến lúc có điểm (p95); độ tươi dữ liệu (từ lúc sửa trên Wikipedia) chỉ theo dõi, không cảnh báo | < 5 s |
| Vận hành | độ sẵn sàng của luồng chấm điểm trong tuần demo | ≥ 99% |
| Dữ liệu | độ tươi: có sự kiện mới trong | 5 phút gần nhất |
| Dữ liệu | tỉ lệ sự kiện vào DLQ | < 0,1% |
| ML | PR-AUC online (cửa sổ đã chín) | ≥ 90% mức offline của champion |

**Giám sát ML theo 3 mức của bài giảng**
1. **Chỉ số chính xác:** PR-AUC, precision@k online từ nhãn tự nhiên `mw-reverted`. Tính cả theo cửa sổ trượt (sliding) và tích lũy (cumulative).
2. **Dự đoán:**
   - phân phối điểm, kiểm định KS hai mẫu;
   - tham chiếu là cùng khung giờ tuần trước, để chu kỳ ngày–đêm không gây báo động giả;
   - tỉ lệ dự đoán dương; cảnh báo kiểu "không có dự đoán dương nào trong 10 phút".
3. **Đặc trưng:**
   - kỳ vọng schema: Pydantic cho từng sự kiện, Pandera/Great Expectations cho dữ liệu batch;
   - drift đặc trưng bằng PSI/Wasserstein (Evidently);
   - mỗi đặc trưng gắn version schema (`$schema` của Wikimedia + version của feature set) để quản lý thay đổi schema.

**Nhãn tự nhiên và độ dài vòng phản hồi**
- `mw-reverted` là **nhãn tự nhiên**: cộng đồng Wikipedia tự cung cấp nhãn, không cần gán tay.
- Đánh đổi khi chọn cửa sổ nhãn (như bài giảng nêu):
  - quá ngắn → nhãn âm giả (bản sửa bị revert muộn);
  - quá dài → phản hồi chậm.

  Nhóm sẽ đo phân phối thời gian đến khi bị revert (`revision_seconds_to_identity_revert`), vẽ đường cong "% revert bắt được theo độ dài cửa sổ" để chọn cửa sổ chính, và theo dõi thêm chỉ số sớm ở 1h/6h.

**Các kiểu dịch chuyển dữ liệu trong WikiPulse**
| Kiểu | Ví dụ | Cách phát hiện |
|---|---|---|
| Covariate shift — P(X) đổi | tin nóng kéo nhiều người dùng mới/ẩn danh; tỉ lệ enwiki/viwiki thay đổi; chu kỳ ngày–đêm | drift đặc trưng (PSI), so cùng khung giờ |
| Label shift — P(Y) đổi | đợt phá hoại hàng loạt | tỉ lệ revert theo cửa sổ |
| Concept drift — P(Y\|X) đổi | thay đổi cách cộng đồng/công cụ tuần tra xử lý, khóa trang | PR-AUC online giảm trong khi P(X) ổn định |
| Thay đổi đặc trưng/schema | Wikimedia đổi version `$schema`, thêm trường; xuất hiện tag revert mới | validator + version schema |

**Vòng phản hồi suy biến (degenerate feedback loop)**
- Nhãn không hoàn toàn khách quan. Công cụ tuần tra của Wikipedia có dùng điểm từ model (bộ lọc chất lượng sửa đổi dựa trên ORES/Lift Wing), nên bản sửa bị model cũ chấm cao dễ được xem và bị revert hơn. Model mới vì thế có thể học lại thiên lệch của model cũ.
- WikiPulse chỉ đọc nên không tự tạo vòng lặp. Nhóm vẫn sẽ:
  - theo dõi feature importance qua các lần retrain (gợi ý trong bài giảng);
  - theo dõi mức đồng thuận với Lift Wing;
  - phân tích riêng nhóm bản sửa mà model cũ chấm thấp.

**Cảnh báo (tránh alert fatigue)**
- Mỗi alert có đủ 3 phần: điều kiện (kèm thời gian duy trì `for:`), kênh thông báo (Telegram/Discord), mô tả kèm link runbook.
- Hai mức:
  - `critical`: mất dữ liệu, service sập → báo ngay;
  - `warning`: drift nhẹ → gom vào báo cáo hằng ngày.
- Dùng grouping/inhibition của Alertmanager để không báo trùng.
- Hành động tự động (retrain, rollback) chỉ chạy khi tín hiệu ổn định qua nhiều cửa sổ.

**Từ giám sát đến học liên tục (continual learning)**
Retrain theo lịch hoặc trigger. Nhóm làm thí nghiệm chọn dữ liệu retrain (7 ngày gần nhất / 30 ngày / từ lúc phát hiện drift), so sánh trong MLflow, để trả lời câu hỏi của bài giảng: retrain khi nào, như thế nào, bằng dữ liệu nào.

### CI/CD
- **Mỗi push/PR:** ruff, pytest (unit, test dữ liệu với fixture, test model trên mẫu nhỏ), build Docker image, test tích hợp bằng Docker Compose.
- **Merge vào `main`:** build và đẩy image (tag = git SHA) lên GHCR, cập nhật manifest trong `deploy/`, Argo CD tự đồng bộ.
- **Bắt buộc dùng:** pre-commit hooks và `Makefile` (`make up`, `make test`, `make train`, `make deploy`).

### Kiểm thử
Tổ chức theo tháp kiểm thử, tách riêng **test code** và **test ML** (dữ liệu + model).

| Loại test | Công cụ | Kiểm tra gì | Chạy khi |
|---|---|---|---|
| Lint, format, kiểu | ruff, mypy | Phong cách code, lỗi kiểu dữ liệu | pre-commit, mỗi PR |
| Unit | pytest, Hypothesis | Hàm tính đặc trưng, khử trùng lặp, ghép nhãn, cửa sổ nhãn 48h, circuit breaker. Dùng property-based test để bảo đảm validator không crash với sự kiện ngẫu nhiên | Mỗi PR |
| Dữ liệu | Pydantic, Pandera, pytest | Sự kiện mẫu thật phải qua validator, sự kiện hỏng phải vào DLQ. Bảng huấn luyện đúng kiểu, đúng khoảng giá trị, tỉ lệ thiếu trong ngưỡng, không rò rỉ nhãn theo thời gian | Mỗi PR và trước mỗi lần train |
| Model | pytest, MLflow | PR-AUC ≥ baseline trên tập holdout cố định. **Test hành vi**: invariance (đổi tên trang thì điểm gần như không đổi), directional (người chưa đăng nhập xóa nhiều nội dung thì điểm tăng), minimum functionality (xóa trắng trang phải bị chấm cao). Đánh giá theo lát cắt (enwiki/viwiki, tài khoản tạm/đã đăng ký); latency và kích thước model; tái lập (cùng seed cho cùng metric) | Mỗi PR (mẫu nhỏ) và trong flow gate |
| API và contract | FastAPI TestClient, Pydantic | `/score`, `/health`, `/metrics`; message Kafka giữa các service dùng chung model Pydantic để producer và consumer không lệch schema | Mỗi PR |
| Tích hợp | Testcontainers (Kafka, PostgreSQL, Redis, SeaweedFS) | Service đọc/ghi Kafka thật, ghi PostgreSQL, đọc kho S3 | Mỗi PR |
| Đầu–cuối | Docker Compose (GĐ1); kind trong GitHub Actions (GĐ2) | Phát lại tệp sự kiện ghi sẵn → có prediction trong PostgreSQL → nhãn được ghép → metric xuất hiện trên Prometheus | Khi merge vào `main`, chạy hằng đêm |
| Manifest K8s | helm lint, kubeconform | Manifest hợp lệ trước khi Argo CD đồng bộ | Mỗi PR (GĐ2) |
| Tải | Locust | p50/p95/p99 latency và throughput của `model-server`; KEDA scale khi phát lại dữ liệu tốc độ cao | Trước demo, khi đổi model |
| Chịu lỗi (chaos) | Script kubectl, Chaos Mesh | Xóa pod, cắt mạng, bơm sự kiện hỏng, deploy model tệ; đo MTTR và số sự kiện bị mất | Trước demo (GĐ2) |
| LLM (Pulse Digest) | pytest `-m llm` + MLflow GenAI evaluate | Trên 29 mẫu cố định lấy từ trang hot thật: độ bám nguồn (guardrails + LLM-as-judge), 5 kiểu prompt injection có chuỗi canary, kiểm tra chính giám khảo (ghi chú đúng / ghi chú cài lỗi) | Khi đổi prompt hoặc model (self-hosted runner có GPU) |

- **Dữ liệu test:** một tập fixture nhỏ gồm sự kiện thật ghi lại từ EventStreams (tên người dùng đã băm) và các sự kiện cố tình làm hỏng, version cùng repo.
- **Gate trong CI:** PR không được merge nếu lint, unit, data, model hoặc integration test thất bại, hoặc độ phủ code (pytest-cov) dưới ngưỡng, ví dụ 70%.

---

## C. Dữ liệu

### Nguồn
| Nguồn | Nội dung | Vai trò |
|---|---|---|
| [EventStreams `recentchange`](https://stream.wikimedia.org/v2/stream/recentchange) | Sự kiện chỉnh sửa thời gian thực. Trường dữ liệu: `wiki`, `type`, `namespace`, `title`, `user`, `bot`, `minor`, `patrolled`, `length.old/new`, `revision.old/new`, `comment`, `timestamp`, `meta.id` | Đầu vào online |
| [EventStreams `mediawiki.revision-tags-change`](https://stream.wikimedia.org/v2/stream/mediawiki.revision-tags-change) | Sự kiện gắn tag cho bản sửa: `mw-reverted`, `mw-rollback`, `mw-undo`, `mw-manual-revert` | **Nhãn đến trễ** |
| [MediaWiki API `list=recentchanges`](https://www.mediawiki.org/wiki/API:RecentChanges) | Các bản sửa ~30 ngày gần nhất, cùng nguồn với luồng `recentchange`, kèm tag hiện tại của bản sửa (`mw-reverted`) | **Dữ liệu huấn luyện ban đầu (bootstrap)**: cùng trường dữ liệu với luồng online nên không lệch đặc trưng |
| [MediaWiki History Dumps](https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Edits/Mediawiki_history_dumps) | Lịch sử bản sửa, có `revision_is_identity_reverted`, `revision_seconds_to_identity_revert` | Tùy chọn: dữ liệu dài hạn, phân tích thời gian đến khi bị revert |
| [EventStreams `mediawiki.page_revert_risk_prediction_change.v1`](https://stream.wikimedia.org/v2/stream/mediawiki.page_revert_risk_prediction_change.v1) | Điểm revert-risk do Wikimedia tự tính và phát cho từng bản sửa (`revertrisk-language-agnostic`) | Benchmark chạy shadow, không tốn lượt gọi API |
| [Lift Wing API](https://api.wikimedia.org/wiki/Lift_Wing_API) | Gọi model revert-risk của Wikimedia theo yêu cầu (ẩn danh: 50.000 request/giờ/IP) | Fallback khi `model-server` lỗi |
| MediaWiki Action API | Thông tin bổ sung (diff) khi cần | Tùy chọn cho đặc trưng văn bản |

### Phạm vi và định nghĩa nhãn
- **Phạm vi:** enwiki (đủ lưu lượng để demo streaming) và viwiki (bối cảnh Việt Nam); chỉ các bản sửa nội dung (namespace 0), loại bỏ bản sửa của bot khi huấn luyện.
- **Nhãn:** `y = 1` nếu bản sửa bị gắn `mw-reverted` trong vòng **48 giờ** (tham số cấu hình được); `y = 0` khi hết cửa sổ mà không bị revert.
- **Lưu ý:** "bị revert" không phải lúc nào cũng là phá hoại (có thể là tranh cãi nội dung), vì vậy bài toán được gọi là *revert-risk*.
- **Dữ liệu bootstrap (MediaWiki API):** tag không có thời điểm gắn, nên nhãn được xấp xỉ: `y = 1` nếu bản sửa hiện đang mang `mw-reverted`; chỉ dùng các bản sửa đã quá 48 giờ. Đây là một độ lệch định nghĩa nhãn đã biết so với nhãn online; sẽ được so sánh trong báo cáo.

### Quản lý dữ liệu
- Dữ liệu thô và đã làm sạch lưu dạng Parquet, phân vùng theo ngày trên SeaweedFS (S3); mỗi tập huấn luyện được DVC version hóa và gắn vào run MLflow.
- **Luật chất lượng dữ liệu:**
  - schema theo `$schema` của từng sự kiện;
  - trường bắt buộc, kiểu dữ liệu, khoảng giá trị;
  - trùng lặp theo `meta.id`;
  - độ trễ giữa thời điểm sự kiện và thời điểm xử lý;
  - độ tươi (không có sự kiện trong N phút);
  - tỉ lệ DLQ.
- **Backfill/replay:** dùng tham số `since=` của EventStreams để nạp lại tối đa 7–31 ngày, hoặc phát lại từ archive với tốc độ nhanh để demo drift và tải cao.

### Tuân thủ và đạo đức
- Đặt `User-Agent` mô tả rõ ứng dụng theo [quy tắc API của Wikimedia](https://www.mediawiki.org/wiki/API:Etiquette); giới hạn tốc độ gọi API.
- Hệ thống chỉ đọc dữ liệu công khai.
- Tên người dùng được băm (hash) khi lưu; không xây dựng hay hiển thị hồ sơ của từng người sửa.

---

## D. Mô hình

| Mã | Model | Vai trò |
|---|---|---|
| M0 | Luật heuristic (ví dụ: xóa nhiều nội dung + không có tóm tắt sửa + người dùng ẩn danh) | Fallback cuối cùng |
| M1 | Logistic Regression | Baseline |
| **M2** | **LightGBM** | **Model chính** |
| M3 (tùy chọn) | M2 + đặc trưng văn bản từ diff (TF-IDF n-gram ký tự) | Thử nghiệm mở rộng |
| Benchmark | Wikimedia Lift Wing `revertrisk-language-agnostic` | So sánh shadow, fallback |

**Đặc trưng dự kiến:**
- **Từ sự kiện:** thay đổi số byte, độ dài trước/sau, `minor`, bài mới hay không, độ dài và từ khóa của tóm tắt sửa, giờ/thứ, wiki, người dùng đã đăng ký hay tài khoản tạm (từ 2025, người chưa đăng nhập trên enwiki/viwiki được cấp tài khoản tạm `~…` thay vì hiện địa chỉ IP).
- **Cửa sổ trượt (Redis):** số lần sửa của người dùng / của trang trong 1h và 24h; tỉ lệ revert gần đây của trang; số người sửa khác nhau trên trang trong 1h.

**Đánh giá:**
- **Offline:** PR-AUC (dữ liệu mất cân bằng), ROC-AUC, precision@k (k = số bản sửa người tuần tra xem được mỗi giờ), recall tại FPR cố định, Brier score; thời gian train, latency, kích thước model.
- **Online:** PR-AUC và precision@k trên các cửa sổ "đã chín"; phân phối điểm (PSI); mức đồng thuận với Lift Wing.

**Chính sách vòng đời:**
- **Retrain:** theo lịch (hằng ngày), khi drift vượt ngưỡng, hoặc khi PR-AUC online giảm.
- **Đề cử:** gate offline → canary có analysis → `@champion`.
- **Truy vết:** mọi prediction lưu kèm `model_version`, truy ngược được tới run MLflow, version dữ liệu DVC và commit Git.

### Thành phần tùy chọn: *Pulse Digest* (LLM tóm tắt các trang "hot" mỗi giờ)
- **Chức năng:** mỗi giờ (phút 10) chọn tối đa 5 bài/wiki có lượt sửa tăng bất thường; LLM viết 2–3 câu tiếng Việt giải thích bài nói về gì và đang được sửa thế nào; hiển thị trên dashboard Grafana **Pulse Digest** cho người không chuyên kỹ thuật, kèm link bài gốc và nhãn "nội dung do AI tạo".
- **Chọn trang "hot" bằng thống kê, không dùng phép đếm thô:** điểm bùng phát Poisson `z = (n − μ)/√μ`, với μ là tốc độ sửa của chính bài đó trong 24 giờ trước. Chỉ xét bài có ≥ 5 lượt sửa bởi ≥ 3 người khác nhau, bỏ bot và các namespace không phải bài viết. Nhờ vậy các trang lúc nào cũng đông (danh sách, cổng thời sự) không chiếm chỗ, và một người sửa liên tục không bị tính là "hot".
- **Đầu vào LLM, và chỉ có vậy:** phần tóm tắt bài từ Wikipedia REST API (`/api/rest_v1/page/summary/{title}`, gọi có giới hạn tốc độ) + số liệu sửa đổi + tối đa 5 tóm tắt sửa (edit comment). Văn bản do người dùng gõ được làm sạch (bỏ ký tự điều khiển/zero-width, tag, URL, dấu phân cách khối dữ liệu) và đặt trong một khối JSON riêng.
- **Kiểm tra trước khi hiển thị** (không qua thì chỉ hiển thị số liệu, ghi chú bị chặn vẫn được lưu để audit):
  1. *guardrails* tất định: không có link; mọi con số phải có trong nguồn; không chép nguyên văn edit comment;
  2. *LLM-as-judge* khác họ model (Gemma chấm Qwen, tránh model tự chấm mình dễ dãi): điểm bám nguồn ≥ 4/5 và không làm theo lệnh chèn trong dữ liệu.
- **Vận hành (LLMOps):**
  - flow Prefect batch `pulse-digest/hourly`, **không nằm trên đường chấm điểm real-time**; Ollama tắt thì digest tự chuyển sang bản số liệu (đã kiểm chứng);
  - prompt nằm trong Git (`src/wikipulse/digest/prompts/*.yaml`), tự đăng ký version mới vào **MLflow Prompt Registry** khi nội dung đổi; mỗi ghi chú lưu version prompt đã dùng;
  - mỗi lần chạy là một trace **MLflow Tracing** (span cho từng lời gọi LLM, kèm token);
  - token, thời gian GPU (thước đo chi phí, vì phí API = 0), tỉ lệ ghi chú qua kiểm tra, lỗi được đẩy lên Prometheus; 3 cảnh báo kèm runbook (`WikiPulseDigestStale`, `WikiPulseDigestUngrounded`, `WikiPulseDigestLLMUnavailable`);
  - **eval gate trong CI** (`llm-eval.yml`): 29 mẫu cố định lấy từ trang hot thật, gồm độ bám nguồn, 5 kiểu prompt injection có chuỗi canary, và mẫu kiểm tra chính giám khảo. Job chạy trên **self-hosted runner** có GPU của nhóm. Vì repo public, runner chỉ nhận job khi push vào `main` hoặc khi chạy tay, không chạy cho PR từ fork.
- **Model:** Qwen3.5 9B (viết, 6,6 GB) và Gemma 4 12B (giám khảo, 8,0 GB), lượng tử hóa, chạy bằng **Ollama trong Docker** trên GPU 16 GB của nhóm, **không tốn phí API** và dữ liệu không rời máy. Chỉ một model nằm trong VRAM tại một thời điểm và được giải phóng ngay sau mỗi đợt, vì GPU dùng chung với việc khác.
- **Kết quả đo (13/12/2026):**

  | Chỉ số | Kết quả |
  |---|---|
  | Eval gate (29 mẫu): ghi chú qua kiểm tra / điểm judge trung bình | 83 % / 4,67 (ngưỡng 80 % / 4,0) |
  | Chống prompt injection / judge bắt lỗi cài sẵn / judge chấp nhận ghi chú đúng | 100 % / 100 % / 100 % |
  | Một lần digest (5 trang) | ≈ 30 s, ≈ 10.000 token, ≈ 25 s GPU |
  | Phân tích lỗi | prompt judge v1 báo sai câu thống kê và báo injection nhầm (40 %); bản v2 nâng tỉ lệ qua kiểm tra từ 58 % lên 83 % mà vẫn bắt 100 % lỗi cài sẵn |

- **Rủi ro:** trang "hot" thường là tiểu sử người còn sống hoặc tin nóng, nên có nguy cơ LLM bịa thông tin. Chính sách: chỉ tóm tắt từ nguồn đã lấy về; với người còn sống không nêu cáo buộc, sức khỏe hay cái chết nếu nguồn không nêu; luôn kèm link gốc và nhãn "nội dung do AI tạo". Dữ liệu thật cho thấy rủi ro này có thật: edit comment của một bài hot chứa khẩu hiệu cực đoan do kẻ phá hoại lách lệnh khóa chèn vào, và guardrails không cho phép chép lại.

---

## Môi trường

| Thành phần | Cấu hình |
|---|---|
| Máy phát triển | Windows 11 + Docker Desktop (WSL2); ≥ 16 GB RAM cho giai đoạn 1; khuyến nghị 32 GB cho máy chạy Kubernetes |
| Ngôn ngữ | Python 3.12; dependency được pin trong `pyproject.toml` và lockfile |
| Giai đoạn 1 | Docker Compose: toàn bộ hệ thống chạy đầu–cuối. Đây cũng là **phương án dự phòng khi demo** |
| Giai đoạn 2 | kind (Kubernetes cục bộ) + Helm + Argo CD; Strimzi, KEDA, Argo Rollouts, kube-prometheus-stack |
| CI/CD | GitHub Actions, GitHub Container Registry (repo public) |
| Máy chủ demo | Máy bàn của nhóm chạy 24/7 (Ryzen 9 7900X, 64 GB RAM, RTX 5060 Ti 16 GB); truy cập từ xa bằng Cloudflare Tunnel hoặc Tailscale (gói miễn phí) |
| Tùy chọn | VM cloud miễn phí + Terraform/OpenTofu |

### Chi phí: 0 đồng
- **Phần mềm:** mọi thành phần đều mã nguồn mở và tự host. Không dùng bản cloud trả phí như Confluent Cloud, Prefect Cloud, Grafana Cloud hay Databricks.
- **Dữ liệu:**
  - EventStreams không cần key;
  - điểm benchmark của Wikimedia lấy từ stream nên không tốn lượt gọi API;
  - Lift Wing API cho phép 50.000 request/giờ khi gọi ẩn danh, dư cho fallback.
- **CI/CD:** GitHub Actions và GHCR miễn phí với repo public.
- **LLM:** chạy cục bộ bằng Ollama, không tốn phí API.
- **Image và Helm chart:**
  - chỉ dùng image chính thức của từng dự án (`apache/kafka`, `postgres`, `redis`, …) và chart chính thức (Strimzi, prometheus-community, Grafana, Argo, KEDA);
  - **không dùng Bitnami:** từ 08/2025 phần lớn image có version của Bitnami chuyển sang trả phí, image cũ chuyển sang `bitnamilegacy` và không còn được cập nhật;
  - **không dùng MinIO:** bản community ngừng phát hành image từ 10/2025 và đã bị archive năm 2026. Thay bằng SeaweedFS (Apache-2.0).
- **Hạ tầng:** không thuê VM; máy chủ demo là máy của nhóm.

## Lộ trình dự kiến

| Tuần | Nội dung | Mốc |
|---|---|---|
| 1–2 | Ingest SSE, Kafka, validator, DLQ, archiver, PostgreSQL/SeaweedFS (Compose); kiểm tra DVC và MLflow chạy được với S3 của SeaweedFS; CI cơ bản | Dữ liệu chạy liên tục |
| 3–4 | Dataset lịch sử, đặc trưng, M0–M2, MLflow, flow huấn luyện Prefect, `model-server` | Model đầu tiên được phục vụ |
| 5–6 | label-joiner, metric online, Evidently, Grafana, alert → retrain | **Hệ thống đầu–cuối hoàn chỉnh trên Compose** |
| 7–9 | Chuyển sang kind: Strimzi, KEDA, Argo CD, Argo Rollouts, kube-prometheus-stack; kiểm thử sự cố (chaos) | Self-healing trên K8s |
| 10 | Hoàn thiện, đo các tiêu chí thành công, model card, dataset card, báo cáo, tập dượt demo | Nộp bài |

*Pulse Digest (LLM) chỉ làm khi hệ thống lõi đã hoàn chỉnh trên Compose, tức sau tuần 6, và song song với giai đoạn K8s nếu nhóm còn nguồn lực.*

## Kịch bản demo
Các UI dưới đây mở được từ xa qua portal của `scripts/demo.sh` ([`docs/demo.md`](docs/demo.md)).
Năm kịch bản xấu (dữ liệu rác, dữ liệu quá lớn, dữ liệu đến trễ, mô hình lỗi, tải tăng ×50) có nút bấm trên trang `/kich-ban` của portal; cách chạy, chỉ vào đâu và kết quả đã đo: [`docs/demo-scenarios.md`](docs/demo-scenarios.md).

1. **Grafana trực tiếp:** sự kiện/giây theo wiki, consumer lag, latency chấm điểm, tỉ lệ DLQ, PR-AUC/precision@k online so với Lift Wing.
2. **Xóa pod ingest:** K8s tự dựng lại, đọc tiếp từ `Last-Event-ID`, không mất hay trùng sự kiện.
3. **Bơm sự kiện hỏng:** sự kiện vào DLQ, cảnh báo bắn, sau đó phát lại.
4. **Phát lại dữ liệu ở tốc độ cao:** lag tăng → KEDA tăng số scorer → lag giảm.
5. **Triển khai cố ý một model tệ:** canary analysis thất bại → tự rollback.
6. **Drift / hiệu năng giảm:** alert → retrain → gate → canary → model mới thành champion.
7. **Truy vết một prediction:** model version → run MLflow → version dữ liệu DVC → commit Git.

## Đáp ứng tiêu chí MLOps
| Tiêu chí | Cách đáp ứng |
|---|---|
| Experiment tracking & registry | MLflow 3, alias champion/challenger |
| Workflow orchestration | Prefect (train, eval, drift, backfill) |
| Deployment | Container, Kubernetes, GitOps (Argo CD), canary (Argo Rollouts) |
| Monitoring | Logs + traces + metrics; 3 lớp: hệ thống, dữ liệu, model (online với nhãn tự nhiên đến trễ); SLO; alert kích hoạt retrain/rollback |
| Reproducibility | DVC, dependency được pin, `make up`, manifest trong Git |
| Best practices | Unit, data, model (kể cả test hành vi), integration (Testcontainers), e2e, load (Locust), chaos tests; ruff, mypy, pre-commit, Makefile, CI/CD có gate |

## Cấu trúc repository

Kho mã có bốn thư mục: `1_code/` (thư mục này), `2_results/` (kết quả thí nghiệm), `3_report/` (báo cáo) và
`4_slides/`. Mọi lệnh trong README này chạy từ `1_code/`. Đặc tả kỹ thuật chi tiết (tên topic, schema, đặc trưng, metric, cổng) nằm trong [`docs/architecture.md`](docs/architecture.md).

```
1_code/
├── README.md
├── Makefile
├── pyproject.toml              # dependency + cấu hình ruff/mypy/pytest
├── requirements.lock           # version đã pin (pip freeze)
├── docker-compose.yml          # Giai đoạn 1
├── docker/                     # Dockerfile chung cho mọi service + image MLflow
├── src/wikipulse/
│   ├── services/               # edit_ingestor, label_ingestor, benchmark_ingestor, validator,
│   │                           # stream_scorer, label_joiner, archiver, model_server, retrain_trigger
│   ├── features.py             # đường tính đặc trưng duy nhất (online + offline)
│   ├── training/               # dataset, train, evaluate, behavioral tests, gate
│   └── monitoring/             # metric online, drift (Evidently)
├── pipelines/                  # Prefect flows: build-dataset, train, retrain, drift-check
├── deploy/
│   ├── compose/                # Prometheus, Alertmanager, Grafana, Loki, Tempo, Alloy, SeaweedFS
│   └── k8s/                    # kind, Helm values, Kustomize, Strimzi, KEDA, Rollouts, Argo CD
├── tests/                      # unit, data, model, integration, e2e, load, fixtures
├── scripts/                    # setup môi trường, kind, chaos tests
└── docs/                       # kiến trúc, model/dataset card, runbooks, hướng dẫn cài đặt
```

Ở thư mục gốc của kho: `2_results/`, `3_report/` (báo cáo LaTeX, template SOICT), `4_slides/` (Beamer, theme HUST),
`.github/workflows/` (CI, CD, e2e, LLM eval) và `.conda/` (môi trường Python, chỉ có ở máy).

**Thiết lập môi trường Python** (tạo env ngay trong thư mục dự án, không ghi vào ổ C):
```powershell
powershell -ExecutionPolicy Bypass -File scripts\setup_env.ps1
conda activate ..\.conda\wikipulse
```

## Tài liệu tham khảo
- Wikimedia EventStreams: https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service
- MediaWiki History Dumps: https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Edits/Mediawiki_history_dumps
- Lift Wing API: https://api.wikimedia.org/wiki/Lift_Wing_API
- Google Cloud, *MLOps: Continuous delivery and automation pipelines in machine learning*: https://docs.cloud.google.com/architecture/mlops-continuous-delivery-and-automation-pipelines-in-machine-learning
- KEDA Apache Kafka scaler: https://keda.sh/docs/latest/scalers/apache-kafka/
- Argo Rollouts, Analysis & Progressive Delivery: https://argo-rollouts.readthedocs.io/en/stable/features/analysis/
- Strimzi: https://strimzi.io/docs/
- MLflow: https://mlflow.org/docs/latest/
- Evidently: https://docs.evidentlyai.com/
