# Demo năm kịch bản xấu bằng nút bấm

Tài liệu cho người trình bày. Trang `https://wikipulse.hustlabs.com/kich-ban` có năm nút, mỗi nút
chạy một tình huống xấu trên hệ thống thật đang chạy. Mỗi nút gọi **đúng script đã dùng khi đo
trong báo cáo** (chương 5), chỉ với thông số rút gọn cho vừa thời gian demo.

| # | Kịch bản | Chạy trên | Mất khoảng | Hệ thống phải tự làm gì |
|---|---|---|---|---|
| 1 | Dữ liệu rác | Docker Compose | 20 giây | Đưa 1.000 bản ghi hỏng vào DLQ, không crash |
| 2 | Dữ liệu quá lớn | Docker Compose | 20 giây | Từ chối bản 2 MB; đưa bản 900 KB vào DLQ dạng `too_large` |
| 3 | Dữ liệu đến trễ (cắt mạng 60 s) | Docker Compose | 1,5 phút | Nối lại từ cursor, nạp bù, không mất bản sửa |
| 4 | Mô hình lỗi | Kubernetes (kind) | 2,5 phút | Canary tự hủy, toàn bộ lưu lượng về bản ổn định |
| 5 | Tải tăng ×50 | Kubernetes (kind) | 2,5 phút (tối đa 5) | KEDA tự thêm pod, xả hết lag, rồi thu nhỏ lại |

Thứ tự gợi ý: 1 → 2 → 3 (nhanh, trên Compose), rồi 4 → 5 (lâu hơn, trên cụm). Cả năm mất khoảng
7 phút; nếu thiếu giờ, chọn 1, 3 và 4.

## 1. Chuẩn bị trước buổi trình bày

Trên máy chạy demo (máy của nhóm):

1. Hệ thống phải đang chạy: Docker Compose (profile `core`, `full`, `llm`, `demo`), cụm kind
   (`docker start wikipulse-control-plane`) và tunnel domain (`bash scripts/demo.sh domain`).
   Xem `docs/demo.md`.
2. Bật bảng điều khiển của nút bấm, **giữ cửa sổ terminal này mở suốt buổi**:

   ```bash
   cd 1_code
   ../.conda/wikipulse/python.exe scripts/demo_panel.py     # hoặc: make demo-panel (nếu máy có GNU make)
   ```

   Dòng đầu tiên phải là `demo panel on http://127.0.0.1:18099/panel/api/state (bash: ...)`.
   Cổng 18099 được chọn vì Windows giữ sẵn một số dải cổng quanh 8000 (Hyper-V/WSL), trong đó có
   8099; đổi cổng bằng biến `DEMO_PANEL_PORT` (đặt giống nhau cho bảng điều khiển và
   `demo-gateway`).
3. Mở `https://wikipulse.hustlabs.com/kich-ban` (đăng nhập demo như mọi trang, xem
   `DEMO_ACCESS.md` ở thư mục gốc; hoặc vào trang demo rồi bấm **Kịch bản xấu (nút bấm)**).
   Thanh trạng thái phải có chấm xanh và dòng "Sẵn sàng. Chọn một kịch bản.". Nếu thấy "Bảng
   điều khiển chưa chạy trên máy chủ", quay lại bước 2.
4. Mở sẵn các tab Grafana bằng link trên từng thẻ (đã kèm khoảng thời gian 15 phút gần nhất, tự
   làm mới 5 giây). Tab nên mở: *Ingestion & Data Quality* và *Model Serving & SLO* của Compose,
   *Self-healing* của cụm, trang *Argo Rollouts* của `model-server`.

## 2. Quy tắc khi bấm

- **Bấm hai lần**: lần đầu nút chuyển màu cam "Bấm lần nữa để chạy", lần hai trong vòng 4 giây
  mới chạy. Tránh bấm nhầm.
- **Mỗi lần một kịch bản.** Khi một kịch bản chạy, các nút khác bị khóa. Kịch bản nào cũng tự kết
  thúc và tự dọn (trap của script). Bảng điều khiển còn tự dừng kịch bản vượt quá thời gian tối
  đa (5–10 phút tùy kịch bản).
- **Dừng và khôi phục** (nút đỏ, cũng bấm hai lần): dừng ngay kịch bản đang chạy rồi chạy
  `scripts/chaos/restore-demo.sh`. Script này nối lại mạng cho `edit-ingestor`, xóa NetworkChaos
  còn sót, đưa Rollout `model-server` về alias champion và xóa pod phát lại của KEDA. Chạy lúc
  nào cũng an toàn.
- Kết quả hiện ngay dưới nút (khối chữ đơn cách, giống bảng MTTR trong báo cáo); bấm **Log** để
  xem log. Log đầy đủ của mỗi lần chạy nằm ở `1_code/.cache/demo/runs/`.
- **Cảnh báo** trong Alertmanager cần lỗi kéo dài 15 phút (`for: 15m`) mới bật, nên khi demo hãy
  chỉ vào các biểu đồ, không chờ cảnh báo. Token Telegram/Discord đã hết hạn, nên sẽ **không có
  thông báo về điện thoại** cho tới khi nhóm thay token mới.
- Không chạy demo khi đang chốt số đo: kịch bản 3 làm mất khoảng 1 phút dữ liệu trong cách tính
  độ sẵn sàng (phải ghi lại để loại ra như các lần cắt mạng của C2), kịch bản 5 chèn bản sửa phát
  lại (`rev_id` từ 9·10⁹, đánh dấu `replay:keda`) vào bảng `predictions` của cụm.

## 3. Từng kịch bản

### Kịch bản 1 · Dữ liệu rác

- **Ngoài đời:** nguồn dữ liệu đổi định dạng, một client lỗi gửi JSON vỡ, hoặc có người cố ý
  gửi rác.
- **Nút làm gì:** `TARGET=compose COUNT=1000 scripts/chaos/inject-malformed-events.sh`. Script bơm
  1.000 bản ghi hỏng thẳng vào topic `wiki.edits.raw`, xoay vòng năm kiểu lỗi: không phải JSON,
  JSON cụt, thiếu trường, sai kiểu (`wiki: 42`, `rev_id: "abc"`) và mảng thay cho object.
- **Diễn biến:** khoảng 2 s để bơm xong. Sau 10–15 s, cả 1.000 bản ghi được đếm là `invalid` và
  nằm trong DLQ. Bản sửa hợp lệ vẫn chảy suốt lúc đó.
- **Chỉ vào đâu:** Grafana Compose → *Ingestion & Data Quality* → **Invalid by error type** (vọt
  lên hai loại `JSONDecodeError` và `ValidationError`), **Validator outcomes/s**, **DLQ ratio**.
  Sau đó *Model Serving & SLO* → **Scored/s by source**: đường `model` không hề gãy.
- **Câu gợi ý:** "Một nghìn bản ghi rác được cách ly hết vào hàng DLQ trong khoảng 15 giây.
  Validator không crash, và dòng bản sửa thật vẫn được chấm điểm bình thường."
- **Đã đo:** 5 lần trên Compose (14/12): 1.000/1.000 vào DLQ sau trung vị 7,6 s, MTTR trung bình
  11,7 s, không mất bản sửa nào. Lần bấm thử qua trang ngày 16/12: vào DLQ sau 14,6 s, MTTR 17,2 s.

### Kịch bản 2 · Dữ liệu quá lớn

- **Ngoài đời:** một bản ghi khổng lồ, do lỗi phía nguồn hoặc cố ý, có thể làm hỏng cả một
  pipeline nếu một thành phần không chịu được nó.
- **Nút làm gì:** `TARGET=compose scripts/chaos/inject-oversized-events.sh`. Script bơm 3 bản ghi
  900 KB, sát giới hạn khoảng 1 MB của Kafka, và 1 bản ghi 2 MB, vượt giới hạn đó. Phần đệm là dấu
  nháy kép, trường hợp xấu nhất vì mã hóa JSON làm nó to gấp đôi. Để so sánh: bản ghi thật trung
  vị 1,4 KB, lớn nhất 2,8 KB (mẫu 30.427 bản ghi, 16/12).
- **Diễn biến:** bản 2 MB bị chính Kafka từ chối ngay ở producer (`RecordTooLargeException`), không
  vào được hệ thống. Ba bản 900 KB vào `wiki.edits.raw`. Validator thấy chúng vượt 64 KB nên đánh
  dấu `too_large` mà không parse, và gửi vào DLQ một bản xem trước 2 KB (bản DLQ chỉ khoảng 4 KB).
  Validator không khởi động lại.
- **Chỉ vào đâu:** *Ingestion & Data Quality* → **Invalid by error type**: xuất hiện loại
  `too_large`. *Self-healing* → **WikiPulse services up**: không dịch vụ nào tắt.
- **Câu gợi ý:** "Kịch bản này lúc đầu làm hỏng hệ thống. Khi thử ngày 16/12, nhóm phát hiện một
  bản ghi khoảng 1 MB làm bản sao gửi vào DLQ vượt giới hạn của Kafka. Cả lô thất bại, validator
  thoát, rồi Kafka giao lại đúng lô đó sau mỗi lần khởi động, tức là một *poison pill*. Bản sửa là
  giới hạn 64 KB cho mỗi bản ghi và cắt ngắn bản sao trong DLQ. Giờ bản ghi quá lớn chỉ là một
  dòng trong DLQ."
- **Đã đo (16/12):** trước bản sửa, chạy đúng đoạn code của validator với producer và broker thật
  trong một container riêng: bản ghi 1.040 KB, hoặc 600 KB toàn dấu nháy, gặp `MSG_SIZE_TOO_LARGE`
  khi gửi vào DLQ. Sau bản sửa, chạy trên Compose: bản 2 MB bị từ chối, 3/3 bản 900 KB vào DLQ
  sau 12,1 s, MTTR 14,7 s, 0 lần khởi động lại. Lần bấm thử qua trang: 11,7 s và 14,4 s.
  Kết quả ở `2_results/experiments/chaos_oversized.json`.

### Kịch bản 3 · Dữ liệu đến trễ (cắt mạng)

- **Ngoài đời:** mất mạng, nguồn sự kiện chậm, hoặc chính hệ thống bị dừng. Các bản sửa xảy ra
  trong lúc đó đến trễ và phải được bù, không được mất.
- **Nút làm gì:** `TARGET=compose DURATION=60 scripts/chaos/network-partition.sh`. Script ngắt
  container `edit-ingestor` khỏi mạng Docker trong 60 giây, rồi nối lại.
- **Diễn biến:** trong 60 s không có sự kiện mới, nên độ tươi dữ liệu tăng dần. Khi nối lại, client
  SSE kết nối lại EventStreams với `Last-Event-ID` (cursor chỉ được lưu sau khi Kafka xác nhận),
  nhận lại các sự kiện bị lỡ, và dữ liệu tươi lại sau vài giây. Bản trùng do đọc lại bị validator
  chặn.
- **Chỉ vào đâu:** *Ingestion & Data Quality* → **Data freshness (recentchange)** (dâng lên rồi rơi
  về vài giây), **SSE reconnects**, **Event lag (received_at - event_time)**. *Model Serving & SLO* →
  **Latency: ingest-to-score (SLO) vs event-to-score (freshness)**: event-to-score nhô lên vì các bản sửa đến trễ được chấm sau,
  còn ingest-to-score, độ trễ của chính pipeline, vẫn thấp.
- **Câu gợi ý:** "Hệ thống phân biệt dữ liệu đến trễ với hệ thống chậm. Bản sửa đến trễ vẫn được
  chấm đủ, theo đúng thời gian sự kiện của nó."
- **Đã đo:** 5 lần cắt 5 phút trên Compose (14/12): dữ liệu tươi lại sau trung bình 16,0 s kể từ
  lúc nối mạng, không mất bản sửa nào. Lần dừng thật ngoài kế hoạch 11,5 giờ (14/12): nạp bù
  39.594 bản sửa, không mất bản nào. Lần bấm thử qua trang (16/12, 60 s): tươi lại 6,0 s sau khi
  nối mạng.
- **Dạng đến trễ thứ hai, chỉ cần nói, không cần bấm:** *nhãn* đến trễ. Bản sửa bị hoàn tác
  sau trung vị 56 phút (enwiki), 2,6 giờ (viwiki). Hệ thống chỉ chấm hiệu năng trên các bản sửa đã
  đủ thời gian chờ nhãn, và cũng vì vậy canary (kịch bản 4) không thể đo chất lượng.

### Kịch bản 4 · Mô hình lỗi

- **Ngoài đời:** một phiên bản mô hình mới bị lỗi (huấn luyện sai, artefact hỏng) được triển khai.
- **Nút làm gì:** `TARGET=k8s BAD_VERSION=7 scripts/chaos/deploy-bad-model.sh` trên cụm kind. Ghim
  `model-server` vào phiên bản 7 của registry trong cụm, một phiên bản cố ý trả điểm 0,95 cho mọi
  bản sửa.
- **Diễn biến:** Argo Rollouts tạo canary và chuyển 20% pod sang v7. AnalysisRun đo điểm trung
  bình trên chính pod canary, thấy vô lý, và hủy rollout (`mean-prediction-score` failed). Toàn bộ
  lưu lượng về lại bản ổn định. Khi kết thúc, script tự trả cấu hình về alias champion.
- **Chỉ vào đâu:** trang **Argo Rollouts** → `model-server` (canary xuất hiện ở bước 20%, rồi
  rollout chuyển *Degraded* vì bị hủy). Grafana của cụm → *Self-healing* → **Served model
  versions (canary / rollback)**, **Argo Rollouts phase (K8s)**.
- **Câu gợi ý:** "Phiên bản lỗi chỉ chạm tới 20% pod trong khoảng hai phút, rồi tự bị gỡ, không ai
  phải can thiệp. Lỗi về chất lượng thì canary không thấy được vì chưa có nhãn, nên lớp chặn thứ
  nhất là cổng kiểm tra ngoại tuyến trước khi đăng ký champion."
- **Đã đo:** 14/12: canary tự hủy sau 127 s, bản ổn định đủ 5 pod sau 133 s. Lần bấm thử qua trang
  (16/12): hủy sau 127,2 s, đủ pod sau 132,7 s.

### Kịch bản 5 · Tải tăng ×50

- **Ngoài đời:** một sự kiện thời sự làm số bản sửa tăng vọt, hoặc hệ thống phải xử lý một khối
  dồn sau sự cố.
- **Nút làm gì:** `scripts/experiments/k8s_keda.py --factors 50 --duration 120`. Một pod trong cụm
  (`keda-replay`) phát lại bản sửa thật với 50 bản/giây trong 2 phút, gấp khoảng 50 lần lưu lượng
  thật (khoảng 1 bản/giây). Mỗi bản phát lại có `rev_id` riêng từ 9·10⁹ nên không lẫn với bản sửa
  thật.
- **Diễn biến:** lag của consumer group `stream-scorer` vượt ngưỡng 50 ngay khi bắt đầu phát. KEDA
  kiểm tra mỗi 15 s nên thêm pod sau tối đa khoảng 15 s; pod mới sẵn sàng sau 10–25 s. Khi ngừng phát, lag về gần 0
  ngay; số pod giảm dần sau thời gian chờ của KEDA.
- **Chỉ vào đâu:** Grafana của cụm → *Self-healing* → **stream-scorer replicas vs lag (KEDA)**; trang
  demo, ô **stream-scorer (KEDA)** ở phần Kubernetes.
- **Câu gợi ý:** "Không ai chỉnh số pod. KEDA nhìn lag của Kafka, tự mở rộng khi dữ liệu dồn về,
  và tự thu nhỏ khi hết tải."
- **Đã đo:** 14/12 (mức ×50 và ×100): KEDA thêm pod sau 10–12 s, pod thứ hai sẵn sàng sau khoảng
  23 s, không có tồn đọng. Lần bấm thử qua trang (16/12): KEDA lên 3 pod, pod thứ hai sẵn sàng sau
  12,5 s, lag xả hết 2,0 s sau khi ngừng phát.

## 4. Chạy bằng lệnh, không qua nút

Từ `1_code/` trong Git Bash (với kịch bản trên cụm, chạy `source .tools/env.sh` trước):

```bash
TARGET=compose COUNT=1000 bash scripts/chaos/inject-malformed-events.sh     # 1
TARGET=compose bash scripts/chaos/inject-oversized-events.sh                # 2  (make chaos-oversized)
TARGET=compose DURATION=60 bash scripts/chaos/network-partition.sh          # 3
TARGET=k8s BAD_VERSION=7 bash scripts/chaos/deploy-bad-model.sh             # 4
../.conda/wikipulse/python.exe scripts/experiments/k8s_keda.py \
    --factors 50 --duration 120 --out .cache/demo/runs/keda-manual.json     # 5
bash scripts/chaos/restore-demo.sh                                          # khôi phục
```

Kịch bản 5 phải có `--out` trỏ ra ngoài `2_results/`, để không ghi đè kết quả thí nghiệm KEDA.

## 5. Kết quả bấm thử qua trang ngày 16/12

Cả năm nút được bấm thật qua `https://wikipulse.hustlabs.com/kich-ban` vào đêm 15–16/12 (giờ Việt
Nam), trước khi chốt số liệu D3:

| # | Kết quả |
|---|---|
| 1 | 1.000 bản ghi vào DLQ sau 14,6 s; luồng hợp lệ chảy lại sau 17,2 s |
| 2 | Bản 2 MB bị Kafka từ chối; 3 bản 900 KB vào DLQ sau 11,7 s; MTTR 14,4 s |
| 3 | Mất mạng 60,7 s; dữ liệu tươi lại 6,0 s sau khi nối mạng |
| 4 | Canary v7 tự hủy sau 127,2 s; bản ổn định đủ pod sau 132,7 s |
| 5 | 6.000 bản phát lại trong 120 s, cả 6.000 được chấm; KEDA lên 3 pod, pod thứ hai sẵn sàng sau 12,5 s; lag lớn nhất 279, xả hết 2,0 s sau khi ngừng phát; event-to-score p95 2,28 s |
| Dừng giữa chừng | Bấm **Dừng và khôi phục** 2 s sau khi cắt mạng: `edit-ingestor` có mạng lại sau 3 s |

## 6. Cách nút bấm hoạt động

```
Trình duyệt ──► Cloudflare tunnel ──► demo-gateway (Caddy, đăng nhập demo)
                                           │  /kich-ban   → deploy/demo/portal/kich-ban.html
                                           │  /panel/*    → host.docker.internal:18099
                                           ▼
                                  scripts/demo_panel.py (trên máy chủ, chỉ nghe 127.0.0.1)
                                           │  chỉ nhận mã kịch bản, không nhận lệnh
                                           ▼
                                  bash scripts/chaos/*.sh  (docker, kubectl như khi đo)
```

- Bảng điều khiển chạy trên máy chủ chứ không trong container, vì các kịch bản cần `docker`,
  `kubectl` và cấu hình cụm kind của máy (`.tools/env.sh`), giống hệt lúc đo.
- Bảo vệ: phải qua lớp đăng nhập demo; mỗi POST phải có header `X-WikiPulse-Panel: 1` (một form
  từ trang khác không đặt được header này); trình duyệt chỉ gửi mã kịch bản trong danh sách cố
  định; mỗi lần một kịch bản; mỗi kịch bản có thời gian tối đa.
- API: `GET /panel/api/state`, `POST /panel/api/run/<id>`, `POST /panel/api/stop` (dừng và khôi
  phục), `POST /panel/api/restore`, `GET /panel/api/log/<id>`.
