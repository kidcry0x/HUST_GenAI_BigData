# WikiPulseScoringLatencyHigh

**Mức độ:** `warning` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `10m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
histogram_quantile(0.95,
  sum by (job, le) (rate(wikipulse_ingest_to_score_seconds_bucket[5m]))
) > 5
```

## Ý nghĩa

p95 của `wikipulse_ingest_to_score_seconds` (thời điểm chấm − thời điểm `edit-ingestor` nhận sự kiện) vượt 5 s trong 10 phút: SLO độ trễ **của chính pipeline WikiPulse** đang bị vi phạm.

SLO cố ý **không** tính độ trễ giao sự kiện của Wikimedia (`event_time → received_at`, đo ngày 13/12/2026: p50 ≈ 3,4 s, p95 ≈ 16 s). Phần đó nằm ngoài tầm kiểm soát; nếu cảnh báo dựa trên `wikipulse_event_to_score_seconds` (gồm cả độ trễ đó) thì cảnh báo sẽ bật gần như liên tục mà không có gì để sửa (alert fatigue). `wikipulse_event_to_score_seconds` vẫn được vẽ trên dashboard như chỉ số độ tươi của dữ liệu.

## Nguyên nhân thường gặp

- Consumer lag tăng: lưu lượng sửa đổi tăng đột biến, `stream-scorer` không kịp xử lý.
- `model-server` chậm (CPU bị giới hạn, model nặng), hoặc đang dùng fallback Lift Wing (timeout 2 s, gọi qua Internet).
- Redis/Postgres chậm (đĩa đầy, nhiều kết nối).
- Sự kiện đến trễ từ EventStreams (histogram `wikipulse_event_lag_seconds`) **không** làm cảnh báo này bật; nếu chỉ độ tươi kém mà SLO vẫn đạt thì vấn đề nằm ở phía Wikimedia.

## Hệ thống tự xử lý gì

- Kubernetes: KEDA tăng số replica `stream-scorer` theo lag của group `stream-scorer` (tối đa 6 = số partition của `wiki.edits.clean`).
- Circuit breaker cắt các lời gọi model-server bị timeout (0,5 s) để không chặn vòng lặp.

## Người vận hành cần làm gì

1. Tách độ trễ nội bộ: `wikipulse_scoring_duration_seconds` (tính đặc trưng + gọi model) so với `wikipulse_ingest_to_score_seconds` (gồm cả thời gian chờ trong Kafka). Chênh lệch lớn nghĩa là sự kiện xếp hàng (consumer lag).
2. Xem lag Kafka trên dashboard **Ingestion & Data Quality**; trên Compose có thể chạy thêm consumer: `docker compose up -d --scale stream-scorer=3` (lưu ý: Prometheus Compose chỉ scrape một instance).
3. Nếu model-server chậm: kiểm tra CPU limit, latency p99 của `wikipulse_model_inference_seconds`.

## Lệnh kiểm tra

```bash
kubectl -n wikipulse get scaledobject,hpa stream-scorer
kubectl -n wikipulse top pods
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group stream-scorer
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=histogram_quantile(0.95, sum by (le) (rate(wikipulse_ingest_to_score_seconds_bucket[5m])))'
```
