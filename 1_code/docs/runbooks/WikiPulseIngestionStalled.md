# WikiPulseIngestionStalled

**Mức độ:** `critical` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `2m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
time() - max by (job, stream) (wikipulse_sse_last_event_unixtime{stream="recentchange"}) > 300
```

## Ý nghĩa

Không nhận được sự kiện `recentchange` nào mới hơn 300 s (5 phút). Toàn bộ pipeline phía sau (validator, chấm điểm, nhãn) sẽ không có dữ liệu mới; đây là vi phạm SLO độ tươi dữ liệu.

## Nguyên nhân thường gặp

- `edit-ingestor` chết hoặc treo (xem WikiPulseServiceDown).
- Mất kết nối Internet / DNS tới `stream.wikimedia.org`, hoặc Wikimedia EventStreams đang bảo trì.
- Bị Wikimedia chặn/giới hạn do thiếu `User-Agent` hợp lệ (`WIKIPULSE_USER_AGENT` phải có thông tin liên hệ).
- Kafka không nhận ghi (đĩa đầy, broker down) nên ingestor dừng ở bước produce.

## Hệ thống tự xử lý gì

- Ingestor tự kết nối lại SSE với backoff và tiếp tục từ `Last-Event-ID` lưu trong Redis (không mất, không trùng sự kiện).
- Pod/container bị treo được liveness heartbeat (K8s) hoặc restart policy (Compose) khởi động lại.
- Alert `WikiPulseNoPositivePredictions` và `WikiPulseScoringLatencyHigh` bị chặn trong lúc này.

## Người vận hành cần làm gì

1. Kiểm tra `wikipulse_sse_connected` và `wikipulse_sse_reconnects_total` trên dashboard **Ingestion & Data Quality**.
2. Thử kết nối từ máy: `curl -s -H 'Accept: text/event-stream' -A "$WIKIPULSE_USER_AGENT" https://stream.wikimedia.org/v2/stream/recentchange | head -c 500`.
3. Kiểm tra Kafka còn ghi được không (đĩa, broker).
4. Nếu EventStreams ngừng lâu: sau khi có lại, ingestor tự resume; nếu khoảng trống vượt thời gian lưu của EventStreams thì đặt `WIKIPULSE_BACKFILL_SINCE` để backfill.

## Lệnh kiểm tra

```bash
docker compose logs --tail=100 edit-ingestor
kubectl -n wikipulse logs deploy/edit-ingestor --tail=100
docker compose exec redis redis-cli get sse:cursor:recentchange
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=time() - max(wikipulse_sse_last_event_unixtime)'
```
