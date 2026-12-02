# WikiPulseDLQRateHigh

**Mức độ:** `warning` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `15m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
sum by (job) (rate(wikipulse_validator_events_total{outcome="invalid"}[15m]))
  /
sum by (job) (rate(wikipulse_validator_events_total[15m]))
  > 0.001
```

## Ý nghĩa

Tỉ lệ sự kiện không hợp lệ (bị đưa vào `wiki.edits.dlq`) trên tổng số sự kiện validator xử lý vượt 0,1 % trong 15 phút. Dữ liệu đầu vào có vấn đề về chất lượng hoặc schema.

## Nguyên nhân thường gặp

- Wikimedia đổi schema sự kiện (`$schema` major khác 1, trường mới/đổi tên).
- Sự kiện thiếu trường bắt buộc (`meta.id`, `revision.new`, `title`, `timestamp`) hoặc độ dài âm.
- Đồng hồ lệch: `event_time` ở tương lai quá 5 phút (kiểm tra NTP của máy).
- Có ai đó/chaos test ghi message hỏng vào `wiki.edits.raw` (`scripts/chaos/inject-malformed-events.sh`).

## Hệ thống tự xử lý gì

- Validator không crash: message hỏng được cách ly vào DLQ kèm lý do, message hợp lệ vẫn đi tiếp sang `wiki.edits.clean`.
- Sự kiện bị lọc (bot, namespace ≠ 0, wiki khác) và sự kiện trùng KHÔNG tính vào tỉ lệ invalid.

## Người vận hành cần làm gì

1. Xem phân bố `error_type` trên dashboard **Ingestion & Data Quality** (Invalid by error type).
2. Đọc vài message trong DLQ để thấy lỗi cụ thể (lệnh bên dưới).
3. Nếu là thay đổi schema hợp lệ của Wikimedia: cập nhật `src/wikipulse/schemas.py` + test, rồi phát lại DLQ.
4. Nếu do chaos test: không cần làm gì, alert tự hết khi tỉ lệ trở lại bình thường.

## Lệnh kiểm tra

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic wiki.edits.dlq --from-beginning --max-messages 5
kubectl -n wikipulse exec wikipulse-dual-role-0 -c kafka -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic wiki.edits.dlq --from-beginning --max-messages 5
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=sum by (error_type) (increase(wikipulse_validator_invalid_total[1h]))'
```
