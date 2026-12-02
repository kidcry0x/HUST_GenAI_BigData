# WikiPulseDigestStale

**Mức độ:** `warning` · **Hành động:** thông báo Discord (gộp nhóm) · **Điều kiện kéo dài:** `10m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
time() - max(wikipulse_digest_last_success_unixtime) > 3 * 3600
```

## Ý nghĩa

Flow `pulse-digest/hourly` (phút 10 mỗi giờ) không hoàn thành trong hơn 3 giờ. Khi không có Ollama, flow vẫn công bố bản digest chỉ có số liệu, nên cảnh báo này nghĩa là **chính flow** bị lỗi hoặc không chạy, không phải do LLM.

Pulse Digest là thành phần tùy chọn và nằm ngoài đường chấm điểm real-time: phát hiện phá hoại không bị ảnh hưởng.

## Nguyên nhân thường gặp

- Container `flows` (Compose) hoặc Prefect worker (K8s) không chạy, nên lịch không được thực thi.
- Không đọc được archive trên SeaweedFS, hoặc Postgres từ chối kết nối (task `load-edits` / `page-risk` hết lượt retry).
- Pushgateway mất dữ liệu (khởi động lại không có volume): flow vẫn chạy nhưng metric biến mất.

## Hệ thống tự xử lý gì

- Các task đọc dữ liệu tự retry (2 lần). Ollama, MLflow hoặc API tóm tắt Wikipedia bị lỗi **không** làm flow thất bại (fallback).
- Dashboard **Pulse Digest** vẫn hiển thị digest cuối cùng đã lưu.

## Người vận hành cần làm gì

1. Mở Prefect UI, xem flow run `pulse-digest` gần nhất và log lỗi.
2. Kiểm tra archive của giờ trước có dữ liệu (dashboard **Ingestion & Data Quality**, `wikipulse_archive_last_flush_unixtime`).
3. Chạy tay cho một giờ cụ thể: `prefect deployment run pulse-digest/hourly -p end=2026-12-13T17:00:00+00:00`.

## Lệnh kiểm tra

```bash
docker compose exec flows prefect flow-run ls --flow-name pulse-digest --limit 5
docker compose logs --tail=200 flows | grep -i digest
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=time() - wikipulse_digest_last_success_unixtime'
```
