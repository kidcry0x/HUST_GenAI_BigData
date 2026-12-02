# WikiPulseTrainingStale

**Mức độ:** `warning` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `10m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
time() - max(wikipulse_train_last_success_unixtime) > 48 * 3600
```

## Ý nghĩa

Lần train thành công gần nhất (`wikipulse_train_last_success_unixtime`, đẩy qua Pushgateway) cách đây hơn 48 giờ. Retrain hằng ngày (02:00 UTC) đã thất bại ít nhất hai lần liên tiếp hoặc không chạy.

## Nguyên nhân thường gặp

- Flow `retrain/auto` lỗi (thiếu dữ liệu archive, SeaweedFS/MLflow lỗi, hết bộ nhớ).
- Container `flows` (Compose) hoặc Prefect worker (K8s) không chạy nên lịch không được thực thi.
- Pushgateway bị xóa dữ liệu (restart không có volume) nên metric mất dù train vẫn chạy.

## Hệ thống tự xử lý gì

- Không tự xử lý; model champion hiện tại vẫn tiếp tục phục vụ (an toàn).

## Người vận hành cần làm gì

1. Mở Prefect UI, xem flow run `retrain/auto` gần nhất và log lỗi.
2. Kiểm tra tài nguyên của job train (Compose: giới hạn 1536M của `flows`; K8s: `memory_limit` trong base job template của work pool `k8s-pool`).
3. Chạy tay: `make train` (Compose) hoặc `prefect deployment run train/manual` (K8s).

## Lệnh kiểm tra

```bash
docker compose exec flows prefect flow-run ls --limit 10
docker compose logs --tail=200 flows
kubectl -n wikipulse get jobs,pods -l app.kubernetes.io/name=flows
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=time() - wikipulse_train_last_success_unixtime'
```
