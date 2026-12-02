# WikiPulseServiceDown

**Mức độ:** `critical` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `1m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
up{job=~"wikipulse-.*"} == 0
```

## Ý nghĩa

Prometheus không scrape được `/metrics` của một service WikiPulse (`job` trong nhãn) trong hơn 1 phút: tiến trình đã chết, đang khởi động lại liên tục, hoặc không còn lắng nghe cổng metrics. Khi alert này bắn, các alert khác cùng `job` bị Alertmanager chặn (inhibit) để tránh báo trùng.

## Nguyên nhân thường gặp

- Container/pod bị OOM-kill (vượt memory limit) hoặc crash do lỗi code (xem log `level=ERROR`).
- Phụ thuộc chưa sẵn sàng lúc khởi động (Kafka, Postgres, Redis, MLflow) nên service thoát và bị restart liên tục (CrashLoopBackOff).
- Liveness probe heartbeat thất bại (`python -m wikipulse.health check --max-age 60`): vòng lặp chính bị treo nên kubelet restart pod.
- Sai cấu hình biến môi trường sau khi đổi `.env` / ConfigMap.

## Hệ thống tự xử lý gì

- Compose: `restart: unless-stopped` khởi động lại container khi tiến trình thoát (Compose KHÔNG restart container chỉ vì `unhealthy`).
- Kubernetes: Deployment/Rollout tạo lại pod; liveness probe (heartbeat) restart container bị treo; `model-server` có 5 replica nên mất một pod không làm gián đoạn chấm điểm.
- Nếu `model-server` chết, `stream-scorer` mở circuit breaker và chuyển sang Lift Wing → luật M0 (xem WikiPulseFallbackActive).

## Người vận hành cần làm gì

1. Xác định service và thời điểm bắt đầu trên dashboard **WikiPulse – Self-Healing**.
2. Đọc log ngay trước khi chết (lệnh bên dưới); tìm `Traceback`, `OOMKilled`, lỗi kết nối.
3. Nếu OOM: tăng `memory` limit của service (docker-compose.yml `deploy.resources.limits` hoặc manifest trong `deploy/k8s/base/apps/`).
4. Nếu phụ thuộc lỗi: xử lý phụ thuộc trước (Kafka/Postgres/Redis), service sẽ tự lên lại.
5. Nếu do bản deploy mới: rollback (`git revert` commit đổi image tag trong `deploy/k8s/overlays/dev`, Argo CD tự đồng bộ).

## Lệnh kiểm tra

```bash
docker compose ps
docker compose logs --tail=200 <service>
docker inspect -f '{{.RestartCount}} {{.State.OOMKilled}}' $(docker compose ps -q <service>)
kubectl -n wikipulse get pods -o wide
kubectl -n wikipulse describe pod -l app.kubernetes.io/name=<service>
kubectl -n wikipulse logs deploy/<service> --previous --tail=200
curl -s 'http://localhost:9090/api/v1/query?query=up%7Bjob%3D~%22wikipulse-.*%22%7D'
```
