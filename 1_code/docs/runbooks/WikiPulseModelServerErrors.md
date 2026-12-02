# WikiPulseModelServerErrors

**Mức độ:** `critical` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `5m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
sum by (job) (rate(wikipulse_model_requests_total{status=~"5.."}[5m]))
  /
sum by (job) (rate(wikipulse_model_requests_total[5m]))
  > 0.05
```

## Ý nghĩa

Hơn 5 % request tới `model-server` trả về HTTP 5xx trong 5 phút liên tục. Model không chấm được điểm nên `stream-scorer` phải dùng đường dự phòng.

## Nguyên nhân thường gặp

- Model vừa promote có lỗi (thiếu feature, sai `feature_set_version`, artefact hỏng trên SeaweedFS).
- MLflow hoặc SeaweedFS không truy cập được khi model-server tải/hot-reload model.
- Thiếu bộ nhớ khi tải model lớn; exception trong code tiền xử lý.
- Request sai schema thường trả 422 (không tính là 5xx); 5xx là lỗi phía server.

## Hệ thống tự xử lý gì

- `stream-scorer`: sau 5 lỗi liên tiếp circuit breaker mở 30 s, chấm bằng Lift Wing rồi luật M0, không mất sự kiện.
- Kubernetes: trong lúc canary, AnalysisTemplate `model-server-canary` kiểm tra tỉ lệ 5xx của pod canary < 5 %; vượt ngưỡng thì Argo Rollouts abort và quay về bản stable.
- Alert `WikiPulseFallbackActive` bị chặn khi alert này đang bắn (tránh báo trùng).

## Người vận hành cần làm gì

1. Mở dashboard **WikiPulse – Model Serving & SLO**: xem 5xx theo `endpoint` và version model đang phục vụ.
2. Kiểm tra `GET /model` và log model-server.
3. Nếu do version mới: đặt lại alias `champion` về version trước trong MLflow (UI hoặc `MlflowClient().set_registered_model_alias(...)`); model-server hot-reload trong `MODEL_POLL_SECONDS` (60 s).
4. Nếu do MLflow/SeaweedFS: khôi phục các service đó trước.

## Lệnh kiểm tra

```bash
curl -s http://localhost:18000/ready; curl -s http://localhost:18000/model
docker compose logs --tail=200 model-server
kubectl -n wikipulse logs -l app.kubernetes.io/name=model-server --tail=100 --prefix
kubectl argo rollouts get rollout model-server -n wikipulse
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=sum by (status) (rate(wikipulse_model_requests_total[5m]))'
```
