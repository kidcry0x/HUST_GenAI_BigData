# WikiPulseFallbackActive

**Mức độ:** `warning` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `10m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
sum by (job, reason) (rate(wikipulse_fallback_total[5m])) > 0
```

## Ý nghĩa

`stream-scorer` đang chấm điểm bằng đường dự phòng (Lift Wing hoặc luật M0) thay vì `model-server` trong 10 phút liên tục. Hệ thống vẫn chạy nhưng chất lượng dự đoán có thể khác model champion.

## Nguyên nhân thường gặp

- `reason=circuit_open`: circuit breaker mở sau 5 lỗi liên tiếp của model-server.
- `reason=model_timeout`: model-server trả lời chậm hơn 0,5 s.
- `reason=model_error`: model-server trả 5xx/503 (chưa có model, `/ready` = 503) hoặc không kết nối được.
- `reason=liftwing_error` / `liftwing_circuit_open`: Lift Wing cũng lỗi, đang dùng luật M0.
- Mới cài đặt, chưa train model nào: đây là trạng thái bình thường cho đến khi chạy `make bootstrap-data && make train`.

## Hệ thống tự xử lý gì

- Chuỗi dự phòng model-server → Lift Wing → luật M0 giữ pipeline chạy; cột `predictions.source` ghi lại nguồn của từng dự đoán.
- Circuit breaker half-open sau 30 s và tự đóng khi model-server trả lời lại.
- Kubernetes: pod model-server lỗi được restart; Rollout canary lỗi bị abort.

## Người vận hành cần làm gì

1. Xem `reason` trong nhãn và dashboard **WikiPulse – Self-Healing** (Scored/s by source).
2. Kiểm tra model-server: `/ready`, `/model`, log. Nếu chưa có model: chạy flow `build-dataset` rồi `train`.
3. Nếu đang có WikiPulseModelServerErrors thì xử lý alert đó trước.

## Lệnh kiểm tra

```bash
curl -s http://localhost:18000/ready
docker compose logs --tail=100 stream-scorer | grep -i -E 'fallback|circuit'
kubectl -n wikipulse logs deploy/stream-scorer --tail=100 | grep -i -E 'fallback|circuit'
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=sum by (reason) (rate(wikipulse_fallback_total[5m]))'
```
