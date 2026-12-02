# WikiPulseNoPositivePredictions

**Mức độ:** `warning` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `5m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
(sum(increase(wikipulse_predicted_positive_total[10m])) or vector(0)) == 0
  and
sum(increase(wikipulse_scored_total[10m])) > 50
```

## Ý nghĩa

Trong 10 phút không có dự đoán dương tính nào (không sửa đổi nào bị đánh giá là có nguy cơ bị revert) trong khi đã chấm hơn 50 sửa đổi. Gần như chắc chắn là lỗi model/ngưỡng chứ không phải Wikipedia bỗng hết phá hoại.

## Nguyên nhân thường gặp

- Model mới có ngưỡng (`threshold`) quá cao hoặc đầu ra bị lệch (luôn gần 0).
- Feature bị lỗi (ví dụ Redis mất dữ liệu rolling features, giá trị toàn 0).
- Luật M0 dự phòng quá bảo thủ khi đang ở chế độ fallback.

## Hệ thống tự xử lý gì

- Alert chỉ thông báo (không tự retrain). Trong canary K8s, AnalysisTemplate kiểm tra điểm trung bình nằm trong khoảng hợp lý và abort nếu model trả điểm bất thường.
- Alert bị chặn khi WikiPulseIngestionStalled đang bắn.

## Người vận hành cần làm gì

1. Xem heatmap phân bố điểm và tỉ lệ dương tính trên dashboard **ML Monitoring**.
2. Kiểm tra version model đang phục vụ (`GET /model`) và ngưỡng đã log trong MLflow.
3. Nếu do model mới: chuyển alias `champion` về version trước.
4. Kiểm tra Redis (feature) còn dữ liệu.

## Lệnh kiểm tra

```bash
curl -s http://localhost:18000/model
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=sum(rate(wikipulse_prediction_score_sum[15m])) / sum(rate(wikipulse_prediction_score_count[15m]))'
docker compose exec postgres psql -U postgres -d wikipulse -c "select source, count(*), avg(score), sum(predicted_label::int) from predictions where scored_at > now() - interval '1 hour' group by source"
```
