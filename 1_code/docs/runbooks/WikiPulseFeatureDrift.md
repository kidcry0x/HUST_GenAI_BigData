# WikiPulseFeatureDrift

**Mức độ:** `warning` · **Hành động:** webhook `retrain-trigger` → flow `retrain/auto` (trên K8s kèm thông báo Discord/Telegram) · **Điều kiện kéo dài:** `30m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
max(wikipulse_drift_share) > 0.3
```

## Ý nghĩa

Flow `drift-check` (chạy mỗi giờ, Evidently) phát hiện hơn 30 % số feature bị drift khi so 6 giờ dự đoán gần nhất với tập tham chiếu của champion, kéo dài 30 phút. Phân phối dữ liệu thực tế đã khác dữ liệu lúc train.

## Nguyên nhân thường gặp

- Thay đổi thật trong hành vi sửa đổi (sự kiện thời sự, chiến dịch sửa bài, giờ cao điểm khác).
- Thay đổi phía nguồn (Wikimedia đổi định dạng, thêm/bớt wiki trong `WIKIPULSE_WIKIS`).
- Lỗi tính feature (Redis bị xóa, bug trong `features.py`).

## Hệ thống tự xử lý gì

- Alert có nhãn `action=retrain`: Alertmanager gửi webhook tới `retrain-trigger` (`POST /alerts`), service này tạo flow run `retrain/auto` (build dataset 14 ngày từ archive → train → gate → promote nếu tốt hơn).
- `retrain-trigger` có cooldown 6 giờ và idempotency key cho mỗi nhóm alert nên không retrain liên tục.
- Model mới chỉ được promote khi qua gate (PR-AUC ≥ champion, test hành vi); trên K8s còn qua canary.

## Người vận hành cần làm gì

1. Mở báo cáo Evidently mới nhất (`s3://wikipulse/reports/drift/...`) và panel Per-feature drift trên dashboard **ML Monitoring**.
2. Kiểm tra flow run `retrain/auto` trong Prefect UI; nếu gate không đạt, model cũ được giữ.
3. Nếu drift do bug feature: sửa bug, KHÔNG để retrain trên dữ liệu lỗi (tạm silence alert trong Alertmanager).

## Lệnh kiểm tra

```bash
curl -s http://localhost:4200/api/health
docker compose exec flows prefect flow-run ls --limit 5
docker compose logs --tail=50 retrain-trigger
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=wikipulse_feature_drift_score'
```
