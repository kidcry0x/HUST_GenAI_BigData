# WikiPulseOnlinePerformanceDrop

**Mức độ:** `warning` · **Hành động:** webhook `retrain-trigger` → flow `retrain/auto` (trên K8s kèm thông báo Discord/Telegram) · **Điều kiện kéo dài:** `1h`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
min by (wiki) (wikipulse_online_pr_auc_ratio) < 0.9
  and on (wiki)
min by (wiki) (wikipulse_online_window_size) >= 200
```

## Ý nghĩa

PR-AUC online (trên các dự đoán đã có nhãn trưởng thành: `mw-reverted` trong 48 giờ) của một wiki thấp hơn 90 % PR-AUC offline trong 1 giờ, với cửa sổ đủ lớn (≥ 200 dự đoán). Mẫu số là PR-AUC offline của chính các phiên bản đã chấm cửa sổ, trên cùng wiki (metric `pr_auc__wiki_<wiki>` của run huấn luyện), có trọng số theo số dự đoán mỗi phiên bản chấm; gauge `wikipulse_online_reference_pr_auc` cho biết mẫu số. Model đã chấm cửa sổ kém hơn kỳ vọng trên dữ liệu thật.

**Lưu ý: cửa sổ là dữ liệu của 2–3 ngày trước.** Nếu champion đã đổi sau đó, cảnh báo nói về phiên bản cũ. Xem trường `versions` trong log `online metrics` của label-joiner trước khi kết luận (ví dụ ngày 15/12: cửa sổ toàn điểm của v3 trong khi v4 đã phục vụ 27 giờ).

## Nguyên nhân thường gặp

- Concept drift: kiểu phá hoại mới mà model chưa thấy.
- Label shift: tỉ lệ revert thực tế thay đổi (xem `wikipulse_online_revert_rate`).
- Model mới promote nhưng tập holdout không đại diện.
- Nhãn bị thiếu/chậm (label-ingestor lỗi) làm sai số liệu online.

## Hệ thống tự xử lý gì

- Nhãn `action=retrain` → webhook `retrain-trigger` → flow `retrain/auto`, có cooldown 6 giờ; model mới phải qua gate trước khi promote. Alertmanager gửi lại cảnh báo đang firing; cùng một đợt firing (cùng `startsAt`) có cùng khóa idempotency, Prefect trả lại flow run cũ và `wikipulse_retrain_triggers_total{result="duplicate"}` tăng thay vì `triggered`.
- Benchmark với model revert-risk của Wikimedia trên cùng cửa sổ giúp phân biệt "model kém" với "dữ liệu khó hơn".

## Người vận hành cần làm gì

1. So sánh PR-AUC WikiPulse với Wikimedia trên dashboard **ML Monitoring**: nếu cả hai cùng giảm thì dữ liệu khó hơn, không chỉ do model.
2. Kiểm tra label-ingestor/label-joiner hoạt động bình thường (nhãn đang về).
3. Theo dõi flow run retrain; nếu gate thất bại nhiều lần, cần xem lại feature hoặc dữ liệu train.

## Lệnh kiểm tra

```bash
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=wikipulse_online_pr_auc_ratio'
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=wikipulse_online_reference_pr_auc'
docker compose logs label-joiner | grep '"online metrics"' | tail -1   # versions: ai đã chấm cửa sổ
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=wikipulse_online_benchmark_pr_auc'
docker compose logs --tail=50 label-joiner
kubectl -n wikipulse logs deploy/retrain-trigger --tail=50
```
