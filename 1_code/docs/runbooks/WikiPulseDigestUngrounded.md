# WikiPulseDigestUngrounded

**Mức độ:** `warning` · **Hành động:** thông báo Discord (gộp nhóm) · **Điều kiện kéo dài:** `90m` (2 lần chạy liên tiếp)

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`):

```promql
max(wikipulse_digest_grounded_ratio) < 0.5
```

## Ý nghĩa

Trong ít nhất 2 lần chạy liên tiếp, hơn một nửa số ghi chú do LLM viết bị chặn: hoặc vi phạm luật cứng (`guardrails.py`: con số không có trong nguồn, có link, chép nguyên văn edit summary), hoặc bị judge chấm dưới 4 / phát hiện làm theo injection. Dashboard khi đó chủ yếu hiển thị bản chỉ có số liệu.

Đây là **drift chất lượng của LLM**. Nó tương tự `WikiPulseOnlinePerformanceDrop` của model phân loại, nhưng không có nhãn thật: tín hiệu đến từ guardrails và judge.

## Nguyên nhân thường gặp

- Đổi model hoặc prompt mà không qua eval gate (`llm-eval.yml`, `pytest -m llm tests/llm`).
- Loại trang hot thay đổi: tin nóng với phần tóm tắt Wikipedia chưa cập nhật, nên model "bù" thông tin từ kiến thức riêng.
- Một đợt phá hoại có tổ chức: edit summary chứa nhiều nội dung tấn công, judge chặn nhiều hơn. Trường hợp này là **hành vi đúng**.
- Ollama bị tranh GPU (timeout), model trả lời lỗi định dạng.

## Hệ thống tự xử lý gì

- Ghi chú bị chặn **không bao giờ** được hiển thị: dashboard dùng văn bản chỉ có số liệu (an toàn).
- Ghi chú bị chặn vẫn được lưu kèm lý do trong JSON trên S3 (`digest/date=.../hour=....json`: `llm_summary`, `guardrail_violations`, `judge_unsupported`) và trong trace MLflow, để phân tích lỗi.

## Người vận hành cần làm gì

1. Mở dashboard **Pulse Digest**, panel *Kết quả kiểm tra*: lý do chặn chủ yếu là `guardrail` hay `judge_rejected`?
2. Mở MLflow, experiment `wikipulse-pulse-digest`, tab Traces: xem input/output của các span `pulse-digest.writer` và `pulse-digest.judge`.
3. Chạy lại eval gate với model và prompt hiện tại: `docker compose --profile llm up -d` rồi `pytest -m llm tests/llm -o addopts=""`. Nếu gate fail, quay lại version prompt trước (MLflow Prompt Registry) hoặc model trước (`WIKIPULSE_LLM_MODEL`).
4. Nếu lỗi do loại trang mới, bổ sung case vào bộ eval (`scripts/build_digest_eval_set.py`) trước khi sửa prompt.

## Lệnh kiểm tra

```bash
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=wikipulse_digest_fallbacks'
docker compose exec -T postgres psql -U wikipulse -d wikipulse -c \
  "SELECT window_end, fallback_reason, count(*) FROM digest_items GROUP BY 1, 2 ORDER BY 1 DESC LIMIT 20"
```
