# WikiPulseDigestLLMUnavailable

**Mức độ:** `warning` · **Hành động:** thông báo Discord (gộp nhóm) · **Điều kiện kéo dài:** `3h`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`):

```promql
sum(wikipulse_digest_fallbacks{reason=~"llm_unavailable|llm_error|judge_error"}) > 0
  unless
sum(wikipulse_digest_items{generated_by="llm"}) > 0
```

## Ý nghĩa

Trong 3 giờ, digest chỉ công bố bản số liệu, và nguyên nhân là LLM: Ollama không truy cập được, thiếu model writer/judge, hoặc mọi lời gọi đều lỗi/timeout.

Đây là trạng thái **được thiết kế để chấp nhận được**: Pulse Digest suy giảm chứ không hỏng, và luồng phát hiện phá hoại không bị ảnh hưởng.

## Nguyên nhân thường gặp

- Ollama bị tắt có chủ ý để nhường GPU cho việc khác (`docker compose stop ollama`). Khi đó chỉ cần **silence** cảnh báo trong Alertmanager.
- Không bật profile `llm` (`docker compose --profile llm up -d`), hoặc chưa tải model (service `ollama-pull`).
- GPU bị tiến trình khác chiếm gần hết VRAM: model nạp chậm hoặc chạy một phần trên CPU, vượt `WIKIPULSE_LLM_TIMEOUT_SECONDS` (180 s).
- K8s: pod của flow không truy cập được `WIKIPULSE_OLLAMA_URL` (`host.docker.internal:11434`).

## Hệ thống tự xử lý gì

- Mỗi item tự chuyển sang văn bản chỉ có số liệu. Model được giải phóng khỏi VRAM ngay sau mỗi đợt (`keep_alive: 0`), nên không giữ GPU khi không dùng.

## Người vận hành cần làm gì

1. Kiểm tra Ollama và các model: `docker compose --profile llm ps ollama`, `docker compose exec ollama ollama list`.
2. Xem VRAM: `nvidia-smi` (Ollama cần khoảng 8 GB khi nạp model judge 12B).
3. Nếu thiếu model: `docker compose --profile llm up ollama-pull`.
4. Chạy tay một lần để xác nhận: `prefect deployment run pulse-digest/hourly`.

## Lệnh kiểm tra

```bash
curl -s http://localhost:11434/api/tags
docker compose --profile llm logs --tail=100 ollama
curl -s 'http://localhost:9090/api/v1/query' --data-urlencode 'query=wikipulse_digest_fallbacks'
```
