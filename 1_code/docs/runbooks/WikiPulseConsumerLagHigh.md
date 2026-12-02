# WikiPulseConsumerLagHigh

**Mức độ:** `warning` · **Hành động:** thông báo Telegram/Discord theo mức độ · **Điều kiện kéo dài:** `10m`

Quy tắc (nguồn: `deploy/compose/prometheus/rules/wikipulse-alerts.yml`, bản K8s sinh ra bằng `scripts/sync_k8s_assets.py`):

```promql
sum by (consumergroup, topic) (
  kafka_consumergroup_lag{consumergroup=~"validator|stream-scorer|archiver|label-joiner"}
) > 1000
```

## Ý nghĩa

Một consumer group (`validator`, `stream-scorer`, `archiver`, `label-joiner`) chậm hơn 1000 message so với đầu topic trong 10 phút. Dữ liệu vẫn nằm an toàn trong Kafka (retention 7 ngày) nhưng xử lý bị trễ.

## Nguyên nhân thường gặp

- Consumer bị dừng / crash (thường đi kèm WikiPulseServiceDown).
- Lưu lượng đột biến (sự kiện thời sự, bot chạy hàng loạt).
- Phụ thuộc chậm: Postgres (archiver, label-joiner), SeaweedFS (archiver), model-server (stream-scorer).
- Rebalance liên tục do pod restart nhiều lần.

## Hệ thống tự xử lý gì

- Kubernetes: KEDA scale `stream-scorer` theo lag (lagThreshold 50, tối đa 6 replica); khi lag giảm thì thu nhỏ dần (stabilization 120 s).
- Consumer commit offset thủ công sau khi xử lý xong, nên khi restart sẽ đọc tiếp từ offset đã commit (không mất, có thể xử lý lại vài message; validator chống trùng bằng Redis).

## Người vận hành cần làm gì

1. Xác định group và topic trong nhãn alert; xem tốc độ tiêu thụ trên dashboard **Ingestion & Data Quality**.
2. Nếu consumer chết: xử lý theo WikiPulseServiceDown.
3. Nếu là `archiver`/`label-joiner`: kiểm tra Postgres/SeaweedFS; có thể tăng replica (không quá số partition).
4. Không xóa consumer group hay reset offset nếu chưa hiểu nguyên nhân.

## Lệnh kiểm tra

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
kubectl -n wikipulse exec wikipulse-dual-role-0 -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
kubectl -n wikipulse get hpa
curl -s 'http://localhost:30090/api/v1/query' --data-urlencode 'query=sum by (consumergroup, topic) (kafka_consumergroup_lag)'
```
