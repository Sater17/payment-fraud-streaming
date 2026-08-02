# Real-time Payment Fraud Detection

Portfolio project cho Data Engineer: giao dịch được phát sinh liên tục, truyền qua
Kafka, đánh giá bằng các rule có state/time-window, rồi lưu giao dịch và cảnh báo
vào PostgreSQL để quan sát trên dashboard.

## Kiến trúc

```text
Payment generator ──> Redpanda ──> Flink keyed state ──> enriched/alerts
                           │               │                    ├─> PostgreSQL ─> Streamlit
                           │               └─> checkpoints      └─> Spark ─> Iceberg/MinIO
                           └─> metrics ────────────────> Prometheus ─> Grafana
```

Các năng lực được minh họa:

- event streaming, consumer group và offset;
- event-time window và state theo `card_id`;
- idempotency/deduplication bằng `event_id`;
- dead-letter topic cho event sai schema;
- lưu cả transaction và fraud alert trong cùng database transaction;
- health check, metrics cơ bản và test rule độc lập.
- event-time watermark, RocksDB keyed state và checkpoint mỗi 10 giây;
- lakehouse Bronze/Silver/Gold bằng Apache Iceberg trên MinIO;
- observability và load test với Prometheus/Grafana.

## Fraud rules

| Rule | Điều kiện mặc định | Severity |
|---|---|---|
| `high_amount` | Số tiền >= 2.000 USD | high |
| `velocity` | >= 6 giao dịch/thẻ trong 60 giây | high |
| `small_then_large` | <= 2 USD rồi >= 1.000 USD trong 10 phút | critical |
| `card_shared_accounts` | Một thẻ được dùng bởi >= 3 tài khoản trong 10 phút | critical |

Một giao dịch có thể kích hoạt nhiều rule. Thay đổi ngưỡng bằng biến môi trường
trong `docker-compose.yml`.

## Chạy nhanh

Yêu cầu: Docker Desktop với Docker Compose.

```bash
docker compose up --build
```

Mở:

- Dashboard: http://localhost:8501
- Redpanda Console: http://localhost:8080
- Flink UI: http://localhost:8081
- Grafana (`admin`/`admin`): http://localhost:3000
- Prometheus: http://localhost:9090
- MinIO Console (`admin`/`password`): http://localhost:9001

Producer tự tạo traffic bình thường và chủ động chèn các chuỗi gian lận để dashboard
có dữ liệu minh họa. Dừng hệ thống:

```bash
docker compose down
```

Xóa cả dữ liệu PostgreSQL:

```bash
docker compose down -v
```

## Demo khi phỏng vấn

1. Mở Redpanda Console để cho thấy topic `payments`, partitions và consumer lag.
2. Mở dashboard và quan sát throughput/cảnh báo cập nhật.
3. Tăng `EVENTS_PER_SECOND` lên `100`, chạy lại producer.
4. Dừng `detector`, chờ backlog tăng, sau đó bật lại để minh họa consumer recovery.
5. Gửi một event sai schema vào `payments` và chỉ ra nó trong `payments-dlq`.

## Test

Không cần Kafka/PostgreSQL để test rule engine:

```bash
python -m pip install -r requirements-dev.txt
pytest -q
```

## Load test

Chạy từ container để không cần cài Python trên máy:

```bash
docker compose run --rm producer \
  python -m fraud_stream.loadgen --brokers redpanda:9092 --rate 1000 --duration 60
```

Quan sát consumer lag, Flink records/second và PostgreSQL write latency trên Grafana.
Tăng dần `--rate` để tìm giới hạn throughput; kết quả cuối lệnh in số event thực tế/giây.

## Lakehouse

- `lakehouse.fraud.bronze_payments`: Kafka payload nguyên bản và metadata offset.
- `lakehouse.fraud.silver_payments`: dữ liệu typed, watermark 2 phút, deduplicate theo `event_id`.
- `lakehouse.fraud.gold_hourly`: tổng hợp theo giờ và quốc gia.

Iceberg REST Catalog quản lý metadata, còn data và checkpoint được lưu trong bucket
`warehouse` trên MinIO.

## Khôi phục state

Flink checkpoint mỗi 10 giây vào volume `flink_checkpoints`. Có thể scale worker:

```bash
docker compose up --scale taskmanager=2 -d
```

Do stream được key theo `card_id`, lịch sử của cùng một thẻ luôn được xử lý bởi cùng
keyed operator, kể cả sau rebalance.

## Event schema

```json
{
  "event_id": "uuid",
  "event_time": "2026-07-29T08:00:00.000Z",
  "account_id": "acct_001",
  "card_id": "card_001",
  "amount": 49.9,
  "currency": "USD",
  "merchant_id": "merchant_03",
  "country": "VN",
  "ip_address": "203.0.113.10"
}
```

Trong production nên bổ sung Schema Registry, checkpoint state ra durable store,
TLS/SASL, secrets manager, partition key strategy, data retention, OpenTelemetry
và batch reconciliation.

## CI/CD với GitHub Actions

Repository có hai workflow:

- `.github/workflows/ci.yml`: chạy unit test, compile-check Python, validate
  `docker-compose.yml`, và build cả application image lẫn Flink image trên mỗi
  push/PR vào `main`.
- `.github/workflows/release.yml`: publish hai image lên GitHub Container Registry
  (GHCR) khi push tag semantic version dạng `v1.0.0`, hoặc khi chạy workflow
  thủ công.

Tạo một release container:

```bash
git tag v1.0.0
git push origin v1.0.0
```

Images được publish theo tên:

```text
ghcr.io/<owner>/<repository>:1.0.0
ghcr.io/<owner>/<repository>-flink:1.0.0
```

Workflow dùng `GITHUB_TOKEN` do GitHub cấp tạm thời; không cần lưu PAT hay
registry password trong repository secrets. Việc deploy stack từ GHCR lên
server/Kubernetes cần mục tiêu hạ tầng cụ thể và chưa nằm trong workflow này.
