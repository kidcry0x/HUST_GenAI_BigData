# Xem WikiPulse từ xa (qua Internet)

> **Cách đang dùng cho demo:** Cloudflare quick tunnel + cổng đăng nhập, xem [`demo.md`](demo.md). Không cần cài
> gì trên máy xem. Tailscale dưới đây vẫn dùng được nếu muốn địa chỉ cố định trong mạng riêng.

Mục tiêu: mở Grafana, Prefect, MLflow, Prometheus... của máy chạy WikiPulse từ điện thoại hoặc laptop
ở bất kỳ đâu, mà **không mở cổng nào ra Internet**.

Cách được chọn là **Tailscale**: mỗi thiết bị cài một ứng dụng và đăng nhập cùng một tài khoản. Các
thiết bị đó tạo thành một mạng riêng gọi là *tailnet*, mã hóa bằng WireGuard. Chỉ thiết bị trong tailnet
mới vào được. Gói miễn phí cho cá nhân là đủ dùng.

Vì sao không mở thẳng ra Internet: MLflow, Prefect, Prometheus và Alertmanager **không có đăng nhập**. Ai
có URL cũng xem được, và còn sửa được: đổi alias `champion`, chạy flow, tắt alert. Grafana trong stack
cho phép xem ẩn danh với quyền Viewer.

## 1. Việc bạn làm (một lần, khoảng 10 phút)

1. **Máy chạy WikiPulse (Windows):** tải Tailscale tại <https://tailscale.com/download/windows> và cài.
   Cần quyền admin, vì nó cài một dịch vụ nền và một card mạng ảo; đây là phần mềm hệ thống nên nằm
   ở `C:\Program Files\Tailscale`. Mở Tailscale và đăng nhập bằng Google, Microsoft hoặc GitHub.
2. **Thiết bị dùng để xem** (điện thoại hoặc laptop): cài ứng dụng Tailscale (App Store, Google Play,
   hoặc trang tải ở trên) và đăng nhập **cùng tài khoản**.
3. **Bật HTTPS cho tailnet:** vào <https://login.tailscale.com/admin/dns>, bật **MagicDNS**, rồi bật
   **HTTPS Certificates**. Nếu bỏ qua bước này, lần chạy `tailscale serve` đầu tiên sẽ in ra một link
   để bật.
4. **Giữ máy luôn thức:** Settings → System → Power → *When plugged in, put my device to sleep after* =
   **Never**. Máy ngủ thì cả stack lẫn Tailscale đều dừng.
5. Trên máy chạy WikiPulse, mở PowerShell tại thư mục project và chạy:

   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts\remote_serve.ps1
   ```

   Script in ra danh sách URL dạng `https://<tên-máy>.<tailnet>.ts.net:<cổng>/`. Mở các URL đó trên thiết
   bị ở bước 2.

Tắt chia sẻ: `scripts\remote_serve.ps1 -Off`. Muốn ngắt hẳn thì thoát Tailscale.

## 2. Các URL (sau khi chạy `remote_serve.ps1`)

| Cổng HTTPS | Dịch vụ | Xem gì |
|---|---|---|
| 443 (mặc định) | Grafana (Compose) | 5 dashboard trong thư mục **WikiPulse**: Ingestion, Model Serving, ML Monitoring, Self-Healing, Pulse Digest; log của mọi container ở mục Explore → Loki |
| 8420 | Prefect UI (Compose) | các flow chạy theo lịch (drift-check, digest) và theo sự kiện (retrain, train); log của từng lần chạy |
| 8500 | MLflow (Compose) | các phiên bản mô hình, alias `champion`, metric, artefact |
| 8090 | Prometheus (Compose) | Alerts (alert nào đang firing), Status → Targets |
| 8093 | Alertmanager (Compose) | alert đã gửi đi, silence |
| 8800 | model-server | `/docs` (Swagger), `/health` |
| 10300, 10420, 10500, 10090, 10080 | Grafana, Prefect, MLflow, Prometheus, Argo CD trên **cụm kind** | cùng các giao diện trên nhưng ở giai đoạn Kubernetes; Argo CD hiện cây tài nguyên của ứng dụng |

Grafana mở được ngay với quyền Viewer. Muốn sửa dashboard thì đăng nhập bằng `GRAFANA_ADMIN_USER` /
`GRAFANA_ADMIN_PASSWORD` trong `.env`.

## 3. Đã cấu hình sẵn trong project

- `docker-compose.yml`: MLflow nhận thêm host `*.ts.net`. MLflow từ 3.5 kiểm tra Host header, nên không
  có dòng này thì sẽ trả 403. Prefect UI gọi API bằng đường dẫn tương đối `/api` thay vì
  `http://localhost:4200/api`, nên UI mở từ máy khác vẫn gọi đúng API.
- Cụm kind có hai thay đổi giống vậy: `deploy/k8s/base/data/mlflow.yaml` và
  `deploy/k8s/helm-values/prefect-server.yaml`.
- `tailscale serve` chạy trong tiến trình Tailscale và chuyển tiếp tới `127.0.0.1`. Firewall Windows và
  router không cần sửa gì.

## 4. Muốn cho người không có Tailscale xem (ví dụ giảng viên)

Có hai cách. Cả hai đều nên **chỉ dùng cho Grafana**, vì Grafana có tài khoản và Viewer ẩn danh chỉ
đọc được:

- **Mời vào tailnet:** Tailscale admin → *Share* máy này cho email của người đó. Họ cài Tailscale, rồi
  thấy được đúng máy này và không thấy gì khác. Đây là cách an toàn nhất.
- **Công khai Grafana bằng Tailscale Funnel:** `tailscale funnel --bg --https=443 http://127.0.0.1:3000`.
  Ai có URL cũng xem được dashboard (chỉ đọc), nên chỉ bật lúc demo rồi tắt bằng
  `tailscale funnel --https=443 off`. **Không** dùng Funnel cho MLflow, Prefect, Prometheus hay
  Alertmanager.

## 5. Gỡ lỗi

| Triệu chứng | Kiểm tra |
|---|---|
| URL không mở được | thiết bị xem đã bật Tailscale và đăng nhập đúng tài khoản chưa; `tailscale status` |
| Báo lỗi chứng chỉ, hoặc `serve` đòi bật HTTPS | bước 1.3 (MagicDNS + HTTPS Certificates) |
| 502 Bad Gateway | dịch vụ phía sau chưa chạy: `docker compose ps`; với cổng 10xxx thì `kubectl get pods -A` |
| MLflow trả 403 | container MLflow chưa được tạo lại sau khi sửa compose: `docker compose up -d mlflow` |
| Prefect UI trắng hoặc "Can't connect" | `curl http://localhost:4200/ui-settings` phải trả về `"api_url":"/api"` |
