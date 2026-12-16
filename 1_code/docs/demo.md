# Demo trực tiếp qua Internet

Mục tiêu: mở Grafana, MLflow, Prefect, Prometheus, Alertmanager, API chấm điểm và Argo Rollouts của máy chạy
WikiPulse từ bất kỳ đâu (điện thoại, laptop khác), không cần cài gì trên thiết bị xem, không mở cổng nào
trên router.

Năm kịch bản xấu (dữ liệu rác, dữ liệu quá lớn, dữ liệu đến trễ, mô hình lỗi, tải tăng ×50) chạy bằng nút
bấm trên trang `/kich-ban` của portal, sau khi bật `scripts/demo_panel.py` trên máy chạy demo; xem
[`demo-scenarios.md`](demo-scenarios.md).

## Cách hoạt động

```
trình duyệt ──https──> Cloudflare ──tunnel ra ngoài──> cloudflared (1 container / UI)
                                                         │
                                                         ▼
                                       demo-gateway (Caddy): đăng nhập chung
                                         │                         │
                      mạng Docker `wikipulse` (Compose)    mạng Docker `kind` (NodePort của cụm)
```

- **Cloudflare quick tunnel** (`cloudflare/cloudflared`): mỗi container mở một kết nối *ra ngoài* tới
  Cloudflare và nhận một địa chỉ `https://<bốn-từ>.trycloudflare.com`. Không cần tài khoản, không mở cổng.
  Mỗi UI có một tunnel riêng, vì MLflow, Prefect, Grafana... đều muốn nằm ở gốc `/` của tên miền.
- **demo-gateway** (`caddy`): mỗi tunnel trỏ vào một cổng của gateway, và mọi cổng đều qua cùng một lớp
  đăng nhập. MLflow, Prefect, Prometheus, Alertmanager và API chấm điểm **không có đăng nhập riêng**, nên
  lớp này là bắt buộc trước khi đưa ra Internet. Dashboard Argo Rollouts được cài ở chế độ chỉ xem.
- **Portal**: trang đầu liệt kê địa chỉ hiện tại của từng UI, tình trạng từng dịch vụ và vài số đo sống
  (đọc từ Prometheus), kèm báo cáo và slide dạng PDF.
- **demo-announce**: mỗi khi địa chỉ portal đổi, gửi link mới vào Telegram (cần bot token hợp lệ trong `.env`).

Đăng nhập có hai cách, cùng một quyền:

1. tên và mật khẩu `DEMO_USER` / `DEMO_PASSWORD` trong `.env` (trình duyệt hỏi một lần cho mỗi địa chỉ);
2. link có `?k=<khóa>`: gateway đặt cookie (30 ngày) rồi bỏ `k` khỏi URL. Portal gắn sẵn khóa vào mọi link,
   nên chỉ cần mở portal bằng link có khóa là bấm được hết. Khóa suy ra từ mật khẩu (SHA-256), đổi mật khẩu
   là khóa cũ hết hiệu lực.

## Chạy

Các lệnh chạy từ thư mục `1_code/`:

```bash
bash scripts/demo.sh up      # lần đầu: tạo mật khẩu trong .env, bật gateway + 9 tunnel, in link
bash scripts/demo.sh urls    # in lại link hiện tại (portal có khóa, mật khẩu, địa chỉ từng UI)
bash scripts/demo.sh down    # tắt phần demo; stack vẫn chạy
```

Hoặc `make demo-up`, `make demo-urls`, `make demo-down` (và `make demo-domain`, xem mục domain riêng bên dưới). Cần stack Compose và cụm kind đang chạy (gateway nối
vào mạng Docker `kind` để tới NodePort của cụm). Portal cũng mở được trên máy tại <http://127.0.0.1:18080>.

| UI | Nguồn | Ghi chú |
|---|---|---|
| Portal | gateway `:8080` | link, tình trạng, số đo sống, PDF báo cáo và slide |
| Grafana | Compose `grafana:3000` | 5 dashboard WikiPulse; đăng nhập admin trong Grafana nếu cần Explore (log, trace) |
| MLflow | Compose `mlflow:5000` | gateway đặt `Host`/`Origin` là localhost cho lớp bảo vệ DNS-rebinding của MLflow |
| Prefect | Compose `prefect:4200` | |
| Prometheus, Alertmanager | Compose | |
| API chấm điểm | Compose `model-server:8000` | `/` chuyển tới Swagger `/docs` |
| Grafana của cụm | kind NodePort 30300 | dashboard WikiPulse + Kubernetes + Strimzi |
| Argo Rollouts | kind NodePort 31000 | chỉ xem (`dashboard.readonly`), rollout `wikipulse/model-server` |

Argo CD không được đưa ra: repo GitHub đang private nên Argo CD chưa có Application nào để xem.

## Chạy trên domain riêng (named tunnel)

Quick tunnel không cần tài khoản, nhưng địa chỉ đổi sau mỗi lần khởi động lại, và Cloudflare có thể từ chối
cấp tunnel mới (lỗi 429 khi xin nhiều tunnel cùng lúc). Từ 15/12/2026 demo chạy trên domain `hustlabs.com`
của nhóm, qua **một** named tunnel tên `wikipulse`. Mỗi UI có một subdomain cố định:

| Subdomain | Dịch vụ | Cổng gateway |
|---|---|---|
| `wikipulse.hustlabs.com` | Portal | 8080 |
| `grafana.hustlabs.com` | Grafana (Compose) | 8081 |
| `mlflow.hustlabs.com` | MLflow | 8082 |
| `prefect.hustlabs.com` | Prefect | 8083 |
| `prometheus.hustlabs.com` | Prometheus (Compose) | 8084 |
| `alertmanager.hustlabs.com` | Alertmanager (Compose) | 8085 |
| `api.hustlabs.com` | API chấm điểm (`/docs`) | 8086 |
| `k8s-grafana.hustlabs.com` | Grafana của cụm kind | 8091 |
| `k8s-rollouts.hustlabs.com` | Argo Rollouts (`/rollouts/`) | 8092 |

Dùng subdomain thay vì path (`/grafana/`, `/mlflow/`...) vì các UI này đều muốn nằm ở gốc `/`; chia theo path
phải cấu hình lại từng dịch vụ. Chứng chỉ miễn phí của Cloudflare phủ `*.hustlabs.com`. Cookie đăng nhập được
đặt cho `.hustlabs.com`, nên đăng nhập một lần ở portal là dùng được mọi subdomain.

Cài đặt một lần (máy chủ đang được điều khiển từ xa cũng làm được, vì bước đăng nhập chỉ cần mở một link):

1. Domain phải là một zone đang hoạt động trong tài khoản Cloudflare (nameserver trỏ về Cloudflare).
2. `cloudflared tunnel login` trong container, với thư mục xác thực gắn vào `/root/.cloudflared`. Lệnh in ra
   một link; mở link trên thiết bị đã đăng nhập Cloudflare, chọn domain, bấm Authorize. `cert.pem` được tải về.
3. `cloudflared tunnel create wikipulse` ghi file khóa `<id>.json` vào cùng thư mục.
4. Trong `.env`: `DEMO_DOMAIN=hustlabs.com`, `DEMO_TUNNEL=wikipulse`, `CLOUDFLARED_DIR=<thư mục xác thực>`.
   Nhóm để thư mục xác thực ngoài repo, ở `E:\cloudflared`, để các project và container khác dùng chung.
5. `bash scripts/demo.sh domain`: ghi `.cache/demo/cloudflared.yml` (ingress cho từng hostname), thêm một CNAME
   cho mỗi subdomain (bản ghi đã có thì giữ nguyên), khởi động lại gateway với `DEMO_DOMAIN`, bật container
   `tunnel-domain` (profile `domain`) và dừng các quick tunnel.

Muốn thêm một UI: thêm một dòng vào `DOMAIN_HOSTS` trong `scripts/demo.sh` (và một site trong Caddyfile nếu
UI đó chưa có cổng), rồi chạy lại `bash scripts/demo.sh domain`. Mật khẩu và link có khóa không ghi trong repo;
nhóm giữ chúng trong `DEMO_ACCESS.md` ở gốc dự án (đã nằm trong `.gitignore`).

## Dừng, tạm dừng, khởi động lại

Mọi container (Compose, tunnel, gateway) có `restart: unless-stopped`; node của cụm kind được đặt cùng
chính sách bởi `scripts/kind_up.sh` (kind mặc định là `on-failure:1`). Docker Desktop bật cùng Windows
(*Start Docker Desktop when you sign in*). Đã thử ngày 15/12/2026:

| Tình huống | Kết quả |
|---|---|
| `docker pause` cả 37 container trong 2 phút rồi `unpause` | địa chỉ tunnel **giữ nguyên**, portal trả 200 sau 45 s; hai pipeline chấm điểm lại ngay, không pod nào khởi động lại |
| Khởi động lại Docker Desktop (giống khởi động lại máy) | 37/37 container tự chạy lại sau ~1,5 phút; node kind `Ready`, 51 pod `Running` sau ~5 phút; cả Compose lẫn cụm chấm ~149 edit trong 2 phút đầu; tunnel nhận **địa chỉ mới**, portal tự hiện địa chỉ mới |

Giới hạn của quick tunnel:

- **Địa chỉ đổi** mỗi khi container tunnel khởi động lại (khởi động lại máy, Docker, `docker restart`). Lấy
  địa chỉ mới bằng `bash scripts/demo.sh urls`, hoặc qua Telegram nếu bot hoạt động. Muốn địa chỉ cố định
  thì cần tài khoản Cloudflare có tên miền riêng (named tunnel) hoặc Tailscale Funnel (`docs/remote-access.md`).
- Máy phải bật và đã đăng nhập Windows (Docker Desktop chỉ chạy sau khi đăng nhập), và không được ngủ.
- Quick tunnel dành cho thử nghiệm: không có SLA, tối đa 200 request đồng thời mỗi tunnel.

## Gỡ bỏ sau môn học

```bash
bash scripts/nuke.sh        # hoặc make nuke; hỏi lại trước khi xóa
```

Script xóa mọi thứ WikiPulse đưa vào Docker: container của mọi profile (kể cả demo), volume (Kafka, Postgres,
SeaweedFS, Prometheus, Grafana, model Ollama...), image đã dùng, các tag `wikipulse-*`, cụm kind cùng mạng
`kind` và image node. Nó không prune toàn cục nên không đụng tới project Docker khác. Sau đó:

1. xóa thư mục project (chứa `.conda/`, `1_code/.tools/`, `1_code/.cache/`, `1_code/.env`; không có gì cài ở ổ C);
2. trong `C:\Users\<bạn>\.wslconfig`, bỏ các dòng `memory`/`swap` thêm cho project, chạy `wsl --shutdown`
   rồi xóa `E:\Docker\wsl-swap.vhdx`;
3. tùy chọn: Docker Desktop → Troubleshoot → *Clean / Purge data* để trả dung lượng ổ đĩa.
