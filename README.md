# WikiPulse: Hệ thống MLOps tự phục hồi phát hiện chỉnh sửa phá hoại trên Wikipedia theo thời gian thực

Bài tập lớn môn Lưu trữ và xử lý dữ liệu lớn (IT4931, HUST).

WikiPulse là nền tảng dữ liệu tổ chức theo kiến trúc Lambda, chạy liên tục trên luồng chỉnh sửa thật của
Wikimedia EventStreams:

- **Tầng tốc độ**: Kafka, kiểm tra chất lượng và khử trùng lặp trên luồng, đặc trưng cửa sổ trượt trên
  Redis, ghép nhãn đến muộn.
- **Tầng batch**: kho Parquet phân vùng trên S3 (SeaweedFS), tập dữ liệu từ MediaWiki Action API và
  History Dumps, flow Prefect.
- **Tầng phục vụ**: PostgreSQL, API chấm điểm, Grafana.

Hệ thống chạy trên Docker Compose (giai đoạn 1) và Kubernetes kind với KEDA (giai đoạn 2).

| Thư mục | Nội dung | Mở đầu từ |
|---|---|---|
| [`1_code/`](1_code/) | mã nguồn: dịch vụ Python, pipeline, Docker Compose, Kubernetes, script thí nghiệm, test | [`1_code/README.md`](1_code/README.md) |
| [`2_results/`](2_results/) | kết quả đo của các thí nghiệm | [`2_results/README.md`](2_results/README.md) |
| [`3_report/`](3_report/) | báo cáo (PDF) | [`3_report/BaoCao.pdf`](3_report/BaoCao.pdf) |
| [`4_slides/`](4_slides/) | slide trình bày (PDF và PowerPoint) | [`4_slides/WikiPulse_slides.pdf`](4_slides/WikiPulse_slides.pdf), [`4_slides/WikiPulse_slides.pptx`](4_slides/WikiPulse_slides.pptx) |

## Kết quả chính

| Thí nghiệm | Kết quả đo |
|---|---|
| Chất lượng luồng | DLQ 0,046% khi chạy ổn định; 5.000/5.000 bản ghi hỏng được tách, luồng không gián đoạn |
| Xử lý batch | 2,36 triệu bản sửa: lấy trong 47 phút, dựng tập trong 4,6 phút |
| Độ trễ nhãn (dump) | cửa sổ 48 giờ bắt được 82,7% số lần hoàn tác ở enwiki, 76,3% ở viwiki |
| Độ trễ luồng | phần trong hệ thống: trung vị 1,0 s, p95 1,9 s |
| Co giãn KEDA | ×100 lưu lượng thật: 6 bản sao, phản ứng 12,4 s, p95 1,98 s |
| Chịu lỗi | 46.364 + 3.623 bản sửa được kiểm toán: 0 mất, 0 trùng lọt |

## Chạy thử

Mọi lệnh chạy từ thư mục `1_code/`:

```bash
cd 1_code
cp .env.example .env          # điền User-Agent và muối băm tên người dùng
make up                       # giai đoạn 1: Docker Compose
make k8s-up && make k8s-deploy  # giai đoạn 2: cụm kind (tùy chọn)
```

Hướng dẫn đầy đủ và lệnh chạy lại từng thí nghiệm: Phụ lục B của báo cáo và
[`1_code/docs/setup.md`](1_code/docs/setup.md). Repo chỉ giữ bản PDF của báo cáo và slide, cùng bản PowerPoint của slide (xuất từ PDF bằng `1_code/scripts/slides_pptx.py`); mã LaTeX nằm ở máy của nhóm.

Gỡ toàn bộ hệ thống: `bash 1_code/scripts/nuke.sh`, rồi xóa thư mục dự án.

## Nhóm

| Thành viên | Phần việc chính |
|---|---|
| Trần Quang Minh | thu nhận, Kafka, hạ tầng Compose/Kubernetes, KEDA |
| Lê Vũ Hoàng Tùng | lưu trữ (S3, PostgreSQL), xử lý batch, tập dữ liệu, Prefect |
| Mai Thu Giang | xử lý luồng, chất lượng dữ liệu, ghép nhãn, giám sát, kiểm thử chịu lỗi |
