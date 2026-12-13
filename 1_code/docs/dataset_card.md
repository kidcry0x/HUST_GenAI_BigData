# Dataset card: WikiPulse edits và nhãn hoàn tác

Tài liệu này theo cấu trúc *Datasheets for Datasets* của Gebru và cộng sự (2021). Các ô có dấu **[chưa đo]** được nhóm điền sau khi tạo tập dữ liệu. Không có số liệu nào trong tài liệu này là ước lượng; các số liệu lưu lượng được ghi rõ là do nhóm đo ngày 08/12/2026.

## 1. Động cơ

- **Mục đích tạo tập dữ liệu.** Huấn luyện, đánh giá và giám sát mô hình chấm điểm rủi ro bị hoàn tác (revert-risk) cho bản sửa bài viết trên enwiki và viwiki, trong khuôn khổ bài tập lớn môn Vận hành hệ thống học máy. Tập dữ liệu phục vụ một hệ thống MLOps có học liên tục, nên nó **tăng dần theo thời gian** chứ không cố định.
- **Người tạo.** Nhóm [Số nhóm], Trường Công nghệ Thông tin và Truyền thông, ĐHBK Hà Nội.
- **Tài trợ.** Không có. Mọi nguồn dữ liệu đều miễn phí, không cần khóa truy cập.

## 2. Thành phần

**Mỗi bản ghi** là một bản sửa (revision) trên một trang thuộc namespace 0 (bài viết) của enwiki hoặc viwiki, do người dùng không phải bot thực hiện, loại `edit` hoặc `new`.

**Các trường chính** (định dạng `CleanEdit`, chi tiết trong `docs/architecture.md`):

| Trường | Ý nghĩa |
|---|---|
| `event_id` | `meta.id` của sự kiện (với dữ liệu từ RC API: `rc-{rcid}`) |
| `wiki`, `rev_id`, `rev_parent_id`, `page_title`, `namespace`, `edit_type` | Định danh bản sửa và trang |
| `user_hash` | `sha256(salt + wiki + user)[:16]`; tên người dùng gốc không được lưu |
| `user_kind` | `registered`, `anonymous` (địa chỉ IPv4/IPv6) hoặc `temporary` (tên bắt đầu bằng `~`). Trong dữ liệu 12/2026 **không còn bản sửa nào bằng IP**: enwiki/viwiki đã chuyển người chưa đăng nhập sang tài khoản tạm. Tập bootstrap (14 ngày, đo 13/12/2026): tài khoản tạm chiếm 12 % bản sửa enwiki (tỉ lệ bị revert 21,5 % so với 3,1 % của tài khoản đăng ký) và 15 % ở viwiki (12,4 % so với 1,8 %). Giá trị `anonymous` được giữ để tương thích với wiki chưa chuyển đổi. |
| `is_minor`, `len_old`, `len_new` | Cờ sửa nhỏ, độ dài trang trước và sau khi sửa |
| `comment` | Tóm tắt sửa gốc (không bao giờ đưa cho LLM khi chưa lọc) |
| `event_time`, `received_at` | Thời điểm sự kiện và thời điểm hệ thống nhận |
| `schema_uri` | Giá trị `$schema` của sự kiện, dùng để quản lý thay đổi lược đồ |

**Nhãn** `y`: `y = 1` nếu bản sửa được gắn tag `mw-reverted` trong vòng 48 giờ kể từ `event_time`; `y = 0` nếu hết 48 giờ mà không có tag ("nhãn đã chín"). Bản sửa chưa đủ 48 giờ **chưa có nhãn** và không được dùng để huấn luyện hay tính độ đo.

**Đặc trưng** (23 cột, bộ `v1`) được tính lại từ các trường trên bằng hàm `compute_features`, không lưu như dữ liệu gốc.

**Quy mô.** Theo đo đạc của nhóm ngày 08/12/2026: enwiki có khoảng 1 bản sửa bài viết không phải bot mỗi giây; viwiki khoảng 1.160 bản sửa mỗi ngày, với khoảng 3,6% bị hoàn tác trong cùng ngày. Tập dữ liệu vì vậy **mất cân bằng** và **lệch mạnh về enwiki**.

| Tập | Wiki | Khoảng thời gian | Số bản sửa | Tỉ lệ `y = 1` | `dataset_hash` |
|---|---|---|---|---|---|
| Khởi tạo (RC API) | enwiki | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |
| Khởi tạo (RC API) | viwiki | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |
| History Dumps | enwiki | [chưa đo] | [chưa đo] | [chưa đo] | -- |
| History Dumps | viwiki | [chưa đo] | [chưa đo] | [chưa đo] | -- |
| Trực tuyến (lần huấn luyện lại đầu tiên) | cả hai | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |

**Dữ liệu nhạy cảm.** Dữ liệu gốc của Wikimedia là công khai, nhưng có chứa tên người dùng, địa chỉ IP của người sửa không đăng nhập và nội dung tóm tắt sửa do người dùng tự viết (có thể chứa nội dung xúc phạm hoặc thông tin cá nhân). WikiPulse không lưu tên người dùng hay địa chỉ IP, chỉ lưu `user_hash` và `user_kind`; tóm tắt sửa vẫn được lưu nguyên văn vì cần cho đặc trưng.

**Tập con dùng cho kiểm thử.** `tests/fixtures/*.jsonl` gồm sự kiện thật ghi lại từ EventStreams, trong đó tên người dùng đã được thay bằng tên tổng hợp và địa chỉ IP được thay bằng dải dành cho tài liệu (192.0.2.0/24, 2001:db8::/32), cùng một tệp sự kiện cố ý làm hỏng để kiểm tra DLQ.

## 3. Quá trình thu thập

| Nguồn | Cách lấy | Dùng cho |
|---|---|---|
| EventStreams `recentchange` (SSE) | `edit-ingestor` đọc liên tục, lưu con trỏ `Last-Event-ID` để đọc tiếp khi mất kết nối | Bản sửa trực tuyến |
| EventStreams `mediawiki.revision-tags-change` | `label-ingestor` chỉ giữ sự kiện tag `mw-reverted` **mới được thêm** | Nhãn trực tuyến |
| EventStreams `mediawiki.page_revert_risk_prediction_change.v1` | `benchmark-ingestor` | Điểm của mô hình Wikimedia (mốc so sánh) |
| MediaWiki Action API `list=recentchanges` | Script khởi tạo, chỉ lấy bản sửa cũ hơn 48 giờ | Tập khởi tạo |
| MediaWiki History Dumps | Tải về một lần | Phân tích độ trễ nhãn, dữ liệu bổ sung |

- **Thời gian thu thập.** Tập khởi tạo: [điền khoảng ngày]. Dữ liệu trực tuyến: liên tục từ [điền ngày bắt đầu].
- **Cơ chế lấy mẫu.** Không lấy mẫu: mọi bản sửa thỏa điều kiện lọc đều được giữ. Dữ liệu tham chiếu cho kiểm tra drift là mẫu 20.000 dòng của tập huấn luyện.
- **Người tham gia.** Người sửa Wikipedia không biết dữ liệu của họ được dùng trong dự án này. Việc dùng dựa trên tính công khai của dữ liệu và các điều khoản của Wikimedia; WikiPulse chỉ đọc và không tương tác với người sửa.
- **Phép lịch sự khi dùng API.** Mọi yêu cầu gửi User-Agent mô tả dự án kèm kênh liên hệ (`WIKIPULSE_USER_AGENT`); hệ thống ưu tiên luồng sự kiện thay vì gọi API cho từng bản sửa; Lift Wing chỉ được gọi khi dự phòng, trong giới hạn lượt gọi ẩn danh (50.000 yêu cầu mỗi giờ, nhóm kiểm tra ngày 08/12/2026).

## 4. Tiền xử lý, làm sạch và gán nhãn

- **Lọc** (bỏ qua, có đếm theo lý do): wiki ngoài danh sách cấu hình; `type` không thuộc `edit`, `new`; namespace khác 0; `bot = true`.
- **Không hợp lệ** (chuyển vào `wiki.edits.dlq` kèm loại lỗi và bản ghi gốc): lỗi JSON hoặc Pydantic; thiếu `meta.id`, `revision.new`, `title`, `timestamp`; độ dài âm; thời điểm sự kiện vượt hiện tại hơn 5 phút; phiên bản chính của `$schema` khác 1.
- **Khử trùng lặp** theo `event_id` (Redis, TTL 24 giờ), vì đọc lại sau khi mất kết nối có thể nhận trùng.
- **Sự kiện đến trễ** được giữ lại, độ trễ được ghi vào histogram.
- **Ẩn danh hóa:** tên người dùng được thay bằng `user_hash` ngay khi chuẩn hóa sự kiện.
- **Gán nhãn:** tự động từ tag `mw-reverted`, không có người gán nhãn thủ công.
- **Dữ liệu gốc** vẫn nằm trong topic Kafka `wiki.edits.raw` (lưu 7 ngày) để phát lại khi sửa lỗi pipeline.

**Lệch định nghĩa nhãn đã biết.** Với tập khởi tạo từ RC API, nhóm chỉ biết bản sửa *hiện tại* có tag `mw-reverted` hay không, nên gán `y = 1` cả cho bản bị hoàn tác sau 48 giờ. Định nghĩa này khác với nhãn trực tuyến (chỉ tính hoàn tác trong 48 giờ). Ngoài ra, định nghĩa "identity revert" trong History Dumps không trùng hoàn toàn với tag `mw-reverted`. Hai lệch này được ghi trong báo cáo và được đo lại trong Thí nghiệm 2.

**Nhiễu nhãn.** Bị hoàn tác không đồng nghĩa với phá hoại (tranh chấp nội dung, sửa nhầm, vi phạm trình bày cũng bị hoàn tác); phá hoại không bị phát hiện trở thành nhãn âm. Nhãn còn chịu ảnh hưởng của các công cụ tuần tra dùng điểm mô hình Wikimedia (xem mục 5).

## 5. Mục đích sử dụng

- **Dùng cho:** huấn luyện và đánh giá M1, M2, M3; kiểm tra drift; phân tích độ trễ nhãn; tái lập thực nghiệm trong báo cáo.
- **Chia tập:** luôn chia theo thời gian, có khoảng đệm bằng cửa sổ nhãn; không chia ngẫu nhiên để tránh rò rỉ thông tin tương lai qua đặc trưng cửa sổ trượt.
- **Không nên dùng cho:** đánh giá hay lập hồ sơ một người dùng cụ thể; suy luận rằng một nhóm người dùng (ví dụ người dùng ẩn danh) là xấu; huấn luyện mô hình tự động hoàn tác hay chặn người dùng; suy rộng sang wiki hoặc namespace khác khi chưa đánh giá lại.
- **Rủi ro vòng phản hồi suy biến.** Một phần nhãn được tạo ra bởi người tuần tra dùng công cụ dựa trên điểm của mô hình Wikimedia, nên mô hình học từ tập dữ liệu này có thể học lại thiên lệch của mô hình đó. Nếu điểm của mô hình mới được dùng để chọn bản sửa cần tuần tra, các nhãn tương lai sẽ phụ thuộc vào chính mô hình. Người dùng tập dữ liệu nên theo dõi độ quan trọng đặc trưng qua các lần huấn luyện và mức đồng thuận với mô hình Wikimedia.

## 6. Phân phối

- Tập dữ liệu **không được công bố lại**. Dữ liệu chỉ lưu trên máy của nhóm (PostgreSQL và object storage SeaweedFS) phục vụ môn học; kho mã chỉ chứa fixture nhỏ đã thay tên và IP.
- Phiên bản dữ liệu được quản lý bằng DVC; mỗi tập huấn luyện có mã băm nội dung và tệp `manifest.json`.
- Nội dung văn bản Wikipedia được cấp phép theo các giấy phép mở của Wikimedia (CC BY-SA). Nếu sau này công bố lại bất kỳ phần nào, nhóm phải kiểm tra lại giấy phép cụ thể của từng nguồn (EventStreams, Action API, History Dumps) và ghi nguồn đầy đủ. [Cần kiểm tra trước khi công bố]

## 7. Bảo trì

- **Người bảo trì:** thành viên vai trò Data & Streaming của nhóm ([Họ và tên]).
- **Cập nhật:** dữ liệu trực tuyến được bổ sung liên tục; tập huấn luyện mới được tạo mỗi lần huấn luyện lại (mặc định 14 ngày gần nhất, hằng ngày lúc 02:00 UTC hoặc khi có cảnh báo).
- **Lưu giữ:** topic Kafka lưu 7 ngày; khóa trạng thái cửa sổ trong Redis hết hạn sau 25 giờ; thời hạn lưu dữ liệu trên object storage: [điền, đề xuất xóa sau khi kết thúc môn học].
- **Thay đổi lược đồ:** khi Wikimedia đổi phiên bản `$schema`, sự kiện lệch phiên bản chính vào DLQ và cảnh báo được gửi; bộ đặc trưng có phiên bản riêng (`FEATURE_SET_VERSION`). Bộ đặc trưng v2 dự kiến dùng luồng `mediawiki.page_change.v1` (các trường `performer.*`); khi đó dataset card này phải được cập nhật.
- **Báo lỗi:** [điền kênh báo lỗi của nhóm].

## Tài liệu tham khảo

- T. Gebru et al., "Datasheets for Datasets," Communications of the ACM, vol. 64, no. 12, 2021.
- Wikimedia Foundation, "Event Platform/EventStreams HTTP Service," Wikitech.
- Wikimedia Foundation, "Data Platform/Data Lake/Edits/MediaWiki History Dumps," Wikitech: https://wikitech.wikimedia.org/wiki/Data_Platform/Data_Lake/Edits/Mediawiki_history_dumps
- Báo cáo bài tập lớn WikiPulse (`3_report/BaoCao.pdf`), Chương 4 và Chương 5; `docs/architecture.md`.
