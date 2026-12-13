# Model card: WikiPulse revert-risk

Model card này theo cấu trúc của Mitchell và cộng sự (2019). Các ô có dấu **[CHƯA CÓ KẾT QUẢ]** hoặc **[chưa đo]** được nhóm điền sau khi chạy thực nghiệm. Không có số liệu nào trong tài liệu này là ước lượng.

## 1. Thông tin mô hình

| Mục | Nội dung |
|---|---|
| Tên trong MLflow Model Registry | `wikipulse-revert-risk` |
| Alias | `champion` (đang phục vụ), `challenger` (ứng viên mới nhất) |
| Loại bài toán | Phân loại nhị phân trên dữ liệu bảng, đầu ra là điểm trong [0, 1] |
| Mô hình chính (M2) | LightGBM (`LGBMClassifier`) |
| Baseline (M1) | Logistic Regression trong `Pipeline` chuẩn hóa của scikit-learn |
| Dự phòng cuối (M0) | Luật: `0.05` + `0.40` nếu ẩn danh hoặc tài khoản tạm thời + `0.30` nếu `bytes_delta < -1000` hoặc `rel_bytes_delta < -0.5` + `0.20` nếu tóm tắt sửa rỗng, tối đa `0.99` |
| Mô hình tùy chọn (M3) | M2 cộng đặc trưng văn bản từ diff (TF-IDF n-gram ký tự) |
| Bộ đặc trưng | `v1`, 23 cột (xem `docs/architecture.md`), gắn vào mô hình bằng tag `feature_set_version` |
| Ngưỡng | Ngưỡng làm cực đại F1 trên tập kiểm định, lưu trong tag `threshold` của phiên bản mô hình |
| Truy vết | Tag `dataset_hash`, `git_sha`, `pr_auc`; MLflow run lưu tham số, độ đo và artifact |
| Phiên bản champion hiện tại | [điền số phiên bản và ngày đề cử] |
| Nhóm phát triển | Nhóm [Số nhóm], môn Vận hành hệ thống học máy, Trường CNTT&TT, ĐHBK Hà Nội |
| Liên hệ | [điền kênh liên hệ của nhóm] |
| Giấy phép mã nguồn | [điền] |

**Đầu vào:** vector 23 đặc trưng của một bản sửa, tính bằng hàm duy nhất `compute_features(edit, store)` cho cả huấn luyện và phục vụ. `model-server` từ chối yêu cầu thiếu đặc trưng (HTTP 422).

**Đầu ra:** `score` (ước lượng xác suất bản sửa bị gắn tag `mw-reverted` trong 48 giờ), `label` (`score >= threshold`), `model_version` và `feature_set_version`.

## 2. Mục đích sử dụng

**Mục đích chính.** Xếp hạng các bản sửa bài viết (namespace 0, không phải bot) trên enwiki và viwiki theo rủi ro bị hoàn tác, gần thời gian thực, để minh họa một hệ thống MLOps tự phục hồi trong môn học. Điểm số là tín hiệu **hỗ trợ ưu tiên xem xét**, không phải phán quyết.

**Người dùng dự kiến.** Nhóm phát triển, giảng viên và người xem trình diễn. Về nguyên tắc, người tuần tra có thể dùng điểm để chọn bản sửa cần xem trước, nhưng hệ thống hiện không được cung cấp cho người tuần tra thật.

**Ngoài phạm vi (không được dùng để):**

- Tự động hoàn tác bản sửa, chặn người dùng hay khóa trang. Hệ thống chỉ đọc và không bao giờ ghi lên Wikipedia.
- Đánh giá hay gắn nhãn một **người dùng** cụ thể. Mô hình chấm từng bản sửa, không chấm con người.
- Làm bằng chứng rằng một bản sửa là phá hoại. Nhãn là "bị hoàn tác", không phải "phá hoại".
- Dùng cho wiki khác, namespace khác hoặc cho bot khi chưa huấn luyện và đánh giá lại.
- Thay thế mô hình revert-risk của Wikimedia (Lift Wing). Mô hình của Wikimedia là mốc so sánh và phương án dự phòng của WikiPulse.

## 3. Các yếu tố và lát cắt đánh giá

Mọi độ đo được báo cáo theo các lát cắt sau, vì hiệu năng và tác động có thể khác nhau giữa các nhóm:

- **Wiki:** enwiki và viwiki có lưu lượng rất khác nhau (đo ngày 08/12/2026: enwiki khoảng 1 bản sửa bài viết không phải bot mỗi giây; viwiki khoảng 1.160 bản sửa mỗi ngày).
- **Loại người dùng:** đã đăng ký, tài khoản tạm thời (tên bắt đầu bằng `~`), và ẩn danh theo IP (chỉ còn trên wiki chưa chuyển sang tài khoản tạm; dữ liệu enwiki/viwiki 12/2026 không có bản sửa nào loại này).
- **Loại sửa:** tạo trang mới và sửa trang có sẵn.
- **Thời gian:** giờ trong ngày và ngày trong tuần (chu kỳ ngày--đêm làm thay đổi phân phối đặc trưng).

Lát cắt theo loại người dùng đặc biệt quan trọng: đặc trưng `is_anonymous` thường có sức dự đoán cao, nên mô hình có nguy cơ chấm điểm cao cho cả các bản sửa thiện chí của người không đăng nhập (xem Trokhymovych và cộng sự, 2023, về tính công bằng của hệ thống phát hiện phá hoại đa ngôn ngữ của Wikimedia).

## 4. Độ đo

| Độ đo | Lý do chọn |
|---|---|
| **PR-AUC** (độ đo chính, dùng trong cổng chất lượng) | Dữ liệu mất cân bằng (viwiki: khoảng 3,6% bản sửa bị hoàn tác trong ngày, đo ngày 08/12/2026) |
| ROC-AUC | So sánh với các công bố khác |
| precision@100, precision@1% | Gần với cách dùng thực tế: người tuần tra chỉ xem được top-k |
| recall tại FPR 1% | Tỉ lệ bản bị hoàn tác bắt được khi giới hạn báo nhầm |
| Brier score | Độ hiệu chỉnh của xác suất |
| Độ trễ p95 mỗi dòng, kích thước mô hình | Ràng buộc phục vụ (cổng: p95 < 5 ms/dòng) |

**Cổng chất lượng (challenger thành champion):** trên cùng tập kiểm định mới nhất, PR-AUC(challenger) ≥ PR-AUC(champion) + δ (mặc định δ = 0), độ trễ p95 < 5 ms/dòng, và mọi kiểm thử hành vi đạt. Khi chưa có champion, ứng viên phải vượt baseline Logistic Regression.

**Kiểm thử hành vi** (theo tinh thần CheckList, Ribeiro và cộng sự, 2020):

"Người chưa đăng nhập" được mô phỏng bằng **tài khoản tạm**, không phải địa chỉ IP: dữ liệu không còn bản sửa IP nên một ca kiểm thử dùng IP là tổ hợp đặc trưng mô hình chưa từng thấy (lần huấn luyện đầu, ca MFT dùng IP chỉ đạt 50 %).
- MFT: một bản xóa trắng trang của người chưa đăng nhập, tóm tắt rỗng phải có điểm ≥ ngưỡng (≥ 90% mẫu).
- DIR: với người chưa đăng nhập, xóa nhiều byte hơn không được làm điểm giảm (≥ 80% mẫu).
- DIR: cùng một bản sửa, người chưa đăng nhập có điểm ≥ người dùng đã đăng ký có lịch sử (≥ 80% mẫu).
- Điểm nằm trong [0, 1]; cùng đầu vào cho cùng điểm.

Kiểm thử DIR thứ hai mã hóa một giả định về rủi ro, không phải một yêu cầu công bằng. Nhóm ghi rõ điều này để người đọc không hiểu nhầm đó là mục tiêu mong muốn với người dùng ẩn danh.

**Độ đo trực tuyến:** PR-AUC và precision@k trên cửa sổ đã chín (nhãn chỉ được tính sau 48 giờ), tỉ số PR-AUC trực tuyến trên ngoại tuyến (SLO ≥ 0,9), và PR-AUC của mô hình Wikimedia trên cùng cửa sổ.

## 5. Dữ liệu huấn luyện và đánh giá

Chi tiết trong `docs/dataset_card.md`. Tóm tắt:

- **Tập khởi tạo:** bản sửa lấy qua MediaWiki Action API (`list=recentchanges`), chỉ giữ bản sửa cũ hơn 48 giờ; nhãn xấp xỉ bằng việc bản sửa *hiện tại* có tag `mw-reverted`.
- **MediaWiki History Dumps:** dùng cho phân tích độ trễ nhãn và làm dữ liệu bổ sung.
- **Dữ liệu trực tuyến:** sự kiện sạch do `archiver` lưu ra S3, ghép với nhãn trong PostgreSQL; nguồn của mọi lần huấn luyện lại (mặc định 14 ngày gần nhất).
- **Chia tập theo thời gian**, có khoảng đệm bằng cửa sổ nhãn giữa tập huấn luyện và tập kiểm định. Không chia ngẫu nhiên.
- Mỗi tập huấn luyện có mã băm nội dung (`dataset_hash`), được ghi vào tag của phiên bản mô hình.

## 6. Kết quả định lượng

**[CHƯA CÓ KẾT QUẢ]** Bảng được tạo từ các MLflow run tương ứng sau khi chạy.

| Mô hình | PR-AUC | ROC-AUC | P@100 | R@FPR1% | Brier | p95 (ms/dòng) | Kích thước (KB) |
|---|---|---|---|---|---|---|---|
| M0 luật | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | -- |
| M1 LogReg | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |
| M2 LightGBM | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |
| Wikimedia revert-risk | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] | -- | -- |

| Lát cắt | Số bản sửa | Tỉ lệ bị hoàn tác | PR-AUC M2 | PR-AUC Wikimedia |
|---|---|---|---|---|
| enwiki | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |
| viwiki | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |
| Người dùng đã đăng ký | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |
| Tài khoản tạm thời | [chưa đo] | [chưa đo] | [chưa đo] | [chưa đo] |

| Độ đo trực tuyến (7 ngày, champion cố định) | Giá trị |
|---|---|
| PR-AUC trực tuyến trung bình | [chưa đo] |
| Tỉ số trực tuyến / ngoại tuyến | [chưa đo] |
| Spearman với điểm Wikimedia | [chưa đo] |
| Tỉ lệ dùng dự phòng (Lift Wing hoặc M0) | [chưa đo] |

## 7. Cân nhắc đạo đức

- **Chỉ đọc.** Hệ thống không sửa, không hoàn tác và không báo cáo người dùng trên Wikipedia. Mọi hành động tự động (khởi động lại, co giãn, huấn luyện lại, rollback) chỉ tác động lên chính hệ thống.
- **Quyền riêng tư.** Tên người dùng và địa chỉ IP không được dùng trực tiếp làm đặc trưng; hệ thống chỉ lưu `user_hash = sha256(salt + wiki + user)[:16]` với muối bí mật (`WIKIPULSE_USER_HASH_SALT`) cùng loại người dùng (`user_kind`). Dữ liệu fixture trong kho mã dùng tên người dùng tổng hợp và địa chỉ IP thuộc dải dành cho tài liệu (192.0.2.0/24, 2001:db8::/32). Dữ liệu gốc của Wikimedia vốn công khai, nhưng việc gom và lưu lâu dài theo người dùng vẫn cần hạn chế.
- **Nhiễu nhãn.** Bị hoàn tác không đồng nghĩa với phá hoại: bản sửa có thể bị hoàn tác do tranh chấp nội dung, sửa nhầm hoặc vi phạm quy định trình bày. Ngược lại, phá hoại tinh vi có thể không bị phát hiện và trở thành nhãn âm. Tập khởi tạo còn có lệch định nghĩa nhãn đã biết (xem mục 5).
- **Thiên lệch với người dùng ẩn danh và người mới.** Mô hình có thể học rằng "ẩn danh" đồng nghĩa với "rủi ro". Nhóm báo cáo hiệu năng theo lát cắt loại người dùng và khuyến nghị không dùng điểm để đối xử khác biệt với người dùng.
- **Vòng phản hồi suy biến.** Công cụ tuần tra của Wikipedia có dùng điểm của mô hình Wikimedia, nên bản sửa bị mô hình đó chấm cao dễ được xem và bị hoàn tác hơn. WikiPulse học từ các nhãn này nên có thể học lại thiên lệch của mô hình cũ. Nếu điểm của WikiPulse được đưa cho người tuần tra, vòng lặp sẽ khép kín và mạnh hơn. Biện pháp theo dõi: độ quan trọng đặc trưng qua các lần huấn luyện lại, mức đồng thuận với mô hình Wikimedia theo thời gian, và phân tích riêng nhóm bản sửa mà mô hình Wikimedia chấm thấp.
- **Phép lịch sự khi dùng API.** Mọi yêu cầu tới Wikimedia gửi User-Agent mô tả dự án kèm kênh liên hệ (`WIKIPULSE_USER_AGENT`), dùng luồng sự kiện thay vì gọi API cho từng bản sửa, và chỉ gọi Lift Wing khi dự phòng, trong giới hạn lượt gọi ẩn danh (50.000 yêu cầu mỗi giờ, nhóm kiểm tra ngày 08/12/2026).

## 8. Lưu ý và khuyến nghị

- Điểm chỉ có ý nghĩa với bộ đặc trưng cùng phiên bản (`feature_set_version`). Khi đổi sang bộ đặc trưng v2 (thêm `performer.edit_count`, `performer.registration_dt`, `performer.groups` từ luồng `mediawiki.page_change.v1`), phải huấn luyện, đánh giá lại và tạo lại dữ liệu tham chiếu cho kiểm tra drift.
- Hiệu năng trực tuyến chỉ biết được sau 48 giờ. Trong khoảng đó, hệ thống chỉ có các tín hiệu thay thế (phân phối điểm, drift đặc trưng, tỉ lệ dự phòng).
- Canary không bắt được mọi loại mô hình lỗi: một mô hình học sai nhưng có phân phối điểm giống mô hình tốt chỉ bị chặn ở cổng ngoại tuyến.
- Mô hình được huấn luyện và đánh giá trên một khoảng thời gian ngắn và một máy duy nhất; không nên suy rộng kết quả sang triển khai thật ở quy mô Wikimedia.

## Tài liệu tham khảo

- M. Mitchell et al., "Model Cards for Model Reporting," Proceedings of the Conference on Fairness, Accountability, and Transparency (FAT\*), 2019.
- M. Trokhymovych, M. Aslam, A.-J. Chou, R. Baeza-Yates, D. Saez-Trumper, "Fair Multilingual Vandalism Detection System for Wikipedia," KDD 2023.
- M. T. Ribeiro, T. Wu, C. Guestrin, S. Singh, "Beyond Accuracy: Behavioral Testing of NLP Models with CheckList," ACL 2020.
- Wikimedia Foundation, "Machine learning models/Production/Language-agnostic revert risk," Meta-Wiki: https://meta.wikimedia.org/wiki/Machine_learning_models/Production/Language-agnostic_revert_risk
- Báo cáo bài tập lớn WikiPulse (`3_report/BaoCao.pdf`), Chương 4 và Chương 5.
