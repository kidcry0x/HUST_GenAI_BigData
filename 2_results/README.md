# Kết quả thực nghiệm WikiPulse

Số liệu đo thật mà Chương 5 của báo cáo (`../3_report/BaoCao.pdf`) dùng. Các script trong
`../1_code/scripts/experiments/` ghi kết quả thẳng vào đây; hình vẽ của báo cáo nằm ở `../3_report/Hinhve/`.

| Thư mục / file | Nội dung |
|---|---|
| `experiments/` | kết quả của từng thí nghiệm (JSON, JSONL, CSV, TSV) và log chạy |
| `llm-eval/` | đánh giá Pulse Digest (Thí nghiệm 9) |
| `data/` | dữ liệu đầu vào lớn, chỉ có ở máy (không đưa lên git): bản dump D2 và các file lớn |

## Theo từng thí nghiệm

| Thí nghiệm (Chương 5) | File kết quả | Bảng / hình trong báo cáo | Script |
|---|---|---|---|
| Dữ liệu D1 | `experiments/d1.json` | Bảng `tab:datasets` | `build_d1.py` |
| Dữ liệu D3 (lần huấn luyện lại theo lịch 16/12) | `experiments/retrain_archive.json` (`runs[1].dataset`) | Bảng `tab:datasets` | flow `retrain` (Prefect), ghi lại từ MLflow và Prefect |
| 1. So sánh mô hình ngoại tuyến | `experiments/offline.json`, `experiments/wikimedia_scores.json`, `experiments/exp_pr_curve.png` | `tab:exp-offline`, `tab:exp-slices`, `fig:exp-prcurve` | `offline_compare.py`, `wikimedia_scores.py` |
| 2. Độ trễ nhãn, chọn cửa sổ nhãn | `experiments/label_delay.json`, `experiments/label_delay_*.npz`, `experiments/exp_label_delay.png` (đầu vào: `data/d2/`) | `tab:exp-window`, `fig:exp-window` | `label_delay.py` |
| 3. Trực tuyến so với ngoại tuyến | `experiments/online_12h_1512.json` (nhãn 12 giờ, chốt 15/12, dùng trong bảng), `experiments/online_24h_1512.json` (nhãn 24 giờ), `experiments/online.json` (lần đo đầu, 14/12), `experiments/exp_online_rolling.png` | `tab:exp-online`, `fig:exp-online` | `online_eval.py` |
| Độ sẵn sàng luồng chấm điểm | `experiments/availability.json` (13/12 14:05 đến 16/12 02:24), `experiments/availability_since_restart.json` (từ lúc chạy lại 15/12 11:06) | `tab:exp-summary` | `availability.py` |
| 4. Kiểm thử tải, tự co giãn KEDA | `experiments/locust/u*_stats*.csv`, `experiments/k8s_keda.json`, `experiments/k8s_keda_run2_reused_revids.json` | `tab:exp-load`, `tab:exp-keda`, `fig:exp-keda` | `load_test.sh`, `k8s_keda.py`, `k8s_replay.py`, `plot_keda.py` |
| 5. Chịu lỗi, thời gian phục hồi | `experiments/chaos/` (Compose), `experiments/chaos_k8s/`, `experiments/chaos_k8s_fix/`, `experiments/chaos_k8s_c2/` (kind): `runs.jsonl`, `summary.json`, log từng lượt; bản ghi quá lớn (C3b): `experiments/chaos_oversized.json` | `tab:exp-chaos`, `tab:exp-chaos-k8s` | `chaos_compose.sh`, `chaos_loss.py`, `scripts/chaos/inject-oversized-events.sh` |
| 6. Canary và rollback tự động | `experiments/k8s_canary*.jsonl`, `experiments/k8s_canary*_summary*.json`, `experiments/k8s_rollout_watch.tsv`, `experiments/k8s_events/`, `experiments/canary_models.json`; cổng ngoại tuyến: `experiments/bad_models_gate.json` | `tab:exp-canary`, `tab:exp-gate-bad` | `canary_models.py`, `k8s_canary.sh`, `k8s_canary_summary.py`, `bad_models_gate.py` |
| 7. Huấn luyện lại, chọn dữ liệu huấn luyện lại | `experiments/train_flow.json` (lượt huấn luyện đưa v4 lên champion), `experiments/retrain_window.json`, `experiments/retrain_archive.json` (hai lần huấn luyện lại tự động 15--16/12) | `tab:exp-loop`, `tab:exp-auto-retrain`, `tab:exp-retrain-window` | `after_d1.sh`, `retrain_window.py` |
| 8. Vòng phản hồi suy biến | `experiments/feedback.json`, `experiments/exp_feature_importance.png` | `fig:exp-feedback`, `tab:exp-feedback-groups` | `feedback.py` |
| 9. Pulse Digest (LLM) | `llm-eval/report.json`, `llm-eval/junit.xml` | `tab:exp-digest` | `1_code/tests/llm/test_digest_eval.py` |

`make_tables.py` in lại các dòng LaTeX của các bảng từ những file trên:

```bash
cd 1_code && ../.conda/wikipulse/python.exe scripts/experiments/make_tables.py
```

Kết quả thử khởi động lại và tạm dừng toàn bộ Docker (Bảng `tab:exp-restart`) được đo trực tiếp bằng lệnh,
cách đo ghi trong `../1_code/docs/demo.md`.

## Không có trên git

Các file `*.log`, `*.parquet`, `experiments/keda_edits.jsonl` (18 MB, các bản sửa phát lại trong Thí nghiệm 4)
và cả thư mục `data/` (khoảng 790 MB) chỉ có ở máy. Muốn gửi trọn bộ thì nén cả thư mục `2_results/`.
