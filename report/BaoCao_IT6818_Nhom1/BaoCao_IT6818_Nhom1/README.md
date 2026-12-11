# Báo cáo tiểu luận IT6818 -- Nhóm 1 (Tháng 12/2026)

**Đề tài:** Mô hình hóa và phân tích hệ thống điều phối đặt xe và giao hàng theo thời gian thực
đảm bảo khả năng mở rộng.

**Học phần:** IT6818-2-25-2 (25.2B01) -- IT6818: Mô hình hóa và Phân tích Phần mềm
Trường Công nghệ Thông tin và Truyền thông -- Đại học Bách khoa Hà Nội.

**Nhóm 1:** Phạm Trung Hiếu (Nhóm trưởng, 20251065M), Phan Thị Thanh Hương (20251184M),
Vương Thị Giang (20242036M), Nguyễn Dương Kỳ Anh (20242179M).

Báo cáo mô hình hóa (UML 2.5) và phân tích một hệ thống điều phối ride-hailing/express-delivery
theo kiến trúc microservices hướng sự kiện: tách luồng dữ liệu nóng GPS khỏi luồng giao dịch,
kiểm soát đồng thời bằng khóa phân tán hai lớp (Redis SETNX + Optimistic Locking), và mở rộng
ngang theo vùng địa lý (Uber H3). Chương 5 kèm thực nghiệm mô phỏng tải tái lập được.

## Cấu trúc

```text
bao-cao-thuc-tap/
├── BaoCao.tex                        # File chính (master) — gồm toàn bộ style TikZ/UML
├── Bia.tex / Bia_lot.tex             # Bìa chính + bìa lót
├── Tu_viet_tat.tex                   # Danh mục thuật ngữ & từ viết tắt
├── Danh_sach_tai_lieu_tham_khao.bib  # Tài liệu tham khảo (IEEE)
├── Hinh_ve/
│   ├── logo_hust.png                 # Logo trường (giữ nguyên từ template)
│   ├── benchmark_scalability.png     # Biểu đồ 4 panel (sinh bởi script)
│   └── benchmark_tradeoff.png        # Đánh đổi thông lượng–p99
├── uml/                              # Mã nguồn PlantUML (tham chiếu, 5 biểu đồ)
│   ├── 01_usecase.puml
│   ├── 02_class_diagram.puml
│   ├── 03_sequence_dispatch.puml
│   ├── 04_statemachine_trip.puml
│   └── 05_deployment_scale.puml
├── src/
│   ├── simulate_dispatch.py          # Script mô phỏng tải (sinh số liệu + biểu đồ)
│   └── benchmark_results.json        # Số liệu thô (sinh bởi script)
└── Chuong/
    ├── 0_1_Cam_ket.tex               # Lời cam kết
    ├── 0_2_Loi_cam_on.tex            # Lời cảm ơn
    ├── 0_3_Tom_tat_noi_dung.tex      # Tóm tắt
    ├── 1_Gioi_thieu.tex              # Ch.1 — Bối cảnh, thách thức, mục tiêu
    ├── 2_Co_so_ly_thuyet.tex         # Ch.2 — UML 2.5, Geohash/H3, concurrency
    ├── 3_Hien_trang.tex              # Ch.3 — Use Case, Activity, Class
    ├── 4_Kien_truc.tex               # Ch.4 — Deployment, Sequence, State Machine
    ├── 5_Thuc_nghiem.tex             # Ch.5 — Phân tích hình thức + mô phỏng
    ├── 6_Ket_luan.tex                # Ch.6 — Kết luận & hướng phát triển
    ├── Phu_luc_A.tex                 # PL.A — Đặc tả UC + sự kiện Kafka/API
    └── Phu_luc_B.tex                 # PL.B — Phân công công việc nhóm
```

## Năm biểu đồ UML

Toàn bộ biểu đồ được **vẽ trực tiếp bằng TikZ** trong các tệp chương (biên dịch vector bằng
`pdflatex`, không cần Java/PlantUML). Mã nguồn `.puml` trong `uml/` được lưu song song để tham chiếu:

| Biểu đồ | Tệp LaTeX | Mã PlantUML |
|---|---|---|
| Use Case (UC01–UC10) | `Chuong/3_Hien_trang.tex` | `uml/01_usecase.puml` |
| Lớp miền nghiệp vụ | `Chuong/3_Hien_trang.tex` | `uml/02_class_diagram.puml` |
| Tuần tự điều phối | `Chuong/4_Kien_truc.tex` | `uml/03_sequence_dispatch.puml` |
| Máy trạng thái Trip | `Chuong/4_Kien_truc.tex` | `uml/04_statemachine_trip.puml` |
| Triển khai K8s | `Chuong/4_Kien_truc.tex` | `uml/05_deployment_scale.puml` |

## Chạy lại thực nghiệm

```bash
python3 src/simulate_dispatch.py --seed 47
```

Script sinh lại `Hinh_ve/benchmark_scalability.png`, `Hinh_ve/benchmark_tradeoff.png`,
`src/benchmark_results.json` và in bảng số liệu LaTeX ra stdout. Số liệu trong Chương 5 khớp
100% với `benchmark_results.json` (hạt giống mặc định `--seed 47`, 5 lần lặp/cấu hình).

## Biên dịch

```bash
pdflatex -interaction=nonstopmode BaoCao.tex
bibtex BaoCao
pdflatex -interaction=nonstopmode BaoCao.tex
pdflatex -interaction=nonstopmode BaoCao.tex
```

Hoặc nén thư mục upload lên Overleaf: Compiler `pdfLaTeX`, main document `BaoCao.tex`.

## Số liệu chính (Chương 5)

| Shard | Tài xế | Yêu cầu | Thông lượng | p50 | p95 | p99 | Xung đột chặn | Ghép trùng |
|---|---|---|---|---|---|---|---|---|
| 1 | 2.000 | 1.200 | 1.897 req/s | 77,6 | 140,6 | 166,5 ms | 495 | 0 |
| 2 | 6.000 | 3.600 | 3.681 req/s | 238,1 | 443,6 | 497,1 ms | 1.498 | 0 |
| 4 | 12.000 | 7.200 | 6.783 req/s | 255,6 | 486,2 | 538,8 ms | 2.979 | 0 |
| 8 | 24.000 | 14.400 | 12.656 req/s | 278,0 | 527,8 | 589,9 ms | 5.934 | 0 |

Tăng tốc 6,67× (1→8 shard), hiệu quả 83,4%; tổng 10.906 xung đột chặn, 0% ghép trùng trên
24.411 chuyến; p99 luôn dưới SLO 2 s.
