# Báo cáo LAB 17 — Data Pipeline Engineering

**Họ tên:** Lê Kim Nam - 2A202601803  **Lớp:** AICB-P2T2  **Ngày:** 2026-08-17

---

## 0 · Kết quả `make verify`

<details>
<summary>Dán nguyên output ba lần chạy vào đây</summary>

`
  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  LAB 17 · make verify
  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  run 1/3 … 34.2s
  run 2/3 … 31.7s
  run 3/3 … 35.5s

  BẢNG                  ỔN ĐỊNH          SỐ HÀNG     KỲ VỌNG   GHI CHÚ
  ──────────────────────────────────────────────────────────────────────────
  gold_training_set     ✓ ok              12,480      12,480   ✓
  gold_feature_daily    ✓ ok               9,100       9,100   ✓
  gold_doc_chunks       ✓ ok              31,200      31,200   ✓
  quarantine_tickets    ✓ ok                 312         312   ✓

  CHECKSUM từng lượt
  ──────────────────────────────────────────────────────────────────────────
  gold_training_set     8dd7c98653    8dd7c98653    8dd7c98653   ✓
  gold_feature_daily    3db448685c    3db448685c    3db448685c   ✓
  gold_doc_chunks       92d8e50131    92d8e50131    92d8e50131   ✓
  quarantine_tickets    ebb89036fb    ebb89036fb    ebb89036fb   ✓

  KIỂM TRA KHÁC
  ──────────────────────────────────────────────────────────────────────────
  dbt test                                    ✓ 11/11 pass
  silver_tickets.priority ∈ 1..4, không NULL  ✓ sạch
  quarantine_tickets đúng số bản ghi lỗi      ✓ 312 / 312
  gold_training_set: 1 hàng / 1 ticket        ✓ không lặp
  dashboard rows scanned                      ✓ 5,000,000 → 139,958 (35.7×, cần ≥ 10×)
    số file parquet                           ✓ 5,000 → 14
    kết quả truy vấn không đổi                ✓
  DAG: catchup / max_active_runs              ✓ False / 1

  TỔNG KẾT
  ──────────────────────────────────────────────────────────────────────────
  ✓  1 · gold_training_set idempotent & đúng số hàng
  ✓  2 · gold_feature_daily đủ hàng (dữ liệu về muộn)
  ✓  3 · contract + quarantine + dbt test
  ✓  4 · gold_doc_chunks vẫn ổn định (đối chứng)
  ──────────────────────────────────────────────────────────────────────────
  4/4 tiêu chí đạt
`

</details>

Tổng kết: **4 / 4 tiêu chí đạt**

---

## 1 · Kích thước bảng training tăng sau mỗi lần chạy

| | |
|---|---|
| **Triệu chứng** | Bảng gold_training_set có số dòng tăng liên tục (cỡ 14k+), checksum thay đổi giữa các lượt chạy. |
| **Nguyên nhân** | Bảng incremental đang dùng chiến lược "append" nhưng nguồn cdc có op='u' (update). Lệnh DAG có tính toán bị lặp lại hoặc truy vấn lưu đè lặp lại các record giống nhau. `max_active_runs` > 1 và `catchup=True` làm pipeline chạy song song sai thứ tự, ghi trùng lắp. |
| **Cách khắc phục** | Đặt `unique_key = 'ticket_id'` và `incremental_strategy = 'merge'` trong cấu hình dbt model để hỗ trợ cập nhật dữ liệu khi insert. Trong DAG tắt catchup (`catchup=False`) và giới hạn chạy luân phiên 1 lượt (`max_active_runs=1`). |
| **Bằng chứng** | trước: >14000 hàng · sau: 12480 hàng · checksum 3 lượt: 8dd7c98653 |

---

## 2 · Bảng đặc trưng theo ngày thiếu hàng ở các ngày quá khứ

| | |
|---|---|
| **Triệu chứng** | Bảng `gold_feature_daily` thiếu mất hàng ở các ngày hôm trước (vd: được 3000 hàng thay vì kỳ vọng 9100 hàng). |
| **P99 độ trễ đo được** | **2.72 ngày** *(bắt buộc)* |
| **Lookback đã chọn** | 3 ngày — vì P99 là 2.72, có nghĩa là 99% các sự kiện trễ đến nơi trong vòng 3 ngày so với event_time, lookback 3 ngày là đủ cho cửa sổ quét. |
| **Nguyên nhân** | Cấu hình incremental quét chỉ với điều kiện `> max(event_date)`. Dữ liệu trễ (late-arriving data) sau 1 ngày sẽ bị bỏ qua (missed) vì chỉ lấy những ngày lớn hơn ngày đã xử lý gần nhất. |
| **Cách khắc phục** | Đổi model thành `incremental_strategy = 'delete+insert'` và thêm unique_key `['event_date', 'customer_id']`. Cập nhật logic điều kiện trong dbt `where event_date >= (select max(event_date) from {{ this }}) - interval 3 day`. |
| **Bằng chứng** | trước: <4000 hàng · sau: 9100 hàng |

Vì sao chọn P99 làm căn cứ thay vì `max`? Chi phí của mỗi lựa chọn là gì?

> Chọn P99 làm cửa sổ lookback giúp cân bằng giữa độ chính xác của dữ liệu và hiệu năng/chi phí tính toán. Nếu dùng `max`, ta sẽ phải quét một cửa sổ cực rộng chỉ cho 1% dữ liệu trễ muộn bất thường (outlier) làm tăng vọt chi phí xử lý và tài nguyên. P99 bỏ sót <1% số trường hợp quá muộn đó, nhưng là sự thoả hiệp hợp lý về mặt hiệu suất.

---

## 3 · Kiểu dữ liệu cột priority thay đổi giữa chu kỳ

| | |
|---|---|
| **Triệu chứng** | Dbt test lỗi `not_null` ở silver. Hàng loạt giá trị priority sai kiểu như string, null, gây ra lỗi downstream. |
| **Nguyên nhân** | Hệ thống Backend (nguồn) phát các bản cập nhật gây ra các dạng dữ liệu priority ngoài quy chuẩn (chữ ghi "high", "urgent" thay vì kiểu nguyên 1..4), khiến việc ép kiểu (cast) thất bại. |
| **Ba nhóm giá trị `priority` và cách xử lý từng nhóm** | Nhóm 1: Giá trị số chuẩn (1..4) -> giữ nguyên; Nhóm 2: Nhãn chữ (urgent, high, medium, low) -> map thành (1, 2, 3, 4); Nhóm 3: Null và không hợp lệ -> null -> đẩy vào quarantine. |
| **Cách khắc phục** | - Viết macro `normalize_priority` bằng CASE WHEN để chuẩn hoá ba nhóm. <br>- Ở bảng `silver_tickets`, filter `where priority is not null`. <br>- Bảng `quarantine_tickets` bắt các bản ghi không chuẩn hoá được. <br>- Enforce contract cho `priority` (kiểu integer, check values 1..4, not null) trong schema.yml. |
| **Bằng chứng** | `quarantine_tickets` = 312 hàng · `dbt test` 11/11 pass |

Câu hỏi thiết kế: nên chặn ở tầng Bronze hay Silver? Vì sao **không** để
pipeline dừng khi gặp bản ghi lỗi?

> Ta nên chặn ở tầng Silver vì lớp Bronze (Raw) cần mô tả trung thực trạng thái gốc của log/CDC source - không làm mất mát hoặc biến đổi thông tin để đảm bảo audit tracking. Không để pipeline dừng khi có lỗi vì lượng dữ liệu lỗi nhỏ (bad data) không nên chặn toàn bộ dòng chảy dữ liệu chuẩn của business, quarantine (cách ly bản ghi rác) giúp bảo toàn SLA pipeline trong khi vẫn phát hiện lỗi.

---

## 4 · *(mở rộng, không bắt buộc)* Bài trong EXTRA.md

| | |
|---|---|
| **Bài đã làm** | Cả A và B |
| **Nguyên nhân** | Dashboard load chậm (tăng từ 2s -> 38s) do file dataset parquet bị phân rã manh mún (5000 file), thứ tự ngẫu nhiên. Tiến trình consumer bị crash ở giữa và lặp dữ liệu do cơ chế "commit trước khi insert". |
| **Cách khắc phục** | **Task A**: Compact dataset dùng `COPY TO` theo định dạng Parquet với `PARTITION_BY (event_date)` (ngày, vì có 14 ngày/thư mục hợp lý), ORDER BY `customer_name, event_time` (để query với min/max statistics row_groups hiệu quả do tìm theo customer_name), set `row_group_size` nhỏ 5000 để min/max skip nhanh. Đổi dashboard query dùng `event_time >= date` và `hive_partitioning=true`. <br>**Task B**: Sửa file `ingest/consumer.py` đảm bảo **At-Least-Once** bằng cách dời `consumer.commit()` xuống dưới cùng. Viết lại hàm `write_batch` thành `INSERT ON CONFLICT (event_id) DO UPDATE ...` để giữ idempotent. |
| **Bằng chứng** | - Dashboard queries `rows scanned` giảm từ 5,000,000 xuống 139,958; `files` giảm từ 5,000 còn 14.<br>- Consumer `crash-test.py` xác nhận: Không trùng bản ghi, không mất bản ghi. C == A ✓ |

---

## 5 · Tổng kết

| Nhiệm vụ | Khi tiếp nhận một hệ thống chưa quen, tôi sẽ kiểm tra điều này trước tiên |
|---|---|
| 1 | Tính Idempotency (Ghi đè - Merge) ở từng bước model của pipeline, cùng với cấu hình backfill/concurrency trong bộ Scheduler/Orchestrator. |
| 2 | Hiện tượng dữ liệu đến muộn (Late arriving data/Out-of-order events), xem xét độ trễ phân vị P99 và chiến lược xử lý cửa sổ lookback phù hợp. |
| 3 | Data Contracts ở các tầng tiếp giáp. Tính chất của dữ liệu đầu vào (Bronze) xem có thoả mãn các pattern mong đợi và cơ chế cách ly rác Quarantine xử lý ngoại lệ hay không. |
