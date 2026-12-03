# Phase 7 · PASS

- V1 SHA-256 `96a100133d4e04e2d8c998c20029c9cab08a858760069d7fe20ac6d3621c922a`
- V2 SHA-256 `30f47bb74d4b70e5b13d93a3268c4e0c889b8138cef98d02e6d5e0de0734a9a9`
- core fixture SHA-256 `b08352858f169e469810c1b6190e2d048c3d23681bfe5552aab9863a0e9a857f`

| Suite | Chỉ số | Đơn vị | V1 | V2 | Cải thiện % | Ngưỡng | PASS/FAIL |
| --- | --- | --- | --- | --- | --- | --- | --- |
| core | k6.single_ingest.p95_ms | ms | 59.63 | 31.23 | +47.63% | < 50, jitter ≤ 5% | PASS |
| core | k6.batch_ingest.p95_ms | ms | 625.47 | 76.39 | +87.79% | cải thiện ≥ 15%, jitter ≤ 5% | PASS |
| core | k6.trending.p95_ms | ms | 30.87 | 8.24 | +73.30% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.user_features.p95_ms | ms | 53.63 | 6.88 | +87.17% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.product_features.p95_ms | ms | 29.54 | 7.80 | +73.61% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.http_reqs_per_sec | req/s | 346.68 | 349.66 | +0.86% | jitter ≤ 5% | PASS |
| core | k6.combined_events_per_sec | event/s | 337.15 | 340.05 | +0.86% | jitter ≤ 5% | PASS |
| core | k6.batch_events_per_sec | event/s | 251.74 | 253.90 | +0.86% | jitter ≤ 5% | PASS |
| core | k6.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | duckdb.exact_discrepancy_count | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | duckdb.user_check_count | mục | 10.00 | 10.00 | +0.00% | ≥ 1 | PASS |
| core | duckdb.product_check_count | mục | 5.00 | 5.00 | +0.00% | ≥ 1 | PASS |
| core | cdc.cold_missing_event_ids | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | k6_batch_slo.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | k6_batch_slo.batch_events_per_sec | event/s | 959.56 | 14,921.78 | +1455.06% | ≥ 500, jitter ≤ 5% | PASS |
| core | memory.peak_by_role_bytes.ingestion-serving-api | MiB | 397.60 | 313.30 | +21.20% | cải thiện ≥ 10% | PASS |
| core | memory.peak_always_on_bytes | MiB | 696.65 | 648.21 | +6.95% | báo cáo | — |
| core | Đối soát k6/Mongo/Hot CDC | lượt lỗi | — | 0 | N/A | 0 lượt lệch | PASS |

## Phase 8 · FAIL · 2026-12-03

Ba cặp chạy luân phiên dùng fixture 1.500 sự kiện. SHA-256 của Bronze và kết quả OLAP trước replay
khớp giữa Parquet và Iceberg trong cả ba cặp. Các số dưới đây là trung vị.

| Chỉ số | V1 | V2 | Thay đổi V2 so với V1 | Kết quả |
| --- | ---: | ---: | ---: | --- |
| Thời gian ETL incremental (ms) | 10.875,75 | 19.243,83 | +76,94% | FAIL |
| Tệp dữ liệu active dưới 16 MiB | 4 | 5 | +25,00% | FAIL |
| Dung lượng dữ liệu active (byte) | 95.828 | 194.150 | +102,60% | FAIL |
| Tổng số tệp trong lake | 14 | 104 | +642,86% | Báo cáo |
| Tổng dung lượng lake (byte) | 845.211 | 1.222.246 | +44,61% | Báo cáo |
| Tỷ lệ phục hồi DLQ | 0% | 100% | +100 điểm phần trăm | PASS |

Mỗi lượt V2 phục hồi 10/10 mục đủ điều kiện và đối soát được 10 chu kỳ cùng 123,40 USD doanh thu.
Kiểm thử tích hợp giảm bốn tệp của một phân vùng xuống còn một và đối chiếu ba snapshot bằng cả
Spark lẫn DuckDB. Fixture benchmark 1.500 sự kiện có 4–5 tệp active trên toàn lake và không có phân
vùng đạt ngưỡng compaction, nên phép đo này chưa đánh giá NFR-8.1 trên fixture phân mảnh đủ mức.

Cặp JSON đo Phase 8 và [báo cáo đầy đủ](../raw/phase8-measured.uKGGhi/comparison.md) nằm trong thư mục
evidence cục bộ. Baseline JSON được theo dõi trong Git là cặp Phase 7.
