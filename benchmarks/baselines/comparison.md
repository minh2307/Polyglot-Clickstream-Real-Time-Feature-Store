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
