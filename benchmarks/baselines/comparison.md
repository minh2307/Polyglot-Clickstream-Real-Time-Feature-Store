# Phase 10 · FAIL

- V1 SHA-256 `79880b4ac4e8d123229d1aa6f4e722f146e2af33d194067d6ca5014d8cea1a58`
- V2 SHA-256 `7dad8d4b03b9f7c3724b324ae6e612ee613c5f72d5843d23a3251737ed625c93`
- core fixture SHA-256 `7575cce33c6a19f713a8e76aef02a1f165280089533d7a111ec4e14de12ba686`

| Suite | Chỉ số | Đơn vị | V1 | V2 | Cải thiện % | Ngưỡng | PASS/FAIL |
| --- | --- | --- | --- | --- | --- | --- | --- |
| core | k6.single_ingest.p95_ms | ms | 42.53 | 27.06 | +36.38% | < 50, jitter ≤ 5% | PASS |
| core | k6.batch_ingest.p95_ms | ms | 521.09 | 51.20 | +90.17% | cải thiện ≥ 15%, jitter ≤ 5% | PASS |
| core | k6.trending.p95_ms | ms | 12.94 | 6.49 | +49.87% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.user_features.p95_ms | ms | 15.23 | 6.15 | +59.61% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.product_features.p95_ms | ms | 11.18 | 4.56 | +59.21% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.http_reqs_per_sec | req/s | 344.00 | 346.50 | +0.73% | jitter ≤ 5% | PASS |
| core | k6.combined_events_per_sec | event/s | 336.83 | 339.28 | +0.73% | jitter ≤ 5% | PASS |
| core | k6.batch_events_per_sec | event/s | 252.09 | 253.92 | +0.73% | jitter ≤ 5% | PASS |
| core | k6.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | duckdb.exact_discrepancy_count | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | duckdb.user_check_count | mục | 10.00 | 10.00 | +0.00% | ≥ 1 | PASS |
| core | duckdb.product_check_count | mục | 5.00 | 5.00 | +0.00% | ≥ 1 | PASS |
| core | cdc.cold_missing_event_ids | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | k6_batch_slo.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | k6_batch_slo.batch_events_per_sec | event/s | 1,084.75 | 13,562.72 | +1150.30% | ≥ 500, jitter ≤ 5% | PASS |
| core | memory.peak_by_role_bytes.ingestion-serving-api | MiB | 404.40 | 325.30 | +19.56% | cải thiện ≥ 10% | PASS |
| core | memory.peak_always_on_bytes | MiB | 628.54 | 514.78 | +18.10% | báo cáo | — |
| core | Đối soát k6/Mongo/Hot CDC | lượt lỗi | — | 0 | N/A | 0 lượt lệch | PASS |
| core | spark.incremental_runtime_ms | ms | 13,031.39 | 20,082.98 | -54.11% | cải thiện ≥ 20% | FAIL |
| core | spark.small_active_data_file_count | tệp | 4.00 | 5.00 | -25.00% | cải thiện ≥ 30% | FAIL |
| core | spark.active_data_bytes | MiB | 0.26 | 0.60 | -127.96% | cải thiện ≥ 5% | FAIL |
| core | spark.lake_file_count | tệp | 14.00 | 104.00 | -642.86% | báo cáo | — |
| core | spark.lake_total_bytes | MiB | 3.09 | 3.81 | -23.30% | báo cáo | — |
| core | spark.recovery_rate | % | 0.00 | 100.00 | N/A (+100.00 đpt) | ≥ 90% | PASS |
| core | ml.score_latency.p95_ms | ms | N/A | 7.19 | N/A | < 20 | PASS |
| core | ml.score_error_rate | % | N/A | 0.00 | N/A | ≤ 0% | PASS |
| core | duckdb.no_result_rate | % | 11.54 | 3.85 | +66.67% (-7.69 đpt) | cải thiện ≥ 20% | PASS |
| core | duckdb.zero_result_searches | mục | 3.00 | 1.00 | +66.67% | ≤ 2 | PASS |
| core | chaos.redis_rebuild_mttr_ms | ms | N/A | 5,522.37 | N/A | ≤ 60000 | PASS |
| core | cdc.hot_p95_lag_ms | ms | 1,607.00 | 3,081.00 | -91.72% | < 1000 | FAIL |
| core | cdc.dlq_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 0.1% | PASS |
| core | cdc.cold_missing_event_ids | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.cold_missing_event_ids | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.resume_missing_event_ids | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.post_recovery_parity_discrepancies | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.duplicate_side_effects | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | ONNX max probability delta |  | — | 2.0750248e-08 | N/A | ≤ 0.0001 | PASS |
| core | PIT/Redis exact discrepancies |  | — | 0 | N/A | 0 | PASS |
| core | Held-out search | % | — | — | +60.00% | ≥ 20% | PASS |
