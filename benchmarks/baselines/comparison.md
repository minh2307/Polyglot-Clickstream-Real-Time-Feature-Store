# Phase 10 · FAIL

- V1 SHA-256 `0bcbd035648f14b9e99399ef7f7d1da28d93e691f3befd4d70a559d9cda7afbe`
- V2 SHA-256 `48def9ddaef8a3b285b6b5d507a91d4a6300f622b2b0a291e6a3e02f45689170`
- core fixture SHA-256 `6f571508ea25af56e715c60318b7847da929013ed64253fab4043ff1e27683bf`

| Suite | Chỉ số | Đơn vị | V1 | V2 | Cải thiện % | Ngưỡng | PASS/FAIL |
| --- | --- | --- | --- | --- | --- | --- | --- |
| core | k6.single_ingest.p95_ms | ms | 49.12 | 13.81 | +71.89% | < 50, jitter ≤ 5% | PASS |
| core | k6.batch_ingest.p95_ms | ms | 556.42 | 17.68 | +96.82% | cải thiện ≥ 15%, jitter ≤ 5% | PASS |
| core | k6.trending.p95_ms | ms | 12.14 | 3.47 | +71.37% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.user_features.p95_ms | ms | 16.11 | 3.54 | +78.03% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.product_features.p95_ms | ms | 23.57 | 3.25 | +86.20% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.http_reqs_per_sec | req/s | 344.03 | 346.83 | +0.82% | jitter ≤ 5% | PASS |
| core | k6.combined_events_per_sec | event/s | 336.86 | 339.61 | +0.82% | jitter ≤ 5% | PASS |
| core | k6.batch_events_per_sec | event/s | 252.11 | 254.17 | +0.82% | jitter ≤ 5% | PASS |
| core | k6.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | duckdb.exact_discrepancy_count | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | duckdb.user_check_count | mục | 10.00 | 10.00 | +0.00% | ≥ 1 | PASS |
| core | duckdb.product_check_count | mục | 5.00 | 5.00 | +0.00% | ≥ 1 | PASS |
| core | cdc.cold_missing_event_ids | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | k6_batch_slo.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | k6_batch_slo.batch_events_per_sec | event/s | 1,036.69 | 14,535.40 | +1302.10% | ≥ 500, jitter ≤ 5% | PASS |
| core | memory.peak_by_role_bytes.ingestion-serving-api | MiB | 398.70 | 313.60 | +21.34% | cải thiện ≥ 10% | PASS |
| core | memory.peak_always_on_bytes | MiB | 581.70 | 483.72 | +16.85% | báo cáo | — |
| core | Đối soát k6/Mongo/Hot CDC | lượt lỗi | — | 0 | N/A | 0 lượt lệch | PASS |
| core | spark.incremental_runtime_ms | ms | 14,553.97 | 16,632.07 | -14.28% | cải thiện ≥ 20% | FAIL |
| core | spark.small_active_data_file_count | tệp | 20.00 | 9.00 | +55.00% | cải thiện ≥ 30% | PASS |
| core | spark.active_data_bytes | MiB | 1.34 | 0.79 | +40.96% | cải thiện ≥ 5% | PASS |
| core | spark.lake_file_count | tệp | 53.00 | 393.00 | -641.51% | báo cáo | — |
| core | spark.lake_total_bytes | MiB | 15.20 | 16.82 | -10.62% | báo cáo | — |
| core | spark.recovery_rate | % | 0.00 | 100.00 | N/A (+100.00 đpt) | ≥ 90% | PASS |
| core | ml.score_latency.p95_ms | ms | N/A | 7.28 | N/A | < 20 | PASS |
| core | ml.score_error_rate | % | N/A | 0.00 | N/A | ≤ 0% | PASS |
| core | duckdb.no_result_rate | % | 11.54 | 3.85 | +66.67% (-7.69 đpt) | cải thiện ≥ 20% | PASS |
| core | duckdb.zero_result_searches | mục | 3.00 | 1.00 | +66.67% | ≤ 2 | PASS |
| core | chaos.redis_rebuild_mttr_ms | ms | N/A | 6,048.40 | N/A | ≤ 60000 | PASS |
| core | cdc.hot_p95_lag_ms | ms | 1,657.00 | 621.00 | +62.52% | < 1000 | PASS |
| core | cdc.dlq_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 0.1% | PASS |
| core | cdc.cold_missing_event_ids | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.cold_missing_event_ids | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.resume_missing_event_ids | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.post_recovery_parity_discrepancies | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.duplicate_side_effects | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | ONNX max probability delta |  | — | 2.0750248e-08 | N/A | ≤ 0.0001 | PASS |
| core | PIT/Redis exact discrepancies |  | — | 0 | N/A | 0 | PASS |
| core | Held-out search | % | — | — | +60.00% | ≥ 20% | PASS |
