# Phase 10 · PASS

- V1 SHA-256 `912672269c6f35730a4c6ae45e587a6a9229cbb33ed151bfaf56900c208070ab`
- V2 SHA-256 `69e9a7cabec097de992184f303650cf56846207a58dde89fbbb70185431d6b62`
- core fixture SHA-256 `73eb41b037da86eedac2b466b8bad2810156bc14e2c937d0aee184c819ad988f`

| Suite | Chỉ số | Đơn vị | V1 | V2 | Cải thiện % | Ngưỡng | PASS/FAIL |
| --- | --- | --- | --- | --- | --- | --- | --- |
| core | k6.single_ingest.p95_ms | ms | 5.97 | 5.84 | +2.15% | < 50, jitter ≤ 5% | PASS |
| core | k6.batch_ingest.p95_ms | ms | 157.55 | 13.15 | +91.66% | cải thiện ≥ 15%, jitter ≤ 5% | PASS |
| core | k6.trending.p95_ms | ms | 3.53 | 2.98 | +15.65% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.user_features.p95_ms | ms | 3.44 | 3.17 | +7.75% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.product_features.p95_ms | ms | 3.29 | 2.59 | +21.50% | < 15, jitter ≤ 5% hoặc ≤ 1 ms | PASS |
| core | k6.http_reqs_per_sec | req/s | 343.93 | 346.52 | +0.75% | jitter ≤ 5% | PASS |
| core | k6.combined_events_per_sec | event/s | 336.77 | 339.30 | +0.75% | jitter ≤ 5% | PASS |
| core | k6.batch_events_per_sec | event/s | 252.04 | 253.94 | +0.75% | jitter ≤ 5% | PASS |
| core | k6.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | duckdb.exact_discrepancy_count | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | duckdb.user_check_count | mục | 10.00 | 10.00 | +0.00% | ≥ 1 | PASS |
| core | duckdb.product_check_count | mục | 5.00 | 5.00 | +0.00% | ≥ 1 | PASS |
| core | cdc.cold_missing_event_ids | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | k6_batch_slo.http_req_failed_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 1% | PASS |
| core | k6_batch_slo.batch_events_per_sec | event/s | 1,009.56 | 10,897.35 | +979.41% | ≥ 500, jitter ≤ 5% | PASS |
| core | memory.peak_by_role_bytes.ingestion-serving-api | MiB | 409.50 | 342.10 | +16.46% | cải thiện ≥ 10% | PASS |
| core | memory.peak_always_on_bytes | MiB | 713.08 | 668.86 | +6.20% | báo cáo | — |
| core | Đối soát k6/Mongo/Hot CDC | lượt lỗi | — | 0 | N/A | 0 lượt lệch | PASS |
| core | spark.incremental_runtime_ms | ms | 15,073.24 | 10,459.82 | +30.61% | cải thiện ≥ 20% | PASS |
| core | spark.small_active_data_file_count | tệp | 20.00 | 8.00 | +60.00% | cải thiện ≥ 30% | PASS |
| core | spark.active_data_bytes | MiB | 1.34 | 0.71 | +47.04% | cải thiện ≥ 5% | PASS |
| core | spark.lake_file_count | tệp | 53.00 | 395.00 | -645.28% | báo cáo | — |
| core | spark.lake_total_bytes | MiB | 15.20 | 16.98 | -11.70% | báo cáo | — |
| core | spark.recovery_rate | % | 0.00 | 100.00 | N/A (+100.00 đpt) | ≥ 90% | PASS |
| core | ml.score_latency.p95_ms | ms | N/A | 8.50 | N/A | < 20 | PASS |
| core | ml.score_error_rate | % | N/A | 0.00 | N/A | ≤ 0% | PASS |
| core | duckdb.no_result_rate | % | 11.54 | 3.85 | +66.67% (-7.69 đpt) | cải thiện ≥ 20% | PASS |
| core | duckdb.zero_result_searches | mục | 3.00 | 1.00 | +66.67% | ≤ 2 | PASS |
| core | chaos.redis_rebuild_mttr_ms | ms | N/A | 6,037.20 | N/A | ≤ 60000 | PASS |
| core | cdc.hot_p95_lag_ms | ms | 1,878.00 | 618.00 | +67.09% | < 1000 | PASS |
| core | cdc.dlq_rate | % | 0.00 | 0.00 | N/A (+0.00 đpt) | < 0.1% | PASS |
| core | cdc.cold_missing_event_ids | mục | 0.00 | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.cold_missing_event_ids | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.resume_missing_event_ids | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.post_recovery_parity_discrepancies | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | chaos.duplicate_side_effects | mục | N/A | 0.00 | N/A | ≤ 0 | PASS |
| core | ONNX max probability delta |  | — | 2.0750248e-08 | N/A | ≤ 0.0001 | PASS |
| core | PIT/Redis exact discrepancies |  | — | 0 | N/A | 0 | PASS |
| core | Held-out search | % | — | — | +60.00% | ≥ 20% | PASS |
