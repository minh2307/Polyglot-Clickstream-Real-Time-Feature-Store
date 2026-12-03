# Software Requirements Specification (SRS) V2

## 1. Kiểm soát tài liệu, phạm vi và hợp đồng tương thích ngược

| Thuộc tính | Giá trị |
|---|---|
| Phiên bản / ngày | 2.0 Draft / 2026-12-03 |
| Baseline đóng băng | Tag hiện có `v1.0.0`, commit `ea5d07016db8b8d7a95a95459e9322d29066093c` |
| Nhánh triển khai | `release/v2.0`, tách từ tag đóng băng `v1.0.0`. Chỉ merge lại vào `main` và gắn tag `v2.0.0` sau khi core (Phase 7–10) đạt toàn bộ tiêu chí nghiệm thu. Dùng commit SHA và artifact CI để truy vết từng phase. |
| Phạm vi | V1 Phases 1–6 đã PASS, 41/41. V2 triển khai tuần tự 7 → 8 → 9 → 10. Phase 11 tùy chọn. |
| Nguồn hợp đồng v1 | [SRS v1](SRS.md), [kiến trúc](ARCHITECTURE.md), [luồng dữ liệu](DATA-FLOW.md), [kiểm thử](TESTING.md), [Compose](../docker-compose.yml), [mẫu biến môi trường](../.env.example) và code thực thi. |

`MUST` là bắt buộc để PASS. Chỉ số và giới hạn ghi là **mục tiêu** chưa phải kết quả đo. Phạm vi triển khai bên dưới là đặc tả, mọi đường dẫn v2 chưa có chỉ là đề xuất.

| Method và route v1 | Hợp đồng giữ nguyên |
|---|---|
| `POST /api/v1/events` | Envelope, xác thực khi bật, dedup theo `event_id`, trạng thái và HTTP hiện có. |
| `POST /api/v1/events/batch` | Body `{"events":[...]}`, tối đa 500 mục theo cấu hình mặc định và 2 MiB ở lớp HTTP. Thứ tự item, các bộ đếm, `ACCEPTED`, `DUPLICATE_IGNORED`, `REJECTED`, `RETRYABLE_ERROR` và điều kiện HTTP 503 được giữ. |
| `GET /api/v1/trending/products` | `window=1h`, `limit=10` mặc định (1–50), `window`, `granularity`, `as_of`, `items[].{rank,product_id,score}`. Mặc định giữ `5m_bucket_13_approx`. |
| `GET /api/v1/features/users/{userId}` | `user_id`, `as_of`, `features.{total_views_1h,search_count_1h,cart_add_count_24h}`. Giữ `as_of` tùy chọn. |
| `GET /api/v1/features/products/{productId}` | `product_id`, `as_of`, `features.{view_count_1h,cart_count_1h,view_to_cart_rate_1h}`. Giữ `as_of` tùy chọn. |
| `GET /api/v1/users/{userId}/recent-views`, `GET /api/v1/sessions/{sessionId}` | Giữ behavior, payload và semantics hiện có. |
| `GET /actuator/health` | Giữ probe và startup chain: Mongo healthy → `mongo-init` thành công → API ready. |

Mọi gate v2 chạy lại đủ 41 ca v1 với 0 fail và 0 skip, gồm 21 Java, 12 CDC, 4 Spark, 3 DuckDB, 1 simulator. `APP_REDIS_ENABLED=false` và `APP_ABANDON_WORKER_ENABLED=false` vẫn là mặc định cho `phase1` và `phase2`. Operator bật cả hai cho `always-on` khi cần tích hợp Redis và worker. Giao diện `--step` của Spark, `--mode summary|parity|all` của DuckDB và độ chính xác tiền `DECIMAL(18,2)` tiếp tục tương thích. Sửa URL không khai báo trả 404 là thay đổi lỗi có chủ đích duy nhất cho nhóm route cũ.

**Ngoài phạm vi:** Kubernetes/Helm trên host local, Airflow, catalog server riêng, chuyển toàn bộ kiến trúc sang streaming, dọn Docker theo kiểu phá hủy dữ liệu và tạo tag Git trung gian theo phase. Không dùng volume hoặc `data/lake/` đang vận hành làm nơi chạy chaos.

## 2. Baseline định lượng đã xác minh của V1

| Chỉ số | Giá trị tham chiếu v1 | Cách đọc |
|---|---:|---|
| HTTP throughput | 509.34–515.09 req/s | k6 `http_reqs` trên cả POST ingestion và GET serving trong hai lần đo. |
| Ingestion throughput | 643.47 events/s tổng, 517.28 events/s chỉ batch | Round A, số sự kiện ingestion trên cùng thời lượng đo. |
| Single ingest | p95 12.95 ms | SLO p95 < 50 ms. |
| Batch ingest | p95 299.88 ms | Batch 50 sự kiện/request trong benchmark. SLO throughput v1 ≥ 500 events/s, đặc tả v1 ghi batch 100–500. |
| Trending | p95 4.14 ms, live 2.51–3.27 ms | SLO p95 < 15 ms. |
| User features | p95 5.78 ms, live 4.07–5.56 ms | SLO p95 < 15 ms. |
| Product features | p95 4.47 ms, live 2.55–3.77 ms | SLO p95 < 15 ms. |
| Bronze → Silver | 120/122 hợp lệ sau dedup (98.36%), 2/122 quarantine (1.64%) | Lần ETL live ngày 2026-12-03. |
| Exact feature parity | 0 sai lệch, `exact_parity_passed=true` | Lần chạy live kiểm tra user `user_sim_001`, không có product check trong kết quả riêng này. Gate v2 bắt buộc cả user lẫn product. |
| Trending parity | `5m_bucket_13_approx` so với cửa sổ exact 3600s, chênh score quan sát 1–13 | 13 bucket × 5 phút bao phủ tối đa 65 phút. 65 phút là độ phủ theo biên bucket, không phải sai số thời gian 65 phút. Score delta này là số quan sát, không phải cận trên của hệ thống. |
| Search quality | `no_result_rate = 11.54%` (3/26) | Lấy từ DuckDB `olap_summary.search_no_result_rate`. |
| RAM nhóm luôn chạy | ~575.7 MiB | API 390.4, Mongo 118.5, Hot CDC 32.3, Cold CDC 24.7, Redis 9.8 MiB. Tổng theo mẫu giữa lần đo Phase 6, không gồm k6 18.8 MiB. Peak lấy bằng chuỗi mẫu theo §3. |

Nguồn số liệu gồm [hướng dẫn kiểm thử](TESTING.md), hồ sơ audit cục bộ `docs/audit/ROUND-A-THROUGHPUT-ANALYSIS.md` và `docs/audit/ROUND-A-FINAL-VERDICT.md`, cùng kết quả live ETL, parity và curl ngày 2026-12-03. Các khoảng live là quan sát HTTP 200, không suy p95 từ năm lượt gọi. Trending có một lượt live trước đó 275.819 ms, vượt 15 ms. Phân biệt lần đó với số p95 k6 và các mẫu warm.

Lỗi v1 đã quan sát trên URL không khai báo như `/api/v1/users/user_sim_001/features` có thể nhận `HTTP 500 INTERNAL_ERROR` từ `GlobalExceptionHandler`. Hai route chuẩn ở §1 đã trả HTTP 200. Log sự cố không lưu exception class, nên Phase 7 phải kiểm thử nhánh Spring MVC trước khi khẳng định loại exception của request đó.

## 3. Benchmark tái lập và tính phần trăm cải thiện

**Bộ dữ liệu.** Mở rộng [simulator hiện tại](../tools/simulator/src/simulator/cli.py) với `--seed INT --events N --dirty-rate R --late-rate R --base-time ISO_UTC --output PATH`. `N` là số bản ghi đầu ra chính xác trước dedup. `R∈[0,1]`, hai tập đánh dấu có thể giao nhau, chọn đúng `floor(N×R)` dòng mỗi tập từ PRNG có seed. Các ID, timestamp, thứ tự dòng, đối tượng JSON và bytes UTF-8/LF phải ổn định với cùng tham số. Nếu cần cắt session để đủ N, ghi các session bị cắt trong manifest và dùng cùng fixture cho hai release. Giữ flags v1 `--sessions`, `--users`, `--batch-size`, `--dry-run`, `--duplicate-ratio`, `--late-ratio`. `--late-rate` là alias trong chế độ mới, báo lỗi khi truyền cả hai tên cùng một lượt. Generator hiện có `--seed` nhưng dùng giờ hệ thống và UUID ngẫu nhiên cho một số ID. Chế độ xuất deterministic phải cố định cả hai và không gửi HTTP.

**Quy trình thu thập.** Đặc tả CLI `benchmarks/collect_baseline.sh --release v1|v2 --suite core|streaming --fixture DIR --out FILE`. Collector dùng cùng bản harness cho hai release. Manifest hash cả bytes corpus, danh sách request, lookup IDs, cấu hình warm-up, phân lịch, timestamp anchor và expected outcomes. Dùng cùng một anchor UTC cho hai stack thử nghiệm (hoặc cùng phép dịch thời gian do harness kiểm soát, ghi hash đầu vào thực tế trước khi so). Gửi fixture ingestion hợp lệ qua API, còn dirty fixture Bronze qua batch riêng để API rejection không làm mất mẫu DQ. Ghim cùng fixture tìm kiếm và cùng nguồn catalog đối chứng. Mỗi lần đo dùng DB, Redis, network và lake thử nghiệm biệt lập, seed cùng trạng thái warm-up, kiểm tra cả hai CDC đã xử lý probe rồi mới tính thời gian. Loại probe/warm-up khỏi mọi bộ đếm.

Mỗi bộ đo có ít nhất 3 lượt ghép cặp chạy tuần tự, luân phiên thứ tự v1/v2. Core chạy workload mixed 8 VUs + 2 VUs batch 50 và một workload kiểm tra batch SLO với batch 100. Streaming chạy riêng tại 50 và 100 VUs. Mỗi tải dùng lịch request cố định và số liệu toàn bộ lần chạy. Giữ nguyên corpus, lịch, batch size và thời gian warm-up cho cặp đo. Với phép đo throughput bão hòa, phát lại cùng tập request hữu hạn, không sinh thêm theo tốc độ server, kết thúc khi tập hoàn tất hoặc timeout; tính tốc độ theo giây từ lúc phát đến lúc hoàn tất. Thu p95 từ k6, không lấy percentile của percentile. Tính batch/combined events/s bằng số item đã xác nhận `ACCEPTED` và đối soát Mongo, loại retry/dedup. `http_reqs` đo toàn bộ HTTP theo cửa sổ tương ứng. Thu k6 `--summary-export` với `med,p(95),p(99)`, lưu cùng JSON gốc của Spark, DuckDB và mẫu `docker stats --no-stream` mỗi giây. Ghi wall-clock bằng đồng hồ monotonic cho Spark, gồm startup và commit `--step all`. Hash trạng thái dữ liệu ban đầu và phần tăng thêm khi đo incremental, dùng cùng workload cho v1 và v2.

[Script k6 v1](../benchmarks/run_k6_benchmark.sh) mặc định port 8085, đã có readiness gate và export nhưng đặt summary trong thư mục tạm bị dọn ở EXIT, và dùng Mongo/Redis đang chạy với namespace benchmark. Collector v2 phải giữ artifact độc lập và không gọi nguyên script này trên stack vận hành.

**Hợp đồng JSON máy đọc.** Hai tệp `benchmarks/baselines/v1.json` và `benchmarks/baselines/v2.json` dùng schema sau. Ký hiệu `{...}` là object có đúng tập key, tất cả bắt buộc, `T[]` là mảng và `T?` cho phép JSON `null`. `uint` là integer ≥ 0, `num` là finite number ≥ 0, `frac` thuộc [0,1], `sha` là 64 ký tự hex thường, `gitsha` là 40 ký tự hex thường, `utc` là ISO-8601 kết thúc bằng `Z`, `str` khác rỗng. `numSigned` là finite number có dấu. Artifact paths tương đối với thư mục chứa JSON. Trường SHA-256 luôn bắt buộc, còn việc đối chiếu với nội dung tệp phụ thuộc chế độ `--artifact-check`. Không chấp nhận key lạ, NaN, Infinity hoặc số dạng chuỗi.

```text
Artifact = {path:str, sha256:sha}
Limits = {cpus:num, ram_bytes:uint}
Latency = {samples:uint, p50_ms:num, p95_ms:num, p99_ms:num}
Workload = {seed:uint, events:uint, dirty_rate:frac, late_rate:frac, base_time:utc,
            dataset_sha256:sha, plan_sha256:sha, initial_state_sha256:sha,
            search_queries_sha256:sha, catalog_sha256:sha, mixed_vus:uint,
            batch_vus:uint, batch_size:uint, warmup_seconds:uint, request_timeout_ms:uint}
Env = {host_id:str, cpu_model:str, os_kernel:str, arch:str, docker_version:str,
       aggregate_limits:Limits, per_role_limits:map[str,Limits],
       tool_image_digests:map[str,str], limiter_mode:str}
K6 = {wall_seconds:num, http_requests:uint, http_reqs_per_sec:num,
      http_req_failed_rate:frac, checks_pass_rate:frac, single_accepted:uint,
      batch_accepted:uint, batch_events_per_sec:num, combined_events_per_sec:num,
      single_ingest:Latency, batch_ingest:Latency, trending:Latency,
      user_features:Latency, product_features:Latency, summary_export:Artifact}
Spark = {step:str, incremental_runtime_ms:num, input_files:uint, raw_rows:uint,
         valid_rows_deduped:uint, quarantined_rows:uint, duplicate_rows:uint,
         funnel_rows:uint, user_feature_rows:uint, product_feature_rows:uint,
         lake_file_count:uint, lake_total_bytes:uint, active_data_file_count:uint,
         active_data_bytes:uint, small_active_data_file_count:uint,
         eligible_replay_rows:uint, recovered_rows:uint, recovery_rate:frac?,
         summary:Artifact}
TrendDelta = {product_id:str, online_score:num, offline_score:num,
              delta_online_minus_offline:numSigned}
DuckDB = {as_of:utc, total_searches:uint, zero_result_searches:uint, no_result_rate:frac?,
          exact_parity_passed:bool, exact_discrepancy_count:uint, user_check_count:uint,
          product_check_count:uint, trending_deltas:TrendDelta[],
          trending_mae:num?, trending_max_abs_delta:num?, late_beyond_watermark:uint?,
          trending_full_silver_mae:num?, summary:Artifact, parity:Artifact}
Memory = {sample_interval_ms:uint, sample_count:uint, peak_by_role_bytes:map[str,uint],
          peak_always_on_bytes:uint, raw_samples:Artifact}
Ml = {score_latency:Latency, score_error_rate:frac, score_contract:Artifact}
Cdc = {hot_p95_lag_ms:num, hot_samples:uint, accepted_events:uint, cold_missing_event_ids:uint,
       dlq_event_ids:uint, dlq_rate:frac, report:Artifact}
Chaos = {redis_rebuild_mttr_ms:num, cold_missing_event_ids:uint, resume_missing_event_ids:uint,
         post_recovery_parity_discrepancies:uint, duplicate_side_effects:uint, report:Artifact}
Run = {index:uint, started_at:utc, k6:K6, spark:Spark, duckdb:DuckDB, memory:Memory,
       k6_batch_slo:K6?, cdc:Cdc, ml:Ml?, chaos:Chaos?}
Suite = {name:"core"|"streaming-50"|"streaming-100", workload:Workload, environment:Env, runs:Run[]}
Baseline = {schema_version:1, release:"v1"|"v2", git_ref:str, commit_sha:gitsha,
            release_image_digests:map[str,str], suites:Suite[]}
```

Core bắt buộc, hai suite streaming xuất hiện theo cặp. `k6_batch_slo` bắt buộc ở core, profile của lượt này dùng đúng batch 100 như manifest. Core mixed dùng batch 50. Một suite có một record cho mỗi thứ tự đo, Workload là cấu hình core mixed hoặc streaming tương ứng; plan hash bao gồm cả cấu hình bài batch 100. `ml`, `chaos` là `null` nếu release/gate chưa hỗ trợ và bắt buộc tương ứng với gate 9/10 trên v2. Với v1 không có lake replay tự động, `recovered_rows=0` trên cùng tập đủ điều kiện. `recovery_rate = recovered_rows / eligible_replay_rows` hoặc null khi mẫu không có. `no_result_rate` tính từ số đếm chưa làm tròn để so, null khi mẫu không có search. Percentile chỉ hợp lệ khi `samples>0` và tăng đơn điệu. Trending đối chiếu cùng `as_of` và tập product đầy đủ của fixture, thiếu một bên được tính score 0, chỉ số MAE và max là null nếu tập rỗng. Peak API là max theo role `ingestion-serving-api`. Peak always-on là max của tổng năm role API/Mongo/Redis/Hot CDC/Cold CDC tại **cùng mẫu**, không cộng năm max độc lập. Lưu RAM bằng byte, hiển thị MiB bằng phép chia 1024². `lake_total_bytes` là toàn bộ cây lake thử nghiệm (gồm snapshot cũ, metadata), tách khỏi bytes của file dữ liệu active.

**So sánh.** CLI bắt buộc `python benchmarks/compare_releases.py --baseline benchmarks/baselines/v1.json --candidate benchmarks/baselines/v2.json --phase {7,8,9,10,11} --out comparison.md [--artifact-check strict|skip]`. So release, schema, suite, số lượt và thứ tự, hash fixture/workload, host, image công cụ điều khiển tải, điều kiện limiter, giới hạn CPU/RAM và metadata artifact. Image ứng dụng và dependency của release được phép khác và phải truy vết được qua SHA/ảnh thực thi trong evidence. Streaming v1 không chạy broker, nhưng hai vế phải được đo cùng trần CPU/RAM toàn bài và cùng limits cho các vai trò chung, có dự trù broker trong budget cả hai. Bất kỳ khác biệt nào ngoài allowlist release khiến cặp thiếu điều kiện so sánh.

- `--artifact-check strict` (mặc định): xác minh mọi tệp raw artifact được tham chiếu tồn tại trên đĩa và SHA-256 của nội dung khớp trường `sha256`. Dùng ngay sau khi chạy `collect_baseline.sh` ở local.
- `--artifact-check skip`: vẫn kiểm tra schema JSON, trường hash/metadata, điều kiện so sánh và số liệu. Dùng trong GitHub Actions khi so cặp `benchmarks/baselines/{v1,v2}.json` đã commit mà thư mục raw artifact bị Git ignore không có trên runner.

Ánh xạ k6 `med`, `p(95)`, `p(99)` sang `p50_ms`, `p95_ms`, `p99_ms` từ năm custom Trend `single_ingest_duration_ms`, `batch_ingest_duration_ms`, `serving_trending_duration_ms`, `serving_user_feature_duration_ms` và `serving_product_feature_duration_ms`. Collector đếm sample theo route từ workload và đối chiếu export. Exits k6, delivered request counts, batch item outcomes và status code được giữ trong raw evidence. Đếm file nhỏ theo dung lượng thực của file dữ liệu active dưới 16 MiB, bỏ metadata và file snapshot đã thay thế khỏi trường active. `spark.recovered_rows` chỉ đếm bản ghi eligible đã publish đúng một lần vào Silver và phản ánh đúng vào Gold.

Lấy median của từng scalar qua các lượt tương ứng cho mỗi release, rồi tính trên giá trị chưa làm tròn:

- Thấp hơn tốt hơn: `improvement_pct = 100 × (v1 − v2) / v1`.
- Cao hơn tốt hơn: `improvement_pct = 100 × (v2 − v1) / v1`.
- Với baseline 0, hiển thị `N/A` và kiểm định tuyệt đối. Hai giá trị 0 đạt điều kiện không đổi. Nếu kết quả xấu đi từ 0, chỉ áp dụng miễn trừ jitter khi có ngưỡng tuyệt đối phù hợp. Với rate, báo thêm chênh lệch điểm phần trăm bằng `100 × (v2 − v1)`, giữ dấu.

So thấp hơn cho latency, RAM, runtime, file count, bytes, `no_result_rate`, trending MAE và max |delta|. So cao hơn cho throughput. Luôn hiển thị mức cải thiện có dấu để thấy độ suy giảm. Với latency và throughput được bảo vệ, độ suy giảm không bị tính là regression nếu mọi SLO tuyệt đối áp dụng đều đạt và độ suy giảm tương đối **≤ 5.0%**. Riêng p95 của trending, user features và product features có SLO **< 15 ms**, đạt một trong hai ngưỡng jitter là đủ: suy giảm tương đối **≤ 5.0%** hoặc tăng tuyệt đối **≤ 1.0 ms**. Tính trên median chưa làm tròn. Jitter không nới mục tiêu KPI bắt buộc.

So sánh xuất Markdown `| Suite | Chỉ số | Đơn vị | V1 | V2 | Cải thiện % | Ngưỡng | PASS/FAIL |` sẵn để đưa vào README, kèm SHA hai input và fixture. Exit `0` PASS, `1` khi vượt ngưỡng jitter áp dụng, vi phạm SLO/parity/integrity hoặc không đạt KPI bắt buộc theo §10, `2` khi dữ liệu thiếu hoặc không so sánh được. Collector trả `1` khi đo lỗi, `2` khi preflight/input không hợp lệ, và chỉ publish JSON hoàn chỉnh khi exit `0`.

Không công bố phần trăm suy từ bảng lịch sử, một lần curl, hay cặp đo khác limits. Mốc search 11.54% là tham chiếu lịch sử. Muốn công bố phần trăm so trực tiếp với mốc đó, cặp JSON phải tái tạo `3/26` và dùng cùng corpus, catalog, host và giới hạn; nếu khác, ghi rõ baseline tái đo.

## 4. Phase 7 — Benchmark harness và API production hardening

| ID | Yêu cầu chức năng |
|---|---|
| FR-7.1 | Simulator deterministic, `collect_baseline.sh` và `compare_releases.py` thực hiện đầy đủ hợp đồng §3. Lưu raw evidence và kết quả máy đọc. Bộ dữ liệu golden giữ cả request hợp lệ, duplicate, late và hàng Bronze lỗi. |
| FR-7.2 | Thêm handler riêng trong [GlobalExceptionHandler.java](../services/ingestion-serving-api/src/main/java/com/clickstream/api/exception/GlobalExceptionHandler.java) cho `NoResourceFoundException` và `NoHandlerFoundException`. URL không có route hoặc không thỏa pattern của route trả 404 với `error_code=NOT_FOUND` và envelope hiện có. Request khớp route nhưng sai `as_of` hoặc tham số kiểu dữ liệu trả 400, method không hỗ trợ trên route có thật trả 405. Lỗi HTTP bị parser của container chặn trước MVC giữ semantics 4xx. Catch-all ghi throwable/stack trace kèm trace ID rồi trả 500 chung, không trả chi tiết exception cho client. [Spring MVC: NoResourceFoundException](https://docs.spring.io/spring-framework/docs/6.2.x/javadoc-api/org/springframework/web/servlet/resource/NoResourceFoundException.html) |
| FR-7.3 | Bật `spring.threads.virtual.enabled=true` trong cấu hình chạy v2, đo cả thread mode, queue và pinning dưới tải. Đo heap/RSS và GC với Java 21/G1, dùng `JAVA_OPTS` để đối chứng với `-Xms256m -Xmx512m -XX:+UseG1GC` của v1. Giới hạn concurrent DB operations theo connection pool và timeout hiện có. Giữ lifecycle của scheduler và CartAbandonWorker, kiểm tra bằng test có sự kiện abandon được phát. [Spring Boot 3.4 task execution](https://docs.spring.io/spring-boot/3.4/reference/features/task-execution-and-scheduling.html) |
| FR-7.4 | Thay vòng `mongoTemplate.insert(doc)` từng item trong `EventIngestionService.ingestBatch` bằng unordered bulk cho dữ liệu đã validate. Duy trì map vị trí bulk → index request và kết quả cho từng mục. Với nhiều item hợp lệ cùng `event_id` trong một request, chỉ gửi ứng viên đầu tiên, sau đó suy trạng thái các bản sao từ kết quả xác nhận của ứng viên. Chỉ ánh xạ conflict unique `event_id` thành `DUPLICATE_IGNORED`. Ghi lỗi validation/deterministic storage theo index. Kết quả không xác định sau timeout/write-concern error là `RETRYABLE_ERROR`, retry bằng cùng ID; không suy thành công từ bulk count khi không thể quy gán. Giữ điều kiện 503 khi toàn bộ mục đủ điều kiện ghi gặp lỗi storage. |
| FR-7.5 | Token bucket nguyên tử qua Redis Lua, áp dụng cho hai POST ingestion sau auth, dựa vào định danh credential đã hash hoặc địa chỉ peer tin cậy khi auth tắt. Cấu hình `APP_RATE_LIMIT_ENABLED=false`, `APP_RATE_LIMIT_CAPACITY=100`, `APP_RATE_LIMIT_REFILL_PER_SECOND=100` là defaults v2 đề xuất. Mỗi request tốn 1 token, dùng giờ Redis và TTL đủ một lần refill đầy bucket. Dùng key prefix riêng, không lưu API key. Khi hết token, trả 429 `RATE_LIMITED`, `Retry-After` giây nguyên làm tròn lên, và headers `RateLimit-Policy`, `RateLimit` theo IETF draft-12. Với bucket mặc định hết token, dùng `RateLimit-Policy: "ingest";q=100;w=1`, `RateLimit: "ingest";a=0;w=1`, `Retry-After: 1`. `a` là quota khả dụng, `w` là cửa sổ hiệu lực tính bằng giây. [RFC 6585 §4](https://www.rfc-editor.org/rfc/rfc6585.html#section-4) · [IETF RateLimit draft-12](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-ratelimit-headers-12). Nếu bật mà Redis không khả dụng, trả 503 `STORAGE_UNAVAILABLE`; cấu hình phase1/phase2 mặc định không khởi tạo limiter. |
| FR-7.6 | Chuẩn hóa scrape `GET /actuator/prometheus`; dependency Micrometer và exposure đã có trong v1. Kiểm tra HTTP 200, kiểu nội dung Prometheus và metric có sample thực. Giữ scrape trên loopback/mạng nội bộ, gate theo quyền mạng, giữ nguyên health startup, không dùng route shutdown trong benchmark v2. |

| ID | Tiêu chí phi chức năng và đo |
|---|---|
| NFR-7.1 | Single p95 < 50 ms, trending/user/product p95 < 15 ms, batch throughput ≥ 500 accepted events/s ở batch 100, k6 HTTP failure rate < 1%. Cả hai tải kiểm tra không có 5xx ngoài bài fault riêng. |
| NFR-7.2 | Batch p95 giảm ≥ 15% và API sampled peak RAM giảm ≥ 10% so với matched v1 core. Limiter tắt trong cặp đo chính; nếu dùng giới hạn cao thì hai vế phải có cùng chế độ và 0 request bị giới hạn, ghi riêng kết quả bật limiter trong test. |

## 5. Phase 8 — Iceberg Lakehouse, data contract và phát lại DLQ

| ID | Yêu cầu chức năng |
|---|---|
| FR-8.1 | Dùng image `polyglot-spark-etl` hiện có (PySpark 3.5.3/JRE 17). Đóng gói một runtime JAR Iceberg tương thích Spark 3.5/Scala của image (`iceberg-spark-runtime-3.5_2.12` nếu xác nhận Scala 2.12), ghim phiên bản và SHA-256; job không fetch JAR lúc chạy. Spark SQL extensions và HadoopCatalog local đặt warehouse `/data/lake/iceberg/warehouse` trên cùng filesystem có rename nguyên tử. Chọn HadoopCatalog để tránh thêm catalog server/JDBC. Nếu cần SQLite ledger cục bộ cho metadata replay thì đặt dưới `data/lake/iceberg/`; SQLite ledger không phải nguồn sự thật của table snapshot. |
| FR-8.2 | Giữ Bronze JSONL bất biến. Silver Iceberg `MERGE INTO` theo `event_id`, dùng một writer và source dedup trước merge. Giữ tie-break v1 `ingested_at` mới nhất; thêm tie-break deterministic từ vị trí Bronze/hash, đưa xung đột cùng version vào quarantine. Không bỏ late events chỉ vì nằm ngoài partition hôm nay. Checkpoint theo batch đã archive COMMITTED và SHA-256, chỉ tiến sau khi ghi thành công toàn bộ các bảng cần publish. Khi event chuyển ngày hoặc thay đổi attribution, tính lại từ Silver cho cả ngày/cycle cũ và mới cùng vùng ảnh hưởng 24h. |
| FR-8.3 | Gold merge theo `(session_id, cart_cycle)`, `(user_id, as_of_date)`, `(product_id, as_of_date)`. Recompute giá trị xác định từ Silver thay vì cộng delta doanh thu. Xóa bằng merge các khóa Gold lỗi thời chỉ trong vùng chịu tác động. Commit Iceberg là theo bảng; publish một manifest generation ghi snapshot ID mỗi bảng bằng atomic rename sau khi tất cả commit và đối soát. Consumer chỉ đọc generation đã publish. Nếu job chết giữa các commit, giữ manifest trước, rerun từ checkpoint trước và commit hội tụ trước khi publish. `--storage parquet` giữ rollback/reader v1 và không ghi đè dữ liệu Iceberg; cutover có validation count/funnel/revenue trên cùng điểm cắt. |
| FR-8.4 | Chạy compaction bằng `CALL lake.system.rewrite_data_files(...)` với slot writer độc quyền, target 64 MiB, chỉ trên partition có ≥ 4 file dưới 16 MiB. Giữ ít nhất hai snapshots và mốc rollback đã ghim; không tự hết hạn snapshot trên host vận hành. Ưu tiên copy-on-write cho merge/update/delete. Xác minh time travel bằng Spark `VERSION AS OF <snapshot_id>` và DuckDB `iceberg_scan(<metadata_path>, snapshot_from_id = <id>)` với cùng mount path và snapshot. Hai engine phải khớp tập ID, row count và tổng `DECIMAL(18,2)` ở snapshot trước/sau merge lẫn compaction. DuckDB v1 đang ghim 1.1.3, Phase 8 phải ghim và kiểm thử cặp binary/extension hỗ trợ snapshot scan và schema thực tế trước cutover. [Iceberg Spark queries](https://iceberg.apache.org/docs/1.10.0/spark-queries/) · [Iceberg procedures](https://iceberg.apache.org/docs/1.10.0/spark-procedures/) · [DuckDB Iceberg time travel](https://duckdb.org/docs/stable/core_extensions/iceberg/overview#time-travel) |
| FR-8.5 | Contract versioned cho Bronze → Silver với kiểu, required, range và chính sách null ở §9. Lỗi từng record vào quarantine có `quarantine_id`, `event_id` nullable, `source_uri`, `source_offset`, `reason_code`, `contract_version`, `raw_sha256`, UTC. Thiếu schema, watermark/sha sai hoặc quá ngưỡng null cấp run thì fail closed: giữ artifact lỗi nhưng không publish snapshot/checkpoint mới. |
| FR-8.6 | CLI lake `dlq-replay --contract-version V --limit N [--execute]` mặc định preview, phân biệt `cdc.dlq_replay` v1 vốn phát lại `dead_letter_events`. Chỉ sửa deterministic các format trong allowlist: timestamp có timezone rõ, tiền có định dạng phân cách được contract nhận diện không mơ hồ. Không đoán currency, timezone, ID hoặc số tiền. Chạy lại cùng contract validation, giữ raw immutable và provenance, tái dùng pipeline Silver/Gold. Định danh lần sửa theo `(quarantine_id, contract_version)`, chỉ đánh dấu hoàn tất sau publish; report per-item `RECOVERED`, `ALREADY_REPLAYED`, `UNRECOVERABLE` hoặc `RETRYABLE_ERROR`. Exit 0 nếu xử lý xong mọi mục eligible, 1 nếu lỗi có thể retry, 2 nếu contract/input sai. Rerun và crash giữa Silver/Gold phải bảo toàn số order, doanh thu và cycle. |

| ID | Tiêu chí phi chức năng và đo |
|---|---|
| NFR-8.1 | Incremental ETL runtime giảm ≥ 20%, số small active files giảm ≥ 30%, active data bytes giảm ≥ 5% trên fixture incremental có đủ small files, so matched v1. Tổng disk gồm snapshot cũ phải nằm trong §9. Nếu tổng bytes tăng thì báo mức tăng riêng, không suy rằng toàn lake tiết kiệm từ số active. |
| NFR-8.2 | Tỷ lệ recovery ≥ 90% trong tập quarantine đủ điều kiện đã gắn nhãn từ fixture, 0 row không hợp lệ vào Silver, 0 duplicate `event_id`, 0 double count revenue/cycle. Khi v1 là 0 recovery, báo phần trăm recovery tuyệt đối và điểm phần trăm, không báo mức tăng tương đối. |

## 6. Phase 9 — Point-in-time Feature Store và ML consumer thời gian thực

| ID | Yêu cầu chức năng |
|---|---|
| FR-9.1 | Thêm `duckdb-analytics --mode pit-dataset --snapshot-id ID --anchors FILE --output FILE`. Anchor gồm `anchor_event_id,user_id,product_id,as_of,label_available_at,label`. Mỗi dòng giữ một anchor. Dùng `ASOF LEFT JOIN` riêng theo user và product, với điều kiện `feature_effective_at <= as_of`. Tạo lịch sử vector theo ngưỡng add/expire của các rolling windows v1. Mỗi đóng góp phải có `event_timestamp <= as_of` và `ingested_at <= as_of`; bound dưới inclusive, loại chính `anchor_event_id` và dùng tie-break thứ tự xác định cho timestamp bằng nhau. Với dữ liệu thiếu feature, trả zero vector mặc định tương ứng API và cờ thiếu. Không dùng Gold snapshot cuối ngày để điền ngược feature. Pinned snapshot và hash anchors phải có trong output manifest. |
| FR-9.2 | Chứng minh PIT bằng fixture có event đúng biên 1h/24h, event sau anchor, event time cũ nhưng ingest sau anchor, trùng timestamp và event của user/product khác. Oracle SQL độc lập cho kỳ vọng và kiểm tra rằng chèn dữ liệu tương lai không làm thay đổi row đã có. Contrast với Redis bằng probe cùng cutoff trong test fixture đã bảo đảm CDC xử lý, không dùng Redis đang chạy làm kho lịch sử PIT. |
| FR-9.3 | `services/ml-inference` dùng FastAPI + ONNX Runtime CPU, một worker cho local. Offline script train LightGBM từ bộ PIT theo time split, export ONNX và manifest thứ tự feature, model version, hash và ngưỡng; image inference không cần LightGBM. Anchor là `add_to_cart` hoặc `checkout_started`, label dựa trên kết cục cùng cycle: abandon 1, hoàn tất 0, không đủ thời gian quan sát loại khỏi train. Không dùng cột label hay dữ liệu sau cutoff trong predictor. |
| FR-9.4 | `POST /api/v2/ml/cart-abandonment/score` nhận `{user_id,product_id}`, trả `{risk,model_version,as_of}`, risk hữu hạn trong [0,1]. Chụp chung `as_of`, gọi song song hai route feature v1 chuẩn với cùng mốc, connection pooling và `X-API-Key` theo cấu hình. Timeout/failure từ dependencies trả 503 có trace ID, không biến giá trị lỗi thành rủi ro 0. Service nội bộ, không cần host port mặc định. Validate model hash/schema lúc startup. |
| FR-9.5 | Search recovery lấy ứng viên từ `top_zero_result_keywords` của DuckDB, phê duyệt ánh xạ một chiều offline rồi publish map versioned vào namespace Redis riêng bằng atomic pointer swap. Normalize Unicode NFKC, lowercase trung lập locale, trim/gộp khoảng trắng và áp dụng tối đa một ánh xạ. Có rollback pointer. Expose `GET /api/v2/search/normalize?q=...` cho search adapter, trả `{normalized_query,mapping_version}`. Search adapter dùng cùng backend/catalog cho raw và normalized query, rồi ghi `search_query` với kết quả thực và giữ nguyên event source contract. V1 chỉ nhận `keyword` và `result_count` làm telemetry, do đó không dùng việc sửa log hoặc đổi label làm bằng chứng tăng tỷ lệ tìm thấy. |

| ID | Tiêu chí phi chức năng và đo |
|---|---|
| NFR-9.1 | Score p95 < 20 ms end-to-end (gồm HTTP, hai feature reads, inference và serialization), test tải local trong limits của §9, 0 lỗi trong workload bình thường và 0 future-data leakage. ONNX và LightGBM lệch xác suất tuyệt đối tối đa 0.0001 trên fixture. |
| NFR-9.2 | `no_result_rate` giảm ≥ 20% tương đối trên matched v1/v2, cùng tập query held-out và catalog snapshot; không đổi denominator. Cặp bắt buộc để đối chiếu lịch sử phải cho v1 đúng 3/26, v2 tối đa 2/26 để đạt threshold với mẫu đó. Chạy thêm tập giữ lại khỏi quá trình xây mapping và báo numerator/denominator riêng. Không claim so với 11.54% nếu không tái lập được mốc. |

Để xây vector PIT, quy thời gian về epoch ms. Một event bắt đầu đóng góp tại `max(event_ms, ingested_ms)` và ngừng tại `event_ms + window_ms + 1`. Bỏ interval rỗng, gộp các thay đổi cùng mốc theo entity, rồi tạo cumulative count theo mốc. `ASOF LEFT JOIN` chọn vector gần nhất; nếu anchor có mặt trong vector thì trừ đóng góp của chính nó khỏi các count tương ứng trước khi tính ratio. Cách này giữ đúng hai điều kiện thời gian và biên inclusive của v1. [DuckDB ASOF JOIN](https://duckdb.org/docs/stable/sql/query_syntax/from#as-of-joins)

## 7. Phase 10 — Observability, chaos verification và CI/CD

| ID | Yêu cầu chức năng |
|---|---|
| FR-10.1 | Profile tùy chọn `observability` bổ sung Prometheus và Grafana đã provision datasource/dashboard từ `infra/monitoring/`. Scrape API Actuator và collector/exporter gọn cho CDC, Redis, DQ. Dashboard theo dõi accepted events/s, HTTP p50/p95/p99 theo route template, hot/cold lag, Redis used/maxmemory/noeviction/OOM, quarantine numerator/rate và `up`. Dùng histogram cho percentile trong dashboard, xác minh bằng load fixture. Alert Redis ≥ 80% maxmemory trong 5 phút, OOM tăng, không có scrape và lag vượt SLO; tránh user/session/event ID làm nhãn metric. |
| FR-10.2 | Nhận hoặc sinh `trace_id` (32 hex), đưa vào response header `X-Trace-Id` và log có cấu trúc. Lưu dạng metadata tùy chọn trong Mongo sau khi nâng validator theo hướng compatible. CDC giữ ID qua normalize, Bronze và project sang Redis metadata TTL giới hạn, cạnh marker xử lý; event cũ được gán trace nội bộ, không đổi payload v1. Test một trace đi qua cả Hot/Cold với chung event ID và không chứa secret/raw PII. |
| FR-10.3 | `scripts/chaos_verify.sh --project NAME --fixture DIR --out FILE` mặc định preflight, yêu cầu opt-in thực thi và chỉ dùng project thử nghiệm, Redis instance, Mongo DB, volume và lake root riêng. So project labels, network membership và mount paths với manifest trước khi áp lỗi; từ chối endpoint/shared data ngoài allowlist. Sau khi có baseline parity và active load, mô phỏng flush chỉ trong Redis test; dùng logic `cdc.rebuild_redis` để tái dựng từ Mongo với điểm cắt bền vững, seed giữ nguyên, cổng readiness báo 503 hoặc không sẵn sàng trong thời gian rebuild thay vì trả vector rỗng sai. Catch up các event mới sau điểm cắt trước khi lên ready. |
| FR-10.4 | Bài fault thứ hai dừng rồi chạy lại từng worker CDC test khi load đang chạy. Ghi resume token và cluster position trước fault, xác minh worker dùng checkpoint độc lập, sau đó đối soát tập event đã accepted với Bronze và trạng thái Redis trong horizon. Token opaque chỉ so bằng nhau ở ranh giới restart; dùng cluster/watermark sequence để kiểm tra liên tục. Inject lại delivery để kiểm chứng idempotency; xuất missing, duplicate side effects, parity và thời điểm fault/recovery. |
| FR-10.5 | `.github/workflows/ci.yml` kích hoạt push và PR. Chạy Maven + pytest đầy đủ, schema/contract checks, Compose config và smoke profile. Dùng `maven_repo_cache:/root/.m2` cho container Maven local và cache Maven của runner theo hash `pom.xml`; chỉ định tags/digests image khi triển khai. Chaos test dùng fixture và stack CI riêng. Workflow phát hành có thể tạo artifact provenance cho commit đã qua gate, không cần tag theo phase hay tự deploy lên host. |

| ID | Tiêu chí phi chức năng và đo |
|---|---|
| NFR-10.1 | Hot CDC p95 lag < 1,000 ms ngoài fault, 0 accepted events mất trên đường tới Bronze, DLQ < 0.1% cho workload hợp lệ đủ oplog. Định nghĩa lag: thời điểm sink commit trừ `ingested_at`; rate quarantine dùng accepted Bronze source rows làm denominator. |
| NFR-10.2 | Redis recovery MTTR ≤ 60 s local cho fixture đã đóng băng, từ lúc áp lỗi đến lúc ready và exact parity được xác nhận trên cùng cutoff. 0 parity discrepancy sau phục hồi, 0 lost event, 0 double side effects; báo số đo MTTR và chuỗi trước/sau. Không claim % MTTR nếu v1 chưa có kết quả matched. |

## 8. Phase 11 tùy chọn — Streaming chính xác theo event time

| ID | Yêu cầu chức năng |
|---|---|
| FR-11.1 | `streaming-v2` thêm Redpanda, Schema Registry tích hợp của Redpanda và một worker tổng hợp event-time gọn. Mongo vẫn là system of record. Bridge đọc change stream, publish envelope `1.x` vào topic versioned, key `session_id`, idempotent producer và checkpoint chỉ sau broker ack all. Áp backward-compatible schema evolution và side output cho record không parse được. Tách bridge, streaming consumer và hot CDC cũ, dùng Redis namespace riêng để tránh hai writer cùng cập nhật key v1. Ghi offset sau khi state/dedup bền vững, replay an toàn theo `event_id`, test kill khi publish/commit dang dở. |
| FR-11.2 | Gom theo product, dedup theo `event_id`, giữ weights v1 `view=1, add=3, checkout_started=4, checkout_completed=5` cho mỗi product duy nhất trong event. Tổng đúng `[as_of−3600s, as_of]`, không trộn bucket. Watermark ban đầu `max_seen_event_time−300s` cho mỗi partition, lấy min các partition active, idleness 60s và barrier fixture để xác định tiến độ. “Exact” chỉ công bố tại cutoff đã finalize; timestamp vượt bound và event đến sau watermark được đếm, đưa sang side output, xử lý bù offline. Đối soát riêng tập đã finalize với cùng policy late, và đo drift so với Silver toàn phần để không che event bị loại. |
| FR-11.3 | Khi profile bật, thêm tùy chọn truy vấn `GET /api/v1/trending/products?precision=exact&as_of=...`. Edition mặc định giữ granularity và payload §1. Exact với cutoff đã hoàn tất trả cùng cấu trúc, `granularity=event_time_exact_3600s`; nếu cutoff vượt watermark hoặc profile chưa ready, trả 503 theo error envelope. Nếu bỏ `as_of` ở chế độ exact, dùng watermark gần nhất và trả nó trong response. Tie-break score giảm dần rồi `product_id` tăng dần; kiểm tra ranh giới bằng full product catalog của fixture, sau đó kiểm tra top N deterministic. |

| ID | Tiêu chí phi chức năng và đo |
|---|---|
| NFR-11.1 | Không mặc định chạy local. Preflight kiểm tra filesystem chứa cả Docker storage và lake. Chỉ chạy local khi còn **> 20 GB** thập phân trên mỗi filesystem liên quan và đủ RAM theo §9, hoặc chuyển sang VM riêng đủ tài nguyên. Không giải phóng dung lượng bằng xóa tài nguyên của host. Profile thiếu điều kiện báo gate `DEFERRED`, không ghi PASS. |
| NFR-11.2 | Với exact window đã finalize trên fixture, MAE và max `abs(delta_online_minus_offline)` bằng 0, delta còn lại 0% so với baseline có drift (100% giảm). Throughput accepted kết hợp tăng ≥ 10% ở **cả** 50 và 100 VUs so với matched v1 và giữ p95 < 15 ms cho serving. Cặp độ chính xác phải dùng cùng cutoff, event set đủ điều kiện và đúng weights; công bố thêm số late ngoài watermark và chênh Silver toàn phần. |

## 9. Kiến trúc, data contracts, bố trí thư mục và ngân sách

```mermaid
flowchart LR
  Client --> API[Spring Boot API]
  API --> Mongo[(MongoDB rs0)]
  Mongo --> Hot[Hot CDC]
  Hot --> Redis[(Redis)]
  Redis --> API
  Mongo --> Cold[Cold CDC]
  Cold --> Bronze[Bronze JSONL]
  Bronze --> Spark[Spark ETL / replay]
  Spark --> Iceberg[(Iceberg Silver / Gold)]
  Spark --> Quarantine[Quarantine]
  Quarantine --> Spark
  Iceberg --> DuckDB[DuckDB summary / parity / PIT]
  DuckDB --> Train[LightGBM offline]
  Train --> Inference[ONNX inference]
  Inference --> API
  Mongo -. Phase 11 bridge .-> Redpanda[Redpanda + registry]
  Redpanda -. event-time worker .-> Redis
```

| Module | Sở hữu | Ranh giới |
|---|---|---|
| `ingestion-serving-api` / `clickstream-api` | Ingestion contract, idempotency, API feature, worker abandon, auth/limiter | Mongo write là nguồn sự thật. Online reads vào Redis, không chạy Spark/DuckDB theo request. |
| `mongodb` / `clickstream-mongodb`; `mongo-init` / `clickstream-mongo-init` | `events`, `cdc_checkpoints`, `bronze_archive_watermarks`, `retention_gate_state`, `dead_letter_events` | MongoDB 7, replica set `rs0`, DB mặc định `clickstream_db`. |
| `cdc-hot-consumer` / `clickstream-cdc-hot`; `redis` / `clickstream-redis` | Online projection, exact feature windows và state cart | Lua, Redis 7, AOF, `noeviction`; projection có thể rebuild. |
| `cdc-cold-consumer` / `clickstream-cdc-cold`; `retention-gate` | Bronze durable archive, contiguous watermark, retention | Giữ logic commit/checkpoint và SHA-256 trước khi cho TTL archive gate tiến. |
| `spark-etl` / `clickstream-spark-etl` | Chuẩn hóa, MERGE, quarantine/replay, publish generation | Batch one-shot, Spark là writer Iceberg duy nhất. |
| `duckdb-analytics` / `clickstream-duckdb-analytics` | OLAP, parity, PIT dataset | Đọc snapshot/Parquet qua lake mount read-only, output vào vùng artifact riêng. |
| `simulator` / `clickstream-simulator`; `k6` / `clickstream-k6` | Fixture và evidence đo tải | Benchmark DB, Redis, lake và output tách riêng; không ghi vào production namespace. |
| `ml-inference`, monitoring, streaming (v2) | Score, vận hành và projection exact tùy chọn | Dùng interfaces của từng module; lỗi dịch vụ tùy chọn không làm health v1 bị kéo theo. |

**Data contract v2.** Version contract tách khỏi `schema_version` của event. Bảng rule dưới đây áp dụng cho đường Iceberg. Kiểm tra fixture migration trước khi bật để phân loại legacy records theo cùng version rule và giữ chế độ Parquet v1.

| Thành phần | Kiểu và giới hạn | Xử lý |
|---|---|---|
| Envelope | `event_id` string `^evt_[a-zA-Z0-9_-]{8,64}$`, chỉ một Silver row/ID. `schema_version` string MAJOR.MINOR, major 1. `user_id/session_id` string không rỗng, ≤ 128 ký tự. `payload` object hợp lệ theo `event_type`. | Public types giữ bảy giá trị v1 và ba source `web_client/mobile_client/simulator`. Cold còn nhận `cart_abandon` từ `system_inferrer`. Legacy Bronze thiếu `schema_version` hoặc `source` chỉ dùng fallback hiện có `1.0` hoặc `unknown` khi được allowlist trong contract và có counter riêng; explicit major không hỗ trợ vào quarantine. |
| Thời gian | `event_timestamp`, `ingested_at` UTC, timestamp có zone và độ chính xác feature theo epoch ms. `event_date` là ngày UTC của event, `ingest_date` là partition Bronze. Event tối thiểu Unix epoch và tối đa `ingested_at + 300 s`; `ingested_at` tối đa `run_as_of + 300 s`. `ingestion_lag_ms` BIGINT có dấu, `is_late_event` khi lag > 300000. | Timestamp parse lỗi/out of range vào quarantine. Session/event có lag dương lớn vẫn được merge vào Silver/Gold. Không đặt lower bound theo lookback hot. Đối với `event_timestamp` có fractional precision cao hơn ms, dùng cùng rounding/truncation như API khi tính rolling window. |
| Tiền, số lượng, tìm kiếm | `price,unit_price,cart_value,total_amount` là `DECIMAL(18,2)`, từ 0 đến 9999999999999999.99; tối đa 2 chữ số thập phân có nghĩa, không dùng float để parse. `quantity/item_count/cart_cycle` integer theo giới hạn từng payload v1. `search_query` có `keyword` khác rỗng và `result_count` integer không âm. | Thiếu trường bắt buộc theo event, sai range, precision loss hoặc overflow vào quarantine. Tổng Gold dùng decimal, overflow là lỗi publish. Không cộng qua nhiều currency nếu phạm vi báo cáo chưa quy về chung một currency có kiểm chứng. |
| Null/DQ | Ngưỡng null sau normalize bằng 0% cho mọi trường bắt buộc trên tập publish. Trong Bronze, ngưỡng thiếu `event_id,user_id,session_id,event_timestamp,ingested_at` mặc định ≤ 5% cho từng cột, mẫu số là mọi raw row, JSON hỏng tính là thiếu. Trường tùy chọn v1 không gate bằng null. | Khi ngưỡng Bronze vượt mức, giữ quarantine và DQ report, từ chối publish generation. Contract ghi unit, null-rate và reason code trên mỗi field. Test cả dưới, bằng và trên ngưỡng. |
| Feature / funnel | Redis ZSET dùng member `event_id`, score `event_ts_ms`. Exact rolling windows inclusive tại API v1. Gold giữ grain và rules v1, gồm checkout completed ưu tiên hơn abandon và attribution qua ngày trong 24h. | Với cùng cycle, count revenue một lần cho order hợp lệ theo contract; bảo toàn thứ tự theo event time và quy tắc tie-break. So sánh row/feature, funnel và revenue v1/v2 trước cutover. |

**Đường dẫn.** Các vị trí bên dưới là bố trí dự kiến sau khi triển khai phase tương ứng.

| Đường dẫn | Trách nhiệm |
|---|---|
| `benchmarks/baselines/{v1,v2}.json`, `benchmarks/collect_baseline.sh`, `benchmarks/compare_releases.py` | Hai snapshot benchmark máy đọc, lấy evidence và báo cáo Markdown. |
| `benchmarks/k6/`, `tools/simulator/src/simulator/` | Tái dùng workload k6, thêm fixture plan và deterministic generator. |
| `pipelines/spark-etl/src/etl/`, `pipelines/spark-etl/contracts/`, `pipelines/spark-etl/tests/` | Catalog, contract, validation, MERGE, compaction, replay và integration snapshots. |
| `data/lake/{bronze,silver,gold,quarantine,iceberg}/` | Các thư mục v1 giữ layout cũ. Thêm Iceberg warehouse/manifest trong vùng riêng. |
| `analytics/duckdb/src/analytics/`, `analytics/duckdb/tests/` | Iceberg snapshot read, OLAP, parity, `pit-dataset` và fixture search. |
| `services/ml-inference/` | FastAPI, model manifest, offline train và test. |
| `infra/monitoring/`, `scripts/chaos_verify.sh`, `.github/workflows/ci.yml` | Scrape/dashboard, kiểm thử fault cô lập, CI và evidence. |
| `services/streaming-v2/` | Bridge, schemas, worker event-time và test tùy chọn. |

**Port allocation.** Dùng container DNS giữa các service. Mọi port host được công bố mặc định bind `127.0.0.1`.

| Endpoint | Container | Host mặc định và xử lý xung đột |
|---|---:|---|
| API, health và Prometheus scrape API | 8080 | `${API_HOST_PORT:-8080}`. Khi 8080 bận, đặt `API_HOST_PORT=8081` hoặc port trống, và truyền đúng URL cho host-side probes. |
| API benchmark biệt lập | 8080 | `${BENCH_API_PORT:-8085}`. Nếu 8085 bận chọn port rảnh, không chiếm/cấu hình lại service đang nghe. |
| Mongo / Redis | 27017 / 6379 | `${MONGO_HOST_PORT:-27017}` / `${REDIS_HOST_PORT:-6379}` cho v1 local. Stack test dùng network riêng và tránh publish khi không cần. |
| FastAPI score (v2) | 8000 | Nội bộ mặc định; dùng port loopback tùy chọn khi debug. |
| Prometheus / Grafana (v2) | 9090 / 3000 | Loopback 9090 / 3000 khi profile bật và port rảnh. |
| Redpanda Kafka / Schema Registry (v2) | 9092 / 8081 | Nội bộ mặc định. Registry không chiếm host 8081 dành cho API override. |

**Ngân sách local.** RAM bên dưới là configured max, không phải kết quả đo. Các job một lần chạy tuần tự theo ngân sách tổng, và không chạy k6, ML training, compaction hoặc monitoring đồng thời với Spark trên host hạn chế. Dùng base images hiện có, một lớp JAR/extension được ghim, một volume Maven `maven_repo_cache:/root/.m2` dùng lại, không tạo bản sao image engine cho từng phase.

| Profile | RAM cap MiB / CPU cap v1 hoặc mục tiêu v2 | Disk tăng thêm tối đa khi chạy cục bộ |
|---|---|---:|
| `phase1` | 1,792 / 4.0 steady, thêm init 256 / 0.5 lúc startup | 0.60 GB |
| `phase2` | 2,048 / 5.0 steady, thêm init 256 / 0.5 | 0.80 GB |
| `redis` | 384 / 1.0 nếu chạy riêng | 0.25 GB |
| `always-on` | 2,688 / 7.0 steady, thêm init 256 / 0.5; Redis maxmemory 256 MiB | 1.00 GB |
| `batch` | 2,048 / 4.0; tối đa 4,736 MiB đồng thời với always-on steady | 1.20 GB gồm write/compaction tạm |
| `analytics` | 1,024 / 2.0; giới hạn DuckDB v1 `768MB` | 0.40 GB gồm spill |
| `maintenance` | 256 / 1.0 cho retention gate, ngoài Mongo/init | 0.10 GB |
| `tools`, `benchmark` | 256 / 1.0 cho từng job v1. Đo v2 cô lập giới hạn cả stack thử nghiệm ≤ 2,944 MiB steady gồm k6 | 0.80 GB phần fixture/evidence ngoài stack; tối đa 1.80 GB gồm stack thử nghiệm |
| `ml` (v2) | 256 / 1.0 inference; train one-shot 512 / 2.0 | 0.35 GB gồm image tăng thêm, model và fixture |
| `observability` (v2) | Tổng 384 / 1.0, scrape 15s và retention 24h/160 MB giới hạn dữ liệu logic | 0.40 GB gồm WAL và image tăng thêm |
| `streaming-v2` (v2, optional) | ≤ 3,072 MiB / 3.0 thêm cho broker/worker, tối thiểu 8 GiB RAM khả dụng ở preflight | Thêm tối đa 8 GB, preflight §8 |

Giới hạn tăng thêm của toàn phiên core trên host có ~7.2 GB trống là **2.5 GB** gồm cache/layers, baseline artifact, snapshot Iceberg, output và spill. Giữ sàn **4.5 GiB (4608 MiB)** trống. Preflight đo `df -B1` trên filesystem chứa Docker root, lake và scratch, trừ dự toán peak allocation khỏi free space trước khi tạo job. Đề xuất 1 GiB RAM dự phòng ngoài tổng memory cap của workload đang khởi động, dùng `MemAvailable` cộng phần sử dụng hiện tại của các container được tính trong ngân sách. Kiểm quota tại biên batch/commit hoặc lúc sample để dừng nhận thêm công việc trước khi vượt ngân sách. Nếu dữ liệu/image cache thực tế không vừa, thu nhỏ fixture **cho cả hai release** và ghi manifest mới, hoặc chuyển CI/VM. Bài benchmark dùng fixture đã thu nhỏ cần ghi rõ workload và không so trực tiếp với kết quả của fixture lớn. Kế hoạch không dựa vào prune, gỡ package, xóa volume hoặc thay đổi daemon để đạt ngân sách.

## 10. Traceability, tiêu chí nghiệm thu từng phase và KPI

Mọi phase thừa hưởng §1 và gate đã PASS của phase trước. CI chạy test mới theo ID bên dưới. Mỗi gate bắt buộc có báo cáo test với testcase ID, commit, raw artifacts và cặp JSON hợp lệ nếu claim %. SLO, parity, integrity, disk/RAM và thử nghiệm fault xét trên **từng lượt** có áp dụng. Mục tiêu % dùng median §3. KPI bảo vệ core là single/batch/trending/user/product p95, accepted ingestion throughput (combined và batch) và exact parity. Chỉ xét dung sai khi mọi SLO tuyệt đối áp dụng vẫn đạt. Miễn cờ regression cho latency/throughput được bảo vệ nếu suy giảm tương đối ≤ 5.0%. Riêng p95 hot-path có SLO < 15 ms, tăng tuyệt đối ≤ 1.0 ms cũng đủ để được miễn, theo cách tính §3. Vượt dung sai jitter áp dụng hoặc vi phạm SLO, parity hay integrity đều FAIL với exit `1`. Chi phí lake toàn phần chịu budget §9 và được công bố riêng.

| Phase / ID | Test tự động phải có | SLO và trường KPI của baseline | Gate nhị phân |
|---|---|---|---|
| 7 / FR-7.1 | Golden SHA rerun, kiểm fixed IDs/time, tỷ lệ dirty/late và matched limits; comparator test case dấu %, baseline 0, khác manifest, input thiếu, Markdown và exit codes. | `k6.http_reqs_per_sec`, `k6.combined_events_per_sec`, `k6.batch_events_per_sec`; hướng ↑. | PASS khi collection publish hai baseline hợp lệ, tất cả test phase 7 xanh và KPI bắt buộc bên dưới đạt. |
| 7 / FR-7.2–7.6, NFR-7.1–7.2 | MockMvc route 404/405/400 và simulated 500 có stack log, startup phase1/phase2, worker hoạt động dưới virtual threads, real Mongo bulk partial failure/timeout/dedup, Lua burst + refill + disabled + Redis lỗi, scrape metrics. | `k6.batch_ingest.p95_ms` ↓ ≥15%; `memory.peak_by_role_bytes.ingestion-serving-api` ↓ ≥10%; `memory.peak_always_on_bytes` ↓ báo cáo. `k6.single_ingest.p95_ms` <50, `k6.{trending,user_features,product_features}.p95_ms` <15; `k6_batch_slo.batch_events_per_sec` ≥500. | FAIL nếu vi phạm bất kỳ SLO, contract/error mapping, target %, protected KPI, hoặc thiếu raw evidence. |
| 8 / FR-8.1–8.6, NFR-8.1–8.2 | Hai engine time travel trên hai snapshots và sau compaction; test late across partition, envelope/null biên, crash giữa commits, replay hai lần và recovery migration; đối soát doanh thu/funnel. | `spark.incremental_runtime_ms` ↓ ≥20%; `spark.small_active_data_file_count` ↓ ≥30%; `spark.active_data_bytes` ↓ ≥5%; `spark.lake_file_count/lake_total_bytes` ↓ báo cáo riêng; `spark.recovery_rate` ≥90% và điểm phần trăm. | PASS khi snapshot pair khớp, 0 invalid/duplicate/double count, disk nằm trong budget và targets đạt. |
| 9 / FR-9.1–9.5, NFR-9.1–9.2 | PIT fixture có oracle và future-data injection, ONNX parity, full HTTP score/throttled dependency, search fixture paired có đối soát `result_count` thực và rollback mapping. | `ml.score_latency.p95_ms` <20, `ml.score_error_rate=0`; `duckdb.no_result_rate` ↓ ≥20%; `duckdb.exact_discrepancy_count=0`. | PASS khi leakage 0, cả user/product có probe, inference/accuracy đạt và evidence có search denominator như §6. |
| 10 / FR-10.1–10.5, NFR-10.1–10.2 | CI đủ 41 test v1 + v2, dashboard scrape/status/labels, trace xuyên suốt, Redis fault/rebuild và CDC stop/resume dưới tải riêng. | `chaos.redis_rebuild_mttr_ms` ≤60,000, ↓ % chỉ nếu cặp v1 có số đo. Missing IDs, post-recovery discrepancies và duplicate side effects =0; ngoài fault `cdc.hot_p95_lag_ms` <1,000, `cdc.dlq_rate` <0.001 và `cdc.cold_missing_event_ids=0`. | PASS khi CI exit 0, hai bài fault đạt và evidence xác nhận giới hạn scope và recovery. |
| 11 / FR-11.1–11.3, NFR-11.1–11.2 | Registry backward schema check; event biên 3600s, out-of-order, replay, kill trước/sau broker ack, watermark late lane; tải riêng 50 và 100 VUs. | `duckdb.trending_mae` và `duckdb.trending_max_abs_delta` ↓ đến 0, `k6.combined_events_per_sec` ↑ ≥10% mỗi tier, serving p95 <15. | Khi opt-in, PASS nếu preflight, cả hai tier và parity đều đạt. Nếu không opt-in/thiếu headroom, ghi DEFERRED, không ảnh hưởng kết quả core. |

Gate script/CI trả exit 0 chỉ khi tất cả điều kiện bắt buộc của phase đã chọn PASS. Metric tuyệt đối không có đối chứng v1, ví dụ inference p95, ghi `N/A` ở cột phần trăm và vẫn bắt buộc đạt SLO. Khi comparator được gọi cho Phase 11 mà thiếu dữ liệu do defer, exit 2 và không phát hành claim. Phase 10 log/trace và CI report kiểm các điều kiện định tính cùng báo cáo benchmark. Core release hoàn tất khi 7–10 đều PASS, 41 test v1 còn nguyên và có artifact kiểm lại được.
