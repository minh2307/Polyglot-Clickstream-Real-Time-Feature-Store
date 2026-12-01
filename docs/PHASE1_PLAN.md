# Kế hoạch Triển khai Phase 1: Event Collection & MongoDB Foundation

- **Tài liệu tham chiếu:** [SRS.md](./SRS.md) (Phiên bản 1.2)
- **Mục tiêu Phase 1:** Xây dựng tầng tiếp nhận sự kiện (`Spring Boot 3 + Java 21`), cấu hình **MongoDB 7 Replica Set (`rs0`)** với JSON Schema Validation (`Decimal128`), Retention-Safe TTL Index (`bronze_archive_watermarks` + `retention_gate_state`), `docker-compose.yml` chuẩn profiles tiết kiệm RAM (`phase1` vs `always-on`), và kiểm thử Replica Set thực tế bằng Testcontainers.
- **Ranh giới phạm vi (Out-of-Scope):** Tuyệt đối không triển khai code cho Python CDC Consumers (Phase 2), Redis Feature Lua/Serving APIs & Cart Abandon Worker (Phase 3), PySpark ETL (Phase 4), DuckDB (Phase 5) hay k6 Benchmark (Phase 6) trong phase này. Chỉ tạo phần nền tảng (collection `cdc_checkpoints`, `bronze_archive_watermarks`, `retention_gate_state`, `dead_letter_events` và profile `redis` khai báo sẵn nhưng không bật mặc định ở `phase1`) theo đúng phân công SRS 1.2.

---

## 1. Cấu trúc thư mục mục tiêu sau Phase 1

```text
.
├── docs/
│   ├── SRS.md
│   └── PHASE1_PLAN.md
├── infra/
│   └── mongo/
│       ├── init-rs.sh            # Wait MongoDB ping -> rs.initiate() -> wait PRIMARY (60s) -> run init-rs.js
│       └── init-rs.js            # Idempotent $jsonSchema, 6 indexes, foundation collections
├── docker-compose.yml            # Profiles: phase1 (Mongo + mongo-init + API), redis, always-on
├── services/
│   └── ingestion-serving-api/    # Spring Boot 3 + Java 21 (Maven)
│       ├── Dockerfile
│       ├── pom.xml
│       └── src/
│           ├── main/java/com/clickstream/api/
│           │   ├── config/       # MongoDB (Decimal128 + timeouts), OpenAPI, Jackson, Security/API-Key
│           │   ├── controller/   # EventIngestionController
│           │   ├── dto/          # Envelope, EventType, Payloads (BigDecimal), BatchResultStatus (ACCEPTED|DUPLICATE_IGNORED|REJECTED|RETRYABLE_ERROR)
│           │   ├── exception/    # GlobalExceptionHandler, ApiErrorResponse, StorageUnavailableException
│           │   ├── filter/       # RequestBodySizeLimitFilter (2 MiB -> HTTP 413 for Content-Length & chunked)
│           │   ├── model/        # Mongo Document entities (Decimal128, no expires_at on insert)
│           │   ├── repository/   # EventRepository
│           │   ├── service/      # EventIngestionService, PayloadValidationService
│           │   └── validation/   # Custom validators (event_id regex, future ts, client source, page_path)
│           ├── main/resources/
│           │   └── application.yml
│           └── test/java/com/clickstream/api/
│               ├── unit/         # Validation, precision, size-limit filter & service unit tests
│               └── integration/  # Testcontainers real Replica Set (watch probe), concurrency, 413 & storage error tests
├── scripts/
│   └── smoke_phase1.sh
├── .env.example
├── .gitignore
└── README.md
```

---

## 2. Thứ tự triển khai theo 6 Checkpoints (Nghiệm thu từng chặng)

### Checkpoint 1 – Infrastructure (`P1-T1`, `P1-T2`)
1. Tạo `.gitignore`, `.env.example`, và khung `README.md` (không chứa secret hardcode).
2. Cấu hình `docker-compose.yml` ở thư mục gốc với chuỗi khởi động bắt buộc:
   - **`mongodb`** (`profiles: ["phase1", "always-on"]`): `mongo:7`, `--replSet rs0 --bind_ip_all --wiredTigerCacheSizeGB 0.5 --oplogSize ${MONGO_OPLOG_SIZE_MB:-256}`, `ports: ["127.0.0.1:27017:27017"]` *(không expose ra `0.0.0.0`)*, `mem_limit: 1024m`, `cpus: "2.0"`, `restart: unless-stopped`, volume `mongo_data:/data/db`, healthcheck `mongosh --quiet --eval "db.adminCommand('ping').ok"`.
   - **`mongo-init`** (`profiles: ["phase1", "always-on"]`, `restart: "no"`): `depends_on: mongodb: condition: service_healthy`; chạy `infra/mongo/init-rs.sh` chờ TCP + `rs.initiate()` + poll `db.hello().isWritablePrimary` tối đa 60s rồi mới chạy `init-rs.js`. Phải chạy lại nhiều lần không lỗi (idempotent).
   - **`ingestion-serving-api`** (`profiles: ["phase1", "always-on"]`): `depends_on: mongo-init: condition: service_completed_successfully` và `mongodb: condition: service_healthy`; `ports: ["127.0.0.1:8080:8080"]`, `mem_limit: 768m`, `cpus: "2.0"`, `restart: unless-stopped`, `JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC"`, healthcheck gọi `/actuator/health` (kiểm tra kết nối MongoDB thực tế).
   - **`redis`** (`profiles: ["redis", "always-on"]`): `redis:7-alpine`, `--maxmemory 256mb --maxmemory-policy noeviction --appendonly yes --appendfsync everysec`, `ports: ["127.0.0.1:6379:6379"]`, `mem_limit: 384m`, `cpus: "1.0"`, `restart: unless-stopped`, volume `redis_data:/data`, healthcheck `redis-cli ping` *(không bật ở profile `phase1`)*.
- **Cổng nghiệm thu Checkpoint 1:** `docker compose --profile phase1 up -d` khởi động đúng thứ tự (`mongodb healthy -> mongo-init exit 0 -> api healthy`), `rs.status()` báo `PRIMARY`, tổng hard limit `<= 1,792 MB`, port chỉ bind `127.0.0.1`.

### Checkpoint 2 – MongoDB Foundation (`P1-T5`)
1. Viết `infra/mongo/init-rs.js` (idempotent bằng kiểm tra `listCollections` + `collMod` / `createCollection`):
   - Collection `events` với `$jsonSchema` (`validationLevel: "strict"`, `validationAction: "error"`): kiểm tra Envelope fields, regex `event_id`, enum `event_type`/`source`, BSON `date` cho `event_timestamp`/`ingested_at`, kiểu `decimal` cho trường tiền tệ.
   - Đủ 6 indexes cho `events`:
     - `{ event_id: 1 }` (`unique: true`)
     - `{ user_id: 1, event_timestamp: -1 }`
     - `{ event_type: 1, event_timestamp: -1 }`
     - `{ session_id: 1, event_timestamp: 1 }`
     - `{ ingested_at: -1 }`
     - `{ expires_at: 1 }` (`expireAfterSeconds: 0`, `partialFilterExpression: { expires_at: { $type: "date" } }`).
   - Collections nền cho Phase 2 (theo SRS 1.2 `[P0-01]`):
     - `cdc_checkpoints`
     - `bronze_archive_watermarks` kèm unique index `{ batch_seq: 1 }` (hỗ trợ kiểm tra contiguous sequence + `prev_end_cluster_time` phát hiện gap)
     - `retention_gate_state`
     - `dead_letter_events` kèm index `{ status: 1, consumer_name: 1, failed_at: -1 }`.
- **Cổng nghiệm thu Checkpoint 2:** Chạy lại `mongo-init` lần 2 không lỗi; `db.events.getIndexes()` đủ 6 indexes; insert document sai `$jsonSchema` hoặc sai kiểu `Decimal128` trực tiếp từ `mongosh` bị MongoDB từ chối.

### Checkpoint 3 – Backend Foundation (`P1-T3`, `P1-T4`)
1. Khởi tạo Maven project (`Spring Boot 3.4.x` / `3.3.x LTS`, `Java 21`):
   - Bật `spring.threads.virtual.enabled=true` và `server.shutdown=graceful` (`timeout-per-shutdown-phase: 20s`).
   - Cấu hình `management.health.mongo.enabled=true` trong Actuator (`/actuator/health`).
   - Cấu hình MongoDB URI `replicaSet=rs0` với bounded timeouts (`connectTimeoutMS=2000`, `serverSelectionTimeoutMS=2000`, `socketTimeoutMS=3000`).
2. Cấu hình MongoDB mapping `BigDecimal` <-> `Decimal128` (không dùng `Double`).
3. Xây dựng Domain Model & Validation:
   - `EventEnvelopeRequest`: `event_id` (`^evt_[a-zA-Z0-9_-]{8,64}$`), `schema_version` (`1.0`), `event_type`, `source`, `user_id`, `session_id`, `event_timestamp`, `payload`, `context` (`page_path` làm sạch query string nhạy cảm).
   - Registry validator cho 7 client event types; từ chối `CART_ABANDON` từ client (`400 INVALID_EVENT_SOURCE`); chặn `event_timestamp > now + 5 minutes` (`400 INVALID_TIMESTAMP_FUTURE`).
   - **Tuyệt đối không gán `expires_at` lúc ingestion.**
- **Cổng nghiệm thu Checkpoint 3:** `./mvnw test-compile` sạch lỗi, các Unit Tests cho 7 payloads + precision + validators pass.

### Checkpoint 4 – Ingestion API (`P1-T6`)
1. Viết `RequestBodySizeLimitFilter` (`OncePerRequestFilter`, `@Order(Ordered.HIGHEST_PRECEDENCE)`):
   - Kiểm tra `Content-Length > 2,097,152` -> trả ngay `413 Payload Too Large` (`ApiErrorResponse`, `PAYLOAD_TOO_LARGE`).
   - Với request chunked / không có `Content-Length`: bọc `ServletInputStream` đếm byte theo luồng đọc; ngay khi vượt `2,097,152` bytes, ngắt đọc và trả **`413 Payload Too Large`** trước khi nạp toàn bộ JSON vào memory.
2. Triển khai `EventIngestionService` & `EventIngestionController`:
   - Optional `X-API-Key` filter (`app.security.api-key.enabled=false` mặc định cho local dev).
   - `POST /api/v1/events`: `202 Accepted` (`ACCEPTED`), `200 OK` (`DUPLICATE_IGNORED`), `503 Service Unavailable` (`STORAGE_UNAVAILABLE` khi MongoDB timeout/mất kết nối — giữ nguyên `event_id` để retry).
   - `POST /api/v1/events/batch`: Giới hạn `1..500` items; xử lý độc lập từng item với phân loại `ACCEPTED | DUPLICATE_IGNORED | REJECTED | RETRYABLE_ERROR`.
     - Khi gặp lỗi storage (`MongoTimeoutException` / `MongoSocketException` / `DataAccessResourceFailureException`), item đó và các item valid chưa ghi còn lại được fail-fast đánh dấu **`RETRYABLE_ERROR`** (không bao giờ báo `ACCEPTED` giả hoặc `REJECTED` sai, không retry vô hạn trong HTTP thread).
     - Nếu `accepted_count == 0 && duplicate_count == 0 && retryable_error_count > 0` -> trả **`503 Service Unavailable`**; ngược lại trả **`202 Accepted`** kèm đầy đủ `accepted_count`, `duplicate_count`, `rejected_count`, `retryable_error_count`, `results[]`.
3. `GlobalExceptionHandler` (`ApiErrorResponse`) + OpenAPI Swagger UI (`/swagger-ui.html`).
- **Cổng nghiệm thu Checkpoint 4:** Kiểm thử thủ công/Swagger/curl đạt đúng các HTTP codes `202`, `200`, `400`, `413`, `503`.

### Checkpoint 5 – Testing (`P1-T7`)
1. **Unit Tests (JUnit 5):** 7 payloads, `Decimal128`, edge cases, `RequestBodySizeLimitFilter` (header & chunked), batch fail-fast `RETRYABLE_ERROR` khi mock `MongoTimeoutException`.
2. **Integration Tests (`Testcontainers` Replica Set thực tế):**
   - Khởi tạo `MongoDBContainer("mongo:7")` với Replica Set; trong `@BeforeAll` **bắt buộc assert**:
     - `replSetGetStatus` trả `ok == 1` và `members[0].stateStr == "PRIMARY"`.
     - Mở thử `collection.watch()` (Change Stream cursor) thành công để chứng minh Replica Set hoạt động thực sự.
   - Verify insert 7 client events lưu đúng `Decimal128` và `expires_at` không tồn tại.
   - Verify `$jsonSchema` DB-level reject bản ghi sai trực tiếp từ `MongoTemplate`.
   - **Concurrency Duplicate Test:** 10 threads bắn đồng thời cùng `event_id` -> đúng `1` document trong MongoDB, `1 ACCEPTED`, `9 DUPLICATE_IGNORED`.
   - **Oversized Payload 413 Integration Test:** Test bằng client HTTP thực tế gửi JSON `> 2 MiB` với cả `Content-Length` và `Transfer-Encoding: chunked` -> đều nhận HTTP `413`.
   - **Batch Mixed & Storage Failure Test:** Test batch hỗn hợp (`ACCEPTED`, `DUPLICATE_IGNORED`, `REJECTED`) và test mô phỏng mất kết nối/timeout MongoDB -> verify item chưa lưu trả `RETRYABLE_ERROR` hoặc `503`, tuyệt đối không trả `ACCEPTED`.
- **Cổng nghiệm thu Checkpoint 5:** `./mvnw test` pass 100% không bỏ qua assertion nào.

### Checkpoint 6 – Final Acceptance (`P1-T8`)
1. Viết `scripts/smoke_phase1.sh`:
   - Bật `docker compose --profile phase1 up -d --build`.
   - Kiểm tra `rs.status()` là `PRIMARY`, `/actuator/health` là `UP`, port `27017` chỉ bind `127.0.0.1`.
   - Gửi single, duplicate, batch, invalid, oversized (`> 2 MiB` -> `413`) events và ghi nhận số lượng document trong `events`.
   - Chạy `docker compose --profile phase1 restart mongodb`, chờ healthy, kiểm tra dữ liệu + API.
   - Chạy `docker compose --profile phase1 up -d --force-recreate mongodb` *(tuyệt đối không dùng `down -v`)*, chờ `PRIMARY`, xác minh:
     - Dữ liệu event đã ghi vẫn còn nguyên vẹn.
     - Toàn bộ 6 indexes và `$jsonSchema` validator vẫn nguyên vẹn.
     - `ingestion-serving-api` tự kết nối lại và ghi tiếp event mới thành công.
- **Cổng nghiệm thu Checkpoint 6:** Smoke test pass 100%, tổng hợp báo cáo nghiệm thu Phase 1.

---

## 3. Definition of Done (Checklist nghiệm thu Phase 1)

### Tiêu chí nền tảng
- [ ] `docs/SRS.md` v1.2 và `docs/PHASE1_PLAN.md` đồng bộ 100%.
- [ ] `docker compose --profile phase1 up -d` khởi động thành công với hard limit `<= 1,792 MB` (không bật Redis trong `phase1`).
- [ ] Lưu giữ chính xác `Decimal128` cho tiền tệ và **không** set `expires_at` lúc ingestion.
- [ ] Toàn bộ JUnit 5 Unit Tests & Testcontainers Integration Tests pass 100%.
- [ ] Không có code thuộc Phase 2–6 bị triển khai vượt phạm vi.

### Checklist bổ sung từ Audit (`8/8`)
- [ ] Batch API phân biệt rõ `REJECTED` (validation) và `RETRYABLE_ERROR` (lỗi MongoDB có thể retry với cùng `event_id`).
- [ ] MongoDB timeout/disconnect không bao giờ làm event chưa ghi thành công bị báo `ACCEPTED`.
- [ ] Retention Gate đặc tả đầy đủ watermark liên tục (`batch_seq`, `prev_end_cluster_time`), phát hiện batch gap và chạy lại an toàn sau crash (`expires_at` chỉ set sau watermark xác nhận).
- [ ] `mongo-init` idempotent; API chỉ khởi động sau khi MongoDB đạt `PRIMARY`, indexes và validators sẵn sàng; `/actuator/health` kiểm tra kết nối MongoDB thực tế.
- [ ] Request JSON vượt `2 MiB` bị từ chối bằng HTTP `413 Payload Too Large`, kể cả request chunked không khai báo `Content-Length`.
- [ ] Testcontainers xác nhận MongoDB thực sự chạy Replica Set ở trạng thái `PRIMARY` và mở được Change Stream (`watch()`).
- [ ] Persistence test bao gồm cả `restart` và `up -d --force-recreate mongodb` với named volume `mongo_data` được giữ nguyên.
- [ ] Không expose MongoDB trực tiếp ra mạng công cộng (bind `127.0.0.1:27017:27017`).
