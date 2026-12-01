# Software Requirements Specification (SRS)
## Polyglot Clickstream & Real-Time Feature Store

- **Phiên bản:** 1.2 (Phase 1 Hardening & Audit Revisions Applied)
- **Ngày cập nhật:** 2026-12-01
- **Trạng thái:** Ready for Baseline Lock & Phase 1 Checkpoint Execution
- **Ngôn ngữ tài liệu:** Tiếng Việt cho nghiệp vụ & kiến trúc; Tiếng Anh cho entity, schema, Redis keys và API contracts.

### Tóm tắt thay đổi từ 1.1 → 1.2
- **Batch API Storage Failure Semantics:** Bổ sung item status `RETRYABLE_ERROR` (phân biệt hoàn toàn với `REJECTED` và không bao giờ báo `ACCEPTED` khi MongoDB lỗi/timeout), giữ nguyên `event_id` để client retry an toàn, áp dụng bounded MongoDB timeout + fail-fast khi mất kết nối DB, trả `503 Service Unavailable` nếu toàn bộ valid items gặp lỗi storage.
- **Contiguous Watermark & Gap Detection (Retention Gate):** Bổ sung `batch_seq`, `prev_batch_seq`, `start_cluster_time`, `end_cluster_time`, `prev_end_cluster_time` vào `bronze_archive_watermarks` và collection `retention_gate_state` để kiểm chứng tính liên tục, chặn gap, dùng cutoff nghiêm ngặt `< safe_exclusive_cutoff` và đảm bảo crash-safe idempotency.
- **Docker Startup Chain & Network Hardening:** Chốt thứ tự `mongodb healthy -> mongo-init completed (rs0 PRIMARY + schema + indexes) -> ingestion-serving-api`; bind port `127.0.0.1` only (không expose công cộng).
- **2 MB JSON Request Limit:** Bắt buộc dùng custom servlet filter (`RequestBodySizeLimitFilter`) kiểm tra cả `Content-Length` và streaming chunked bytes, trả `413 Payload Too Large` trước khi parse JSON vào RAM.
- **Replica Set Verification & Recreate Persistence:** Testcontainers bắt buộc verify `replSetGetStatus` (`PRIMARY`) và khả năng mở Change Stream (`events.watch()`); Persistence test bao gồm cả `docker compose up -d --force-recreate mongodb`.

### Tóm tắt thay đổi từ 1.0 → 1.1
- **[P0-01] Retention Gate cho Bronze-First:** Bỏ gán `expires_at` lúc ingestion; TTL index chỉ kích hoạt trên các document đã có xác nhận archive trong `bronze_archive_watermarks`.
- **[P0-02] Durable Emission cho `cart_abandon`:** Bổ sung trạng thái `ABANDON_EMIT_PENDING` kèm lease timeout trên Redis; chỉ chuyển `ABANDONED` và xóa pending sau khi MongoDB xác nhận ghi.
- **[P0-03] Redis Lua Semantics:** Làm rõ Lua đảm bảo isolation (single-threaded atomicity) chứ **không tự rollback** nếu lỗi giữa chừng; áp dụng Validate-Before-Mutate, ghi `processed:hot:*` ở bước cuối cùng và chuẩn hóa cơ chế Rebuild.
- **[P0-04] Replay Horizon:** Nâng TTL của `processed:hot:{event_id}` lên `72h` khớp `ONLINE_HOT_REPLAY_HORIZON`; replay quá `72h` bắt buộc dùng full rebuild.
- **[P1-01..06] Chuẩn hóa tính toán & contract:** Dùng 13 buckets (5 phút/bucket) và định danh rõ *Approximate Rolling 1h Trending*; phân loại Redis là *Rebuildable Serving Layer*; tính toán sizing `oplogSize`; chuẩn hóa Funnel theo `(session_id, cart_cycle)`; bổ sung bảng transition đầy đủ cho Cart State Machine; khóa Batch API contract `202 Accepted` (per-item independent).
- **[Bổ sung NFR & Precision]:** Chuyển tiền tệ sang `BigDecimal` / MongoDB `Decimal128` / Parquet `DECIMAL(18,2)`; bổ sung Schema Evolution, Privacy, Security/Rate-limit, Observability metrics, Replay Runbook và Acceptance Criteria cho cả 6 Phase.

---

## 1. Giới thiệu & Mục tiêu hệ thống

### 1.1. Bối cảnh bài toán
Hệ thống thu thập, xử lý, lưu trữ và khai thác chuỗi sự kiện hành vi người dùng (clickstream) trên nền tảng thương mại điện tử theo hai luồng chuyên biệt:

1. **Hot Path (Low-latency Online Serving):** Cập nhật thời gian thực sản phẩm đang thịnh hành, lịch sử xem gần đây, trạng thái giỏ hàng/phiên và các Online Features phục vụ truy vấn độ trễ thấp.
2. **Cold / Warm Path (Historical Lakehouse & Offline Features):** Lưu trữ bền vững toàn bộ sự kiện thô (Bronze JSONL), làm phẳng và chuẩn hóa dạng cột (Silver/Gold Parquet), phân tích phễu chuyển đổi bằng DuckDB và tạo Offline Features đồng nhất logic với Online Features.

### 1.2. Triết lý kiến trúc (Polyglot by Design)
- **Spring Boot 3 + Java 21:** Đảm nhận toàn bộ REST API (`ingestion-serving-api`) — tiếp nhận/xác thực sự kiện vào MongoDB, vận hành worker phát hiện `cart_abandon`, và phục vụ truy vấn Online Features từ Redis.
- **MongoDB 7 (Replica Set `rs0`):** Primary Event Store và nguồn phát Change Streams (CDC).
- **Python 3.11+ (trong Docker):** Đảm nhận `cdc-hot-consumer`, `cdc-cold-consumer`, PySpark ETL, DuckDB OLAP và Traffic Simulator.
- **Redis 7:** Rebuildable Online Feature Store, Cart/Session State và Idempotency Layer (`noeviction`).
- **Bronze JSONL + Silver/Gold Parquet + DuckDB:** Data Lake nhiều tầng phục vụ phân tích OLAP và đối chiếu Online/Offline Feature Parity.

### 1.3. Phạm vi 6 Phases
- **Phase 1:** Event Collection API, MongoDB 7 Replica Set (`rs0`), Schema Validation, Retention-Safe TTL Index & Compose `phase1` profile.
- **Phase 2:** Python CDC Consumers (Hot & Cold độc lập), Checkpoint (`resume_token`), Archive Watermark, Retry & DLQ.
- **Phase 3:** Redis Online Feature Store, Cart Abandonment Worker (`ABANDON_EMIT_PENDING` + lease) & Feature Serving APIs.
- **Phase 4:** PySpark Bronze -> Silver/Gold Parquet ETL (flatten, deduplicate, `DECIMAL(18,2)`, dynamic partition overwrite cho late events).
- **Phase 5:** DuckDB OLAP Analytics, Conversion Funnel & Online/Offline Feature Parity Verification.
- **Phase 6:** k6 Load Benchmark, Crash/Redis Rebuild Drills, Minimal Demo Dashboard & Portfolio Documentation.

---

## 2. System Architecture

### 2.1. Sơ đồ kiến trúc tổng quan

```mermaid
flowchart LR
    Client["Client / Clickstream Simulator"] -->|"POST /api/v1/events"| API["Spring Boot 3 API (Java 21)"]
    API -->|"Insert Validated Event"| Mongo["MongoDB 7 Replica Set (rs0)"]
    API <-->|"Read Online Features / Claim Pending Carts"| Redis["Redis 7 (Rebuildable Serving Layer)"]

    Mongo -->|"Change Streams (Insert)"| HotCDC["CDC Hot Consumer (Python)"]
    Mongo -->|"Change Streams (Insert)"| ColdCDC["CDC Cold Consumer (Python)"]

    HotCDC -->|"Lua Validate-Then-Mutate"| Redis
    HotCDC -.->|"Checkpoint"| MongoCP["MongoDB: cdc_checkpoints"]
    HotCDC -.->|"Poison Event"| MongoDLQ["MongoDB: dead_letter_events"]

    ColdCDC -->|"Write tmp -> fsync -> rename"| Bronze["Bronze Layer (Raw JSONL)"]
    ColdCDC -.->|"Archive Watermark"| MongoWM["MongoDB: bronze_archive_watermarks"]
    ColdCDC -.->|"Checkpoint"| MongoCP
    ColdCDC -.->|"Poison Event"| MongoDLQ

    Retention["Retention Gate Job"] -.->|"Set expires_at if Archived"| Mongo
    Bronze -->|"Batch ETL (PySpark)"| Silver["Silver / Gold Layer (Parquet)"]
    Silver -->|"OLAP SQL"| DuckDB["DuckDB Analytics & Parity Check"]
```

### 2.2. Nguyên tắc kiến trúc cốt lõi
1. **Unidirectional CDC Flow:** Client chỉ ghi qua Spring Boot API vào MongoDB (`events`). Hai Python CDC Consumers đọc luồng thay đổi một chiều từ MongoDB Oplog.
2. **Independent Checkpoints:** `cdc-hot-consumer` và `cdc-cold-consumer` lưu `resume_token` độc lập trong `cdc_checkpoints`.
3. **System of Record vs Rebuildable Serving Layer:**
   - **MongoDB + Bronze Layer** là nguồn dữ liệu bền vững (*System of Record*).
   - **Redis 7** được định nghĩa là **Rebuildable Online Serving Layer** (dùng `AOF everysec` để khởi động lại nhanh, đồng thời luôn có thể tái tạo toàn bộ từ MongoDB/Bronze nếu mất dữ liệu bộ nhớ gần nhất).
4. **Bronze-First Retention Gate:** Không gán `expires_at` lúc ingestion. Chỉ những sự kiện đã được `bronze_archive_watermarks` xác nhận ghi bền vững xuống Bronze Layer mới đủ điều kiện được gắn `expires_at` để MongoDB TTL Index dọn dẹp theo chính sách retention.

---

## 3. Event Lifecycle, Precision, Schema Evolution & Privacy

### 3.1. Danh sách 8 sự kiện chuẩn

| `event_type` | Nguồn phát sinh | Ý nghĩa nghiệp vụ | Trending Weight |
| :--- | :--- | :--- | :---: |
| `product_view` | Client / Simulator | Người dùng xem chi tiết sản phẩm | `+1.0` |
| `search_query` | Client / Simulator | Người dùng gửi truy vấn tìm kiếm | `0` |
| `filter_applied` | Client / Simulator | Người dùng áp dụng bộ lọc | `0` |
| `add_to_cart` | Client / Simulator | Thêm sản phẩm vào giỏ hàng | `+3.0` |
| `remove_from_cart` | Client / Simulator | Xóa hoặc giảm số lượng khỏi giỏ | `0` |
| `checkout_started` | Client / Simulator | Bắt đầu quy trình thanh toán | `+4.0` |
| `checkout_completed` | Client / Simulator | Hoàn tất đơn hàng thành công | `+5.0` |
| `cart_abandon` | System (`system_inferrer`) | Hệ thống suy luận giỏ bị bỏ quên | `0` |

> **Chặn nguồn giả mạo:** Public Ingestion API từ chối `event_type = "cart_abandon"` từ client với HTTP `400 Bad Request` (`INVALID_EVENT_SOURCE`).

### 3.2. Event Envelope & Quy định định danh

```json
{
  "event_id": "evt_019381a2-7c4b-7d10-9f11-8a2b3c4d5e6f",
  "schema_version": "1.0",
  "event_type": "product_view",
  "source": "web_client",
  "user_id": "user_123",
  "session_id": "sess_456",
  "event_timestamp": "2026-12-01T10:00:01.120Z",
  "ingested_at": "2026-12-01T10:00:01.250Z",
  "payload": {
    "product_id": "laptop_001",
    "category": "Laptop",
    "brand": "Acer",
    "price": 18500000.00,
    "currency": "VND"
  },
  "context": {
    "device": { "type": "desktop", "os": "Ubuntu" },
    "utm": { "source": "google", "campaign": "black_friday" },
    "page_path": "/products/laptop_001"
  }
}
```

#### Quy định kỹ thuật bắt buộc:
- **`event_id` Format & Generation:** Do client/simulator (hoặc `system_inferrer` với `cart_abandon`) sinh ra để đảm bảo idempotency khi retry mạng. Bắt buộc khớp regex `^evt_[a-zA-Z0-9_-]{8,64}$` (khuyến nghị UUIDv7). API từ chối nếu thiếu hoặc sai định dạng.
- **Money Precision:** Tuyệt đối **không dùng floating-point `DOUBLE`** cho tiền tệ:
  - **API JSON / Java DTO:** `BigDecimal` (`scale <= 2`, giá trị `>= 0`).
  - **MongoDB:** BSON `Decimal128` (`NumberDecimal`).
  - **Parquet & DuckDB:** `DECIMAL(18, 2)`.
- **Time Semantics:**
  - `event_timestamp`: Event Time UTC bắt buộc từ client/source.
  - `ingested_at`: Server Ingestion Time UTC do Spring Boot gán.
  - **Future Timestamp Guard:** Từ chối nếu `event_timestamp > server_now + 5 minutes` (`400 INVALID_TIMESTAMP_FUTURE`).
- **Retention Field (`expires_at`):** **Để trống (`absent/null`) lúc ingestion**. Chỉ được Retention Gate điền sau khi có Archive Watermark xác nhận.

### 3.3. Payload Schema theo từng `event_type`

| `event_type` | Trường bắt buộc (`required`) | Trường tùy chọn (`optional`) | Ràng buộc nghiệp vụ |
| :--- | :--- | :--- | :--- |
| `product_view` | `product_id`, `category`, `price` (`Decimal`) | `brand`, `currency`, `referrer_product_id` | `price >= 0`, `scale <= 2` |
| `search_query` | `keyword`, `result_count` | `category`, `sort_by` | `keyword` non-blank (1–200 chars), `result_count >= 0` |
| `filter_applied` | `filters` (non-empty map) | `category`, `result_count` | `filters` tối đa 20 keys |
| `add_to_cart` | `product_id`, `quantity`, `unit_price` (`Decimal`) | `category`, `currency` | `quantity >= 1`, `unit_price >= 0` |
| `remove_from_cart` | `product_id`, `quantity` | `reason` | `quantity >= 1` |
| `checkout_started` | `cart_value` (`Decimal`), `item_count`, `items[]` | `coupon_code`, `currency` | `item_count >= 1`, `cart_value >= 0`, mỗi item có `product_id`, `quantity >= 1`, `unit_price >= 0` |
| `checkout_completed` | `order_id`, `total_amount` (`Decimal`), `item_count`, `items[]` | `payment_method`, `currency` | `total_amount >= 0`, `item_count >= 1` |
| `cart_abandon` | `abandoned_items[]`, `cart_value` (`Decimal`), `item_count`, `idle_duration_sec`, `cart_cycle` | `abandon_reason` | Chỉ `system_inferrer` phát sinh; `item_count >= 1` |

### 3.4. Quy tắc Schema Evolution & Data Privacy
- **Schema Evolution (`schema_version = "MAJOR.MINOR"`):**
  - **MINOR (`1.0 → 1.1`):** Chỉ được thêm trường `optional` hoặc giá trị enum mới không phá vỡ parser cũ. PySpark đọc Bronze bằng schema hợp nhất (`mergeSchema=false` với explicit target projection + default `null` cho field mới).
  - **MAJOR (`1.x → 2.0`):** Thay đổi cấu trúc phá vỡ tương thích bắt buộc định tuyến sang endpoint/collection phiên bản mới hoặc adapter chuyển đổi tường minh.
- **Data Privacy & PII Minimization:**
  - `user_id` chỉ là pseudonymous identifier (không lưu email, số điện thoại, họ tên thật).
  - Không lưu IP thô (`ip_address`); nếu cần theo dõi phiên chỉ lưu `ip_hash` (SHA-256 + salt).
  - Lưu `page_path` (đã loại bỏ query string chứa token/PII nhạy cảm) thay vì raw URL chứa secret.

---

## 4. `cart_abandon` State Machine & Durable Emission

### 4.1. Sơ đồ chuyển trạng thái (kèm `ABANDON_EMIT_PENDING`)

```mermaid
stateDiagram-v2
    [*] --> EMPTY
    EMPTY --> ACTIVE: add_to_cart [item_count > 0]
    ACTIVE --> ACTIVE: add_to_cart / remove_from_cart [item_count > 0]
    ACTIVE --> EMPTY: remove_from_cart [item_count == 0]
    ACTIVE --> CHECKOUT_IN_PROGRESS: checkout_started
    CHECKOUT_IN_PROGRESS --> ACTIVE: add_to_cart / remove_from_cart [item_count > 0]
    CHECKOUT_IN_PROGRESS --> EMPTY: remove_from_cart [item_count == 0]
    CHECKOUT_IN_PROGRESS --> COMPLETED: checkout_completed
    ACTIVE --> ABANDON_EMIT_PENDING: timeout [now >= deadline_ms]
    CHECKOUT_IN_PROGRESS --> ABANDON_EMIT_PENDING: timeout [now >= deadline_ms]
    ABANDON_EMIT_PENDING --> ABANDONED: MongoDB insert ACK / DuplicateKey
    ABANDON_EMIT_PENDING --> ABANDON_EMIT_PENDING: lease expired -> retry emit
    ABANDON_EMIT_PENDING --> COMPLETED: checkout_completed (race)
    ABANDONED --> COMPLETED: late checkout_completed (recovery)
    ABANDONED --> ACTIVE: add_to_cart [cart_cycle++]
    COMPLETED --> ACTIVE: add_to_cart [cart_cycle++]
```

### 4.2. Bảng Transition Matrix đầy đủ (`[P1-05]`)

| Current State | Trigger / Event | Guard Condition | Next State | Redis & MongoDB Side Effects |
| :--- | :--- | :--- | :--- | :--- |
| `EMPTY` / `COMPLETED` / `ABANDONED` | `add_to_cart` | `event_ts >= last_ts` | `ACTIVE` | Nếu từ `COMPLETED`/`ABANDONED`: tăng `cart_cycle++`, reset SKU map. Set `deadline = event_ts + abandon_timeout_ms`, `ZADD cart:abandon:pending`. |
| `ACTIVE` | `add_to_cart` | `event_ts >= last_ts` | `ACTIVE` | Cộng `qty` cho `product_id` trong SKU map (`lua-cjson`), tính lại `item_count` & `cart_value` (minor units), reset `deadline`. |
| `ACTIVE` / `CHECKOUT_IN_PROGRESS` | `remove_from_cart` | `event_ts >= last_ts` và còn `item_count > 0` | `ACTIVE` | Giảm/xóa `product_id` khỏi SKU map, tính lại `cart_value`, reset `deadline`. |
| `ACTIVE` / `CHECKOUT_IN_PROGRESS` | `remove_from_cart` | `event_ts >= last_ts` và `item_count == 0` | `EMPTY` | Xóa SKU map, `ZREM cart:abandon:pending <session_id>`. |
| `ACTIVE` | `checkout_started` | `event_ts >= last_ts` | `CHECKOUT_IN_PROGRESS` | Gia hạn `deadline = event_ts + checkout_timeout_ms`. |
| `CHECKOUT_IN_PROGRESS` | `checkout_started` | `event_ts >= last_ts` | `CHECKOUT_IN_PROGRESS` | Idempotent refresh `deadline = event_ts + checkout_timeout_ms`. |
| `CHECKOUT_IN_PROGRESS` | `add_to_cart` | `event_ts >= last_ts` | `ACTIVE` | Giỏ thay đổi khi đang checkout -> quay về `ACTIVE`, cập nhật SKU map & reset `abandon_timeout_ms`. |
| `ACTIVE` / `CHECKOUT_IN_PROGRESS` | `checkout_completed` | `event_ts >= last_ts` | `COMPLETED` | Đặt `status = COMPLETED`, `ZREM cart:abandon:pending <session_id>`. |
| `ACTIVE` / `CHECKOUT_IN_PROGRESS` | Worker Scan (`now >= deadline`) | `item_count > 0` | `ABANDON_EMIT_PENDING` | Đặt `status = ABANDON_EMIT_PENDING`, **giữ trong `cart:abandon:pending`** với score mới `now + 60_000` (lease timeout 60s) để retry nếu worker crash. |
| `ABANDON_EMIT_PENDING` | MongoDB Insert ACK (hoặc `DuplicateKeyException`) | `cart_cycle == expected` | `ABANDONED` | Gọi Lua `confirm_abandon_emitted`: set `status = ABANDONED`, `ZREM cart:abandon:pending <session_id>`. |
| `ABANDON_EMIT_PENDING` | `checkout_completed` (race) | `event_ts >= last_ts` | `COMPLETED` | Chuyển `COMPLETED`, `ZREM cart:abandon:pending`. (Nếu `cart_abandon` đã lỡ insert, analytics ưu tiên `checkout_completed` cho `cart_cycle`). |
| `ABANDONED` | `checkout_completed` (late) | `event_ts >= last_ts` | `COMPLETED` | Late checkout recovery: ghi nhận `COMPLETED`; analytics ưu tiên conversion và loại trừ `cart_abandon` cùng `cart_cycle`. |
| Bất kỳ | Event cũ hơn | `event_ts < last_ts` | *(Không đổi)* | Bỏ qua cập nhật cart state (Out-of-order guard). |

- **Equal-Timestamp Tie-Breaker:** Nếu 2 event cùng `event_timestamp_ms`, sắp xếp theo `(event_timestamp_ms, step_priority, event_id)` với thứ tự ưu tiên `product_view (1) < add_to_cart (2) < remove_from_cart (3) < checkout_started (4) < checkout_completed (5)`.
- **Deterministic `event_id` cho `cart_abandon`:** `evt_abandon_<session_id>_c<cart_cycle>`.

---

## 5. Database & Storage Design

### 5.1. MongoDB 7 Schema, Sizing & Retention Gate (`clickstream_db`)

#### Oplog Sizing Analysis (`[P1-03]`)
Công thức ước lượng dung lượng Oplog:
$$\text{OplogSize} \ge \text{WriteRate} \times \text{AverageOplogEntrySize} \times \text{RecoveryWindow} \times \text{SafetyFactor}$$

Với cấu hình local (`AverageOplogEntrySize ≈ 1.5 KB`, `SafetyFactor = 1.5`):
- **Traffic dev/demo (`50 events/sec`):** `50 × 1.5 KB × 1.5 ≈ 112.5 KB/s (~395 MB/giờ)` → `--oplogSize 256` chịu được **~38 phút downtime** liên tục (hoặc **~3.2 giờ** ở mức `10 events/sec`).
- **Khuyến nghị cấu hình:** Giữ `--oplogSize 256` cho môi trường `phase1`/`always-on` nhẹ RAM; tăng lên `--oplogSize 512` (qua env var `MONGO_OPLOG_SIZE_MB`) khi chạy soak/burst k6 benchmark dài. Luôn giám sát metric `mongo_oplog_window_hours`.

#### Collection 1: `events`
- **Validation Level:** `strict`, **Validation Action:** `error` (`$jsonSchema` kiểm tra Envelope fields, `event_id` pattern, enum `event_type`/`source`, BSON `date` cho `event_timestamp`/`ingested_at`, `decimal` hoặc `int`/`long` cho trường tiền tệ/số lượng).
- **Indexes:**

| Index Key | Options | Mục đích |
| :--- | :--- | :--- |
| `{ event_id: 1 }` | `unique: true` | Ingestion-level idempotency |
| `{ user_id: 1, event_timestamp: -1 }` | — | User behavior lookup |
| `{ event_type: 1, event_timestamp: -1 }` | — | Event filtering |
| `{ session_id: 1, event_timestamp: 1 }` | — | Session & Funnel reconstruction |
| `{ ingested_at: -1 }` | — | Watermark, Oplog backfill & Retention Gate scan |
| `{ expires_at: 1 }` | `expireAfterSeconds: 0`, `partialFilterExpression: { expires_at: { $type: "date" } }` | **Retention-Gated TTL:** chỉ xóa document đã được Retention Gate gán `expires_at` |

#### Collection 2: `cdc_checkpoints`
Lưu `resume_token` độc lập cho `_id = "cdc-hot-consumer"` và `_id = "cdc-cold-consumer"`.

#### Collection 3: `bronze_archive_watermarks` & `retention_gate_state` (`[P0-01]`)
Xác nhận các batch liên tục đã được `cdc-cold-consumer` ghi an toàn xuống Bronze JSONL (`write tmp -> flush -> os.fsync -> atomic replace`):
```json
{
  "_id": "bronze_2026-12-01_000012",
  "batch_seq": 12,
  "prev_batch_seq": 11,
  "start_cluster_time": { "$timestamp": { "t": 1796119200, "i": 1 } },
  "end_cluster_time": { "$timestamp": { "t": 1796119500, "i": 4 } },
  "prev_end_cluster_time": { "$timestamp": { "t": 1796119199, "i": 9 } },
  "ingest_date": "2026-12-01",
  "min_ingested_at": "2026-12-01T10:00:00.000Z",
  "max_ingested_at": "2026-12-01T10:05:00.000Z",
  "event_count": 500,
  "file_path": "data/lake/bronze/ingest_date=2026-12-01/events_1796119500000_000012.jsonl",
  "sha256": "e3b0c44298fc1c14...",
  "archive_status": "COMMITTED",
  "archived_at": "2026-12-01T10:05:01.040Z",
  "retention_marked": false
}
```
Index bắt buộc trên `bronze_archive_watermarks`: `{ batch_seq: 1 }` (`unique: true`).

Collection `retention_gate_state` (`_id: "default"`) lưu con trỏ liên tục đã xác nhận: `{ last_contiguous_seq: 11, last_contiguous_end_cluster_time: ..., last_safe_cutoff_ingested_at: ... }`.

- **Quy trình Retention Gate Job (Contiguous Watermark + Gap Detection):**
  1. Đọc `last_contiguous_seq` và `last_contiguous_end_cluster_time` từ `retention_gate_state`.
  2. Quét `bronze_archive_watermarks` theo thứ tự `batch_seq ASC` từ `last_contiguous_seq + 1`.
  3. Tại mỗi batch `B`, kiểm tra đồng thời 3 điều kiện liên tục:
     - `B.batch_seq == expected_seq`
     - `B.prev_end_cluster_time == expected_prev_cluster_time`
     - `B.archive_status == "COMMITTED"`
  4. **Phát hiện Gap:** Ngay khi gặp thiếu `batch_seq` hoặc đứt chuỗi `prev_end_cluster_time`, **DỪNG NGAY LẬP TỨC** (không cộng gộp batch phía sau gap), bật metric/alert `bronze_archive_gap_detected = 1`.
  5. **Tính cutoff an toàn tuyệt đối (`safe_exclusive_cutoff`):** Với chuỗi batch liên tục hợp lệ dừng tại `B_last`:
     - Để tránh ranh giới trùng millisecond giữa `B_last` và batch kế tiếp chưa archive, dùng điều kiện nghiêm ngặt **`ingested_at < safe_exclusive_cutoff`**, với `safe_exclusive_cutoff = B_last.max_ingested_at` (chỉ được bao gồm `<= B_last.max_ingested_at` nếu `B_next` tiếp theo tồn tại và có `B_next.min_ingested_at > B_last.max_ingested_at`).
  6. **Thực thi 2 pha Crash-Safe:**
     - Pha A: Chạy `db.events.updateMany({ ingested_at: { $lt: safe_exclusive_cutoff }, expires_at: { $exists: false } }, { $set: { expires_at: now + 30d } })` theo chunk nhỏ (`<= 5,000` docs/lần).
     - Pha B *(chỉ chạy sau khi Pha A ACK thành công hoàn toàn)*: Cập nhật `retention_marked = true` cho các batch đã phủ và cập nhật `retention_gate_state`.
     - Nếu job crash giữa Pha A và Pha B: lần chạy sau quét lại an toàn vì điều kiện `{ expires_at: { $exists: false } }` bỏ qua các document đã gắn TTL và hoàn tất phần còn lại trước khi chốt `retention_marked = true`.

#### Collection 4: `dead_letter_events`
Lưu sự kiện lỗi sau max retries (`consumer_name`, `event_id`, `raw_document`, `error_type`, `error_message`, `retry_count`, `status: PENDING_REPLAY|REPLAYED|DISCARDED`, `failed_at`).

---

### 5.2. Redis 7 Data Model, Lua Safety, Rolling Window & Replay Horizon

#### Chính sách vận hành Redis
- `maxmemory 256mb`, `maxmemory-policy noeviction`, `appendonly yes`, `appendfsync everysec`.
- **Vai trò chính thức:** Rebuildable Online Serving Layer. Nếu sự cố mất ~1 giây dữ liệu cuối do `appendfsync everysec`, hệ thống tái tạo trạng thái bằng **Redis Rebuild Runbook** (Mục 8).
- **Replay Horizon (`[P0-04]`):**
  - Định nghĩa `ONLINE_HOT_REPLAY_HORIZON = 72 hours (259,200s)` (vượt xa ngưỡng downtime tối đa của Oplog `256 MB`).
  - TTL của `processed:hot:{event_id}` đặt thành **`259200s` (72 giờ)**.
  - Mọi replay/backfill cũ hơn `72 giờ` **bị cấm chạy incremental** và bắt buộc dùng **Full Redis Rebuild**.
  - *Ước tính bộ nhớ marker:* ~80–100 bytes/key; ở quy mô local demo 50k–200k events/72h chỉ chiếm ~5–20 MB trong `256mb` limit (sẽ theo dõi `redis_used_memory_bytes` trong k6 stress test).

#### Danh mục Redis Keys

| Key Pattern | Type | Member / Field | Score / Value | TTL | Mục đích |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `processed:hot:{event_id}` | `STRING` | — | `"1"` | `259200s` (72h) | Idempotency marker (`>= ONLINE_HOT_REPLAY_HORIZON`) |
| `feature:user:{user_id}:views` | `ZSET` | `event_id` | `event_timestamp_ms` | `7200s` (2h) | Exact rolling `total_views_1h` |
| `feature:user:{user_id}:searches` | `ZSET` | `event_id` | `event_timestamp_ms` | `7200s` (2h) | Exact rolling `search_count_1h` |
| `feature:user:{user_id}:cart_adds` | `ZSET` | `event_id` | `event_timestamp_ms` | `93600s` (26h) | Exact rolling `cart_add_count_24h` |
| `feature:product:{product_id}:views` | `ZSET` | `event_id` | `event_timestamp_ms` | `7200s` (2h) | Exact rolling `view_count_1h` |
| `feature:product:{product_id}:cart_adds` | `ZSET` | `event_id` | `event_timestamp_ms` | `7200s` (2h) | Exact rolling `cart_count_1h` |
| `trending:products:5m:{bucket_epoch}` | `ZSET` | `product_id` | Weighted Score | `4800s` (80m) | Bucket 5 phút cho Approximate Rolling 1h Trending |
| `trending:products:1h:cache` | `ZSET` | `product_id` | Aggregated Score | `10s` | Cache ngắn hạn kết quả `ZUNIONSTORE` |
| `user:{user_id}:recent_views` | `LIST` | — | `product_id` (max 10) | `604800s` (7d) | `LREM + LPUSH + LTRIM` khử trùng |
| `session:{session_id}` | `HASH` | `user_id`, `device_type`, `utm_source`, `first_event_ts_ms`, `last_event_ts_ms`, `last_event_type`, `event_count` | Values | `1800s` (30m) | Thông tin phiên & duration |
| `session:{session_id}:viewed_products` | `SET` | `product_id` | — | `1800s` (30m) | `unique_products_viewed` (`SCARD`) |
| `cart:active:{session_id}` | `HASH` | `user_id`, `status`, `cart_cycle`, `items_json`, `item_count`, `cart_value_minor`, `last_activity_ts_ms`, `last_event_ts_ms`, `lease_until_ms` | Values | `86400s` (24h) | Cart State Machine |
| `cart:abandon:pending` | `ZSET` | `session_id` | `deadline_or_lease_ms` | — *(xóa khi ACK/empty)* | Hàng đợi timeout & lease retry |

#### Quy tắc an toàn Redis Lua Script (`[P0-03]`)
- **Giới hạn đảm bảo:** Lua script chỉ bảo đảm **execution isolation** (không bị lệnh khác xen vào giữa chừng), **không có rollback tự động** nếu có lỗi runtime giữa script.
- **Bắt buộc cấu trúc 3 pha trong mọi Lua script:**
  1. **Check & Validate-Before-Mutate:** Kiểm tra `EXISTS processed:hot:{event_id}`, parse & validate toàn bộ `KEYS`/`ARGV` (`tonumber`, range check, `pcall(cjson.decode, ...)`). Nếu bất kỳ kiểm tra nào thất bại, return error ngay **trước khi chạy bất kỳ lệnh ghi nào**.
  2. **Mutate Feature & Cart State:** Thực hiện cập nhật ZSETs (`ZADD` + `ZREMRANGEBYSCORE` + `EXPIRE`), Bucketed Trending, Recent Views, Session và Cart State.
  3. **Commit Idempotency Marker (Bước cuối cùng):** Chỉ gọi `SET processed:hot:{event_id} "1" EX 259200` sau khi mọi mutation đã hoàn tất.
- Nếu lỗi nghiêm trọng xảy ra giữa chừng: gửi vào `dead_letter_events`, cảnh báo và kích hoạt quy trình rebuild feature cho entity/hệ thống.

#### Quy định chính xác về Trending (`[P1-01]`)
- **Phân loại rõ ràng:** Global Trending API cung cấp **Approximate Rolling 1-Hour Trending** (độ phân giải bucket 5 phút, chi phí `O(top-K)` thay vì quét từng sản phẩm).
- **Phủ đủ cửa sổ 60 phút:** Khi truy vấn `window=1h` tại `now_sec`:
  - `current_bucket = floor(now_sec / 300) * 300`.
  - Hợp nhất **13 buckets** gần nhất: `[current_bucket - 12*300, ..., current_bucket]` (plus các bucket tương lai nhỏ `<= current_bucket + 300` chỉ nếu `effective_event_ts` nằm trong phạm vi clock skew cho phép `<= now + 5m`, hoặc chuẩn hóa: ghi bucket bằng `min(event_ts, server_now)` để mọi sự kiện hợp lệ nằm gọn trong 13 buckets `[current_bucket - 12*300 .. current_bucket]`).
  - **Chấp nhận biên sai số tối đa:** Bucket cổ nhất (`current_bucket - 12*300`) có thể chứa dữ liệu từ `60m00s` đến `64m59s` trước; điều này được khai báo tường minh trong API response `"granularity": "5m_bucket_13_approx"`.
  - **Exact Rolling Features:** Mọi feature per-user và per-product (`total_views_1h`, `view_count_1h`, `cart_count_1h`...) vẫn dùng **Exact Event-Time Rolling Window** `[as_of_ms - window_ms, as_of_ms]` bằng `ZCOUNT` trên ZSET `event_id` để khớp 100% với DuckDB.

#### Late-Arriving Events Rules
Đặt `lateness_ms = server_now_ms - event_timestamp_ms`:
- **Hot Path (Redis):**
  - Feature `1h` & Trending `1h`: bỏ qua nếu `lateness_ms > 3_600_000` (tăng `late_events_dropped_online_total`), vẫn ghi `processed:hot:{event_id}`.
  - Feature `24h`: bỏ qua nếu `lateness_ms > 86_400_000`.
  - Session/Cart: chỉ cập nhật state nếu `event_timestamp_ms >= current.last_event_ts_ms`.
- **Cold Path (Bronze -> PySpark -> Parquet):**
  - Chấp nhận sự kiện đến muộn tới `7 ngày`. Bronze ghi append-only theo `ingest_date`; PySpark cập nhật lại các partition `event_date` bị ảnh hưởng qua `partitionOverwriteMode=dynamic`.

---

### 5.3. Bronze, Silver, Gold & Conversion Funnel Definition

#### Bronze Layer (Raw JSONL)
- Đường dẫn: `data/lake/bronze/ingest_date=YYYY-MM-DD/events_<epoch_ms>_<seq>.jsonl`
- Quy trình an toàn: Buffer tối đa `500 events` hoặc `5s` -> ghi `.tmp` -> `flush()` + `os.fsync()` -> `os.replace()` thành `.jsonl` -> tính SHA-256 -> ghi `bronze_archive_watermarks` -> cập nhật `cdc_checkpoints`.

#### Silver Layer (`data/lake/silver/events/event_date=YYYY-MM-DD/*.parquet`)
- Kiểu tiền tệ chuẩn hóa thành **`DECIMAL(18, 2)`** (`price`, `cart_value`, `total_amount`).
- Deduplication: `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingested_at DESC) = 1`.
- **Data Quality Gate:** Kiểm tra `event_id`, `event_type`, `user_id`, `session_id`, `event_timestamp` NOT NULL; enum hợp lệ; `price >= 0`; `quantity >= 1`. Bản ghi lỗi chuyển sang `data/lake/quarantine/ingest_date=YYYY-MM-DD/` và tăng `spark_dq_rejected_total`.

#### Gold Layer & Định nghĩa Conversion Funnel (`[P1-04]`)
- **Đơn vị Funnel (Funnel Grain):** `(session_id, cart_cycle)` — tách biệt từng chu kỳ giỏ hàng trong cùng 1 phiên.
- **Quy tắc gán `cart_cycle`:** Các event trước giỏ (`product_view`) thuộc `cart_cycle` hiện tại (`1` mặc định); ngay sau `COMPLETED` hoặc `ABANDONED`, `add_to_cart` kế tiếp mở `cart_cycle + 1`.
- **Thứ tự & Deduplication theo chu kỳ:** Mỗi `(session_id, cart_cycle)` chỉ được tính tối đa **1 lần** ở mỗi bước funnel:
  1. `view`: có `product_view`
  2. `add_to_cart`: có `add_to_cart` với `ts >= first_view_ts` (nếu có view)
  3. `checkout_started`: có `checkout_started` với `ts >= first_add_to_cart_ts`
  4. `checkout_completed`: có `checkout_completed` với `ts >= checkout_started_ts` và `checkout_completed_ts - checkout_started_ts <= 24h`
  5. `cart_abandon`: có `cart_abandon` **và không có** `checkout_completed` cho cùng `(session_id, cart_cycle)` (ưu tiên conversion nếu có late checkout recovery).
- **Cross-Day Attribution:** Toàn bộ funnel instance `(session_id, cart_cycle)` được gán về `funnel_date = DATE(funnel_first_event_ts UTC)` với **24h lookahead window** khi PySpark/DuckDB tổng hợp bảng `conversion_funnel_daily`.

---

## 6. API Contract (Spring Boot 3 — `/api/v1`)

### 6.1. Bảo mật, Rate Limit & Contract Ingestion (Phase 1)
- **Authentication:** Optional API Key (`X-API-Key` header) cấu hình qua `app.security.api-key.enabled` (`false` mặc định khi dev/local test; `true` khi bật chế độ xác thực).
- **Rate Limiting & 2 MB JSON Request Size Limit:**
  - Thực thi qua **`RequestBodySizeLimitFilter` (`OncePerRequestFilter` ưu tiên cao nhất trước Jackson)**:
    - Nếu có `Content-Length > 2,097,152` bytes (2 MiB): từ chối ngay **`413 Payload Too Large`** (`PAYLOAD_TOO_LARGE`) mà không đọc body.
    - Nếu request truyền dạng **chunked** (không có `Content-Length`): đếm byte theo luồng đọc (`CountingServletInputStream`); ngắt ngay và trả **`413 Payload Too Large`** ngay thời điểm vượt `2,097,152` bytes mà không nạp toàn bộ body vào RAM.
  - Batch tối đa `500` events/request; hỗ trợ rate limiter cấu hình được cho client traffic.

#### `POST /api/v1/events`
- `202 Accepted`: `{ "status": "ACCEPTED", "event_id": "...", "ingested_at": "..." }`
- `200 OK`: `{ "status": "DUPLICATE_IGNORED", "event_id": "...", "ingested_at": "..." }`
- `400 Bad Request` / `422 Unprocessable Entity`: Lỗi validation, `cart_abandon` từ client, hoặc future timestamp > 5 phút.
- `413 Payload Too Large`: Body vượt quá `2 MiB`.
- `503 Service Unavailable`: MongoDB timeout / mất kết nối (`STORAGE_UNAVAILABLE` — client giữ nguyên `event_id` để retry).

#### `POST /api/v1/events/batch` (`[P1-06] + Storage Error Semantics`)
- **Xử lý độc lập từng item (Non-atomic per-item processing):** Một item lỗi validation không làm rollback các item hợp lệ khác.
- **Phân biệt lỗi Validation (`REJECTED`) vs lỗi Storage (`RETRYABLE_ERROR`):**
  - Nếu item lỗi schema/enum/timestamp -> `REJECTED` (client không retry y nguyên payload).
  - Nếu MongoDB gặp lỗi timeout / mất kết nối (`MongoTimeoutException`, `MongoSocketException`, `DataAccessResourceFailureException`) khi ghi item `k`:
    - Không được đánh dấu `ACCEPTED` hoặc `REJECTED`; đánh dấu item `k` là **`RETRYABLE_ERROR`** (`STORAGE_UNAVAILABLE`) và giữ nguyên `event_id` để client retry.
    - Bounded timeout (`socketTimeoutMS=3000`, `serverSelectionTimeoutMS=2000`, không retry vô hạn trong HTTP handler): fail-fast chuyển các item valid chưa ghi còn lại sang `RETRYABLE_ERROR` (trong khi vẫn validate và báo `REJECTED` cho các item sai schema) để request không bị treo dây chuyền.
- **HTTP Status:**
  - Trả **`503 Service Unavailable`** nếu toàn bộ các item hợp lệ trong batch đều gặp `RETRYABLE_ERROR` (`accepted_count == 0 && duplicate_count == 0 && retryable_error_count > 0`), vẫn trả kèm `results[]` hoặc `ApiErrorResponse`.
  - Trả **`202 Accepted`** cho batch hợp lệ (`1 <= events.size() <= 500`) khi có ít nhất 1 kết quả xử lý hoàn tất (hoặc toàn bộ `REJECTED` theo per-item semantics). Trả `400 Bad Request` nếu wrapper sai cấu trúc, rỗng hoặc `> 500` items; `413 Payload Too Large` nếu vượt `2 MiB`. Không dùng `207 Multi-Status`.
- **Response Body:**
  ```json
  {
    "total_received": 4,
    "accepted_count": 1,
    "duplicate_count": 1,
    "rejected_count": 1,
    "retryable_error_count": 1,
    "results": [
      { "index": 0, "event_id": "evt_1...", "status": "ACCEPTED", "error_code": null, "message": null },
      { "index": 1, "event_id": "evt_2...", "status": "DUPLICATE_IGNORED", "error_code": null, "message": "Duplicate event_id" },
      { "index": 2, "event_id": "evt_3...", "status": "REJECTED", "error_code": "VALIDATION_ERROR", "message": "payload.price must be >= 0" },
      { "index": 3, "event_id": "evt_4...", "status": "RETRYABLE_ERROR", "error_code": "STORAGE_UNAVAILABLE", "message": "MongoDB write timed out; retry with same event_id" }
    ]
  }
  ```

### 6.2. Online Feature Serving APIs (Phase 3)

| Method & Endpoint | Query Params | Response Notes |
| :--- | :--- | :--- |
| `GET /api/v1/trending/products` | `window=1h`, `limit=10` (max 50) | Trả `granularity: "5m_bucket_13_approx"`, `as_of`, `items[{rank, product_id, score}]` |
| `GET /api/v1/users/{user_id}/recent-views` | `limit=10` (max 20) | `product_ids[]` đã khử trùng |
| `GET /api/v1/features/users/{user_id}` | — | Exact rolling `total_views_1h`, `search_count_1h`, `cart_add_count_24h` |
| `GET /api/v1/features/products/{product_id}` | — | Exact rolling `view_count_1h`, `cart_count_1h`, `view_to_cart_rate_1h` |
| `GET /api/v1/sessions/{session_id}` | — | `session_duration_sec`, `unique_products_viewed`, `cart_status`, `cart_cycle` |

### 6.3. Unified Error Contract
`ApiErrorResponse` chuẩn hóa (`timestamp`, `status`, `error_code`, `message`, `field_errors[]`, `path`).

---

## 7. Resource Budget & Docker Compose Profiles

### 7.1. Thông số Host đã kiểm chứng
- **CPU:** 12th Gen Intel Core i7-12700H (14 cores / 20 threads)
- **RAM:** `15Gi` tổng (`~4.7Gi` khả dụng nền khi bật Ubuntu + IDE; `4.0Gi` swap)
- **Runtime:** Docker `29.7.1`, Docker Compose `v5.4.0`, OpenJDK `21.0.12`, Host Python `3.14.4` (PySpark container dùng `Python 3.11`)

### 7.2. Phân bổ Profiles & Tối ưu RAM cho từng Phase

| Profile(s) | Service | `mem_limit` | `cpus` | Restart & Volume | Cấu hình tối ưu |
| :--- | :--- | :---: | :---: | :--- | :--- |
| `phase1`, `always-on` | `mongodb` | `1024M` | `2.0` | `unless-stopped`, `mongo_data` | `--replSet rs0 --wiredTigerCacheSizeGB 0.5 --oplogSize ${MONGO_OPLOG_SIZE_MB:-256}` |
| `phase1`, `always-on` | `ingestion-serving-api` | `768M` | `2.0` | `unless-stopped` | `-Xms256m -Xmx512m -XX:+UseG1GC`, Virtual Threads, `server.shutdown=graceful` |
| `redis`, `always-on` | `redis` | `384M` | `1.0` | `unless-stopped`, `redis_data` | `--maxmemory 256mb --maxmemory-policy noeviction --appendonly yes` *(chỉ bật khi dùng `always-on` hoặc `redis`)* |
| `always-on` | `cdc-hot-consumer` | `256M` | `1.0` | `unless-stopped` | Python 3.11 slim (Phase 2) |
| `always-on` | `cdc-cold-consumer` | `256M` | `1.0` | `unless-stopped`, `./data/lake` | Python 3.11 slim, fsync + archive watermark (Phase 2) |
| `batch` | `spark-etl` | `2048M` | `4.0` | `no` (`run --rm`) | `local[4]`, `spark.driver.memory=1280m` (Phase 4) |
| `analytics` | `duckdb-analytics` | `1024M` | `2.0` | `no` (`run --rm`) | `SET memory_limit='768MB'; SET threads=4;` (Phase 5) |
| `tools` | `simulator` / `k6` | `256M` | `1.0` | `no` (`run --rm`) | Phase 2/6 |

- **Phase 1 footprint (`--profile phase1`):** `1,792 MB (~1.75 GiB)` hard limit (`mongodb` + `ingestion-serving-api`), không bật Redis khi chưa cần để tiết kiệm RAM.
- **Full `always-on` footprint (Phase 2–3+):** `2,688 MB (~2.62 GiB)` hard limit.
- **Thứ tự khởi động bắt buộc (`Phase 1 / Always-On`):**
  1. `mongodb` khởi động & pass healthcheck (`mongosh ping`).
  2. `mongo-init` (`depends_on: mongodb: service_healthy`) chạy idempotent: `rs.initiate()`, poll chờ `PRIMARY` (timeout 60s), khởi tạo/cập nhật `$jsonSchema`, indexes và collections nền; exit `0`.
  3. `ingestion-serving-api` (`depends_on: mongo-init: service_completed_successfully`) chỉ khởi động sau khi Replica Set đã `PRIMARY` và init hoàn tất; Actuator `/actuator/health` kiểm tra kết nối MongoDB thực tế.
- **Bảo mật mạng local:** Mọi port database/store (`27017`, `6379`) chỉ bind vào `127.0.0.1:<port>:<port>`, không expose ra `0.0.0.0`.

---

## 8. Failure Handling, Observability & Replay Runbooks

### 8.1. Observability Metrics Bắt Buộc
- **Ingestion API:** `ingestion_events_total{event_type, outcome}`, `ingestion_latency_ms` (p50/p95/p99), `cart_abandon_emitted_total`.
- **CDC & Storage:** `cdc_consumer_lag_ms{consumer}`, `cdc_events_processed_total{consumer, status}`, `cdc_dlq_events_total{consumer}`, `mongo_oplog_window_hours`, `bronze_archive_lag_ms`.
- **Redis & DQ:** `redis_used_memory_bytes`, `redis_oom_errors_total`, `late_events_dropped_online_total`, `spark_dq_rejected_total`.

### 8.2. Replay & Rebuild Runbooks
1. **DLQ Replay (`dead_letter_events`):** Sửa nguyên nhân gốc -> chạy script replay các bản ghi `PENDING_REPLAY` -> xác minh idempotency -> cập nhật `status = REPLAYED`.
2. **Oplog History Lost (`ChangeStreamHistoryLost`):** Dừng consumer an toàn -> xác định `last_ingested_at` từ `cdc_checkpoints` -> chạy backfill theo `ingested_at` watermark từ `events` (nếu trong `72h` horizon) -> khởi tạo `resume_token` mới.
3. **Redis Rebuild Runbook (`[P1-02]`):** Khi Redis mất dữ liệu do crash trước AOF flush hoặc replay vượt `72h`:
   - Tạm dừng `cdc-hot-consumer` & `CartAbandonWorker`.
   - `FLUSHDB` trên Redis (hoặc xóa namespace feature/cart/processed).
   - Chạy `rebuild_redis_from_lake.py` đọc sự kiện `[now - 24h, now]` từ MongoDB `events` (sắp xếp tăng dần theo `(event_timestamp_ms, step_priority, event_id)`), bỏ qua các cart đã có `checkout_completed` hoặc `evt_abandon_*` trong MongoDB.
   - Ghi nhận cluster time mới vào `cdc_checkpoints` và khởi động lại `cdc-hot-consumer`.

---

## 9. Non-Functional Requirements (Design Targets vs Benchmark)

> **Lưu ý:** Các ngưỡng dưới đây là **Design SLO Targets** dùng để thiết kế và kiểm định trên môi trường local (`i7-12700H`, Docker limits theo Mục 7). Số liệu hiệu năng thực tế chỉ được công bố sau khi đo k6 tại Phase 6.

| Hạng mục | Design SLO Target (Local Docker) | Điều kiện kiểm định |
| :--- | :--- | :--- |
| **Single Ingestion Latency** | `p95 < 50 ms` | Traffic `100–300 RPS`, MongoDB `rs0` local |
| **Batch Ingestion Throughput** | `>= 500 events/sec` (batch size 100–500) | Không xảy ra 5xx / connection pool exhaustion |
| **Online Feature Read Latency** | `p95 < 15 ms` | Đọc thuần Redis (`GET /features/*`, `/trending`) |
| **CDC End-to-End Hot Lag** | `p95 < 1,000 ms` | Từ `ingested_at` đến khi cập nhật xong Redis |
| **Data Reliability** | `0` mất dữ liệu từ `ACCEPTED` -> Bronze; `DLQ < 0.1%` | Trong điều kiện valid payload & đủ Oplog window |

---

## 10. Testing Strategy & Per-Phase Acceptance Criteria

### 10.1. Chiến lược kiểm thử tổng thể
- **Unit Tests:** JUnit 5 + Mockito (Java DTO validation, `Decimal128` mapping, Cart Abandonment state machine); Pytest (Lua validate-then-mutate, lỗi giữa script, late-arriving filter, Bronze fsync + watermark, PySpark flatten & DQ).
- **Integration Tests (Testcontainers):** MongoDB 7 Replica Set + Redis 7 containers — kiểm thử concurrency duplicate `event_id`, MongoDB container restart persistence, CDC crash/replay, `ABANDON_EMIT_PENDING` crash-before-MongoDB recovery.
- **Online/Offline Parity Test:** So sánh exact `view_count_1h`, `total_views_1h`, `cart_add_count_24h` giữa Redis API và DuckDB Parquet tại cùng mốc `as_of_timestamp` (`0` sai số cho non-late events).

### 10.2. Acceptance Criteria theo từng Phase

| Phase | Tiêu chí nghiệm thu bắt buộc (`Quantitative Gate`) |
| :--- | :--- |
| **Phase 1** | `rs.status()` là `PRIMARY`; `mongo-init` idempotent & `ingestion-serving-api` chỉ start sau khi init xong; 100% Unit + Replica Set Testcontainers tests pass (bao gồm `events.watch()` Change Stream probe, test **10 concurrent duplicate `event_id`**, test **`413 Payload Too Large`** cho cả Content-Length & chunked > 2 MB, test **`RETRYABLE_ERROR` / `503`** khi MongoDB lỗi); `$jsonSchema` chặn insert sai từ shell; `expires_at` **không được set** lúc ingestion; persistence pass qua cả `restart` và `--force-recreate` (không mất volume); port MongoDB chỉ bind `127.0.0.1`; tổng RAM `phase1` profile `<= 1,792 MB`. |
| **Phase 2** | `cdc-hot-consumer` & `cdc-cold-consumer` có 2 `resume_token` độc lập; tắt 1 consumer không ảnh hưởng consumer kia; kill consumer giữa batch 1,000 events -> restart -> `0` event mất & `0` double count; Bronze có `bronze_archive_watermarks` khớp `sha256` & `event_count`; Retention Gate set `expires_at` chỉ cho batch đã archive. |
| **Phase 3** | Toàn bộ 5 Feature/Serving APIs hoạt động; Redis `noeviction` + `processed:hot:*` TTL `72h`; test giả lập crash worker ở trạng thái `ABANDON_EMIT_PENDING` sau khi lease hết hạn vẫn emit đủ `cart_abandon` không trùng; chạy thành công **Redis Rebuild** từ MongoDB. |
| **Phase 4** | PySpark `local[4]` chạy gọn trong `2048M` limit; Silver Parquet lưu tiền tệ `DECIMAL(18,2)`; `0` bản ghi trùng `event_id`; test late-arriving event làm cập nhật đúng partition `event_date`; bản ghi DQ lỗi vào `quarantine/`. |
| **Phase 5** | Conversion Funnel SQL chạy theo `(session_id, cart_cycle)` xử lý đúng cross-day và late checkout; **Online/Offline Feature Parity Test** đạt `0` sai lệch trên tập test chuẩn xác định. |
| **Phase 6** | Báo cáo k6 ghi nhận đầy đủ `p50/p95/p99`, throughput, CPU/RAM thực tế; hoàn tất diễn tập Oplog/Redis Rebuild drill và cập nhật `README.md` hoàn chỉnh. |

---

## 11. Phase 1 Task Breakdown (Phạm vi triển khai hiện tại)

> **Ranh giới:** Chỉ triển khai các task `P1-T1` → `P1-T8` thuộc Phase 1. Không triển khai code Phase 2–6 khi chưa có yêu cầu tiếp theo.

| Task ID | Hạng mục | Chi tiết triển khai theo SRS 1.2 |
| :--- | :--- | :--- |
| **P1-T1** | Khởi tạo Monorepo & Config Conventions | Tạo `services/ingestion-serving-api`, `infra/mongo`, `scripts/`, `.gitignore`, `.env.example`, `README.md` skeleton; quy ước env vars không hardcode secrets. |
| **P1-T2** | `docker-compose.yml` (`phase1` & `always-on` profiles) | Cấu hình `mongodb` (`rs0`, `1024M`, `127.0.0.1:27017`, `mongo_data`, `unless-stopped`), `mongo-init` (`service_healthy` wait + `PRIMARY` wait 60s + idempotent init), `ingestion-serving-api` (`768M`, `depends_on: mongo-init: service_completed_successfully`), và `redis` (`384M`, `127.0.0.1:6379`, `noeviction`, profile `redis`/`always-on`). |
| **P1-T3** | Khởi tạo Spring Boot 3 + Java 21 | Maven project (`Web`, `Validation`, `Data MongoDB`, `Actuator`, `SpringDoc OpenAPI`), bật `spring.threads.virtual.enabled=true`, `server.shutdown=graceful`, `management.health.mongo.enabled=true`. |
| **P1-T4** | Event Domain Model & Precision Validation | Envelope DTO (`event_id` pattern `^evt_[a-zA-Z0-9_-]{8,64}$`, `schema_version="1.0"`), `BigDecimal` cho mọi trường tiền tệ, PII-safe `page_path`, chặn `cart_abandon` từ client, chặn future timestamp `> 5 phút`. |
| **P1-T5** | MongoDB Schema Validation, Indexes & Retention-Safe TTL | `infra/mongo/init-rs.js`: idempotent `$jsonSchema` strict (`Decimal128`), 6 indexes cho `events` (TTL index dùng `partialFilterExpression: { expires_at: { $type: "date" } }`), tạo sẵn `cdc_checkpoints`, `bronze_archive_watermarks` (index `batch_seq` unique), `retention_gate_state`, `dead_letter_events`. **Không set `expires_at` lúc insert.** |
| **P1-T6** | Ingestion APIs, 2 MB Filter & Error Contract | `RequestBodySizeLimitFilter` (`413` cho cả Content-Length & chunked > 2 MiB), `POST /api/v1/events` (`202`/`200`/`503`), `POST /api/v1/events/batch` (`202`/`503`, max `500` items, phân biệt `REJECTED` vs `RETRYABLE_ERROR`, bounded timeout), optional `X-API-Key` toggle, `ApiErrorResponse`. |
| **P1-T7** | Unit & Replica Set Testcontainers Tests | JUnit 5 tests cho 7 client events, `Decimal128`, `413` (Content-Length & chunked), `RETRYABLE_ERROR` khi MongoDB lỗi, **Replica Set `rs0` + `events.watch()` probe**, **10-thread concurrent duplicate `event_id`**, và MongoDB `$jsonSchema` enforcement. |
| **P1-T8** | Smoke & Recreate Persistence Test Phase 1 | `scripts/smoke_phase1.sh`: bật `--profile phase1`, verify `rs.status()`, bắn single/batch/duplicate/invalid/oversized events, test cả `restart mongodb` và `up -d --force-recreate mongodb` (giữ `mongo_data` volume), xác nhận data/indexes/validator còn nguyên. |
