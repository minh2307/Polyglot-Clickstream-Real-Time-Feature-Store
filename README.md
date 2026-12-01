# Polyglot Clickstream & Real-Time Feature Store

Hệ thống thu thập, xử lý CDC, lưu trữ đa mô hình (Polyglot Persistence) và cung cấp Online/Offline Feature Store cho dữ liệu hành vi người dùng theo thời gian thực.

## Tài liệu thiết kế
- [Software Requirements Specification (SRS v1.2)](./docs/SRS.md)
- [Kế hoạch triển khai Phase 1](./docs/PHASE1_PLAN.md)

## Cấu trúc dự án
```text
.
├── docs/                           # Tài liệu SRS & kế hoạch theo Phase
├── infra/
│   └── mongo/                      # Scripts khởi tạo MongoDB Replica Set rs0
├── services/
│   └── ingestion-serving-api/      # Spring Boot 3 + Java 21 API
├── scripts/                        # Smoke test & operational scripts
├── docker-compose.yml              # Profiles: phase1, redis, always-on
└── .env.example                    # Mẫu biến môi trường local
```

## Khởi chạy Phase 1 (Checkpoint 1)

1. Tạo file môi trường (tùy chọn, dùng mặc định từ `.env.example`):
   ```bash
   cp .env.example .env
   ```
2. Khởi chạy hạ tầng tối thiểu cho Phase 1 (MongoDB `rs0` + `mongo-init` + API, **không** bật Redis):
   ```bash
   docker compose --profile phase1 up -d --build
   ```
3. Kiểm tra trạng thái & healthcheck:
   ```bash
   docker compose --profile phase1 ps
   curl -s http://127.0.0.1:8080/actuator/health
   ```
4. Dừng dịch vụ mà **giữ nguyên dữ liệu volume**:
   ```bash
   docker compose --profile phase1 down
   ```
   *(Lưu ý: không chạy `down -v` nếu muốn bảo toàn volume `mongo_data`.)*
