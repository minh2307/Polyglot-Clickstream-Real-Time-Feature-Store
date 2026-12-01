# Polyglot Clickstream & Real-Time Feature Store — Documentation Index

This repository implements an end-to-end **Polyglot Clickstream & Real-Time Feature Store** covering event ingestion, Change Data Capture (CDC), online feature serving, batch lakehouse ETL, OLAP analytics, feature parity verification, load benchmarking, and disaster recovery drills.

## Documentation Map

| Document | Audience | Purpose |
| :--- | :--- | :--- |
| [SRS.md](./SRS.md) | Architects / QA | Locked v1.2 baseline specification, schemas, contracts, SLOs |
| [ARCHITECTURE.md](./ARCHITECTURE.md) | Engineers | Polyglot component boundaries, Docker profiles, memory/CPU budgets |
| [DATA-FLOW.md](./DATA-FLOW.md) | Data / Backend | End-to-end Hot Path, Cold Path, Cart State Machine, Precision & Parity |
| [LOCAL-DEVELOPMENT.md](./LOCAL-DEVELOPMENT.md) | Developers | Environment setup, Compose profiles, API auth, local test commands |
| [TESTING.md](./TESTING.md) | QA / Engineers | Reproducible test suites across Java, Python CDC, PySpark, DuckDB, Simulator, k6 |
| [RUNBOOK.md](./RUNBOOK.md) | Operators / SRE | Retention Gate, DLQ Replay, Oplog Backfill, Redis Rebuild, ETL & Parity ops |
| [TROUBLESHOOTING.md](./TROUBLESHOOTING.md) | Operators / Dev | Diagnosing OOM, gaps, `ChangeStreamHistoryLost`, validation errors, host Docker limits |

## Quickstart Commands

```bash
# 1. Start Always-On operational stack (MongoDB rs0, Redis 7, API, Cold CDC, Hot CDC)
cp -n .env.example .env
docker compose --profile always-on up -d

# 2. Run synthetic traffic simulator
docker compose --profile tools run --rm simulator --sessions 25 --users 10

# 3. Run batch PySpark ETL (Bronze -> Silver -> Gold Parquet) [DO NOT overlap with analytics]
docker compose --profile batch run --rm spark-etl --step all

# 4. Run DuckDB OLAP summary & Online/Offline Parity verification
docker compose --profile analytics run --rm duckdb-analytics --mode all --users user_sim_001 --products prod_laptop_01
```
