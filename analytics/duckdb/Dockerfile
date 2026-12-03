FROM python:3.11-slim AS extensions

ADD --checksum=sha256:3ada04dc853d106eb8fd2def056d31c6058dd2858810af43f7f05fae11f695e9 https://extensions.duckdb.org/v1.4.3/linux_amd64/iceberg.duckdb_extension.gz /tmp/iceberg.duckdb_extension.gz
ADD --checksum=sha256:a3ea3e3b2f281c5e69535f309e6cd813b1c554a7e5eb0b818292f6e6d88f736d https://extensions.duckdb.org/v1.4.3/linux_amd64/avro.duckdb_extension.gz /tmp/avro.duckdb_extension.gz
ADD --checksum=sha256:786b8e1aea9b49bb3072dba9f553d84c1a9aa042e9351124bb3ec2753b221227 https://extensions.duckdb.org/v1.4.3/linux_amd64/httpfs.duckdb_extension.gz /tmp/httpfs.duckdb_extension.gz
RUN mkdir -p /opt/duckdb/v1.4.3/linux_amd64 \
    && for ext in iceberg avro httpfs; do \
        gzip -dc "/tmp/$ext.duckdb_extension.gz" > "/opt/duckdb/v1.4.3/linux_amd64/$ext.duckdb_extension" || exit 1; \
    done

FROM python:3.11-slim

WORKDIR /app

RUN groupadd -g 1000 appgroup && useradd -u 1000 -g 1000 -m appuser \
    && mkdir -p /data/lake /app \
    && chown -R appuser:appgroup /data /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=extensions /opt/duckdb /opt/duckdb

COPY src ./src
COPY tests ./tests

ENV PYTHONPATH=/app/src
ENV PYTHONUNBUFFERED=1
ENV DUCKDB_EXTENSION_DIR=/opt/duckdb

USER appuser
ENTRYPOINT ["python", "-m", "analytics.run_analytics"]
