FROM python:3.11-slim-bookworm

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -g 1000 appgroup && useradd -u 1000 -g 1000 -m appuser \
    && useradd -u 1001 -g 1000 -d /tmp -M -s /bin/sh runner \
    && mkdir -p /data/lake /app /tmp/spark-events \
    && chown -R appuser:appgroup /data /app /tmp/spark-events

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install --no-cache-dir pymongo==4.10.1

RUN mkdir -p /opt/iceberg && printf '%s\n' \
    'import hashlib, pathlib, time, urllib.request' \
    'url = "https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar"' \
    'expected = "70f9471870b2d456167d703c829f098a446b86bb1379eee338c0efa03a341026"' \
    'dest = pathlib.Path("/opt/iceberg/iceberg-spark-runtime-1.10.0.jar")' \
    'for attempt in range(1, 6):' \
    '    try:' \
    '        req = urllib.request.Request(url, headers={"User-Agent": "polyglot-docker-build/1.0"})' \
    '        with urllib.request.urlopen(req, timeout=60) as resp:' \
    '            data = resp.read()' \
    '        actual = hashlib.sha256(data).hexdigest()' \
    '        if actual != expected:' \
    '            raise ValueError(f"SHA-256 mismatch: {actual} != {expected}")' \
    '        dest.write_bytes(data)' \
    '        dest.chmod(0o644)' \
    '        break' \
    '    except Exception:' \
    '        if attempt == 5:' \
    '            raise' \
    '        time.sleep(2 ** attempt)' \
    | python3 -

COPY src ./src
COPY contracts ./contracts
COPY tests ./tests

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYTHONPATH=/app/src
ENV PYTHONUNBUFFERED=1
ENV SPARK_LOCAL_IP=127.0.0.1
ENV ICEBERG_RUNTIME_JAR=/opt/iceberg/iceberg-spark-runtime-1.10.0.jar

USER appuser
ENTRYPOINT ["python", "-m", "etl.run_pipeline"]
