"""One-writer Iceberg Silver/Gold transactions with manifest-based publication."""

from contextlib import contextmanager
from collections import Counter
from datetime import date, timedelta
import fcntl
from functools import reduce
from hashlib import sha256
from itertools import groupby
import json
import os
import pickle
from pathlib import Path
import tempfile
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window, functions as F

from .bronze_to_silver import BRONZE_RECORD_SCHEMA, normalize_silver
from .config import EtlConfig, parse_utc_timestamp
from .contract import Contract, DEFAULT_VERSION, parse_record
from .lake_input import InputError, atomic_json, content_digest, quarantine, reject, stage_bronze, utc_now
from .silver_to_gold import conversion_funnel, offline_features


NAMESPACE = "lake.clickstream"
SILVER = "events"
FUNNEL = "conversion_funnel_daily"
USERS = "offline_user_features"
PRODUCTS = "offline_product_features"
TABLES = {
    SILVER: (("event_id",), "event_date"),
    FUNNEL: (("session_id", "cart_cycle"), "event_date"),
    USERS: (("user_id", "as_of_date"), "as_of_date"),
    PRODUCTS: (("product_id", "as_of_date"), "as_of_date"),
}
PROVENANCE = ("_source_uri", "_source_offset", "_raw_sha256", "_content_sha256", "_ingest_version")
HASH_COLUMNS = ("_raw_sha256", "_content_sha256")
CONTRACT_COLUMN = "_provenance_contract_version"
STAGING_SCHEMA = f"doc {BRONZE_RECORD_SCHEMA.simpleString()}, ingest_date_str string, _source_uri string, _source_offset long, " \
    "_raw_sha256 string, _content_sha256 string, _ingest_version string"
SMALL_FILE = 16 * 1024**2
TARGET_FILE = 64 * 1024**2
DAY_MS = 86_400_000
SMALL_BATCH_ROWS = 50_000


def iceberg_conf(config: EtlConfig) -> dict:
    jar = Path(os.environ.get("ICEBERG_RUNTIME_JAR", "/opt/iceberg/iceberg-spark-runtime-1.10.0.jar"))
    if not jar.is_file():
        raise InputError(f"Pinned Iceberg runtime is missing at {jar}")
    return {
        "spark.jars": str(jar),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.type": "hadoop",
        "spark.sql.catalog.lake.warehouse": (config.lake_dir.resolve() / "iceberg" / "warehouse").as_uri(),
        "spark.sql.catalog.lake.cache-enabled": "true",
        "spark.sql.ansi.enabled": "true",
    }


@contextmanager
def writer(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    with (root / "writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def generation(root: Path) -> dict:
    path = root / "generation.json"
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"generation": 0, "tables": {}, "checkpoint": {}, "as_of": {}, "replayed": []}


def _current(spark, name):
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, f"{NAMESPACE}.{name}"
    )
    snapshot = table.currentSnapshot()
    return table, snapshot.snapshotId() if snapshot is not None else None


@contextmanager
def _batch_execution(spark, rows):
    settings = {'spark.sql.adaptive.enabled': 'false',
                'spark.sql.optimizer.dynamicPartitionPruning.enabled': 'false',
                'spark.sql.shuffle.partitions': '1'}
    prior = {key: spark.conf.get(key) for key in settings} if rows <= SMALL_BATCH_ROWS else {}
    try:
        for key in prior:
            spark.conf.set(key, settings[key])
        yield
    finally:
        for key, value in prior.items():
            spark.conf.set(key, value)


def _snapshot_rows(spark, name):
    table, _ = _current(spark, name)
    snapshot = table.currentSnapshot()
    if snapshot is None:
        return 0
    summary = snapshot.summary()
    if (summary.get('total-records') is not None and summary.get('total-delete-files') is not None
            and int(summary.get('total-delete-files')) == 0):
        return int(summary.get('total-records'))
    return spark.table(f'{NAMESPACE}.{name}').count()


def _create_table(spark, name, schema):
    table = f"{NAMESPACE}.{name}"
    if spark.catalog.tableExists(table):
        return
    if name == SILVER:
        schema = schema.drop(*HASH_COLUMNS)
    schema.limit(0).createOrReplaceTempView("_table_schema")
    _, partition = TABLES[name]
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table}
        USING iceberg PARTITIONED BY (months({partition}))
        TBLPROPERTIES (
            'format-version'='2', 'write.merge.mode'='copy-on-write', 'write.update.mode'='copy-on-write',
            'write.delete.mode'='copy-on-write', 'write.target-file-size-bytes'='{TARGET_FILE}',
            'write.parquet.compression-codec'='zstd', 'write.parquet.compression-level'='6',
            'write.metadata.metrics.default'='counts'
        ) AS SELECT * FROM _table_schema
    """)


def _reset_unpublished(spark, root, prior, names=TABLES):
    bootstrap_path = root / "bootstrap.json"
    bootstrap = json.loads(bootstrap_path.read_text()) if bootstrap_path.exists() else {}
    for name in names:
        if not spark.catalog.tableExists(f"{NAMESPACE}.{name}"):
            if name in prior["tables"] or name in bootstrap:
                raise InputError(f"Missing Iceberg table {name}")
            continue
        table, head = _current(spark, name)
        if name in prior["tables"]:
            base = prior["tables"][name]["snapshot_id"]
        elif name in bootstrap:
            base = bootstrap[name]
        else:
            if head is None:
                table.newAppend().commit()
                _, head = _current(spark, name)
            if spark.table(f"{NAMESPACE}.{name}").limit(1).count():
                raise InputError(f"Missing rollback point for nonempty table {name}")
            bootstrap[name] = head
            atomic_json(bootstrap_path, bootstrap)
            base = head
        if base != head:
            spark.sql(f"CALL lake.system.set_current_snapshot('clickstream.{name}', {base}L)").collect()


def _ensure_table(spark, root, prior, name, frame):
    # The generation reset already verified published tables under the writer lock.
    if name in prior["tables"]:
        return
    existed = spark.catalog.tableExists(f"{NAMESPACE}.{name}")
    if not existed:
        _create_table(spark, name, frame)
        _reset_unpublished(spark, root, prior, (name,))


def _matches(columns, left, right):
    return " AND ".join(f"{left}.{key} <=> {right}.{key}" for key in columns)


def _merge(spark, name, source, *, delete=False):
    keys, _ = TABLES[name]
    target = f"{NAMESPACE}.{name}"
    # shortcut: one writer suits local batches; repartition by date for batches above 64 MiB.
    source = source.select(*spark.table(target).columns, *(('_delete',) if delete else ()))
    source.coalesce(1).createOrReplaceTempView("_changes")
    columns = [column for column in source.columns if column != "_delete"]
    same = _matches(columns, "t", "s")
    deletion = "WHEN MATCHED AND s._delete THEN DELETE" if delete else ""
    allowed = "NOT s._delete AND" if delete else ""
    insert = "AND NOT s._delete" if delete else ""
    assigned = ", ".join(f"t.{col} = s.{col}" for col in columns)
    values = ", ".join(f"s.{col}" for col in columns)
    spark.sql(f"""
        MERGE INTO {target} t USING _changes s ON {_matches(keys, "t", "s")}
        {deletion}
        WHEN MATCHED AND {allowed} NOT ({same}) THEN UPDATE SET {assigned}
        WHEN NOT MATCHED {insert} THEN INSERT ({", ".join(columns)}) VALUES ({values})
    """).collect()


def _small_rows(frame):
    rows, size = Counter(), 0
    # toLocalIterator otherwise launches a separate Spark job for every input partition.
    for index, row in enumerate(frame.coalesce(1).limit(10_001).toLocalIterator()):
        key = tuple(row)
        try:
            hash(key)
        except TypeError:
            return None
        size += len(pickle.dumps(key, protocol=5))
        if index >= 10_000 or size > 16 * 1024**2:
            return None
        rows[key] += 1
    return rows


def _same_rows(actual, expected):
    # Exact local multisets avoid a wide shuffle; larger/nested results retain distributed reconciliation.
    left = _small_rows(actual)
    right = _small_rows(expected.select(*actual.columns)) if left is not None else None
    if left is not None and right is not None:
        if left != right:
            raise InputError("Iceberg reconciliation failed")
        return right
    difference = actual.withColumn("_multiplicity", F.lit(1)).unionByName(
        expected.withColumn("_multiplicity", F.lit(-1))
    ).groupBy(*actual.columns).agg(F.sum("_multiplicity").alias("_difference"))
    if difference.filter("_difference != 0").limit(1).count():
        raise InputError("Iceberg reconciliation failed")


def _with_provenance(spark, config, contract, now, frame, checkpoint):
    """Restore derived hashes only for matched IDs, from a verified copy of their Bronze bytes."""
    present = set(HASH_COLUMNS) & set(frame.columns)
    if present:
        if present != set(HASH_COLUMNS):
            raise InputError("Incomplete stored Silver provenance")
        return frame if CONTRACT_COLUMN in frame.columns else frame.withColumn(CONTRACT_COLUMN, F.lit(contract.version))
    if CONTRACT_COLUMN not in frame.columns:
        raise InputError("Silver provenance has no normalization contract version")
    keys = ("event_id", "_source_uri", "_source_offset")
    references = frame.select(*keys, "_ingest_version", CONTRACT_COLUMN).orderBy("_source_uri", "_source_offset")
    restored, contracts = [], {}
    for uri, rows in groupby(references.toLocalIterator(), key=lambda row: row._source_uri):
        path = (config.lake_dir / uri).resolve()
        if not path.is_relative_to(config.bronze_dir.resolve()) or uri not in checkpoint:
            raise InputError("Unverified Silver Bronze provenance pointer")
        # A stable scratch copy prevents an unchecked reopen after verifying the archive SHA.
        try:
            with path.open('rb') as source, tempfile.TemporaryFile(dir=config.tmp_dir) as verified:
                digest = sha256()
                for chunk in iter(lambda: source.read(1024 * 1024), b''):
                    digest.update(chunk)
                    verified.write(chunk)
                if digest.hexdigest() != checkpoint[uri]['sha256']:
                    raise InputError("Bronze provenance SHA-256 mismatch")
                for row in rows:
                    offset = row._source_offset
                    if offset < 0:
                        raise InputError("Invalid Bronze provenance offset")
                    if offset:
                        verified.seek(offset - 1)
                        if verified.read(1) != b'\n':
                            raise InputError("Bronze provenance offset is not a record boundary")
                    verified.seek(offset)
                    raw = verified.readline().removesuffix(b'\n').removesuffix(b'\r')
                    version = row[CONTRACT_COLUMN]
                    if version not in contracts:
                        contracts[version] = Contract.load(version)
                    result = contracts[version].validate(parse_record(raw), now, repair=True)
                    doc = result.document
                    if not doc or doc['event_id'] != row.event_id or doc['ingested_at'] != row._ingest_version:
                        raise InputError("Bronze provenance does not match its Silver record")
                    restored.append((row.event_id, uri, offset, sha256(raw).hexdigest(), content_digest(doc)))
        except OSError as err:
            raise InputError(f"Cannot verify Bronze provenance: {err}") from err
    hashes = spark.createDataFrame(restored, 'event_id string, _source_uri string, _source_offset long, '
                                           '_raw_sha256 string, _content_sha256 string')
    return frame.join(hashes, list(keys), 'inner')


def _silver_changes(spark, config, root, contract, source, report, checkpoint, now, *, replay=False):
    silver = spark.table(f"{NAMESPACE}.{SILVER}")
    stored = silver.columns
    existing = silver.join(source.select("event_id"), "event_id", "left_semi")
    if not replay and report.get('duplicate_event_ids') == 0 and not existing.select('event_id').take(1):
        _, before = _current(spark, SILVER)
        source.select(*stored).coalesce(1).writeTo(f"{NAMESPACE}.{SILVER}").append()
        _, after = _current(spark, SILVER)
        observed = (spark.table(f"{NAMESPACE}.{SILVER}").limit(0) if before == after else
                    spark.read.format("iceberg").option("start-snapshot-id", before).option(
                        "end-snapshot-id", after).load(f"{NAMESPACE}.{SILVER}"))
        verified = _same_rows(observed.select(*stored), source.select(*stored))
        if verified is not None:
            day = stored.index('event_date')
            report['written_event_dates'] = sorted({row[day].isoformat() for row in verified})
        return source.select('event_id', 'session_id', 'event_type', 'order_id',
                             F.unix_millis('event_timestamp').alias('ts')).persist(StorageLevel.MEMORY_ONLY)
    existing = _with_provenance(spark, config, contract, now, existing, checkpoint).select(*source.columns)
    candidates = source.unionByName(existing)
    order = [F.col(c).desc() for c in ("_ingest_version", "ingest_date", "_source_offset", "_raw_sha256", "_source_uri",
                                      "_content_sha256")]
    by_version = Window.partitionBy("event_id", "_ingest_version").orderBy(*order)
    ranked = candidates.withColumn("_version_rank", F.row_number().over(by_version)).withColumn(
        "_version_winner", F.first("_content_sha256").over(by_version)
    ).persist()
    try:
        conflicts = ranked.filter(
            (F.col("_version_rank") > 1) & (F.col("_content_sha256") != F.col("_version_winner"))
        ).select("event_id", *PROVENANCE).distinct()
        with quarantine(root) as db:
            for row in conflicts.toLocalIterator():
                with (config.lake_dir / row["_source_uri"]).open("rb") as stream:
                    stream.seek(row["_source_offset"])
                    raw = stream.readline().removesuffix(b"\n").removesuffix(b"\r")
                if sha256(raw).hexdigest() != row["_raw_sha256"]:
                    raise InputError("Bronze changed while reading a conflicting event")
                reject(db, row["_source_uri"], row["_source_offset"], raw, row.asDict(),
                       "SAME_VERSION_CONFLICT", contract.version, verified=True)
                report["same_version_conflicts"] = report.get("same_version_conflicts", 0) + 1
        winners = ranked.filter("_version_rank = 1").withColumn(
            "_latest", F.row_number().over(Window.partitionBy("event_id").orderBy(*order))
        ).filter("_latest = 1").select(*source.columns).localCheckpoint(eager=True)
    finally:
        ranked.unpersist()
    changed = winners.exceptAll(existing).localCheckpoint(eager=True)
    old_values = existing.join(changed.select("event_id"), "event_id", "left_semi")
    affected = old_values.unionByName(changed).select(
        "event_id", "session_id", "event_type", "order_id", F.unix_millis("event_timestamp").alias("ts")
    ).localCheckpoint(eager=True)
    if affected.take(1):
        if replay or existing.take(1):
            _merge(spark, SILVER, changed)
        else:
            changed.select(*stored).coalesce(1).writeTo(f"{NAMESPACE}.{SILVER}").append()
        observed = spark.table(f"{NAMESPACE}.{SILVER}").select(*stored).join(
            winners.select("event_id"), "event_id", "left_semi"
        )
        _same_rows(observed, winners.select(*stored))
    for frame in (winners, changed):
        frame.unpersist()
    return affected


def _scoped_gold(spark, name, expected, scope):
    keys, part = TABLES[name]
    expected = expected.localCheckpoint(eager=False)
    try:
        table = f"{NAMESPACE}.{name}"
        current = scope(spark.table(table)).select(*expected.columns)
        local_rows = _small_rows(expected)
        if local_rows is None:
            stats = expected.groupBy(*keys).count().agg(
                F.coalesce(F.sum("count"), F.lit(0)).alias("rows"),
                F.coalesce(F.max("count"), F.lit(0)).alias("maximum"),
            ).first()
            row_count, maximum = stats.rows, stats.maximum
        else:
            positions = [expected.columns.index(key) for key in keys]
            identities = Counter()
            for row, count in local_rows.items():
                identities[tuple(row[index] for index in positions)] += count
            row_count, maximum = sum(local_rows.values()), max(identities.values(), default=0)
        if maximum > 1:
            raise InputError(f"Duplicate Gold keys in {name}")
        expected_dates = None if local_rows is None else {
            row[expected.columns.index(part)] for row in local_rows}
        iceberg, _ = _current(spark, name)
        transform = str(iceberg.spec().fields().get(0).transform())
        if transform not in ('month', 'identity'):
            raise InputError(f"Unsupported Gold partition transform {transform}")
        partition = F.trunc(F.col(part), 'month') if transform == 'month' else F.col(part)
        if expected_dates is None:
            touched = {row.value for row in expected.select(part).unionByName(current.select(part)).select(
                partition.alias('value')).distinct().collect()}
        else:
            touched = {row.value for row in current.select(part).select(partition.alias('value')).distinct().collect()}
            touched.update(value.replace(day=1) if value is not None and transform == 'month' else value
                           for value in expected_dates)
        if not touched:
            return row_count, expected_dates
        predicate = ' OR '.join(f'({_partition_predicate(part, transform, value)})' for value in touched)
        unchanged = spark.table(table).where(predicate).select(*expected.columns).join(
            current.select(*keys), list(keys), 'left_anti')
        replacement = unchanged.unionByName(expected).localCheckpoint(eager=True)
        try:
            replacement.coalesce(1).sortWithinPartitions(part).writeTo(table).option(
                'distribution-mode', 'none').overwrite(F.expr(predicate))
            _same_rows(spark.table(table).where(predicate).select(*expected.columns), replacement)
        finally:
            replacement.unpersist()
        return row_count, expected_dates
    finally:
        expected.unpersist()


def _impacted_days(bounds, touched):
    # UTC-day groups span <24h, so extrema exactly test intersection with an inclusive 24h window.
    return {key for key, (ms, _) in bounds.items()
            if any(row.minimum <= ms and row.maximum >= ms - DAY_MS for row in touched)}


def _gold(spark, config, root, prior, affected, now):
    silver = spark.table(f"{NAMESPACE}.{SILVER}").select(
        "event_id", "session_id", "event_type", "order_id", "currency", "event_timestamp", "_ingest_version",
        "user_id", "cart_cycle", "total_amount", "cart_value", "device_type", "utm_source", "event_date",
        "product_id", "items_json")
    currencies = {}
    pairs = silver.where("event_type IN ('checkout_completed', 'cart_abandon')").select(
        'event_type', 'currency').distinct().take(3)
    for row in pairs:
        if row.event_type in currencies and currencies[row.event_type] != row.currency:
            raise InputError("Cannot aggregate Gold money across currencies without conversion")
        currencies[row.event_type] = row.currency
    completed = silver.where("event_type = 'checkout_completed'")
    # A producer retry with a different event ID still represents one order.
    order_rank = Window.partitionBy("order_id").orderBy(F.desc("_ingest_version"), F.asc("event_id"))
    silver = silver.where("event_type != 'checkout_completed'").unionByName(
        completed.withColumn("_order_rank", F.row_number().over(order_rank)).where("_order_rank = 1").drop("_order_rank")
    )
    cached_windows = []
    enriched = None
    try:
        related = completed.join(affected.where("event_type = 'checkout_completed'").select("order_id").distinct(),
                                 "order_id", "left_semi")
        affected = affected.unionByName(related.select(
            *affected.columns[:-1], F.unix_millis("event_timestamp").alias("ts"))).persist(StorageLevel.MEMORY_ONLY)
        enriched = affected
        sessions = affected.select("session_id").distinct().persist(StorageLevel.MEMORY_ONLY)

        def scope_funnel(frame):
            return frame.join(sessions, "session_id", "left_semi")

        funnel = conversion_funnel(scope_funnel(silver), deterministic=True)
        _ensure_table(spark, root, prior, FUNNEL, funnel)
        try:
            funnel_count, funnel_days = _scoped_gold(spark, FUNNEL, funnel, scope_funnel)
            if funnel_days is None:
                funnel_dates = [row[0].isoformat() for row in funnel.select(
                    "event_date").distinct().orderBy("event_date").collect()]
            else:
                funnel_dates = sorted(day.isoformat() for day in funnel_days)
        finally:
            sessions.unpersist()

        fallback = config.target_date or (funnel_dates[-1] if funnel_dates else None)
        if not config.as_of_iso and not fallback and prior["as_of"]:
            fallback = max(prior["as_of"])
        as_of = parse_utc_timestamp(config.as_of_iso, fallback) if config.as_of_iso or fallback else now
        day = as_of.date()
        anchors = dict(prior["as_of"])
        anchors[day.isoformat()] = as_of.isoformat()
        touched = affected.select(F.to_date(F.timestamp_millis("ts")).alias("day"), "ts").groupBy("day").agg(
            F.min("ts").alias("minimum"), F.max("ts").alias("maximum")).collect()
        for row in touched:
            for new_day in (row.day, row.day + timedelta(days=1)):
                if new_day < day:
                    anchors.setdefault(new_day.isoformat(), parse_utc_timestamp(None, new_day.isoformat()).isoformat())

        bounds = {}
        # Revisit prior anchors whose inclusive rolling windows overlap changed old or new event times.
        for key, value in anchors.items():
            dt = parse_utc_timestamp(value)
            ms = int(dt.timestamp() * 1000)
            bounds[key] = (ms, dt)
        changed_days = _impacted_days(bounds, touched)
        changed_days.add(day.isoformat())
        for key in anchors.keys() - prior["as_of"].keys():
            changed_days.add(key)

        features = []
        for key in sorted(changed_days):
            window = silver.where(F.col("event_date").between(
                bounds[key][1].date() - timedelta(days=1), bounds[key][1].date())).persist(StorageLevel.MEMORY_ONLY)
            cached_windows.append(window)
            features.append(offline_features(window, bounds[key][1]))

        def scope_features(frame):
            return frame.where(F.col("as_of_date").isin(*(date.fromisoformat(key) for key in changed_days)))

        counts = []
        for name, frames in zip((USERS, PRODUCTS), zip(*features)):
            frame = reduce(DataFrame.unionByName, frames)
            _ensure_table(spark, root, prior, name, frame)
            counts.append(_scoped_gold(spark, name, frame, scope_features)[0])
        return anchors, dict(funnel_rows=funnel_count, user_feature_rows=counts[0], product_feature_rows=counts[1],
                             funnel_dates=funnel_dates, as_of_date=day.isoformat())
    finally:
        for window in cached_windows:
            window.unpersist()
        if enriched is not None:
            enriched.unpersist()


def _publish(spark, root, prior, *, checkpoint, anchors, replayed):
    tables = {}
    for name in TABLES:
        _, snapshot = _current(spark, name)
        directory = root / "warehouse" / "clickstream" / name / "metadata"
        version = int((directory / "version-hint.text").read_text())
        metadata = directory / f"v{version}.metadata.json"
        if json.loads(metadata.read_text())["current-snapshot-id"] != snapshot:
            raise InputError(f"Iceberg metadata does not match the head of {name}")
        tables[name] = {"snapshot_id": snapshot, "metadata_path": metadata.relative_to(root).as_posix()}
    manifest = {"generation": prior["generation"] + 1, "published_at": utc_now(), "tables": tables,
                "checkpoint": checkpoint, "as_of": anchors, "replayed": replayed}
    atomic_json(root / "generation.json", manifest)
    return manifest


def active_metrics(spark):
    count, total = 0, 0
    for name in TABLES:
        table, _ = _current(spark, name)
        snapshot = table.currentSnapshot()
        summary = snapshot.summary() if snapshot is not None else {}
        size, number = summary.get('total-files-size'), summary.get('total-data-files')
        if (size is None or number is None or summary.get('total-delete-files') is None
                or int(summary.get('total-delete-files')) != 0
                or int(size) >= SMALL_FILE):
            break
        # If their total is below the threshold, every active data file is necessarily small.
        count += int(number)
        total += int(size)
    else:
        return dict(active_data_file_count=count, active_data_bytes=total, small_active_data_file_count=count)
    files = [spark.table(f"{NAMESPACE}.{name}.files").where("content = 0").select("file_size_in_bytes")
             for name in TABLES]
    size = F.col("file_size_in_bytes")
    return reduce(DataFrame.unionByName, files).agg(
        F.count("*").alias("active_data_file_count"),
        F.coalesce(F.sum(size), F.lit(0)).alias("active_data_bytes"),
        F.count(F.when(size < SMALL_FILE, 1)).alias("small_active_data_file_count"),
    ).first().asDict()


def commit_generation(spark, config, root, prior, contract, staging, report, checkpoint, now, *,
                      replay_candidates=None, step="all", after_silver=None):
    with _batch_execution(spark, report['raw_rows']):
        started = perf_counter()
        if not prior["tables"]:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
        _reset_unpublished(spark, root, prior)
        if report['raw_rows'] <= SMALL_BATCH_ROWS:
            for name in prior['tables']:
                table, _ = _current(spark, name)
                if table.properties().get('write.metadata.metrics.default') != 'counts':
                    table.updateProperties().set('write.metadata.metrics.default', 'counts').commit()
        timings = {"catalog": (perf_counter() - started) * 1000}
        prepare_started = perf_counter()
        raw = spark.read.schema(STAGING_SCHEMA).json(str(staging))
        threshold = contract.rules["timestamp"]["late_threshold_ms"]
        source = normalize_silver(raw, threshold, *PROVENANCE, validated=True).withColumn(
            CONTRACT_COLUMN, F.lit(contract.version)).persist()
        try:
            _ensure_table(spark, root, prior, SILVER, source)
            if source.where("event_id IS NULL OR user_id IS NULL OR session_id IS NULL OR event_timestamp IS NULL "
                            "OR ingested_at IS NULL OR schema_version IS NULL OR source IS NULL OR event_type IS NULL "
                            "OR ingest_date IS NULL OR event_date IS NULL").take(1):
                raise InputError("Normalized Silver has missing required values")
            config.tmp_dir.mkdir(exist_ok=True)
            timings["silver_prepare"] = (perf_counter() - prepare_started) * 1000
            changes_started = perf_counter()
            affected = _silver_changes(spark, config, root, contract, source, report, checkpoint, now,
                                       replay=replay_candidates is not None)
            timings["silver_conflict_write"] = (perf_counter() - changes_started) * 1000
        finally:
            source.unpersist()
        try:
            summary_started = perf_counter()
            if after_silver:
                after_silver()
            b2s = {key: report[key] for key in ("input_files", "raw_rows", "quarantined_rows")}
            b2s["valid_rows_deduped"] = _snapshot_rows(spark, SILVER)
            b2s['written_event_dates'] = report.get('written_event_dates')
            if b2s['written_event_dates'] is None:
                b2s['written_event_dates'] = [row.day.isoformat() for row in affected.select(
                    F.to_date(F.timestamp_millis("ts")).alias("day")).distinct().orderBy("day").collect()]
            summary = {"step": step, "storage": "iceberg", "bronze_to_silver": b2s,
                       "timing_ms": {**timings, "silver_summary": (perf_counter() - summary_started) * 1000,
                                     "silver": (perf_counter() - started) * 1000}}
            if step == "bronze-to-silver":
                return summary
            started = perf_counter()
            anchors, summary["silver_to_gold"] = _gold(spark, config, root, prior, affected, now)
            summary["timing_ms"]["gold"] = (perf_counter() - started) * 1000
            started = perf_counter()
            summary["iceberg"] = active_metrics(spark)
            summary["timing_ms"]["metrics"] = (perf_counter() - started) * 1000
            recovered = []
            if replay_candidates:
                wanted = spark.createDataFrame(
                    [(key, eid, digest) for key, (eid, digest) in replay_candidates.items()],
                    "quarantine_id string, event_id string, _content_sha256 string",
                )
                observed = spark.table(f"{NAMESPACE}.{SILVER}").join(wanted.select('event_id'), 'event_id', 'left_semi')
                verified = _with_provenance(spark, config, contract, now, observed, checkpoint)
                matched = wanted.join(verified, ["event_id", "_content_sha256"], "left_semi")
                recovered = [[row.quarantine_id, contract.version] for row in matched.orderBy("quarantine_id").collect()]
                summary["recovered"] = [key for key, _ in recovered]
            started = perf_counter()
            manifest = _publish(spark, root, prior, checkpoint=checkpoint, anchors=anchors,
                                replayed=[*prior["replayed"], *recovered])
            summary["timing_ms"]["generation"] = (perf_counter() - started) * 1000
            summary["iceberg"]["generation"] = manifest["generation"]
            return summary
        finally:
            affected.unpersist()


def run_iceberg(spark, config, index=None, version=DEFAULT_VERSION, step="all", *, after_silver=None):
    root = config.lake_dir / "iceberg"
    now = parse_utc_timestamp(config.as_of_iso)
    with writer(root), tempfile.TemporaryDirectory(prefix="staging-", dir=root) as temp:
        prior = generation(root)
        staging = Path(temp) / "valid.jsonl"
        try:
            contract = Contract.load(version)
        except (OSError, ValueError, KeyError) as err:
            atomic_json(root / "dq-report.json", {"status": "FAILED", "contract_version": version, "error": str(err)})
            raise InputError(f"Could not load contract {version}") from err
        started = perf_counter()
        checkpoint, report = stage_bronze(config, root, index, contract, now, prior["checkpoint"], staging)
        validation_ms = (perf_counter() - started) * 1000
        try:
            summary = commit_generation(spark, config, root, prior, contract, staging, report, checkpoint,
                                        now, step=step, after_silver=after_silver)
            summary["timing_ms"]["bronze_validation"] = validation_ms
            return summary
        except Exception as err:
            report.update(status="FAILED", error=str(err))
            raise
        finally:
            atomic_json(root / "dq-report.json", report)


def _partition_predicate(part, transform, value):
    if transform == 'month':
        end = date(value.year + (value.month == 12), value.month % 12 + 1, 1)
        return f"{part} >= DATE '{value.isoformat()}' AND {part} < DATE '{end.isoformat()}'"
    return f"{part} = DATE '{value.isoformat()}'"


def compact(spark, config):
    root = config.lake_dir / "iceberg"
    with writer(root):
        prior = generation(root)
        if not prior["generation"]:
            raise InputError("Compaction requires a published generation")
        _reset_unpublished(spark, root, prior)
        before = active_metrics(spark)
        rewritten = 0
        for name, (_, part) in TABLES.items():
            table = f"{NAMESPACE}.{name}"
            iceberg, _ = _current(spark, name)
            field = iceberg.spec().fields().get(0)
            transform = str(field.transform())
            if transform not in ('identity', 'month'):
                raise InputError(f"Unsupported compaction partition transform {transform}")
            eligible = spark.table(f"{table}.files").filter(
                (F.col("content") == 0) & (F.col("file_size_in_bytes") < SMALL_FILE)
            ).groupBy(F.col(f"partition.{field.name()}").alias("value")).count().where("count >= 4")
            partitions = [row.value for row in eligible.collect()]
            for value in sorted(partitions):
                if transform == 'month':
                    value = date(1970 + value // 12, value % 12 + 1, 1)
                predicate = _partition_predicate(part, transform, value)
                result = spark.sql(f"""
                    CALL lake.system.rewrite_data_files(
                        table => 'clickstream.{name}', strategy => 'binpack',
                        options => map('target-file-size-bytes', '{TARGET_FILE}', 'min-file-size-bytes', '{SMALL_FILE}',
                                       'min-input-files', '4', 'max-concurrent-file-group-rewrites', '1'),
                        where => "{predicate}"
                    )
                """).first()
                rewritten += result.rewritten_data_files_count
            if partitions:
                snapshot = prior["tables"][name]["snapshot_id"]
                _same_rows(spark.table(table), spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot}"))
        metrics = active_metrics(spark)
        manifest = prior
        if rewritten:
            manifest = _publish(spark, root, prior, checkpoint=prior["checkpoint"], anchors=prior["as_of"],
                                replayed=prior["replayed"])
        return {"storage": "iceberg", "step": "compact", "before": before,
                "rewritten_data_files": rewritten, "iceberg":
                {**metrics, "generation": manifest["generation"]}}
