from unittest.mock import patch
from types import SimpleNamespace

import pytest
from pyspark.sql import functions as F

from etl import iceberg_lake as lake
from etl.config import EtlConfig
from etl.lake_input import InputError
from test_phase8_contract import view
from test_phase8_lake import archive, spark_for


AS_OF = '2026-01-10T12:00:00Z'


def test_monthly_layout_preserves_days_and_reconstructs_provenance_fail_closed(tmp_path):
    index = tmp_path / 'index.json'
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    original = view(event_timestamp='2026-01-02T00:01:00Z', ingested_at='2026-01-10T00:01:01Z')
    archive(tmp_path, index, '2026-01-10', [original, view(event_id='evt_other_day_01',
                                session_id='other_day', event_timestamp='2026-01-03T00:01:00Z',
                                ingested_at='2026-01-10T00:01:01Z')])
    spark = spark_for(config)
    try:
        from etl.bronze_to_silver import BRONZE_RECORD_SCHEMA, normalize_silver
        from etl.contract import Contract
        from etl.config import parse_utc_timestamp
        from etl.lake_input import stage_record
        from test_phase8_lake import payment
        validated = tmp_path / 'validated-normalization.jsonl'
        with validated.open('w') as stream:
            for record in (view(payload={'product_id': 'product', 'category': 'category', 'price': '9999999999999999.99'}), payment(99)):
                doc = Contract.load('1.0').validate(record, parse_utc_timestamp(AS_OF)).document
                assert doc is not None
                stage_record(stream, doc, 'bronze/source.jsonl', 0, '0' * 64, '2026-01-10')
        raw = spark.read.schema(lake.STAGING_SCHEMA).json(str(validated)).withColumn(
            'doc', F.from_json('raw_json', BRONZE_RECORD_SCHEMA))
        lake._same_rows(normalize_silver(raw, 300_000, *lake.PROVENANCE, validated=True),
                        normalize_silver(raw, 300_000, *lake.PROVENANCE))
        lake.run_iceberg(spark, config, index)
        table, _ = lake._current(spark, lake.SILVER)
        assert str(table.spec().fields().get(0).transform()) == 'month'
        frame = spark.table(f'{lake.NAMESPACE}.{lake.SILVER}')
        assert frame.select('event_date').distinct().count() == 2
        assert frame.count() == 2
        assert '_raw_sha256' not in frame.columns and '_content_sha256' not in frame.columns
        assert frame.select('_provenance_contract_version').distinct().first()[0] == '1.0'
        prior = lake.generation(tmp_path / 'iceberg')
        from etl.contract import Contract
        from etl.config import parse_utc_timestamp
        from etl.lake_input import content_digest
        now = parse_utc_timestamp(AS_OF)
        only_original = frame.where("event_id = 'evt_12345678'")
        # Hydrate with the stored 1.0 contract even if a later job requests a different one.
        hydrated = lake._with_provenance(spark, config, SimpleNamespace(version='2.0'), now,
                                        only_original, prior['checkpoint']).first()
        expected = Contract.load('1.0').validate(original, now).document
        assert hydrated['_content_sha256'] == content_digest(expected)
        with pytest.raises(InputError, match='record boundary'):
            lake._with_provenance(spark, config, Contract.load('1.0'), now,
                                 only_original.withColumn('_source_offset', F.lit(1).cast('long')), prior['checkpoint'])
        with pytest.raises(InputError, match='Unverified'):
            lake._with_provenance(spark, config, Contract.load('1.0'), now,
                                 only_original.withColumn('_source_uri', F.lit('/etc/passwd')), prior['checkpoint'])
        # A different business payload at the same version must still quarantine the loser.
        conflicting = dict(original, session_id='conflicting_session')
        archive(tmp_path, index, '2026-01-10', [conflicting])
        lake.run_iceberg(spark, config, index)
        assert spark.table(f'{lake.NAMESPACE}.{lake.SILVER}').count() == 2
        import sqlite3
        with sqlite3.connect(tmp_path / 'iceberg/quarantine.sqlite3') as db:
            assert db.execute("SELECT count(*) FROM quarantine WHERE reason_code='SAME_VERSION_CONFLICT'").fetchone()[0] == 1
        published = lake.generation(tmp_path / 'iceberg')
        # Existing-ID hydration must reject an old archive whose declared SHA did not change.
        archive(tmp_path, index, '2026-01-10', [dict(original, ingested_at='2026-01-10T00:03:00Z')])
        pointer = spark.table(f'{lake.NAMESPACE}.{lake.SILVER}').where("event_id = 'evt_12345678'").first()
        referenced = tmp_path / pointer['_source_uri']
        referenced.write_bytes(referenced.read_bytes().replace(b'00:01:01', b'00:01:02'))
        with pytest.raises(InputError, match='SHA-256'):
            lake.run_iceberg(spark, config, index)
        assert lake.generation(tmp_path / 'iceberg') == published
        assert published['generation'] > prior['generation']
    finally:
        spark.stop()


def test_stage_counts_duplicate_valid_ids_without_losing_rows(tmp_path):
    from etl.contract import Contract
    from etl.config import parse_utc_timestamp
    from etl.lake_input import stage_bronze
    index = tmp_path / 'index.json'
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    archive(tmp_path, index, '2026-01-10', [view(), view(), view(event_id='evt_unique_other_01')])
    root = tmp_path / 'iceberg'
    root.mkdir()
    staging = tmp_path / 'staged.jsonl'
    _, report = stage_bronze(config, root, index, Contract.load('1.0'), parse_utc_timestamp(AS_OF), {}, staging)
    assert report['duplicate_event_ids'] == 1
    assert len(staging.read_bytes().splitlines()) == 3


def test_small_exact_reconciliation_is_bounded_and_keeps_money_nulls_and_precision():
    from collections import Counter
    from datetime import datetime
    from decimal import Decimal
    from unittest.mock import Mock
    from etl.iceberg_lake import _small_rows
    row = ('id', Decimal('9999999999999999.99'), None, datetime(2026, 1, 1, microsecond=1))
    frame = Mock()
    frame.coalesce.return_value = frame
    frame.limit.return_value = frame
    frame.toLocalIterator.return_value = iter([row, row])
    assert _small_rows(frame) == Counter({row: 2})
    frame.toLocalIterator.return_value = iter([('id', Decimal('9999999999999999.98'), None, row[-1])])
    assert _small_rows(frame) != Counter({row: 1})
    frame.toLocalIterator.return_value = iter([(i,) for i in range(10_001)])
    assert _small_rows(frame) is None

    frame.toLocalIterator.return_value = iter([('x' * (16 * 1024**2 + 1),)])
    assert _small_rows(frame) is None
    frame.toLocalIterator.return_value = iter([(['nested'],)])
    assert _small_rows(frame) is None


def test_same_bronze_pointer_with_new_contract_content_has_deterministic_winner(tmp_path):
    from etl.contract import Contract
    from etl.config import parse_utc_timestamp
    from etl.lake_input import content_digest
    index = tmp_path / 'index.json'
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    original = view()
    archive(tmp_path, index, '2026-01-10', [original])
    now, contract = parse_utc_timestamp(AS_OF), Contract.load('1.0')
    spark = spark_for(config)
    try:
        lake.run_iceberg(spark, config, index)
        prior = lake.generation(tmp_path / 'iceberg')
        physical = spark.table(f'{lake.NAMESPACE}.{lake.SILVER}')
        full = lake._with_provenance(spark, config, contract, now, physical, prior['checkpoint'])
        original_doc = contract.validate(original, now).document
        old_digest = content_digest(original_doc)
        for i in range(100):
            future = dict(original_doc, session_id=f'future_normalizer_{i}')
            new_digest = content_digest(future)
            if new_digest < old_digest:
                break
        else:
            pytest.fail('Could not prepare a lower deterministic content digest')
        source = full.withColumn('session_id', F.lit(future['session_id'])).withColumn(
            '_content_sha256', F.lit(new_digest)).withColumn(lake.CONTRACT_COLUMN, F.lit('future-2'))
        for partitions in (1, 2):
            affected = lake._silver_changes(spark, config, tmp_path / 'iceberg', SimpleNamespace(version='future-2'),
                                           source.repartition(partitions), {}, prior['checkpoint'], now)
            affected.unpersist()
            assert spark.table(f'{lake.NAMESPACE}.{lake.SILVER}').first().session_id == original['session_id']
        assert lake.generation(tmp_path / 'iceberg') == prior
    finally:
        spark.stop()


def test_existing_daily_full_provenance_table_stays_compatible(tmp_path):
    index = tmp_path / 'index.json'
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    archive(tmp_path, index, '2026-01-10', [view()])
    spark = spark_for(config)
    create = lake._create_table

    def legacy_create(session, name, schema):
        if name != lake.SILVER or session.catalog.tableExists(f'{lake.NAMESPACE}.{name}'):
            return create(session, name, schema)
        schema.drop('_provenance_contract_version').limit(0).createOrReplaceTempView('_legacy_schema')
        session.sql(f'''CREATE TABLE {lake.NAMESPACE}.{name} USING iceberg PARTITIONED BY (event_date)
                    TBLPROPERTIES ('format-version'='2') AS SELECT * FROM _legacy_schema''')

    try:
        with patch('etl.iceberg_lake._create_table', side_effect=legacy_create):
            lake.run_iceberg(spark, config, index)
        archive(tmp_path, index, '2026-01-10', [view(event_id='evt_legacy_new_01', session_id='legacy_new')])
        lake.run_iceberg(spark, config, index)
        frame = spark.table(f'{lake.NAMESPACE}.{lake.SILVER}')
        assert frame.count() == 2
        assert {'_raw_sha256', '_content_sha256'} <= set(frame.columns)
        table, _ = lake._current(spark, lake.SILVER)
        assert str(table.spec().fields().get(0).transform()) == 'identity'
    finally:
        spark.stop()


def test_large_exact_reconciliation_checks_rows_beyond_local_limit(tmp_path):
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    spark = spark_for(config)
    try:
        context = spark.sparkContext
        context.setJobGroup('small-reconciliation', 'one bounded reconciliation action')
        assert sum(lake._small_rows(spark.range(100, numPartitions=8)).values()) == 100
        assert len(context.statusTracker().getJobIdsForGroup('small-reconciliation')) == 1
        context.setLocalProperty('spark.jobGroup.id', None)
        actual = spark.range(10_001)
        lake._same_rows(actual, actual)
        changed = actual.withColumn('id', F.when(F.col('id') == 10_000, F.lit(-1)).otherwise(F.col('id')))
        with pytest.raises(InputError, match='reconciliation'):
            lake._same_rows(actual, changed)
    finally:
        spark.stop()
