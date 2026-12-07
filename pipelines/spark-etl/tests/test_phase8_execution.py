"""Small-batch settings and reconciliation must retain exact large-batch semantics."""
from unittest.mock import Mock
import pytest
from etl import iceberg_lake as lake


@pytest.mark.parametrize('rows', [50_000, 50_001])
def test_small_batch_settings_are_bounded_and_restored_on_failure(rows):
    values = {'spark.sql.adaptive.enabled': 'true',
              'spark.sql.optimizer.dynamicPartitionPruning.enabled': 'true',
              'spark.sql.shuffle.partitions': '2'}
    original = dict(values)
    spark = Mock()
    spark.conf.get.side_effect = lambda key: values[key]
    spark.conf.set.side_effect = lambda key, value: values.update({key: value})
    with pytest.raises(RuntimeError, match='injected'):
        with lake._batch_execution(spark, rows):
            assert values == ({**dict.fromkeys(list(values)[:2], 'false'),
                              'spark.sql.shuffle.partitions': '1'} if rows <= 50_000 else original)
            raise RuntimeError('injected')
    assert values == original


def test_snapshot_count_falls_back_for_row_level_delete_files():
    spark, table, snapshot = Mock(), Mock(), Mock()
    table.currentSnapshot.return_value = snapshot
    snapshot.summary.return_value = {'total-records': '12', 'total-delete-files': '0'}
    from unittest.mock import patch
    with patch.object(lake, '_current', return_value=(table, 1)):
        assert lake._snapshot_rows(spark, lake.SILVER) == 12
        spark.table.assert_not_called()
        snapshot.summary.return_value = {'total-records': '12', 'total-delete-files': '1'}
        spark.table.return_value.count.return_value = 10
        assert lake._snapshot_rows(spark, lake.SILVER) == 10


def test_cached_gold_reconciliation_aligns_columns_and_preserves_retained_money(tmp_path):
    from datetime import date
    from decimal import Decimal
    from etl.config import EtlConfig
    from test_phase8_lake import AS_OF, spark_for
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    spark = spark_for(config)
    try:
        spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {lake.NAMESPACE}')
        schema = 'user_id string, amount decimal(18,2), as_of_date date'
        seed_rows = [('replace', Decimal('1.00'), date(2026, 1, 3)),
                     ('keep', Decimal('9999999999999999.99'), date(2026, 1, 7))]
        seed = spark.createDataFrame(seed_rows, schema)
        lake._create_table(spark, lake.USERS, seed)
        table = f'{lake.NAMESPACE}.{lake.USERS}'
        seed.writeTo(table).append()
        expected_rows = [('replace', Decimal('12.34'), date(2026, 1, 3))]
        expected = spark.createDataFrame(expected_rows, schema)
        count, _ = lake._scoped_gold(spark, lake.USERS, expected,
                                     lambda frame: frame.where("user_id = 'replace'"))
        assert count == 1
        assert {tuple(row) for row in spark.table(table).select(*expected.columns).collect()} == set(expected_rows + seed_rows[1:])
    finally:
        spark.stop()


def test_active_metrics_match_current_iceberg_files_metadata(tmp_path):
    from datetime import date
    from etl.config import EtlConfig
    from test_phase8_lake import AS_OF, spark_for
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    spark = spark_for(config)
    try:
        spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {lake.NAMESPACE}')
        sizes = []
        for name, (_, part) in lake.TABLES.items():
            frame = spark.createDataFrame([(1, date(2026, 1, 3)), (2, date(2026, 2, 4))], f'id long, {part} date')
            lake._create_table(spark, name, frame)
            frame.coalesce(1).writeTo(f'{lake.NAMESPACE}.{name}').append()
            sizes.extend(row[0] for row in spark.table(f'{lake.NAMESPACE}.{name}.files').where('content = 0')
                         .select('file_size_in_bytes').collect())
        assert lake.active_metrics(spark) == dict(active_data_file_count=len(sizes), active_data_bytes=sum(sizes),
                                                  small_active_data_file_count=sum(s < lake.SMALL_FILE for s in sizes))
    finally:
        spark.stop()


def test_active_metrics_uses_complete_small_snapshot_totals_without_scanning():
    from unittest.mock import patch
    spark, table, snapshot = Mock(), Mock(), Mock()
    table.currentSnapshot.return_value = snapshot
    snapshot.summary.return_value = {'total-files-size': '100', 'total-data-files': '2', 'total-delete-files': '0'}
    with patch.object(lake, '_current', return_value=(table, 1)):
        assert lake.active_metrics(spark) == dict(active_data_file_count=8, active_data_bytes=400,
                                                  small_active_data_file_count=8)
        table.newScan.assert_not_called()


@pytest.mark.parametrize('event_ts,ingested_ts,lag', [
    ('1969-12-31T23:59:59.999500Z', '1970-01-01T00:00:00.000500Z', 1),
    ('1970-01-01T00:00:00.000500Z', '1969-12-31T23:59:59.999500Z', -1),
])
def test_validated_projection_keeps_final_iceberg_millisecond_semantics(tmp_path, event_ts, ingested_ts, lag):
    import json
    from pyspark.sql import functions as F
    from etl.config import EtlConfig
    from etl.bronze_to_silver import normalize_silver
    from test_phase8_lake import AS_OF, spark_for
    from test_phase8_contract import view
    path = tmp_path / 'staged.jsonl'
    path.write_text(json.dumps({'doc': view(event_timestamp=event_ts, ingested_at=ingested_ts),
                                'ingest_date_str': '1970-01-01'}) + '\n')
    spark = spark_for(EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF))
    try:
        raw = spark.read.schema(lake.STAGING_SCHEMA).json(str(path))
        expected = normalize_silver(raw, 300_000).withColumn(
            'ingestion_lag_ms', F.unix_millis('ingested_at') - F.unix_millis('event_timestamp')).withColumn(
            'is_late_event', F.col('ingestion_lag_ms') > 300_000)
        actual = normalize_silver(raw, 300_000, validated=True)
        assert actual.first().ingestion_lag_ms == lag
        lake._same_rows(actual, expected)
    finally:
        spark.stop()
