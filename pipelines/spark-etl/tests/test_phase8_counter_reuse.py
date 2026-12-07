"""Counter metadata reuse preserves monthly and legacy daily Gold scopes."""

from decimal import Decimal

import pytest

from etl.config import EtlConfig
from etl.iceberg_lake import NAMESPACE
from test_phase8_lake import AS_OF, spark_for


@pytest.mark.parametrize("identity", [False, True])
@pytest.mark.parametrize("distributed", [False, True])
def test_scoped_gold_reuses_counter_dates_and_keeps_current_only_partitions(tmp_path, distributed, identity):
    from contextlib import nullcontext
    from datetime import date
    from unittest.mock import patch
    import etl.iceberg_lake as lake
    config = EtlConfig(tmp_path, 'local[2]', '1024m', 2, 300_000, None, None, AS_OF)
    spark = spark_for(config)
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
        schema = 'user_id string, as_of_date date, amount decimal(18,2)'
        seed_rows = [
            ('replace', date(2026, 1, 3), Decimal('1.00')),
            ('delete', date(2026, 3, 5), Decimal('2.00')),
            ('keep_january', date(2026, 1, 7), Decimal('9999999999999999.99')),
            ('keep_march', date(2026, 3, 15), None),
            ('keep_april', date(2026, 4, 1), Decimal('5.00')),
        ]
        seed = spark.createDataFrame(seed_rows, schema)
        table = f'{NAMESPACE}.{lake.USERS}'
        lake._create_table(spark, lake.USERS, seed)
        if identity:
            spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD months(as_of_date) WITH as_of_date")
        seed.coalesce(1).writeTo(table).append()
        expected_rows = [('replace', date(2026, 1, 3), Decimal('12.34')),
                         ('new', date(2026, 2, 1), Decimal('56.78'))]
        expected = spark.createDataFrame(expected_rows, schema)
        bounded_dates = {date(2026, 1, 3), date(2026, 2, 1)}
        context = patch('etl.iceberg_lake._small_rows', return_value=None) if distributed else nullcontext()
        with context:
            count, dates = lake._scoped_gold(spark, lake.USERS, expected,
                                            lambda frame: frame.where("user_id IN ('replace', 'delete')"))
            assert count == 2 and dates == (None if distributed else bounded_dates)
            observed = {tuple(row) for row in spark.table(table).collect()}
            assert observed == set(expected_rows + seed_rows[2:])
            # The expected side is empty: January/February must still be deleted through current scope.
            count, dates = lake._scoped_gold(spark, lake.USERS, expected.limit(0),
                                            lambda frame: frame.where("user_id IN ('replace', 'new')"))
            assert count == 0 and dates == (None if distributed else set())
            assert {tuple(row) for row in spark.table(table).collect()} == set(seed_rows[2:])
            before = lake._current(spark, lake.USERS)[1]
            count, dates = lake._scoped_gold(spark, lake.USERS, expected.limit(0),
                                            lambda frame: frame.where("user_id = 'absent'"))
            assert count == 0 and dates == (None if distributed else set())
            assert lake._current(spark, lake.USERS)[1] == before
            # Keep the existing null-partition failure before any overwrite/publication.
            invalid = spark.createDataFrame([('invalid', None, Decimal('1.00'))], schema)
            with pytest.raises(AttributeError):
                lake._scoped_gold(spark, lake.USERS, invalid, lambda frame: frame.where("user_id = 'absent'"))
            assert lake._current(spark, lake.USERS)[1] == before
    finally:
        spark.stop()
