from datetime import datetime
from lib.transforms import transform_demand, count_bad_demand, changed_rows

SCHEMA = "Date string, Hour string, `Market Demand` string, `Ontario Demand` string"
def raw(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)

def test_hour_1_is_midnight_est_and_5am_utc(spark):
    r = transform_demand(raw(spark, [("2026-11-30", "1", "18000", "16000")])).first()
    assert r.interval_start_est == datetime(2026, 11, 30, 0, 0)
    assert r.interval_start_utc == datetime(2026, 11, 30, 5, 0)

def test_hour_24_crosses_midnight_in_utc(spark):
    r = transform_demand(raw(spark, [("2026-11-30", "24", "18000", "16000")])).first()
    assert r.interval_start_est == datetime(2026, 11, 30, 23, 0)
    assert r.interval_start_utc == datetime(2026, 12, 1, 4, 0)

def test_hash_ignores_key_but_detects_value_change(spark):
    rows = transform_demand(raw(spark, [
        ("2026-11-30", "1", "18000", "16000"),
        ("2026-11-30", "2", "18000", "16000"),   # same values, other key -> same hash
        ("2026-11-30", "3", "18000", "16001"),   # value changed -> different hash
    ])).orderBy("delivery_hour").collect()
    assert rows[0].row_hash == rows[1].row_hash
    assert rows[0].row_hash != rows[2].row_hash

def test_null_positions_do_not_collide(spark):
    a = transform_demand(raw(spark, [("2026-11-30", "1", None, "5")])).first().row_hash
    b = transform_demand(raw(spark, [("2026-11-30", "1", "5", None)])).first().row_hash
    assert a != b

def test_dq_counts_bad_hours_and_null_demand(spark):
    df = transform_demand(raw(spark, [
        ("2026-11-30", "0", "1", "1"), ("2026-11-30", "25", "1", "1"),
        ("2026-11-30", "5", "1", None), ("2026-11-30", "6", "1", "1")]))
    assert count_bad_demand(df) == 3

def test_anti_join_keeps_only_new_or_changed(spark):
    tgt = transform_demand(raw(spark, [("2026-11-30", "17", "18900", "18900"),
                                       ("2026-11-30", "18", "19575", "19575")]))
    src = transform_demand(raw(spark, [
        ("2026-11-30", "17", "18900", "18900"),   # unchanged -> dropped
        ("2026-11-30", "18", "19610", "19610"),   # changed   -> kept
        ("2026-12-01", "2",  "16100", "16100")])) # new       -> kept
    got = sorted((str(r.delivery_date), r.delivery_hour) for r in changed_rows(src, tgt).collect())
    assert got == [("2026-11-30", 18), ("2026-12-01", 2)]