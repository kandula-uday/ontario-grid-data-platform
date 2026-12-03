from lib.pii import mask_customers, PII_COLS

COLS = "customer_id string, full_name string, email string, phone string, street_address string, postal_code string, monthly_kwh int"
ROW = ("c1", "John Doe", "John.Doe@Gmail.com ", "(416) 555-0199", "1 King St W", "m5v 2t6", 750)


def masked(spark, rows, salt="s1"):
    return mask_customers(spark.createDataFrame(rows, COLS), salt).collect()


def test_no_raw_pii_columns_survive(spark):
    r = masked(spark, [ROW])[0].asDict()
    assert not set(PII_COLS) & set(r)


def test_masks_and_generalises(spark):
    r = masked(spark, [ROW])[0]
    assert r.email_masked == "J***@Gmail.com "
    assert r.phone_masked == "***-***-0199"
    assert r.region_fsa == "M5V"


def test_hash_is_deterministic_and_case_insensitive(spark):
    other = ("c2", "J D", "john.doe@gmail.com", None, None, None, 1)
    a, b = masked(spark, [ROW, other])
    assert a.customer_key == b.customer_key


def test_different_salt_gives_different_token(spark):
    assert masked(spark, [ROW], "s1")[0].customer_key != masked(spark, [ROW], "s2")[0].customer_key


def test_nulls_stay_null(spark):
    r = masked(spark, [("c3", None, None, None, None, None, 0)])[0]
    assert r.customer_key is None and r.phone_masked is None