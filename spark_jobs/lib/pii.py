"""PII protection: pseudonymise (hash), mask, generalise, drop."""
from pyspark.sql import functions as F


def hash_pii(col, salt):
    """Same input -> same token (joins still work); irreversible without the salt."""
    c = F.lower(F.trim(F.col(col)))
    return F.when(c.isNull(), None).otherwise(F.sha2(F.concat(F.lit(salt), c), 256))


def mask_email(col):
    """john.doe@gmail.com -> j***@gmail.com"""
    return F.regexp_replace(F.col(col), r"(?<=^.)[^@]*(?=@)", "***")


def mask_phone(col):
    """(416) 555-0199 -> ***-***-0199"""
    digits = F.regexp_replace(F.col(col), r"\D", "")
    return F.when(F.col(col).isNull(), None).otherwise(
        F.concat(F.lit("***-***-"), F.substring(digits, -4, 4)))


def postal_fsa(col):
    """M5V 2T6 -> M5V (first 3 chars = region; generalisation, not identity)"""
    return F.upper(F.substring(F.regexp_replace(F.col(col), r"\s", ""), 1, 3))


PII_COLS = ["full_name", "email", "phone", "street_address", "postal_code"]


def mask_customers(df, salt):
    return (df
            .withColumn("customer_key", hash_pii("email", salt))
            .withColumn("email_masked", mask_email("email"))
            .withColumn("phone_masked", mask_phone("phone"))
            .withColumn("region_fsa", postal_fsa("postal_code"))
            .drop(*PII_COLS))