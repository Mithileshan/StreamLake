"""Spark schema for the StreamLake event envelope."""
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.schemas.constants import *  # noqa: F401,F403 (re-exported for Spark jobs)

PAYLOAD_SCHEMA = StructType(
    [
        StructField("amount_cents", LongType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("currency", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("shipment_id", StringType(), True),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("emitted_at", StringType(), True),
        StructField("schema_version", IntegerType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("payload", PAYLOAD_SCHEMA, True),
    ]
)
