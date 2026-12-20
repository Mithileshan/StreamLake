"""Spark Structured Streaming jobs for StreamLake.

Pipeline: Kafka -> Bronze (raw Delta) -> Silver (validated/deduplicated Delta with
late-event classification) -> Gold (idempotent event-time window aggregates).
Every layer uses a Delta checkpoint and an idempotent write keyed by Kafka coordinates
(quarantine), event_id (Silver) or aggregate key (Gold), so a restarted or replayed
batch does not create duplicate business records.
"""
from datetime import timedelta
import os
import uuid

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from src.schemas.constants import (
    AMOUNT_EVENTS,
    DEFAULT_CHANNEL,
    EVENT_TYPES,
    ORDER_EVENTS,
    PRODUCT_EVENTS,
    SESSION_EVENTS,
    SUPPORTED_SCHEMA_VERSIONS,
)
from src.schemas.events import EVENT_SCHEMA

DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.1"
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"
AWS_SDK = "com.amazonaws:aws-java-sdk-bundle:1.12.262"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
SALES_EVENTS = ("order_created", "payment_captured", "refund_issued", "shipment_created")
_SILVER_FAILURE_INJECTED = False


def build_spark(cfg):
    builder = (
        SparkSession.builder.appName("streamlake")
        .master(cfg.spark_master)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", cfg.s3_endpoint)
        .config("spark.hadoop.fs.s3a.endpoint.region", cfg.s3_region)
        .config("spark.hadoop.fs.s3a.access.key", cfg.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.s3_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
        .config("spark.hadoop.fs.s3a.connection.timeout", "5000")
        .config("spark.delta.logStore.class", "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[HADOOP_AWS, AWS_SDK, KAFKA_PACKAGE]).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def delta_exists(spark, path):
    try:
        return DeltaTable.isDeltaTable(spark, path)
    except Exception:
        return False


def upsert(spark, df, path, condition, partition_by=None):
    if df.limit(1).count() == 0:
        return 0
    if not delta_exists(spark, path):
        writer = df.write.format("delta").mode("append")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path)
        return df.count()
    table = DeltaTable.forPath(spark, path)
    table.alias("t").merge(df.alias("s"), condition).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    return df.count()


# --------------------------------------------------------------------------- Bronze
def start_bronze(spark, cfg, *, processing_time=None, max_offsets=None):
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
    )
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    raw = reader.load()
    df = raw.select(
        F.col("topic").alias("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("raw_value"),
    ).withColumn("ingestion_time", F.current_timestamp()).withColumn(
        "ingestion_date", F.to_date("ingestion_time")
    )
    writer = (
        df.writeStream.format("delta")
        .option("checkpointLocation", cfg.checkpoint("bronze"))
        .outputMode("append")
        .partitionBy("ingestion_date")
    )
    if processing_time:
        writer = writer.trigger(processingTime=processing_time)
    else:
        writer = writer.trigger(availableNow=True)
    return writer.start(cfg.path("bronze"))


def run_bronze(spark, cfg):
    query = start_bronze(spark, cfg)
    query.awaitTermination()
    return query


# --------------------------------------------------------------------------- Silver
def reason_expression(j):
    # Spark permissive from_json yields null fields for malformed payloads; detect a
    # structurally empty parse as malformed JSON before reporting missing fields.
    unparseable = j.isNull() | (
        j.event_id.isNull() & j.event_type.isNull() & j.event_time.isNull() & j.customer_id.isNull()
    )
    checks = [
        ("malformed_json", unparseable),
        ("missing_event_id", F.trim(F.coalesce(j.event_id, F.lit(""))) == ""),
        ("invalid_event_id", ~F.col("j.event_id").rlike("^[A-Za-z0-9_-]{4,80}$")),
        ("unknown_event_type", ~j.event_type.isin(*EVENT_TYPES)),
        ("invalid_event_time", F.to_timestamp(j.event_time).isNull()),
        ("unsupported_schema_version", ~j.schema_version.isin(*SUPPORTED_SCHEMA_VERSIONS)),
        ("missing_customer_id", F.trim(F.coalesce(j.customer_id, F.lit(""))) == ""),
        (
            "missing_channel_v2",
            (j.schema_version == 2)
            & (F.trim(F.coalesce(j.payload.channel, F.lit(""))) == ""),
        ),
        (
            "missing_order_id",
            j.event_type.isin(*ORDER_EVENTS) & (F.trim(F.coalesce(j.order_id, F.lit(""))) == ""),
        ),
        (
            "missing_product_id",
            j.event_type.isin(*PRODUCT_EVENTS)
            & (F.trim(F.coalesce(j.product_id, F.lit(""))) == ""),
        ),
        (
            "missing_session_id",
            j.event_type.isin(*SESSION_EVENTS)
            & (F.trim(F.coalesce(j.session_id, F.lit(""))) == ""),
        ),
        (
            "invalid_amount",
            j.event_type.isin(*AMOUNT_EVENTS)
            & (j.payload.amount_cents.isNull() | (j.payload.amount_cents < 0)),
        ),
        (
            "invalid_quantity",
            (j.event_type == "cart_add")
            & (j.payload.quantity.isNull() | (j.payload.quantity < 1)),
        ),
    ]
    expr = None
    for name, condition in checks:
        expr = F.when(condition, F.lit(name)) if expr is None else expr.when(condition, F.lit(name))
    return expr.otherwise(F.lit(""))


def _silver_batch(spark, cfg, batch_df, batch_id, run_id):
    batch_count = batch_df.count()
    parsed = batch_df.withColumn(
        "j", F.from_json(F.col("raw_value"), EVENT_SCHEMA, {"mode": "permissive"})
    ).withColumn("reason", reason_expression(F.col("j")))
    j = F.col("j")
    valid = parsed.filter(F.col("reason") == "").select(
        j.event_id.alias("event_id"),
        j.event_type.alias("event_type"),
        F.to_timestamp(j.event_time).alias("event_time"),
        F.to_timestamp(j.emitted_at).alias("emitted_at"),
        j.schema_version.cast("int").alias("schema_version"),
        j.customer_id.alias("customer_id"),
        j.order_id.alias("order_id"),
        j.product_id.alias("product_id"),
        j.session_id.alias("session_id"),
        F.coalesce(j.payload.amount_cents, F.lit(0)).cast("long").alias("amount_cents"),
        F.coalesce(j.payload.quantity, F.lit(0)).cast("int").alias("quantity"),
        j.payload.currency.alias("currency"),
        F.when(F.trim(F.coalesce(j.payload.channel, F.lit(""))) == "", F.lit(DEFAULT_CHANNEL))
        .otherwise(F.trim(j.payload.channel))
        .alias("channel"),
        j.payload.shipment_id.alias("shipment_id"),
        F.col("topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
    )
    valid_count = valid.count()
    invalid_count = batch_count - valid_count

    quarantine_path = cfg.path("quarantine", "events")
    quarantine_df = (
        parsed.filter(F.col("reason") != "")
        .select(
            F.col("topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("kafka_timestamp"),
            F.col("raw_value"),
            F.col("ingestion_time"),
            F.col("reason"),
            F.to_timestamp(F.col("j.event_time")).alias("declared_event_time"),
            F.col("j.schema_version").alias("declared_schema_version"),
        )
        .withColumn("rejected_at", F.current_timestamp())
    )
    upsert(
        spark,
        quarantine_df,
        quarantine_path,
        "t.topic = s.topic AND t.kafka_partition = s.kafka_partition AND t.kafka_offset = s.kafka_offset",
    )

    silver_path = cfg.path("silver")
    exists = delta_exists(spark, silver_path)
    existing = spark.read.format("delta").load(silver_path) if exists else None
    existing_ids = existing.select("event_id") if exists else None
    existing_max = existing.agg(F.max("event_time")).first()[0] if exists else None
    batch_max = valid.agg(F.max("event_time")).first()[0] if valid_count else None
    candidates = [value for value in (existing_max, batch_max) if value is not None]
    max_event_time = max(candidates) if candidates else None

    new_rows = None
    distinct_rows = None
    late_count = 0
    if valid_count and max_event_time is not None:
        threshold = max_event_time - timedelta(seconds=cfg.watermark_seconds)
        valid_with_late = valid.withColumn("late", F.col("event_time") < F.lit(threshold))
        order = Window.partitionBy("event_id").orderBy("topic", "kafka_partition", "kafka_offset")
        distinct_rows = (
            valid_with_late.withColumn("rn", F.row_number().over(order))
            .filter("rn = 1")
            .drop("rn")
        )
        late_count = distinct_rows.filter(F.col("late")).count()
        new_rows = distinct_rows
        if existing_ids is not None:
            new_rows = new_rows.join(existing_ids, "event_id", "left_anti")
        new_rows = (
            new_rows.withColumn("event_date", F.to_date("event_time"))
            .withColumn("processed_at", F.current_timestamp())
            .select(
                "event_id", "event_type", "event_time", "emitted_at", "schema_version",
                "customer_id", "order_id", "product_id", "session_id", "amount_cents",
                "quantity", "currency", "channel", "shipment_id", "late", "event_date",
                "topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
                "processed_at",
            )
        )
    new_count = 0
    if new_rows is not None:
        new_count = new_rows.count()
        if new_count:
            if not exists:
                new_rows.write.format("delta").partitionBy("event_date").save(silver_path)
            else:
                DeltaTable.forPath(spark, silver_path).alias("t").merge(
                    new_rows.alias("s"), "t.event_id = s.event_id"
                ).whenNotMatchedInsertAll().execute()

    stats_df = spark.createDataFrame(
        [
            (
                run_id,
                "silver",
                int(batch_id),
                batch_count,
                valid_count,
                valid_count - new_count,
                invalid_count,
                late_count,
                new_count,
            )
        ],
        [
            "run_id", "layer", "batch_id", "ingested", "valid", "duplicates",
            "quarantined", "late", "new_valid",
        ],
    ).withColumn("processed_at", F.current_timestamp()).select(
        "run_id", "layer", "batch_id", "processed_at", "ingested", "valid",
        "duplicates", "quarantined", "late", "new_valid",
    )
    # Batch id is stable across a checkpoint retry. Key stats by layer and batch_id
    # and keep the first completed stats row for that batch. If a retry replays a
    # batch whose Silver rows were already written, the retry sees zero new rows;
    # preserving the first stats row keeps the original batch accounting correct.
    stats_path = cfg.path("gold", "event_stats")
    if not delta_exists(spark, stats_path):
        stats_df.write.format("delta").mode("append").save(stats_path)
    else:
        DeltaTable.forPath(spark, stats_path).alias("t").merge(
            stats_df.alias("s"),
            "t.layer = s.layer AND t.batch_id = s.batch_id",
        ).whenNotMatchedInsertAll().execute()

    # Fault injection for crash recovery tests: fail after business and stats
    # writes but before foreachBatch returns (therefore before checkpoint commit).
    global _SILVER_FAILURE_INJECTED
    if os.getenv("STREAMLAKE_INJECT_SILVER_FAILURE") == "1" and not _SILVER_FAILURE_INJECTED:
        _SILVER_FAILURE_INJECTED = True
        raise RuntimeError("injected mid-batch failure after Silver and stats writes")


def run_silver(spark, cfg, run_id=None):
    run_id = run_id or str(uuid.uuid4())
    stream = spark.readStream.format("delta").option("maxFilesPerTrigger", 50).load(cfg.path("bronze"))

    def handle(batch_df, batch_id):
        _silver_batch(spark, cfg, batch_df, batch_id, run_id)

    query = (
        stream.writeStream.format("delta")
        .option("checkpointLocation", cfg.checkpoint("silver"))
        .foreachBatch(handle)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return query


# --------------------------------------------------------------------------- Gold
def window_expr(cfg):
    seconds = F.unix_timestamp(F.col("event_time"))
    start_epoch = F.floor(seconds / cfg.window_seconds) * cfg.window_seconds
    return F.to_timestamp(F.from_unixtime(start_epoch.cast("long")))


def window_end_expr(cfg):
    return F.to_timestamp(
        F.from_unixtime((F.unix_timestamp("window_start") + cfg.window_seconds).cast("long"))
    )


def _affected_windows(batch_df, cfg, event_filter):
    rows = batch_df.filter(event_filter).select(window_expr(cfg).alias("window_start")).distinct().collect()
    return [row["window_start"] for row in rows]


def _run_gold_query(spark, cfg, name, handler):
    stream = spark.readStream.format("delta").option("maxFilesPerTrigger", 50).load(cfg.path("silver"))

    def handle(batch_df, batch_id):
        handler(batch_df, batch_id)

    query = (
        stream.writeStream.format("delta")
        .option("checkpointLocation", cfg.checkpoint(name))
        .foreachBatch(handle)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return query


def run_gold_sales(spark, cfg):
    path = cfg.path("gold", "sales_windows")

    def handler(batch_df, batch_id):
        filt = "late = false AND event_type IN ('order_created','payment_captured','refund_issued','shipment_created')"
        starts = _affected_windows(batch_df, cfg, filt)
        if not starts:
            return
        base = spark.read.format("delta").load(cfg.path("silver")).filter(
            "late = false AND event_type IN ('order_created','payment_captured','refund_issued','shipment_created')"
        ).withColumn("window_start", window_expr(cfg))
        agg = base.filter(F.col("window_start").isin(starts)).groupBy("window_start").agg(
            F.sum(F.when(F.col("event_type") == "order_created", 1).otherwise(0)).alias("orders"),
            F.sum(
                F.when(F.col("event_type") == "payment_captured", F.col("amount_cents")).otherwise(F.lit(0))
            ).alias("gross_revenue_cents"),
            F.sum(
                F.when(F.col("event_type") == "refund_issued", F.col("amount_cents")).otherwise(F.lit(0))
            ).alias("refund_cents"),
            F.sum(F.when(F.col("event_type") == "shipment_created", 1).otherwise(0)).alias("shipments"),
        ).withColumn("net_revenue_cents", F.col("gross_revenue_cents") - F.col("refund_cents")).withColumn(
            "window_end", window_end_expr(cfg)
        ).select(
            "window_start", "window_end", "orders", "gross_revenue_cents",
            "refund_cents", "net_revenue_cents", "shipments",
        )
        upsert(spark, agg, path, "t.window_start = s.window_start")

    return _run_gold_query(spark, cfg, "gold_sales", handler)


def run_gold_product(spark, cfg):
    path = cfg.path("gold", "product_activity")

    def handler(batch_df, batch_id):
        filt = "late = false AND event_type IN ('product_view','cart_add')"
        starts = _affected_windows(batch_df, cfg, filt)
        if not starts:
            return
        base = spark.read.format("delta").load(cfg.path("silver")).filter(
            "late = false AND event_type IN ('product_view','cart_add') AND product_id IS NOT NULL"
        ).withColumn("window_start", window_expr(cfg))
        agg = base.filter(F.col("window_start").isin(starts)).groupBy("window_start", "product_id").agg(
            F.sum(F.when(F.col("event_type") == "product_view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "cart_add", 1).otherwise(0)).alias("carts"),
            F.sum(
                F.when(F.col("event_type") == "cart_add", F.col("quantity")).otherwise(F.lit(0))
            ).alias("units"),
        ).withColumn("window_end", window_end_expr(cfg)).select(
            "window_start", "window_end", "product_id", "views", "carts", "units"
        )
        upsert(spark, agg, path, "t.window_start = s.window_start AND t.product_id = s.product_id")

    return _run_gold_query(spark, cfg, "gold_product", handler)


def run_gold_conversion(spark, cfg):
    path = cfg.path("gold", "customer_conversion")

    def handler(batch_df, batch_id):
        starts = _affected_windows(batch_df, cfg, "late = false")
        if not starts:
            return
        base = spark.read.format("delta").load(cfg.path("silver")).filter(
            "late = false AND session_id IS NOT NULL"
        ).withColumn("window_start", window_expr(cfg))
        agg = base.filter(F.col("window_start").isin(starts)).groupBy("window_start").agg(
            F.countDistinct("session_id").alias("sessions"),
            F.countDistinct(
                F.when(F.col("event_type") == "order_created", F.col("session_id"))
            ).alias("ordering_sessions"),
            F.sum(F.when(F.col("event_type") == "order_created", 1).otherwise(0)).alias("orders"),
        ).withColumn(
            "conversion_rate",
            F.round(F.col("ordering_sessions") / F.col("sessions"), 6),
        ).withColumn("window_end", window_end_expr(cfg)).select(
            "window_start", "window_end", "sessions", "ordering_sessions", "orders", "conversion_rate"
        )
        upsert(spark, agg, path, "t.window_start = s.window_start")

    return _run_gold_query(spark, cfg, "gold_conversion", handler)


def run_gold(spark, cfg):
    run_gold_sales(spark, cfg)
    run_gold_product(spark, cfg)
    run_gold_conversion(spark, cfg)


def run_pipeline(spark, cfg):
    run_bronze(spark, cfg)
    run_silver(spark, cfg)
    run_gold(spark, cfg)
