"""Reusable fraud detection rules for PySpark batch and streaming jobs."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


HIGH_AMOUNT_THRESHOLD = 1000.0
RAPID_COUNTRY_WINDOW_SECONDS = 10 * 60
ONE_MINUTE_TXN_LIMIT = 5


def clean_transactions(bronze_df: DataFrame) -> DataFrame:
    """Normalize raw transaction fields into the Silver transaction shape."""
    return (
        bronze_df.select(
            F.col("user_id").cast("string").alias("user_id"),
            F.col("amount").cast("double").alias("amount"),
            F.initcap(F.trim(F.col("location"))).alias("location"),
            F.to_timestamp("timestamp").alias("event_time"),
            F.trim(F.col("merchant")).alias("merchant"),
        )
        .dropna(subset=["user_id", "amount", "location", "event_time", "merchant"])
        .filter(F.col("amount") > 0)
    )


def apply_batch_fraud_rules(silver_df: DataFrame) -> DataFrame:
    """Apply the fraud rules to a static DataFrame, useful for notebooks and tests."""
    user_window = Window.partitionBy("user_id").orderBy("event_time")
    minute_window = Window.partitionBy("user_id", F.window("event_time", "1 minute")).orderBy("event_time")

    enriched = (
        silver_df.withColumn("previous_location", F.lag("location").over(user_window))
        .withColumn("previous_event_time", F.lag("event_time").over(user_window))
        .withColumn("transactions_in_1_minute", F.count("*").over(minute_window))
    )

    rapid_country_change = (
        (F.col("previous_location").isNotNull())
        & (F.col("location") != F.col("previous_location"))
        & ((F.col("event_time").cast("long") - F.col("previous_event_time").cast("long")) <= RAPID_COUNTRY_WINDOW_SECONDS)
    )

    with_flags = (
        enriched.withColumn("high_amount_flag", F.col("amount") >= HIGH_AMOUNT_THRESHOLD)
        .withColumn("rapid_country_change_flag", rapid_country_change)
        .withColumn("velocity_flag", F.col("transactions_in_1_minute") >= ONE_MINUTE_TXN_LIMIT)
    )

    return score_alerts(with_flags)


def apply_streaming_fraud_rules(silver_df: DataFrame) -> DataFrame:
    """Apply streaming-safe rules.

    Structured Streaming cannot use arbitrary lag windows, so the cross-country rule is
    approximated by detecting more than one country for the same user inside a 10-minute
    event-time window.
    """
    high_amount = silver_df.withColumn("high_amount_flag", F.col("amount") >= HIGH_AMOUNT_THRESHOLD)

    velocity = (
        silver_df.withWatermark("event_time", "15 minutes")
        .groupBy("user_id", F.window("event_time", "1 minute"))
        .agg(F.count("*").alias("transactions_in_1_minute"))
        .filter(F.col("transactions_in_1_minute") >= ONE_MINUTE_TXN_LIMIT)
        .select(
            "user_id",
            F.col("window.start").alias("velocity_window_start"),
            F.col("window.end").alias("velocity_window_end"),
            "transactions_in_1_minute",
        )
    )

    rapid_country = (
        silver_df.withWatermark("event_time", "15 minutes")
        .groupBy("user_id", F.window("event_time", "10 minutes"))
        .agg(F.countDistinct("location").alias("countries_in_10_minutes"))
        .filter(F.col("countries_in_10_minutes") > 1)
        .select(
            "user_id",
            F.col("window.start").alias("country_window_start"),
            F.col("window.end").alias("country_window_end"),
            "countries_in_10_minutes",
        )
    )

    return (
        high_amount.join(velocity, on="user_id", how="left")
        .join(rapid_country, on="user_id", how="left")
        .withColumn("velocity_flag", F.col("transactions_in_1_minute").isNotNull())
        .withColumn("rapid_country_change_flag", F.col("countries_in_10_minutes").isNotNull())
        .transform(score_alerts)
    )


def score_alerts(flagged_df: DataFrame) -> DataFrame:
    """Create final Gold fraud-alert rows with a normalized 0-1 risk score."""
    high_amount_score = F.when(F.col("high_amount_flag"), F.lit(0.45)).otherwise(F.lit(0.0))
    country_score = F.when(F.col("rapid_country_change_flag"), F.lit(0.35)).otherwise(F.lit(0.0))
    velocity_score = F.when(F.col("velocity_flag"), F.lit(0.20)).otherwise(F.lit(0.0))

    return (
        flagged_df.withColumn("risk_score", F.round(F.least(high_amount_score + country_score + velocity_score, F.lit(1.0)), 2))
        .withColumn(
            "fraud_reasons",
            F.array_compact(
                F.array(
                    F.when(F.col("high_amount_flag"), F.lit("HIGH_TRANSACTION_AMOUNT")),
                    F.when(F.col("rapid_country_change_flag"), F.lit("DIFFERENT_COUNTRY_SHORT_TIME")),
                    F.when(F.col("velocity_flag"), F.lit("TOO_MANY_TRANSACTIONS_1_MIN")),
                )
            ),
        )
        .filter(F.col("risk_score") > 0)
        .select(
            "user_id",
            "amount",
            "location",
            "event_time",
            "merchant",
            "risk_score",
            "fraud_reasons",
            "high_amount_flag",
            "rapid_country_change_flag",
            "velocity_flag",
        )
    )
