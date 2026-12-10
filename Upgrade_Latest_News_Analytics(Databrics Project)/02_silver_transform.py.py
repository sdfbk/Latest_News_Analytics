# Databricks notebook source
# COMMAND ----------
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType
from pyspark.sql.window import Window
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

# published_ts/published_date derived in Indian Standard Time
spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")


@F.pandas_udf(DoubleType())
def score_sentiment(texts: pd.Series) -> pd.Series:
    sia = SentimentIntensityAnalyzer()
    return texts.fillna("").map(lambda t: round(sia.polarity_scores(t)["compound"], 4))


def transform_batch(df: DataFrame) -> DataFrame:
    rank_latest = F.row_number().over(Window.partitionBy("id").orderBy(F.col("ingested_at").desc()))
    published_ts = F.from_unixtime("datetime").cast("timestamp")
    score = score_sentiment(F.concat_ws(". ", F.trim("headline"), F.coalesce(F.trim("summary"), F.lit(""))))
    return (
        df.filter(F.col("id").isNotNull() & F.col("headline").isNotNull())
        .withColumns({
            "published_ts": published_ts,
            "published_date": F.to_date(published_ts),
            "source": F.coalesce(F.trim("source"), F.lit("Unknown")),
            "category": F.initcap(F.coalesce(F.trim("category"), F.lit("General"))),
            "headline": F.trim("headline"),
            "summary": F.coalesce(F.trim("summary"), F.lit("")),
            "sentiment_score": score,
            "sentiment_label": F.when(score > 0.05, "Positive").when(score < -0.05, "Negative").otherwise("Neutral"),
            "rn": rank_latest,
        })
        .filter("rn = 1")
        .drop("rn", "datetime", "ingest_date")
    )


def run_silver(
    src_table: str = "latest_news_analytics.bronze.finnhub_news_raw",
    tgt_table: str = "latest_news_analytics.silver.finnhub_news_clean",
) -> None:
    try:
        spark.sql("CREATE CATALOG IF NOT EXISTS latest_news_analytics")
        spark.sql("CREATE SCHEMA IF NOT EXISTS latest_news_analytics.silver")
        staged = transform_batch(spark.table(src_table))
        if not spark.catalog.tableExists(tgt_table):
            staged.write.format("delta").saveAsTable(tgt_table)
        else:
            (
                DeltaTable.forName(spark, tgt_table).alias("t")
                .merge(staged.alias("s"), "t.id = s.id")
                .whenMatchedUpdateAll(condition="s.ingested_at > t.ingested_at")
                .whenNotMatchedInsertAll()
                .execute()
            )
        spark.sql(f"OPTIMIZE {tgt_table} ZORDER BY (published_date, id)")
        print(f"Silver merged and optimized: {tgt_table}")
    except Exception as err:
        print(f"Silver transformation failed: {err}")
        raise


run_silver()