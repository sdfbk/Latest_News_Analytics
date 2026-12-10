# Databricks notebook source
# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

# Keep gold effective dates aligned with IST-run silver data
spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

END_OF_TIME = F.lit("9999-12-31").cast("date")
GOLD_DB = "latest_news_analytics.gold"


def write_delta(df: DataFrame, table: str, mode: str = "overwrite", merge_on: str | None = None, updates: dict | None = None) -> None:
    if not merge_on or not spark.catalog.tableExists(table):
        df.write.format("delta").mode(mode).option("overwriteSchema", "true").saveAsTable(table)
        return
    (
        DeltaTable.forName(spark, table).alias("t")
        .merge(df.alias("s"), merge_on)
        .whenMatchedUpdate(set=updates or {})
        .whenNotMatchedInsertAll()
        .execute()
    )


def build_dim_source(silver: DataFrame, run_ts) -> None:
    src = silver.select("source").distinct().withColumns({"source_key": F.xxhash64("source"), "updated_at": run_ts})
    write_delta(src, f"{GOLD_DB}.dim_source", merge_on="t.source_key = s.source_key", updates={"source": "s.source", "updated_at": "s.updated_at"})


def build_dim_regime(silver: DataFrame) -> DataFrame:
    tbl = f"{GOLD_DB}.dim_category_regime"
    win = Window.partitionBy("category").orderBy("published_date")
    avg_expr = F.round(F.avg("sentiment_score"), 4)
    regime_expr = F.when(F.col("avg_score") > 0.05, "Bullish").when(F.col("avg_score") < -0.05, "Bearish").otherwise("Neutral")

    daily = silver.groupBy("category", "published_date").agg(avg_expr.alias("avg_score")).withColumns({
        "regime": regime_expr,
        "category_key": F.xxhash64("category"),
    })
    versions = (
        daily.withColumn("prev_r", F.lag("regime").over(win))
        .filter(F.col("prev_r").isNull() | (F.col("regime") != F.col("prev_r")))
        .withColumns({
            "effective_from": F.col("published_date"),
            "next_dt": F.lead("published_date").over(win),
        })
        .withColumns({
            "effective_to": F.when(F.col("next_dt").isNotNull(), F.date_sub(F.col("next_dt"), 1)).otherwise(END_OF_TIME),
        })
        .withColumns({
            "is_current": F.col("effective_to") == END_OF_TIME,
            "regime_sk": F.xxhash64("category_key", "regime", "effective_from"),
        })
        .select("regime_sk", "category_key", "category", "regime", "effective_from", "effective_to", "is_current")
    )

    if not spark.catalog.tableExists(tbl):
        write_delta(versions, tbl)
    else:
        tgt = DeltaTable.forName(spark, tbl)
        expired = (
            tgt.toDF().filter("is_current = true").alias("c")
            .join(versions.filter("is_current = true").alias("n"), "category_key")
            .filter("c.regime <> n.regime")
            .select(F.col("c.regime_sk").alias("sk"), F.date_sub(F.col("n.effective_from"), 1).alias("to_dt"))
        )
        tgt.alias("t").merge(expired.alias("e"), "t.regime_sk = e.sk").whenMatchedUpdate(
            set={"effective_to": F.col("e.to_dt"), "is_current": F.lit(False)}
        ).execute()
        fresh = versions.join(tgt.toDF().select("regime_sk"), on="regime_sk", how="left_anti")
        write_delta(fresh, tbl, mode="append")
    return spark.table(tbl)


def build_dim_date(silver: DataFrame) -> None:
    dt_df = silver.select(F.col("published_date").alias("date_key")).distinct().withColumns({
        "year": F.year("date_key"),
        "month": F.month("date_key"),
        "month_name": F.date_format("date_key", "MMM"),
        "day_name": F.date_format("date_key", "EEE"),
    })
    write_delta(dt_df, f"{GOLD_DB}.dim_date")


def build_fact_news(silver: DataFrame, regimes: DataFrame) -> None:
    fact_tbl = f"{GOLD_DB}.fact_news_sentiment"
    cond = (
        (F.col("s.category") == F.col("r.category"))
        & (F.col("s.published_date") >= F.col("r.effective_from"))
        & (F.col("s.published_date") <= F.col("r.effective_to"))
    )
    flag = lambda label: F.when(F.col("s.sentiment_label") == label, 1).otherwise(0)
    fact = silver.alias("s").join(regimes.alias("r"), cond, "left").select(
        F.col("s.id").alias("article_id"),
        F.col("s.published_date").alias("date_key"),
        F.xxhash64(F.col("s.source")).alias("source_key"),
        "r.regime_sk", "s.published_ts", "s.headline", "s.url", "s.sentiment_score", "s.sentiment_label",
        flag("Positive").alias("positive_cnt"),
        flag("Negative").alias("negative_cnt"),
        flag("Neutral").alias("neutral_cnt"),
    )
    write_delta(fact, fact_tbl)
    spark.sql(f"OPTIMIZE {fact_tbl} ZORDER BY (date_key, source_key)")


def run_gold(silver_tbl: str = "latest_news_analytics.silver.finnhub_news_clean") -> None:
    try:
        spark.sql("CREATE CATALOG IF NOT EXISTS tradestream")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_DB}")
        silver = spark.table(silver_tbl)
        build_dim_source(silver, F.current_timestamp())
        build_fact_news(silver, build_dim_regime(silver))
        build_dim_date(silver)
        print("Gold Star Schema (SCD Type 1 & Type 2) built successfully.")
    except Exception as exc:
        print(f"Gold build failed: {exc}")
        raise


run_gold()