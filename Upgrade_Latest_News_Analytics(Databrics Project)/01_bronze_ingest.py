# Databricks notebook source
# COMMAND ----------
from pathlib import Path
import finnhub
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType

# All timestamps/dates (ingested_at, ingest_date) in Indian Standard Time
spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

SCHEMA = StructType([
    StructField("id", LongType(), False),
    StructField("datetime", LongType(), False),
    StructField("headline", StringType(), True),
    StructField("summary", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("url", StringType(), True),
])

def read_key(name: str = "finnhub_api.txt") -> str:
    nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    key = (Path("/Workspace" + nb).parent / name).read_text(encoding="utf-8").strip()
    if not key:
        raise ValueError(f"{name} is empty.")
    return key

def run_bronze(table: str = "latest_news_analytics.bronze.finnhub_news_raw") -> None:
    try:
        parts = [p.strip("`") for p in table.split(".")]
        if len(parts) != 3:
            raise ValueError(f"Expected 3-part table name 'catalog.schema.table', got '{table}'.")
        catalog, schema, _ = parts

        articles = finnhub.Client(api_key=read_key()).general_news("general", min_id=0)
        if not articles:
            raise RuntimeError("Empty Finnhub payload.")

        df = (
            spark.createDataFrame(
                [{k: r.get(k) for k in SCHEMA.fieldNames()} for r in articles],
                SCHEMA,
            )
            .withColumns({
                "ingested_at": F.current_timestamp(),
                "ingest_date": F.current_date(),
            })
        )

        spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")

        df.write.format("delta").mode("append").partitionBy("ingest_date").saveAsTable(table)
        cnt = df.count()
        dbutils.jobs.taskValues.set(key="bronze_row_count", value=cnt)
        print(f"Bronze appended {cnt} rows to {table}.")
    except Exception as e:
        print(f"Bronze ingestion failed: {e}")
        raise

run_bronze()