# 📈 Latest News Analytics: End-to-End Financial News & Sentiment Pipeline

An automated, end-to-end data engineering and sentiment analysis pipeline that ingests live market and global economic news from **Finnhub.io**, processes text sentiment using **VADER NLP**, and serves interactive analytics via **Power BI**. 

This repository documents the evolution of the project across two architectural implementations:
1. **v2.0 (Current - Enterprise Lakehouse Edition):** Built on **Databricks (Free Edition)** using **PySpark**, **Delta Lake**, **Medallion Architecture (Bronze/Silver/Gold)**, **Databricks Workflows**, and native **Power BI Desktop** integration.
2. **v1.0 (Legacy - Lightweight Edition):** Built on **Google Colab** using `pandas` and incremental persistence in an Excel Master Store (`Daily_news_master.xlsx`) on Google Drive.

*(Note: If you do not have Power BI Desktop installed, please refer to high-resolution interactive screenshots of reporting canvases directly in your browser.)*

---

## 🔗 Quick Links

* 📊 **Live Power BI Dashboard:** Interactive Financial News Analytics Dashboard
* 🧱 **Databricks Workspace / Notebooks:** Medallion PySpark Pipeline *(v2.0)*
* 🐍 **Legacy Execution Engine:** Google Colab Notebook *(v1.0)*

---

## 🏗️ Architecture & Data Workflow

### 🚀 v2.0: Databricks Medallion Lakehouse Architecture (Current)

```text
[ Finnhub.io REST API ]
         │ (Raw JSON Financial News)
         ▼
┌─────────────────────────────────────────────────────────────────┐
│                DATABRICKS LAKEHOUSE (PySpark & Delta)           │
│                                                                 │
│  🥉 BRONZE LAYER (Raw Ingestion)                                │
│     └── Ingest raw API payload + ingestion metadata (Delta)     │
│         │                                                       │
│         ▼                                                       │
│  🥈 SILVER LAYER (Cleansed, Deduplicated & Enriched)            │
│     ├── Schema enforcement & UNIX timestamp conversion          │
│     ├── MERGE/Upsert deduplication on unique article `id`       │
│     └── Distributed VADER NLP Sentiment Scoring (PySpark UDF)   │
│         │                                                       │
│         ▼                                                       │
│  🥇 GOLD LAYER (Business-Level Aggregations)                    │
│     ├── Daily Market Sentiment Index & Volume KPIs              │
│     └── Publisher-level & Category-level analytical views       │
└─────────────────────────────────────────────────────────────────┘
         │
         ├──► ⚙️ Orchestrated via Databricks Workflows (Jobs & Pipelines)
         ▼
[ Power BI Desktop ] (Connected via Databricks SQL / Partner Connect)
```

### 🐍 v1.0: Google Colab & Excel Architecture (Legacy)

```text
[ Finnhub.io REST API ]
         │ (Raw Financial News Data)
         ▼
[ Google Colab Engine ]
    ├── 1. Data Ingestion (finnhub-python SDK)
    ├── 2. Data Cleaning & UNIX Timestamp Formatting
    ├── 3. NLP Sentiment Analysis (vaderSentiment)
    └── 4. Incremental Appending & Deduplication (pandas / openpyxl)
         │
         ▼
[ Google Drive Storage ] ───► Daily_news_master.xlsx
         │
         ▼ (Data Refresh)
[ Power BI Visual Analytics Dashboard ]
```

---

## ✨ Key Features

* **Medallion Lakehouse Design (v2.0):** Separates raw ingestion (**Bronze**), cleansed/enriched records (**Silver**), and BI-ready aggregations (**Gold**) using ACID-compliant **Delta Lake** tables.
* **Distributed PySpark Processing & ACID Merges:** Replaces flat-file Excel overwrites with scalable Spark DataFrames and `DeltaTable.merge()` operations to prevent duplicate articles (`id`) and preserve historical records reliably.
* **End-to-End Workflow Orchestration:** Automated multi-task **Databricks Jobs & Pipelines** execute Bronze → Silver → Gold transformations sequentially on a scheduled trigger with built-in failure alerting.
* **Native Power BI Integration:** Connects **Power BI Desktop** directly to Databricks Gold tables via Databricks SQL Connector / Partner Connect for high-performance DirectQuery or Import analytics.
* **Compound Text Sentiment Analysis:** Combines `headline` and `summary` text streams to run rich NLP evaluations using `vaderSentiment`, categorizing market sentiment into `Positive`, `Neutral`, or `Negative`.

---

## 🛠️ Tech Stack & Dependencies

| Tool / Library | Role | Version / Tier |
| :--- | :--- | :--- |
| **Databricks** | Unified Lakehouse platform for PySpark compute, Delta storage & orchestration | **v2.0 (Free Edition)** |
| **PySpark & Delta Lake** | Distributed data processing, UDF sentiment scoring, and ACID Medallion tables | **v2.0** |
| **Databricks Workflows** | Automated job scheduling and multi-stage pipeline orchestration | **v2.0** |
| **Python 3.x** | Core pipeline execution language | **v1.0 & v2.0** |
| **finnhub-python** | Official Python wrapper for the Finnhub Financial REST API | **v1.0 & v2.0** |
| **vaderSentiment** | Valence Aware Dictionary and sEntiment Reasoner for NLP scoring | **v1.0 & v2.0** |
| **Power BI Desktop** | Business Intelligence & Visual Analytics dashboard layer | **v1.0 & v2.0** |
| **Google Colab / Drive** | Cloud notebook & Excel (`openpyxl`/`pandas`) storage | **v1.0 (Legacy)** |

---

## 🔎 Step-by-Step Pipeline Walkthrough (v2.0 - Databricks Medallion)

### 1. Environment Setup & Library Installation
Install required Python libraries on the Databricks compute cluster or notebook scope:

```python
%pip install finnhub-python vaderSentiment --quiet
dbutils.library.restartPython()
```

### 2. 🥉 Bronze Layer: Raw Ingestion from Finnhub API
Fetches live general market news from Finnhub and lands the raw records into a Delta table (`news_bronze`) with an ingestion timestamp:

```python
import finnhub
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType

# Initialize Finnhub Client (Use Databricks Secrets in production)
FINNHUB_API_KEY = "YOUR_FINNHUB_API_KEY"
client = finnhub.Client(api_key=FINNHUB_API_KEY)

# Fetch raw news feed
raw_news = client.general_news('general', min_id=0)

schema = StructType([
    StructField("id", LongType(), True),
    StructField("datetime", LongType(), True),
    StructField("headline", StringType(), True),
    StructField("summary", StringType(), True),
    StructField("source", StringType(), True),
    StructField("category", StringType(), True),
    StructField("url", StringType(), True)
])

df_bronze = (
    spark.createDataFrame(raw_news, schema=schema)
    .withColumn("ingested_at", F.current_timestamp())
)

# Append raw data to Bronze Delta Table
df_bronze.write.format("delta").mode("append").saveAsTable("financial_news.bronze_news")
```

### 3. 🥈 Silver Layer: Cleaning, VADER NLP & Incremental Delta Merge
Reads new records from Bronze, standardizes timestamps, applies VADER sentiment scoring via a PySpark UDF, and performs an atomic `MERGE` into the Silver Delta table (`silver_news`) to eliminate duplicates:

```python
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from delta.tables import DeltaTable

# Initialize VADER Sentiment UDF
analyzer = SentimentIntensityAnalyzer()

@F.udf(FloatType())
def get_vader_compound(text):
    if not text:
        return 0.0
    return float(analyzer.polarity_scores(text)['compound'])

# Read and transform Bronze data
df_silver_updates = (
    spark.table("financial_news.bronze_news")
    .dropDuplicates(["id"])
    .withColumn("published_timestamp", F.from_unixtime(F.col("datetime")).cast("timestamp"))
    .withColumn("published_date", F.to_date(F.col("published_timestamp")))
    .withColumn("headline_clean", F.trim(F.coalesce(F.col("headline"), F.lit(""))))
    .withColumn("summary_clean", F.trim(F.coalesce(F.col("summary"), F.lit(""))))
    .withColumn("combined_text", F.concat_ws(". ", F.col("headline_clean"), F.col("summary_clean")))
    .withColumn("sentiment_score", get_vader_compound(F.col("combined_text")))
    .withColumn(
        "sentiment_label",
        F.when(F.col("sentiment_score") > 0.05, "Positive")
         .when(F.col("sentiment_score") < -0.05, "Negative")
         .otherwise("Neutral")
    )
    .select(
        "id", "published_timestamp", "published_date", 
        F.col("headline_clean").alias("headline"),
        F.col("summary_clean").alias("summary"),
        "source", "category", "url", 
        "sentiment_score", "sentiment_label", "ingested_at"
    )
)

# Incremental Upsert (MERGE) into Silver Delta Table
target_table = "financial_news.silver_news"

if spark.catalog.tableExists(target_table):
    delta_silver = DeltaTable.forName(spark, target_table)
    (
        delta_silver.alias("target")
        .merge(df_silver_updates.alias("source"), "target.id = source.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    df_silver_updates.write.format("delta").saveAsTable(target_table)
```

### 4. 🥇 Gold Layer: Business Aggregations for Power BI
Creates aggregated analytical tables (`gold_daily_sentiment_summary` and `gold_source_metrics`) optimized for fast Power BI reporting:

```python
from pyspark.sql import functions as F

df_silver = spark.table("financial_news.silver_news")

# Gold Table 1: Daily Market Sentiment & Volume Trends
df_gold_daily = (
    df_silver.groupBy("published_date", "sentiment_label")
    .agg(
        F.count("id").alias("article_count"),
        F.round(F.avg("sentiment_score"), 4).alias("avg_sentiment_score")
    )
    .orderBy(F.col("published_date").desc())
)

df_gold_daily.write.format("delta").mode("overwrite").saveAsTable("financial_news.gold_daily_sentiment")

# Gold Table 2: Publisher Volume & Sentiment Breakdown
df_gold_sources = (
    df_silver.groupBy("source")
    .agg(
        F.count("id").alias("total_articles"),
        F.round(F.avg("sentiment_score"), 4).alias("avg_source_sentiment"),
        F.sum(F.when(F.col("sentiment_label") == "Positive", 1).otherwise(0)).alias("positive_count"),
        F.sum(F.when(F.col("sentiment_label") == "Negative", 1).otherwise(0)).alias("negative_count"),
        F.sum(F.when(F.col("sentiment_label") == "Neutral", 1).otherwise(0)).alias("neutral_count")
    )
    .orderBy(F.col("total_articles").desc())
)

df_gold_sources.write.format("delta").mode("overwrite").saveAsTable("financial_news.gold_source_metrics")
```

### 5. ⚙️ Workflow Orchestration (Databricks Jobs & Pipelines)
To automate the pipeline end-to-end:
1. Navigate to **Workflows** → **Jobs** → **Create Job** in Databricks.
2. Configure sequential notebook tasks with dependencies:
   * **Task 1 (`ingest_bronze`):** Executes the Finnhub API Bronze ingestion notebook.
   * **Task 2 (`transform_silver`):** Depends on `ingest_bronze`; runs VADER NLP and Delta `MERGE`.
   * **Task 3 (`aggregate_gold`):** Depends on `transform_silver`; refreshes Gold summary tables.
3. Attach a **Scheduled Trigger** (e.g., hourly or daily CRON schedule) to automate continuous ingestion without manual intervention.

---

## 📦 Legacy Pipeline Walkthrough (v1.0 - Google Colab & Excel)

<details>
<summary><b>Click to expand v1.0 Google Colab + Google Drive implementation code</b></summary>

### 1. Library Installation & Environment Setup
```python
!pip install finnhub-python vaderSentiment openpyxl --quiet
```

### 2. Finnhub API Client & Google Drive Mounting
```python
import os, datetime
import pandas as pd
import finnhub
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from google.colab import drive

# Mount Google Drive
drive.mount('/content/drive')

# Initialize Finnhub Client
FINNHUB_API_KEY = "YOUR_FINNHUB_API_KEY"
client = finnhub.Client(api_key=FINNHUB_API_KEY)

# Define File Directories
folder_path = '/content/drive/My Drive/Financial_News_Pipeline'
os.makedirs(folder_path, exist_ok=True)
excel_file_path = os.path.join(folder_path, 'Daily_news_master.xlsx')
```

### 3. Data Ingestion, Sentiment Analysis & Excel Deduplication
```python
news_list = client.general_news('general', min_id=0)
df_raw = pd.DataFrame(news_list)

columns_to_keep = ['id', 'datetime', 'headline', 'summary', 'source', 'category', 'url']
existing_cols = [col for col in columns_to_keep if col in df_raw.columns]
df = df_raw[existing_cols].copy()

df['datetime'] = pd.to_datetime(df['datetime'], unit='s')
df['date'] = df['datetime'].dt.date

df['headline'] = df['headline'].fillna('').astype(str).str.strip()
df['summary'] = df['summary'].fillna('').astype(str).str.strip()
df['text_for_sentiment'] = df['headline'] + ". " + df['summary']

analyzer = SentimentIntensityAnalyzer()
df['sentiment_score'] = df['text_for_sentiment'].apply(
    lambda x: analyzer.polarity_scores(x)['compound']
)
df['sentiment_label'] = df['sentiment_score'].apply(
    lambda score: 'Positive' if score > 0.05 else ('Negative' if score < -0.05 else 'Neutral')
)
df = df.drop(columns=['text_for_sentiment'])

if os.path.exists(excel_file_path):
    existing_df = pd.read_excel(excel_file_path)
    combined_df = pd.concat([existing_df, df], ignore_index=True)
    combined_df.drop_duplicates(subset=['id'], keep='last', inplace=True)
    combined_df.to_excel(excel_file_path, index=False)
else:
    df.to_excel(excel_file_path, index=False)
```
</details>

---

## 📊 Power BI Dashboard & Visual Insights

The curated **Gold** and **Silver** Delta tables in Databricks feed directly into **Power BI Desktop** to uncover actionable market intelligence.

### Key Metrics & Dashboard Features
* **News Volume & Market Pulse KPI Cards:** Real-time metrics highlighting total ingested news stories, rolling average sentiment score, and active coverage sources.
* **Sentiment Distribution (Positive vs. Neutral vs. Negative):** Visual breakdown displaying market sentiment polarization across financial headlines.
* **Publisher Bias & Volume Breakdown:** Top financial news sources sorted by publication volume and average sentiment polarity (powered by `gold_source_metrics`).
* **Time Series Sentiment Trend Analysis:** Interactive line graphs tracking shifting market sentiment trends across custom date ranges (powered by `gold_daily_sentiment`).
* **Interactive Headline Explorer:** Granular tabular feed from `silver_news` with sentiment scores and direct URL drill-throughs to original articles.

---

## 🚀 Setup & Execution Guide

### Prerequisites
1. Free API Key from [Finnhub.io](https://finnhub.io/).
2. A **Databricks** account (Free Edition / Community Edition) with a running cluster or SQL Warehouse.
3. **Power BI Desktop** installed locally.

### Execution & Power BI Connection Steps
1. **Create Database Schema:** Run `CREATE DATABASE IF NOT EXISTS financial_news;` in a Databricks SQL or Python notebook.
2. **Deploy Notebooks:** Import the Bronze, Silver, and Gold PySpark scripts into your Databricks Workspace and insert your `FINNHUB_API_KEY`.
3. **Automate Workflow:** Create a **Databricks Job** chaining `Bronze → Silver → Gold` and set a recurring schedule.
4. **Connect Power BI Desktop to Databricks:**
   * Open **Power BI Desktop** → **Get Data** → search for **Databricks** (or use **Partner Connect** directly from your Databricks UI).
   * Enter your Databricks **Server Hostname** and **HTTP Path** (found under Cluster/SQL Warehouse *Connection Details*).
   * Authenticate using a Databricks **Personal Access Token (PAT)** or OAuth.
   * Select `financial_news.silver_news`, `financial_news.gold_daily_sentiment`, and `financial_news.gold_source_metrics`, load into your data model, and click **Refresh** to visualize live insights.

---

## 🛣️ Future Scope & Roadmap

- [x] **Automated Workflow Orchestration:** Migrated from manual Colab runs to scheduled multi-task Databricks Workflows.
- [x] **Cloud Lakehouse Storage:** Transitioned from Google Drive Excel files to ACID-compliant Delta Lake Medallion tables.
- [ ] **Delta Live Tables (DLT) / Lakeflow Declarative Pipelines:** Convert standard PySpark jobs into declarative pipelines with built-in data quality `@dlt.expect` constraints.
- [ ] **Ticker-Level Entity Extraction:** Expand from general market news to company-specific ticker feeds (e.g., `AAPL`, `TSLA`, `MSFT`) using NER or Finnhub company-news endpoints.
- [ ] **Advanced Transformer NLP:** Upgrade from VADER to fine-tuned Financial LLMs/Transformers (e.g., **FinBERT**) via Pandas UDFs for domain-specific financial sentiment precision.

https://github.com/sdfbk/Latest_News_Analytics/blob/main/Upgrade_Latest_News_Analytics(Databrics%20Project)/Databricks_Medallion_Market_Sentiment_BI.png

