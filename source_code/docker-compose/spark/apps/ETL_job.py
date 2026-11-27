import os
import sys
import datetime as dt

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
from pyspark.sql.functions import (
    col, to_date, year, month, dayofmonth,
    lag, when, round as fround
)
from pyspark.sql.window import Window
from pyspark.sql import functions as F


# ================== 0) Params / Config import ==================
INGEST_DT = dt.date.today().isoformat()
if not INGEST_DT:
    raise ValueError("Missing env INGEST_DT (expected YYYY-MM-DD). Example: export INGEST_DT=2026-01-26")

sys.path.insert(1, '/home/cloud_computing/src/config')
from config_py import *  # noqa


# ================== 1) SparkSession: MinIO + MySQL deps ==================
spark = (
    SparkSession.builder
    .appName(f"StockETL_MinIO_to_MySQL_{INGEST_DT}")
    .config(
        "spark.jars.packages",
        ",".join([
            "org.apache.hadoop:hadoop-aws:3.3.4",
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
            "mysql:mysql-connector-java:8.0.33"
        ])
    )
    # ========== MinIO/S3A Core Configuration ==========
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    
    # ========== Credentials Provider (AWS SDK v1) ==========
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )
    
    # ========== ALL TIME VALUES MUST BE INTEGERS (no suffix!) ==========
    # Connection timeouts (milliseconds)
    .config("spark.hadoop.fs.s3a.connection.timeout", "300000")           # 5 minutes
    .config("spark.hadoop.fs.s3a.connection.establish.timeout", "30000")  # 30 seconds
    .config("spark.hadoop.fs.s3a.connection.request.timeout", "60000")    # 60 seconds
    
    # Socket timeouts (milliseconds)
    .config("spark.hadoop.fs.s3a.socket.send.buffer", "8192")
    .config("spark.hadoop.fs.s3a.socket.recv.buffer", "8192")
    
    # Thread pool settings
    .config("spark.hadoop.fs.s3a.threads.max", "10")
    .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")  # seconds (integer only)
    .config("spark.hadoop.fs.s3a.max.total.tasks", "5")
    
    # Retry settings
    .config("spark.hadoop.fs.s3a.attempts.maximum", "3")
    .config("spark.hadoop.fs.s3a.retry.limit", "3")
    .config("spark.hadoop.fs.s3a.retry.interval", "500")  # milliseconds
    
    # Performance settings
    .config("spark.hadoop.fs.s3a.multipart.size", "104857600")  # 100MB
    .config("spark.hadoop.fs.s3a.multipart.threshold", "104857600")
    .config("spark.hadoop.fs.s3a.fast.upload", "true")
    .config("spark.hadoop.fs.s3a.fast.upload.buffer", "disk")
    .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400000")
    
    # MinIO compatibility
    .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
    .config("spark.hadoop.fs.s3a.change.detection.version.required", "false")
    
    # Disable problematic features
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.hadoop.fs.s3a.committer.magic.enabled", "false")
    .config("spark.hadoop.fs.s3a.committer.name", "file")
    
    .getOrCreate()
)

# Set log level
spark.sparkContext.setLogLevel("WARN")


# ================== 2) Read from MinIO ==================
folder = f"data/curated/stocks/ingest_dt={INGEST_DT}"
input_path = f"s3a://{BUCKET_NAME}/{folder}/*/*.csv"

schema = StructType([
    StructField("ticker", StringType(), True),
    StructField("date",   StringType(), True),
    StructField("open",   StringType(), True),
    StructField("high",   StringType(), True),
    StructField("low",    StringType(), True),
    StructField("close",  StringType(), True),
    StructField("volume", StringType(),   True),
    StructField("ingest_dt", StringType(), True),
])

print(f"[INFO] Reading from: {input_path}")

df_raw = spark.read.option("header", True).csv(input_path)

if df_raw.rdd.isEmpty():
    print(f"[INFO] No input files found for INGEST_DT={INGEST_DT} at {input_path}. Exiting.")
    spark.stop()
    raise SystemExit(0)

print(f"[INFO] Read {df_raw.count()} raw records")


# ================== 3) Transform: clean + feature ==================
df = df_raw.select(
    col("ticker"),
    to_date(col("date"), "yyyy-MM-dd").alias("trade_date"),
    col("open").cast("double").alias("open"),
    col("high").cast("double").alias("high"),
    col("low").cast("double").alias("low"),
    col("close").cast("double").alias("close"),
    col("volume").cast("long").alias("volume"),
    col("ingest_dt").alias("ingest_dt")
)

# NOT NULL
df = df.filter(
    col("ticker").isNotNull() &
    col("trade_date").isNotNull() &
    col("open").isNotNull() &
    col("high").isNotNull() &
    col("low").isNotNull() &
    col("close").isNotNull() &
    col("volume").isNotNull()
)

# Valid values
df = df.filter(
    (col("open")  > 0) &
    (col("high")  > 0) &
    (col("low")   > 0) &
    (col("close") > 0) &
    (col("volume") >= 0)
)

# Dedup
df = df.dropDuplicates(["ticker", "trade_date"])

# Add time dims
df = (
    df.withColumn("year", year(col("trade_date")))
      .withColumn("month", month(col("trade_date")))
      .withColumn("day", dayofmonth(col("trade_date")))
)

# daily_return_pct
w_daily = Window.partitionBy("ticker").orderBy("trade_date")
df = df.withColumn("prev_close", lag("close").over(w_daily))

df = df.withColumn(
    "daily_return_pct",
    when(col("prev_close").isNull(), F.lit(0.0))
    .otherwise(fround((col("close") - col("prev_close")) / col("prev_close") * 100, 4))
)

print(f"[INFO] After cleaning: {df.count()} records")


# ================== 3.1) Monthly aggregation ==================
w_m_asc  = Window.partitionBy("ticker", "year", "month").orderBy(col("trade_date").asc())
w_m_desc = Window.partitionBy("ticker", "year", "month").orderBy(col("trade_date").desc())

df_m = (
    df
    .withColumn("open_first",  F.first("open", ignorenulls=True).over(w_m_asc))
    .withColumn("close_last",  F.first("close", ignorenulls=True).over(w_m_desc))
)

df_monthly = (
    df_m.groupBy("ticker", "year", "month")
        .agg(
            F.first("open_first").alias("open_first"),
            F.max("high").alias("high_max"),
            F.min("low").alias("low_min"),
            F.first("close_last").alias("close_last"),
            F.sum("volume").alias("volume_sum"),
            F.avg("daily_return_pct").alias("avg_daily_return_pct"),
            F.max("ingest_dt").alias("ingest_dt")
        )
)

print(f"[INFO] Monthly aggregation: {df_monthly.count()} records")


# ================== 4) Write to MySQL ==================
mysql_url = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}?useSSL=false&serverTimezone=UTC&allowPublicKeyRetrieval=true"
mysql_properties = {
    "user": MYSQL_USER,
    "password": MYSQL_PASSWORD,
    "driver": "com.mysql.cj.jdbc.Driver",
}

stg_table = "fact_stock_price_stg"
df_monthly.write.mode("overwrite").jdbc(mysql_url, stg_table, properties=mysql_properties)
print(f"[INFO] Written to staging table: {stg_table}")

# Upsert SQL
upsert_sql = f"""
INSERT INTO fact_stock_price
(ticker, year, month, open_first, high_max, low_min, close_last, volume_sum, avg_daily_return_pct, ingest_dt)
SELECT ticker, year, month, open_first, high_max, low_min, close_last, volume_sum, avg_daily_return_pct, ingest_dt
FROM {stg_table}
ON DUPLICATE KEY UPDATE
open_first = VALUES(open_first),
high_max = VALUES(high_max),
low_min = VALUES(low_min),
close_last = VALUES(close_last),
volume_sum = VALUES(volume_sum),
avg_daily_return_pct = VALUES(avg_daily_return_pct),
ingest_dt = VALUES(ingest_dt);
"""

create_target_sql = """
CREATE TABLE IF NOT EXISTS fact_stock_price (
  ticker VARCHAR(16) NOT NULL,
  year INT NOT NULL,
  month INT NOT NULL,
  open_first DOUBLE,
  high_max DOUBLE,
  low_min DOUBLE,
  close_last DOUBLE,
  volume_sum BIGINT,
  avg_daily_return_pct DOUBLE,
  ingest_dt VARCHAR(10),
  PRIMARY KEY (ticker, year, month)
);
"""

def exec_mysql(sql: str):
    jvm = spark._sc._jvm
    DriverManager = jvm.java.sql.DriverManager
    jvm.java.lang.Class.forName("com.mysql.cj.jdbc.Driver")
    conn = DriverManager.getConnection(mysql_url, MYSQL_USER, MYSQL_PASSWORD)
    try:
        stmt = conn.createStatement()
        stmt.execute(sql)
        stmt.close()
    finally:
        conn.close()

exec_mysql(create_target_sql)
exec_mysql(upsert_sql)

print(f"[DONE] Upsert monthly fact for INGEST_DT={INGEST_DT} into fact_stock_price")

spark.stop()