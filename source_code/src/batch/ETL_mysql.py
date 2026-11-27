from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, LongType
from pyspark.sql.functions import (
	col, to_date, year, month, dayofmonth,
	lag, when, round as fround
)
from pyspark.sql.window import Window
from pyspark.sql import functions as F
import sys
sys.path.insert(1, '/app/config')
from config_py import *


# ================== 1. Tạo SparkSession, cấu hình MinIO + MySQL ==================
spark = (
    SparkSession.builder
        .appName("StockETLFromMinIOToMySQL")
        # Thêm dependencies cần thiết
        .config("spark.jars.packages", 
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
                "mysql:mysql-connector-java:8.0.33")
        # MinIO/S3A configurations
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.connection.timeout", "30000")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
)

# ================== 2. Đọc dữ liệu từ MinIO ==================
Folder = "stock/data/dataset"
input_path = f"s3a://{BUCKET_NAME}/{Folder}/stocks_*.csv"

schema = StructType([
	StructField("ticker", StringType(), True),
	StructField("date",   StringType(), True), 
	StructField("open",   DoubleType(), True),
	StructField("high",   DoubleType(), True),
	StructField("low",    DoubleType(), True),
	StructField("close",  DoubleType(), True),
	StructField("volume", LongType(),   True),
])

df_raw = spark.read \
	.option("header", "true") \
	.schema(schema) \
	.csv(input_path)

# ================== 3. Transform dữ liệu: sạch + nhiều feature ==================
# 3.1. Chuẩn hoá date + chọn cột
df = df_raw.select(
	col("ticker"),
	to_date(col("date"), "yyyy-MM-dd").alias("trade_date"),
	col("open").cast("double").alias("open"),
	col("high").cast("double").alias("high"),
	col("low").cast("double").alias("low"),
	col("close").cast("double").alias("close"),
	col("volume").cast("long").alias("volume")
)

# 3.2. Enforce NOT NULL cho các cột quan trọng
df = df.filter(
	col("ticker").isNotNull() &
	col("trade_date").isNotNull() &
	col("open").isNotNull() &
	col("high").isNotNull() &
	col("low").isNotNull() &
	col("close").isNotNull() &
	col("volume").isNotNull()
)

# 3.3. Lọc dữ liệu "hợp lý" (giá > 0, volume >= 0)
df = df.filter(
	(col("open")  > 0) &
	(col("high")  > 0) &
	(col("low")   > 0) &
	(col("close") > 0) &
	(col("volume") >= 0)
)

# 3.4. Bỏ trùng (ticker, trade_date) nếu có
df = df.dropDuplicates(["ticker", "trade_date"])

# 3.5. Thêm các cột year / month / day (hay cho phân vùng + query)
df = (
	df.withColumn("year",  year(col("trade_date")))
	.withColumn("month", month(col("trade_date")))
	.withColumn("day",   dayofmonth(col("trade_date")))
)
# 3.6. Window theo từng mã cổ phiếu để tính daily return
w = Window.partitionBy("ticker").orderBy("trade_date")

df = df.withColumn("prev_close", lag("close").over(w))

# daily_return_pct = (close - prev_close) / prev_close * 100
df = df.withColumn(
	"daily_return_pct",
	when(col("prev_close").isNull(), 0.0)  # dòng đầu tiên mỗi ticker để 0 hoặc NULL tuỳ bạn
	.otherwise(
		fround((col("close") - col("prev_close")) / col("prev_close") * 100, 4)
	)
)

# ================== 4. Ghi dữ liệu sang MySQL ==================
mysql_url = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}?useSSL=false&serverTimezone=UTC"

mysql_properties = {
	"user": MYSQL_USER,              
	"password": MYSQL_PASSWORD,       
	"driver": "com.mysql.cj.jdbc.Driver"
}

df_monthly = (
    df.groupBy("ticker", "year", "month")
      .agg(
          F.first("open", ignorenulls=True).alias("open_first"),
          F.max("high").alias("high_max"),
          F.min("low").alias("low_min"),
          F.last("close", ignorenulls=True).alias("close_last"),
          F.sum("volume").alias("volume_sum"),
          F.avg("daily_return_pct").alias("avg_daily_return_pct")
      )
)

target_table = "fact_stock_price"
df_monthly.write.mode("overwrite").jdbc(mysql_url, target_table, properties=mysql_properties)

spark.stop()
