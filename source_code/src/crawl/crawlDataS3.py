import yfinance as yf
import pandas as pd
from minio import Minio
from minio.error import S3Error
import io
import sys
sys.path.insert(1, '/app/config')
from config_py import *

# Khởi tạo MinIO client
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,   
)

# Đảm bảo bucket tồn tại
found = minio_client.bucket_exists(BUCKET_NAME)
if not found:
    minio_client.make_bucket(BUCKET_NAME)
    print(f"Created bucket: {BUCKET_NAME}")
else:
    print(f"Bucket đã tồn tại: {BUCKET_NAME}")

S3_PREFIX = f"{BUCKET_NAME}/data"

def upload_df_to_minio(df, object_name):
    csv_bytes = df.to_csv(index=False).encode("utf-8")
    data_stream = io.BytesIO(csv_bytes)

    minio_client.put_object(
        BUCKET_NAME,
        object_name,
        data_stream,
        length=len(csv_bytes),
        content_type="text/csv"
    )
    print(f"Uploaded to minio://{BUCKET_NAME}/{object_name}")


# ========= 1. Lấy danh sách mã NASDAQ =========
url = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt"

df = pd.read_csv(url, sep="|", header=0)
df = df[df["Symbol"] != "File Creation Time"]

stocks = df[(df["Test Issue"] == "N") & (df["ETF"] == "N")]

symbol_df = stocks[["Symbol", "Security Name", "Listing Exchange"]]

upload_df_to_minio(symbol_df, f"{BUCKET_NAME}/list_symbol.csv")

symbols_list = stocks["Symbol"].tolist()

for ticker in symbols_list:
    try:
        print(f"Downloading {ticker}...")
        df_price = yf.download(
            ticker,
            start="2010-01-01",
            end=None,
            interval="1d",
        )

        if df_price.empty:
            print(f"No data for {ticker}")
            continue

        df_price = df_price.reset_index()
        df_price.columns = df_price.columns.get_level_values(0)

        df_price = df_price[["Date", "Open", "High", "Low", "Close", "Volume"]]
        df_price = df_price.rename(
            columns={
                "Date": "date",
                "Open": "open",
                "High": "high",
                "Low": "low",
                "Close": "close",
                "Volume": "volume",
            }
        )

        df_price.insert(0, "ticker", ticker)

        minio_key = f"{S3_PREFIX}/dataset/stocks_{ticker}.csv"
        upload_df_to_minio(df_price, minio_key)

    except Exception as e:
        print(f"Error downloading {ticker}: {e}")
