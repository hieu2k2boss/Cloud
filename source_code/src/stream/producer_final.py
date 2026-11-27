import time
import json
import random
from datetime import datetime
from kafka import KafkaProducer
import sys
sys.path.insert(1, '/app/config')
from config_py import *

# 10 mã cổ phiếu ví dụ
SYMBOLS = ["AAPL", "MSFT", "AMZN", "GOOGL", "META",
           "TSLA", "NVDA", "NFLX", "AMD", "JPM"]

# Khởi tạo giá ban đầu cho mỗi mã
base_prices = {
    s: random.uniform(50, 300) for s in SYMBOLS
}

print("Kafka Producer connected to:", KAFKA_BOOTSTRAP_SERVERS)
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def generate_ohlcv(ticker):
    """Sinh dữ liệu OHLCV (Open, High, Low, Close, Volume)"""
    current_price = base_prices[ticker]
    
    change_pct = random.uniform(-0.02, 0.02)
    
    open_price = round(current_price, 2)
    close_price = round(current_price * (1 + change_pct), 2)

    high_price = round(max(open_price, close_price) * random.uniform(1.0, 1.015), 4)
    low_price = round(min(open_price, close_price) * random.uniform(0.985, 1.0), 4)

    base_prices[ticker] = close_price

    volume = random.randint(10000, 100000)
    
    date_str = datetime.now().strftime("%m/%d/%Y")
    
    return {
        "ticker": ticker,
        "date": date_str,
        "open": open_price,
        "high": high_price,
        "low": low_price,
        "close": close_price,
        "volume": volume
    }

if __name__ == "__main__":
    print("Starting OHLCV data producer to Kafka...")
    print(f"Topic: {KAFKA_TOPIC_STOCK}")
    print(f"Symbols: {SYMBOLS}\n")
    cnt = 0
    try:
        while True:
            batch = []
            for ticker in SYMBOLS*10:
                ohlcv = generate_ohlcv(ticker)
                batch.append(ohlcv)
                # print("Generated OHLCV data:", ohlcv)
                producer.send(KAFKA_TOPIC_STOCK, value=ohlcv)
                # print("Pushed OHLCV data to Kafka:", ohlcv)
            
            producer.flush()
            print(f"[{cnt}]Pushed batch of OHLCV data to Kafka.")
            cnt += 1
            time.sleep(0.07)  
            
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.close()
        print("Producer closed.")