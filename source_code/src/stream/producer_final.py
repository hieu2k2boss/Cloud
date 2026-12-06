"""
Producer sinh dữ liệu OHLCV giả lập, có điều khiển tốc độ để demo auto scale.

  --mode normal : tốc độ cố định (--rate msg/s)
  --mode spike  : chu kỳ [calm giây ở --rate] rồi [burst giây ở --rate x --factor]
                  (mô phỏng lúc mở cửa / có tin lớn, tải tăng 5-10 lần)

Key của message = ticker => cùng một mã luôn vào cùng một partition.
"""
import argparse
import json
import os
import random
import time
from datetime import datetime

from kafka import KafkaProducer

BASE_SYMBOLS = ["AAPL", "MSFT", "AMZN", "GOOGL", "META",
                "TSLA", "NVDA", "NFLX", "AMD", "JPM"]
TICK = 0.1  # giây


def build_symbols(n):
    symbols = BASE_SYMBOLS[:n]
    i = 1
    while len(symbols) < n:
        symbols.append(f"SYM{i:03d}")
        i += 1
    return symbols


def generate_ohlcv(ticker, prices):
    cur = prices[ticker]
    open_p = round(cur, 2)
    close_p = round(max(1.0, cur * (1 + random.uniform(-0.02, 0.02))), 2)
    high_p = round(max(open_p, close_p) * random.uniform(1.0, 1.015), 4)
    low_p = round(min(open_p, close_p) * random.uniform(0.985, 1.0), 4)
    prices[ticker] = close_p
    return {
        "ticker": ticker,
        "date": datetime.now().strftime("%m/%d/%Y"),
        "open": open_p, "high": high_p, "low": low_p, "close": close_p,
        "volume": random.randint(10000, 100000),
        "ts": int(time.time() * 1000),
    }


def current_rate(args, t0):
    if args.mode == "normal":
        return args.rate, "normal"
    pos = (time.time() - t0) % (args.calm + args.burst)
    if pos >= args.calm:
        return args.rate * args.factor, "BURST"
    return args.rate, "calm"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "172.24.4.1:19092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_STOCK", "stock-ticks"))
    p.add_argument("--symbols", type=int, default=150, help="số mã cổ phiếu")
    p.add_argument("--rate", type=float, default=300, help="msg/s ở trạng thái thường")
    p.add_argument("--mode", choices=["normal", "spike"], default="normal")
    p.add_argument("--factor", type=float, default=8, help="hệ số nhân tải khi burst")
    p.add_argument("--calm", type=int, default=60, help="giây ở tải thường (mode spike)")
    p.add_argument("--burst", type=int, default=120, help="giây ở tải cao (mode spike)")
    p.add_argument("--duration", type=int, default=0, help="giây; 0 = chạy mãi")
    args = p.parse_args()

    symbols = build_symbols(args.symbols)
    prices = {s: random.uniform(50, 300) for s in symbols}
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=20, batch_size=65536,
    )
    print(f"Producer -> {args.bootstrap} topic={args.topic} symbols={len(symbols)} "
          f"mode={args.mode} rate={args.rate}/s")

    t0 = time.time()
    next_t = t0
    carry = 0.0
    sent_sec = 0
    t_stat = t0
    try:
        while not args.duration or time.time() - t0 < args.duration:
            rate, phase = current_rate(args, t0)
            carry += rate * TICK
            n = int(carry)
            carry -= n
            for _ in range(n):
                s = random.choice(symbols)
                producer.send(args.topic, key=s, value=generate_ohlcv(s, prices))
            sent_sec += n

            now = time.time()
            if now - t_stat >= 1:
                print(f"[{phase:>6}] muc tieu {rate:.0f}/s | thuc te {sent_sec / (now - t_stat):.0f}/s")
                sent_sec = 0
                t_stat = now

            next_t += TICK
            delay = next_t - time.time()
            if delay > 0:
                time.sleep(delay)
            else:
                next_t = time.time()  # producer không theo kịp tốc độ yêu cầu
    except KeyboardInterrupt:
        print("\nDừng producer...")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
