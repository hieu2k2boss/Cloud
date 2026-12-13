"""
Stream worker: Kafka consumer group -> cửa sổ 2s theo mã -> chỉ báo + Monte Carlo VaR -> MySQL.

Chạy nhiều bản (nhiều process hoặc nhiều VM) với cùng GROUP_ID, Kafka tự chia partition.
Tất cả cấu hình qua biến môi trường để cloud-init chỉ cần truyền KAFKA_BOOTSTRAP_SERVERS.
"""
import json
import logging
import os
import signal
import socket
import time
from datetime import datetime, timezone

import numpy as np
import pymysql
from kafka import ConsumerRebalanceListener, KafkaConsumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "172.24.4.1:19092")
TOPIC = os.getenv("KAFKA_TOPIC_STOCK", "stock-ticks")
GROUP_ID = os.getenv("GROUP_ID", "stock-workers")
WORKER_ID = os.getenv("WORKER_ID", socket.gethostname())

MYSQL_HOST = os.getenv("MYSQL_HOST", "172.24.4.1")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3307"))
MYSQL_USER = os.getenv("MYSQL_USER", "testuser")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "pass123")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "testdb")

WINDOW = int(os.getenv("WINDOW_SECONDS", "2"))
# Nhịp xử lý: mỗi CYCLE giây lấy 1 lô tin rồi nghỉ. Chi phí cố định (fetch, commit, ghi MySQL)
# không phụ thuộc tải => CPU tỉ lệ với số tin. Khi còn tồn đọng thì chạy liên tục, không nghỉ.
CYCLE = float(os.getenv("CYCLE_SECONDS", "2"))
MAX_POLL = int(os.getenv("MAX_POLL_RECORDS", "500"))
# "Nút vặn" tải CPU: số đường mô phỏng Monte Carlo cho MỖI bản ghi.
MC_PATHS = int(os.getenv("MC_PATHS", "2000"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("worker")
# thư viện kafka in cảnh báo event-loop liên tục trên VM chậm -> tốn CPU cho journald
logging.getLogger("kafka").setLevel(logging.ERROR)

rng = np.random.default_rng()
running = True


# ---------------------------------------------------------------- tính toán
def var95(open_, high, low, close, paths):
    """VaR 95% (đơn vị %) bằng Monte Carlo: mô phỏng lợi suất ~ N(mu, sigma)."""
    mu = (close - open_) / open_
    sigma = max((high - low) / open_, 1e-6)
    sims = rng.normal(mu, sigma, paths)
    return float(-np.percentile(sims, 5) * 100)


class Acc:
    """Bộ cộng dồn cho một (ticker, cửa sổ)."""
    __slots__ = ("n", "s_open", "s_close", "max_high", "min_low", "volume",
                 "s_pct", "max_vol", "bull", "bear", "s_var")

    def __init__(self):
        self.n = 0
        self.s_open = self.s_close = self.volume = 0
        self.max_high = float("-inf")
        self.min_low = float("inf")
        self.s_pct = self.s_var = 0.0
        self.max_vol = 0.0
        self.bull = self.bear = 0

    def add(self, o, h, l, c, v, paths):
        self.n += 1
        self.s_open += o
        self.s_close += c
        self.volume += v
        self.max_high = max(self.max_high, h)
        self.min_low = min(self.min_low, l)
        self.s_pct += round((c - o) / o * 100, 2)
        self.max_vol = max(self.max_vol, round(h - l, 4))
        if c > o:
            self.bull += 1
        elif c < o:
            self.bear += 1
        self.s_var += var95(o, h, l, c, paths)

    def row(self, ticker, window_end_ts, worker):
        n = self.n
        we = datetime.fromtimestamp(window_end_ts, tz=timezone.utc).replace(tzinfo=None)
        return (ticker, we, self.s_open / n, self.max_high, self.min_low,
                self.s_close / n, self.volume, self.s_pct / n, self.max_vol,
                self.bull, self.bear, self.s_var / n, n, worker)


windows = {}  # (ticker, window_end_ts) -> Acc


def process(rec, now):
    try:
        o, h, l, c, v = (float(rec["open"]), float(rec["high"]), float(rec["low"]),
                         float(rec["close"]), int(rec["volume"]))
        ticker = rec["ticker"]
    except (KeyError, TypeError, ValueError):
        return False
    if o <= 0 or c <= 0:
        return False
    key = (ticker, (int(now // WINDOW) + 1) * WINDOW)  # cửa sổ theo processing time
    acc = windows.get(key)
    if acc is None:
        acc = windows[key] = Acc()
    acc.add(o, h, l, c, v, MC_PATHS)
    return True


# --------------------------------------------------------------------- MySQL
UPSERT = """
INSERT INTO stock_streaming
 (ticker, window_end, avg_open, max_high, min_low, avg_close, total_volume,
  avg_price_change, max_volatility, bullish_count, bearish_count,
  avg_var95, msg_count, worker)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
ON DUPLICATE KEY UPDATE
 avg_open=VALUES(avg_open), max_high=VALUES(max_high), min_low=VALUES(min_low),
 avg_close=VALUES(avg_close), total_volume=VALUES(total_volume),
 avg_price_change=VALUES(avg_price_change), max_volatility=VALUES(max_volatility),
 bullish_count=VALUES(bullish_count), bearish_count=VALUES(bearish_count),
 avg_var95=VALUES(avg_var95), msg_count=VALUES(msg_count), worker=VALUES(worker)
"""

_conn = None


def db():
    global _conn
    if _conn is None:
        _conn = pymysql.connect(host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER,
                                password=MYSQL_PASSWORD, database=MYSQL_DATABASE,
                                autocommit=True, connect_timeout=10,
                                read_timeout=30, write_timeout=30, ssl_disabled=True)
    return _conn


def upsert(rows):
    """Ghi theo lô. Thử lại tối đa 3 lần; không commit offset nếu vẫn lỗi."""
    global _conn
    for attempt in range(3):
        try:
            with db().cursor() as cur:
                cur.executemany(UPSERT, rows)
            return
        except pymysql.MySQLError as e:
            log.warning("MySQL lỗi (lần %d): %s", attempt + 1, e)
            try:
                if _conn:
                    _conn.close()
            except Exception:
                pass
            _conn = None
            time.sleep(1)
    raise RuntimeError("Không ghi được MySQL sau 3 lần thử")


def flush(force=False):
    now = time.time()
    keys = [k for k in windows if force or k[1] <= now]
    if not keys:
        return 0
    rows = [windows.pop(k).row(k[0], k[1], WORKER_ID) for k in keys]
    upsert(rows)
    return len(rows)


# --------------------------------------------------------------------- Kafka
class Rebalance(ConsumerRebalanceListener):
    """Khi mất partition (scale in/out), ghi nốt cửa sổ đang mở rồi mới nhả partition."""
    def __init__(self, consumer):
        self.consumer = consumer

    def on_partitions_revoked(self, revoked):
        if revoked:
            log.info("Mất %d partition -> flush cửa sổ đang mở", len(revoked))
            flush(force=True)
            self.consumer.commit()

    def on_partitions_assigned(self, assigned):
        log.info("Được giao partition: %s", sorted(tp.partition for tp in assigned))


def stop(*_):
    global running
    running = False


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log.info("Worker %s | kafka=%s topic=%s group=%s | mysql=%s:%s | MC_PATHS=%d",
             WORKER_ID, KAFKA_BOOTSTRAP, TOPIC, GROUP_ID, MYSQL_HOST, MYSQL_PORT, MC_PATHS)

    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        client_id=WORKER_ID,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        max_poll_records=MAX_POLL,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    consumer.subscribe([TOPIC], listener=Rebalance(consumer))

    n_msg = n_win = 0
    t_log = time.time()
    while running:
        t_cycle = time.time()
        batch = consumer.poll(timeout_ms=500)
        now = time.time()
        n_batch = sum(len(m) for m in batch.values())
        for msgs in batch.values():
            for m in msgs:
                if process(m.value, now):
                    n_msg += 1
        done = flush()
        n_win += done
        if batch or done:
            consumer.commit()
        if time.time() - t_log >= 5:
            dt = time.time() - t_log
            log.info("%.0f msg/s | %d cửa sổ đã ghi | %d cửa sổ đang mở",
                     n_msg / dt, n_win, len(windows))
            n_msg = n_win = 0
            t_log = time.time()
        if n_batch < MAX_POLL:  # hết tồn đọng -> nghỉ tới nhịp sau
            time.sleep(max(0.0, CYCLE - (time.time() - t_cycle)))

    log.info("Đang dừng: flush cửa sổ còn lại...")
    flush(force=True)
    consumer.commit()
    consumer.close()


if __name__ == "__main__":
    main()
