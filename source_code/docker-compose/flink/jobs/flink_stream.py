from pyflink.table import EnvironmentSettings, TableEnvironment, DataTypes
from pyflink.table.udf import udf
import os
import random, time
@udf(result_type=DataTypes.DOUBLE())
def heavy_processing(x):
    # Tạo độ trễ ngẫu nhiên xung quanh 0.001s (ví dụ từ 0.0005s đến 0.0015s)
    # Điều này giúp hệ thống không bị nghẽn một cách quá tuyến tính
    delay = random.uniform(0.0005, 0.0015)
    time.sleep(delay)
    
    if x is None:
        return 0.0
    return float(x * 1.0)



def main():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # ===== ENV =====
    KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_STOCK", "stock-ticks")

    MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
    MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
    MYSQL_DB = os.getenv("MYSQL_DATABASE", "big_data")
    MYSQL_USER = os.getenv("MYSQL_USER", "root")
    MYSQL_PASS = os.getenv("MYSQL_PASSWORD", "123456")

    INTERVAL = os.getenv("INTERVAL_SECONDS", "2")
    PARALLELISM = os.getenv("FLINK_PARALLELISM", "1")

    # ===== FLINK CONFIG =====
    config = t_env.get_config().get_configuration()
    config.set_string("pipeline.name", "stock-streaming-job")
    
    # THÊM DÒNG NÀY: Bật checkpoint mỗi 10 giây
    config.set_string("execution.checkpointing.interval", "1s")
    # Đảm bảo offset được commit lên Kafka khi checkpoint thành công
    config.set_string("execution.checkpointing.mode", "EXACTLY_ONCE")
    config.set_string("parallelism.default", PARALLELISM)

    # ===== KAFKA SOURCE =====
    t_env.create_temporary_function("heavy_calc", heavy_processing)
    t_env.execute_sql(f"""
        CREATE TABLE stock_kafka (
            ticker STRING,
            `date` STRING,
            `open` DOUBLE,
            high DOUBLE,
            low DOUBLE,
            `close` DOUBLE,
            volume BIGINT,
            proctime AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{KAFKA_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'properties.group.id' = 'flink-stock-consumer',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json'
        )
    """)

    # ===== MYSQL SINK =====
    jdbc_url = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"


    t_env.execute_sql(f"""
        CREATE TABLE stock_agg (
            ticker STRING,
            window_end TIMESTAMP(3),
            avg_open DOUBLE,
            max_high DOUBLE,
            min_low DOUBLE,
            avg_close DOUBLE,
            total_volume BIGINT,
            avg_price_change DOUBLE,
            max_volatility DOUBLE,
            bullish_count BIGINT,
            bearish_count BIGINT,
            PRIMARY KEY (ticker, window_end) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'stock_streaming',
            'username' = '{MYSQL_USER}',
            'password' = '{MYSQL_PASS}',
            'driver' = 'com.mysql.cj.jdbc.Driver'
        )
    """)

    # ===== STREAMING QUERY =====
    t_env.execute_sql(f"""
        INSERT INTO stock_agg
        SELECT
            ticker,
            TUMBLE_END(proctime, INTERVAL '{INTERVAL}' SECOND),
            AVG(`open`),
            MAX(high),
            MIN(low),
            -- GỌI HÀM NẶNG Ở ĐÂY để ép dữ liệu đi qua Python process
            AVG(heavy_calc(`close`)), 
            SUM(volume),
            AVG((`close` - `open`) / NULLIF(`open`, 0) * 100),
            MAX(high - low),
            SUM(CASE WHEN `close` > `open` THEN 1 ELSE 0 END),
            SUM(CASE WHEN `close` < `open` THEN 1 ELSE 0 END)
        FROM stock_kafka
        GROUP BY ticker, TUMBLE(proctime, INTERVAL '{INTERVAL}' SECOND)
    """)

if __name__ == "__main__":
    print("=== ENV CHECK ===")
    print("KAFKA_BOOTSTRAP_SERVERS =", os.getenv("KAFKA_BOOTSTRAP_SERVERS"))
    print("KAFKA_TOPIC_STOCK      =", os.getenv("KAFKA_TOPIC_STOCK"))
    print("MYSQL_HOST             =", os.getenv("MYSQL_HOST"))
    print("MYSQL_PORT             =", os.getenv("MYSQL_PORT"))
    print("MYSQL_DATABASE         =", os.getenv("MYSQL_DATABASE"))
    print("=================")
    main()
