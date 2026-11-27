from pyflink.table import EnvironmentSettings, TableEnvironment
import sys
sys.path.insert(1, '/home/cloud_computing/src/config')
from config_py import *


def main():
    # 1. Tạo TableEnvironment
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Cấu hình
    config = t_env.get_config().get_configuration()
    config.set_string("pipeline.name", "Stock Streaming with Transforms")
    config.set_string("parallelism.default", "1")
    
    print("=== Starting Flink Job with Transforms ===")

    # 2. Tạo Kafka source
    print("Creating Kafka source table...")
    t_env.execute_sql(f"""
        CREATE TABLE stock_ohlcv_kafka (
            ticker   STRING,
            `date`   STRING,
            `open`   DOUBLE,
            high     DOUBLE,
            low      DOUBLE,
            `close`  DOUBLE,
            volume   BIGINT,
            proctime AS PROCTIME()
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{KAFKA_TOPIC_STOCK}',
          'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP_SERVERS}',
          'properties.group.id' = 'flink-stock-group-v4',
          'scan.startup.mode' = 'latest-offset',
          'format' = 'json',
          'json.ignore-parse-errors' = 'true'
        )
    """)
    TABLE_NAME = "stock_streaming"  
    # 3. Tạo MySQL sink với thêm cột transforms
    print("Creating MySQL sink table...")
    jdbc_url = f"jdbc:mysql://{MYSQL_HOST}:3306/{MYSQL_DATABASE}"

    t_env.execute_sql(f"""
    CREATE TABLE {TABLE_NAME} (
        ticker            STRING,
        window_end        TIMESTAMP(3),
        avg_open          DOUBLE,
        max_high          DOUBLE,
        min_low           DOUBLE,
        avg_close         DOUBLE,
        total_volume      BIGINT,
        avg_price_change  DOUBLE,
        max_volatility    DOUBLE,
        bullish_count     BIGINT,
        bearish_count     BIGINT,
        PRIMARY KEY (ticker, window_end) NOT ENFORCED
    ) WITH (
        'connector' = 'jdbc',
        'url' = '{jdbc_url}',
        'table-name' = '{TABLE_NAME}',
        'username' = 'root',
        'password' = '{MYSQL_PASSWORD}',
        'driver' = 'com.mysql.cj.jdbc.Driver',
        'sink.buffer-flush.max-rows' = '1',
        'sink.buffer-flush.interval' = '0s'
    )
    """)

    # 4. Job xử lý với nhiều transforms
    print("\n=== Starting Aggregation Job with Full Transforms ===")
    
    result = t_env.execute_sql(f"""
        INSERT INTO {TABLE_NAME}
        SELECT
            ticker,
            TUMBLE_END(proctime, INTERVAL '{INTERVAL_SECONDS}' SECOND) AS window_end,
            
            -- OHLC aggregations
            AVG(`open`)   AS avg_open,
            MAX(high)   AS max_high,
            MIN(low)    AS min_low,
            AVG(`close`)  AS avg_close,
            SUM(volume) AS total_volume,
            
            -- Transform metrics
            AVG(price_change_pct) AS avg_price_change,
            MAX(volatility) AS max_volatility,
            
            -- Count trends
            SUM(CASE WHEN trend = 'BULLISH' THEN 1 ELSE 0 END) AS bullish_count,
            SUM(CASE WHEN trend = 'BEARISH' THEN 1 ELSE 0 END) AS bearish_count
            
        FROM (
            SELECT 
                ticker,
                `open`,
                high,
                low,
                `close`,
                volume,
                proctime,
                
                -- Transform 1: Price change percentage
                ROUND((`close` - `open`) / NULLIF(`open`, 0) * 100, 2) AS price_change_pct,
                
                -- Transform 2: Volatility (price range)
                ROUND(high - low, 4) AS volatility,
                
                -- Transform 3: Trend classification
                CASE 
                    WHEN `close` > `open` THEN 'BULLISH'
                    WHEN `close` < `open` THEN 'BEARISH'
                    ELSE 'NEUTRAL'
                END AS trend,
                
                -- Transform 4: Volume category
                CASE 
                    WHEN volume > 70000 THEN 'HIGH'
                    WHEN volume > 40000 THEN 'MEDIUM'
                    ELSE 'LOW'
                END AS volume_category
                
            FROM stock_ohlcv_kafka
            WHERE `close` IS NOT NULL 
              AND `open` IS NOT NULL
              AND `open` > 0
        )
        GROUP BY
            ticker,
            TUMBLE(proctime, INTERVAL '{INTERVAL_SECONDS}' SECOND)
    """)
    
    print(f"Job is running... Data will be written to MySQL every {INTERVAL_SECONDS} seconds")
    print("Transforms applied:")
    print("  - Price change percentage")
    print("  - Volatility (high-low range)")
    print("  - Trend classification (bullish/bearish)")
    print("  - Bullish/Bearish counts per window")
    result.wait()


if __name__ == "__main__":
    main()