-- Chạy: docker exec -i my-mysql mysql -utestuser -ppass123 testdb < sql/init.sql
CREATE TABLE IF NOT EXISTS stock_streaming (
    ticker           VARCHAR(16)  NOT NULL,
    window_end       DATETIME(3)  NOT NULL,
    avg_open         DOUBLE,
    max_high         DOUBLE,
    min_low          DOUBLE,
    avg_close        DOUBLE,
    total_volume     BIGINT,
    avg_price_change DOUBLE,
    max_volatility   DOUBLE,
    bullish_count    BIGINT,
    bearish_count    BIGINT,
    avg_var95        DOUBLE,          -- VaR 95% trung bình (Monte Carlo)
    msg_count        INT,             -- số bản ghi trong cửa sổ
    worker           VARCHAR(64),     -- worker nào xử lý cửa sổ này
    PRIMARY KEY (ticker, window_end),
    KEY idx_window_end (window_end)
);
