import os

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "34.126.159.35:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "retail-transactions")
KAFKA_TOPIC_STOCK = os.getenv("KAFKA_TOPIC_STOCK", "stock-ticks")
INTERVAL_SECONDS = int(os.getenv("INTERVAL_SECONDS", 2))

# MinIO Configuration
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "34.126.159.35:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "admin12345")
BUCKET_NAME = os.getenv("BUCKET_NAME", "stock")

# MySQL Configuration
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "123456")
MYSQL_HOST = os.getenv("MYSQL_HOST", "34.126.159.35")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", 3306))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "big_data")