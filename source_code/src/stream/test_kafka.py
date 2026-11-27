# test_kafka_consumer.py
from kafka import KafkaConsumer
import json

TOPIC = "stock-ticks"
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="34.87.148.112:19092",
    auto_offset_reset="earliest",      # QUAN TRỌNG: Đọc từ đầu
    group_id="test-group-new-01",      # Đổi tên group mới hoàn toàn
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("🚀 Waiting for messages...")
for msg in consumer:
    print("📩 Received:", msg.value)
