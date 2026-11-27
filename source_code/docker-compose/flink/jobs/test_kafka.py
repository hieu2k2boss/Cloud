# test_kafka_consumer.py
from kafka import KafkaConsumer, TopicPartition
import json

TOPIC = "stock-ticks"
GROUP_ID = "flink-stock-group-v4"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="34.87.148.112:19092",
    auto_offset_reset="earliest",  # Bắt đầu từ bản ghi cũ nhất
    group_id=GROUP_ID,
    enable_auto_commit=False,      # Tắt tự động để mình tự kiểm soát việc commit
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    # Thoát ra nếu sau 5 giây không có message mới (đã quét sạch)
    consumer_timeout_ms=5000 
)

print(f"🚀 Scanning and committing all messages in topic: {TOPIC}...")

try:
    count = 0
    for msg in consumer:
        count += 1
        if count % 100 == 0:
            print(f"✅ Processed {count} messages...")
        
        # Commit định kỳ hoặc commit sau mỗi message
        consumer.commit() 

    print(f"🏁 Finished! Committed total {count} messages.")
    print(f"Group '{GROUP_ID}' is now at the LATEST offset.")

except Exception as e:
    print(f"❌ Error: {e}")
finally:
    consumer.close()