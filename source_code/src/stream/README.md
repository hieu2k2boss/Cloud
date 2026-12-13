# Luồng stream co giãn: Producer -> Kafka -> Worker (consumer group) -> MySQL

> Tài liệu cũ của riêng phần stream. Hướng dẫn cài đặt và chạy đầy đủ, mới nhất: xem README.md ở thư mục gốc.

Chạy trên Ubuntu host (user vboxuser). Kafka đang quảng bá ở 172.24.4.1:19092,
MySQL dự án ở cổng 3307. Nhớ chạy ~/fix-net.sh sau mỗi lần bật VM Ubuntu
(để br-ex có IP 172.24.4.1), nếu không producer/worker không kết nối được Kafka.

## 1. Tạo bảng
    docker exec -i my-mysql mysql -utestuser -ppass123 testdb < sql/init.sql

## 2. Cài thư viện
    sudo apt install -y python3-venv
    python3 -m venv ~/venv && source ~/venv/bin/activate
    pip install -r worker/requirements.txt
    # nếu kafka-python lỗi trên Python 3.12: pip install kafka-python-ng

## 3. Chạy thử trên máy (chưa cần OpenStack)
Terminal 1 - worker số 1:
    source ~/venv/bin/activate && python worker/worker.py

Terminal 2 - producer tải thường:
    source ~/venv/bin/activate && python producer_final.py --rate 300

Terminal 3 - thêm worker số 2, 3 (cùng group, Kafka tự chia lại partition):
    source ~/venv/bin/activate && WORKER_ID=w2 python worker/worker.py

Xem phân chia partition và lag:
    docker exec kafka-kraft kafka-consumer-groups --bootstrap-server kafka:29092 \
        --describe --group stock-workers
    curl -s localhost:9308/metrics | grep consumergroup_lag | head

Xem dữ liệu đã ghi:
    docker exec -it my-mysql mysql -utestuser -ppass123 testdb -e \
      "SELECT worker, COUNT(*) FROM stock_streaming GROUP BY worker;"

## 4. Tạo tải đột biến (demo scale)
    python producer_final.py --mode spike --rate 300 --factor 8 --calm 60 --burst 120

## 5. Chỉnh tải CPU
Biến MC_PATHS (mặc định 2000) là số đường Monte Carlo cho mỗi bản ghi.
- Trên máy host (không giả lập): 1 core xử lý khoảng 8.000 bản ghi/giây ở MC_PATHS=2000
  (đo trong môi trường thử của mình), nên để thấy CPU đầy hãy tăng MC_PATHS lên 20000.
- Trong VM worker chạy qemu (không có KVM) tốc độ thấp hơn rất nhiều: hãy đo bằng
  1 worker thật rồi chỉnh MC_PATHS và --rate sao cho CPU ~30-40% ở tải thường
  và vượt 80% khi burst.

## Lưu ý thiết kế
- Message có key = ticker nên mỗi mã chỉ nằm ở 1 partition, mỗi mã chỉ do 1 worker xử lý
  tại một thời điểm, tổng hợp cửa sổ vẫn đúng. Số worker hữu ích tối đa = 12 partition.
- Ghi MySQL dạng upsert theo (ticker, window_end) nên xử lý lại sau khi worker bị xóa
  (scale in) không tạo bản ghi trùng.
- Khi bị mất partition worker tự flush cửa sổ đang mở rồi mới nhả (Rebalance listener).
