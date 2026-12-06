# Hệ thống theo dõi chứng khoán tự co giãn trên OpenStack

Bài tập lớn môn Cloud Computing. Triển khai một đám mây IaaS mã nguồn mở (OpenStack) chạy cục bộ, rồi chạy trên đó
một luồng xử lý dữ liệu chứng khoán thời gian thực có khả năng **tự co giãn (auto scale)** theo tải.

## 1. Bài toán

| Nỗi đau | Cách hệ thống giải |
|---|---|
| Có hàng nghìn mã, không ai theo dõi tay; biến động mạnh chỉ kéo dài vài phút | Tính chỉ báo từng mã theo cửa sổ 2 giây, theo thời gian thực |
| Hệ thống chậm hoặc sập đúng lúc mở cửa / có tin lớn (tải tăng 5–10 lần) | Tự thêm VM worker khi CPU tăng cao |
| Mua máy đủ cho giờ cao điểm thì phần lớn thời gian máy ngồi không | Tự xóa bớt VM worker khi tải giảm |

## 2. Kiến trúc

```
                         ┌──────────── Ubuntu host (VM VirtualBox) ────────────┐
Producer ──► Kafka ──────┤  docker: Kafka, MySQL, Prometheus, kafka-exporter    │
(rate/spike) 12 partition│                                                      │
                         │  OpenStack (DevStack)                                │
                         │   └── VM worker 1..N  (consumer group "stock-workers")│
                         └──────────────────────────────────────────────────────┘
Worker: đọc Kafka ► cửa sổ 2s theo mã ► chỉ báo + Monte Carlo VaR ► MySQL (upsert)
```

- Message có `key = ticker`, nên mỗi mã chỉ vào một partition và chỉ một worker xử lý tại một thời điểm.
- Các worker cùng `group_id`, Kafka tự chia lại 12 partition khi số worker thay đổi. Số worker hữu ích tối đa là 12.
- Ghi MySQL theo `(ticker, window_end)` bằng upsert, nên xử lý lại sau khi xóa worker không tạo bản ghi trùng.

## 3. Trạng thái hiện tại

| Hạng mục | Trạng thái |
|---|---|
| 1a. Cung cấp máy ảo (OpenStack) | Xong |
| 1b. Mạng ảo, VM ra Internet | Xong (cần chạy `fix-net.sh`, xem mục 4.3) |
| 1c. GUI (Horizon) và API | Xong |
| Kafka, MySQL, Prometheus bằng docker | Xong |
| Producer có điều khiển tốc độ, worker, schema MySQL | Xong (đã có code) |
| Image worker (Glance), cloud-init | Chưa làm |
| Prometheus `openstack_sd`, Grafana dashboard | Chưa làm |
| Autoscaler gọi API OpenStack | Chưa làm |

## 4. Cài đặt

### 4.1 Yêu cầu

- Máy Windows hoặc Linux, tối thiểu 16 GB RAM.
- VirtualBox 7.x, ISO Ubuntu Server 24.04.
- VM Ubuntu: 6 vCPU, 10 GB RAM, đĩa 80 GB. Adapter 1 là NAT, Adapter 2 là Host-only (Promiscuous = Allow All).
- Trên Windows phải tắt hypervisor của Windows (Memory integrity, Hyper-V, VBS) nếu muốn bật nested virtualization.
  Nếu không tắt được, dùng `LIBVIRT_TYPE=qemu` (chạy được, VM con chậm hơn nhiều).

### 4.2 Cài OpenStack (DevStack)

Trên Ubuntu, tạo user `stack` rồi:

```bash
sudo -i -u stack
git clone https://opendev.org/openstack/devstack -b stable/2026.1
cd devstack
```

Tạo `local.conf` (điền mật khẩu và IP của bạn, **không commit file này**):

```ini
[[local|localrc]]
ADMIN_PASSWORD=<mat-khau>
DATABASE_PASSWORD=$ADMIN_PASSWORD
RABBIT_PASSWORD=$ADMIN_PASSWORD
SERVICE_PASSWORD=$ADMIN_PASSWORD
HOST_IP=<ip-cua-may>
LIBVIRT_TYPE=qemu
disable_service tempest c-api c-sch c-vol
disable_service s-proxy s-object s-container s-account
```

Chạy `./stack.sh` trong `tmux` (khoảng 20–40 phút), xong thì snapshot VM.

### 4.3 Mạng cho floating IP (làm lại sau mỗi lần bật VM Ubuntu)

```bash
cat > ~/fix-net.sh <<'EOF'
#!/bin/bash
IFACE=$(ip route | awk '/default/{print $5; exit}')
sudo ip addr add 172.24.4.1/24 dev br-ex 2>/dev/null
sudo ip link set br-ex up
sudo sysctl -w net.ipv4.ip_forward=1
sudo iptables -t nat -C POSTROUTING -s 172.24.4.0/24 -o $IFACE -j MASQUERADE 2>/dev/null || \
  sudo iptables -t nat -A POSTROUTING -s 172.24.4.0/24 -o $IFACE -j MASQUERADE
EOF
chmod +x ~/fix-net.sh && ~/fix-net.sh
```

Kafka quảng bá địa chỉ `172.24.4.1`, nên nếu `br-ex` chưa có IP này thì producer và worker không kết nối được Kafka.

### 4.4 Kiểm tra OpenStack (bằng chứng 1a, 1b, 1c)

```bash
cd ~/devstack && source openrc admin admin
openstack compute service list
openstack network agent list

# Security group "default" có ở nhiều project nên phải dùng ID
PROJECT_ID=$(openstack project show admin -f value -c id)
SG=$(openstack security group list --project $PROJECT_ID -f value -c ID -c Name | awk '$2=="default"{print $1}')
openstack security group rule create --proto icmp $SG
openstack security group rule create --proto tcp --dst-port 22 $SG
openstack security group rule create --proto tcp --dst-port 9100 $SG

openstack keypair create mykey > ~/mykey.pem && chmod 600 ~/mykey.pem
openstack server create --flavor m1.tiny --image cirros-0.6.2-x86_64-disk \
  --key-name mykey --network private vm-test
openstack floating ip create public
openstack server add floating ip vm-test <floating-ip>

ssh -i ~/mykey.pem cirros@<floating-ip>      # rồi: ping -c 3 8.8.8.8
```

- GUI: mở `http://localhost/dashboard` trên Ubuntu (hoặc forward cổng 8080 → 80 trong VirtualBox), đăng nhập `admin`.
- API: `TOKEN=$(openstack token issue -f value -c id)` rồi
  `curl -s -H "X-Auth-Token: $TOKEN" http://<HOST_IP>/compute/v2.1/servers`.

## 5. Chạy hạ tầng stream (docker, user `vboxuser`)

```bash
sudo apt install -y docker.io docker-compose-v2
sudo usermod -aG docker $USER && newgrp docker

cd ~/Cloud/source_code/docker-compose
docker compose -f kafka.yml up -d kafka kafka-exporter prometheus
docker compose -f mysql.yml up -d

docker exec kafka-kraft kafka-topics --bootstrap-server kafka:29092 \
  --create --topic stock-ticks --partitions 12 --replication-factor 1
```

Hai chỗ cấu hình quan trọng:

- `kafka.yml`: `KAFKA_ADVERTISED_LISTENERS` phải là `PLAINTEXT://kafka:29092,PLAINTEXT_HOST://172.24.4.1:19092`.
- `mysql.yml`: cổng ngoài là **3307** (`"3307:3306"`), vì cổng 3306 đã do MySQL của DevStack dùng. Không tắt MySQL đó.

Đừng dùng `--remove-orphans`, vì Kafka và MySQL nằm ở hai file compose khác nhau cùng thư mục.

## 6. Chạy luồng stream

Chạy từ `~/Cloud/source_code/src`.

```bash
# Tạo bảng
docker exec -i my-mysql mysql -utestuser -ppass123 testdb < sql/init.sql

# Cài thư viện
sudo apt install -y python3-venv
python3 -m venv ~/venv && source ~/venv/bin/activate
pip install -r worker/requirements.txt        # lỗi trên Python 3.12: pip install kafka-python-ng
```

Chạy thử trên máy:

```bash
python worker/worker.py                          # terminal 1: worker số 1
python stream/producer_final.py --rate 300       # terminal 2: tải thường
WORKER_ID=w2 python worker/worker.py             # terminal 3: worker số 2 (Kafka tự chia lại partition)
```

Tạo tải đột biến để demo scale:

```bash
python stream/producer_final.py --mode spike --rate 300 --factor 8 --calm 60 --burst 120
```

### Tham số

| Tham số | Ý nghĩa |
|---|---|
| `--rate` | Số message/giây ở trạng thái thường |
| `--mode normal \| spike` | Tải cố định, hoặc luân phiên thường và burst |
| `--factor`, `--calm`, `--burst` | Hệ số nhân tải, số giây ở mỗi pha (mode spike) |
| `--symbols` | Số mã cổ phiếu (mặc định 150) |
| `MC_PATHS` (biến môi trường của worker) | Số đường Monte Carlo cho mỗi bản ghi, dùng để chỉnh tải CPU |

Các biến môi trường khác của worker: `KAFKA_BOOTSTRAP_SERVERS`, `GROUP_ID`, `WORKER_ID`, `MYSQL_HOST`, `MYSQL_PORT`, `WINDOW_SECONDS`.

Trong VM chạy qemu, tốc độ tính toán thấp hơn nhiều so với host, nên cần đo thực tế rồi chỉnh `MC_PATHS` và `--rate`
sao cho CPU khoảng 30–40% ở tải thường và vượt 80% khi burst.

### Quan sát

```bash
# Partition chia cho worker nào, lag bao nhiêu
docker exec kafka-kraft kafka-consumer-groups --bootstrap-server kafka:29092 \
  --describe --group stock-workers
curl -s localhost:9308/metrics | grep consumergroup_lag | head

# Worker nào đã ghi bao nhiêu cửa sổ
docker exec -it my-mysql mysql -utestuser -ppass123 testdb \
  -e "SELECT worker, COUNT(*) FROM stock_streaming GROUP BY worker;"
```

## 7. Thiết kế auto scale (dự kiến, chưa triển khai)

- Prometheus tự phát hiện VM worker bằng `openstack_sd_configs` và scrape `node_exporter` (cổng 9100).
- Autoscaler gọi API Nova (`openstacksdk`) để tạo hoặc xóa VM worker từ image đã đóng sẵn.
- Ngưỡng ban đầu (sẽ chỉnh sau khi đo thực tế): CPU trung bình nhóm worker vượt 80% trong 1 phút thì thêm 1 VM;
  dưới 30% trong vài phút thì xóa VM mới nhất; tối thiểu 1, tối đa 3 worker (giới hạn bởi RAM); có thời gian chờ giữa hai lần scale.

## 8. Cấu trúc thư mục

```
Cloud/
├── README.md
├── Report/
└── source_code/
    ├── docker-compose/     kafka.yml, mysql.yml, prometheus.yml, grafana.yml, ...
    └── src/
        ├── config/
        ├── stream/         producer_final.py
        ├── worker/         worker.py, requirements.txt
        └── sql/            init.sql
```

## 9. Xử lý lỗi thường gặp

| Lỗi | Nguyên nhân và cách xử lý |
|---|---|
| `Missing value auth-url required` | Chưa nạp biến môi trường. Chạy `cd ~/devstack && source openrc admin admin` |
| `More than one SecurityGroup exists with the name 'default'` | Dùng ID của group `default` thuộc project admin (xem mục 4.4) |
| Ping floating IP không thông, `br-ex` ở trạng thái DOWN | Chạy `~/fix-net.sh` |
| `failed to bind host port 0.0.0.0:3306` | MySQL của DevStack đang giữ cổng 3306. Đổi cổng docker thành 3307 |
| MySQL docker báo lỗi socket ngay sau khi chạy | Lần đầu cần thời gian khởi tạo. Đợi và xem `docker logs my-mysql` |
| Ô Nested VT-x của VirtualBox bị mờ | Windows đang giữ ảo hóa (VBS, Hyper-V). Tắt chúng, hoặc dùng `LIBVIRT_TYPE=qemu` |
| Producer hoặc worker không nối được Kafka | `br-ex` chưa có IP `172.24.4.1`, hoặc `kafka.yml` còn IP quảng bá cũ |
| Agent `OVN Metadata` hiện `XXX` | Chạy `sudo systemctl restart devstack@q-ovn-metadata-agent` rồi kiểm tra lại |

## 10. Lưu ý bảo mật

- Không commit `local.conf`, `mykey.pem`, file `.env`. Mật khẩu MySQL trong `mysql.yml` (`pass123`, `123456`) chỉ là giá trị demo.
- Nên đổi mật khẩu admin OpenStack nếu đã để lộ trong ảnh chụp màn hình hoặc báo cáo.