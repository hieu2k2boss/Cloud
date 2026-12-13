# Hệ thống phân tích chứng khoán tự co giãn trên OpenStack

Bài tập lớn môn Điện toán đám mây, Nhóm 5. Hệ thống tự **thêm máy ảo khi tải tăng** và **bớt máy ảo khi tải giảm**,
chạy trên đám mây OpenStack tự cài trên laptop.

```
                    ┌───────────── OpenStack ─────────────┐
Producer ──► Kafka ─┼─► VM worker 1..3 (node_exporter) ───┼─► MySQL
             (12 partition)      ▲            │           │
                    └─────────── │ ───────────│───────────┘
                       tạo/xóa VM│            ▼ CPU
                            Autoscaler ◄── Prometheus ──► Grafana
```

| Luật | Giá trị |
|---|---|
| Thêm 1 VM | CPU trung bình ≥ 80% trong 60 giây, chưa đủ 3 VM |
| Bớt 1 VM | CPU trung bình ≤ 20% trong 120 giây, còn hơn 1 VM |
| Chờ giữa hai lần | 180 giây; bỏ qua 120 giây đầu của VM mới |

**Đã cài xong rồi?** Bỏ qua phần 1–6, xem thẳng [phần 7: chạy demo](#7-chạy-demo).

## Mục lục

1. [Chuẩn bị máy](#1-chuẩn-bị-máy)
2. [Cài OpenStack](#2-cài-openstack)
3. [Mạng cho máy ảo](#3-mạng-cho-máy-ảo)
4. [Chạy Kafka, MySQL, Grafana](#4-chạy-kafka-mysql-grafana)
5. [Giám sát: Prometheus tự tìm VM](#5-giám-sát-prometheus-tự-tìm-vm)
6. [Tạo image cho VM worker](#6-tạo-image-cho-vm-worker)
7. [Chạy demo](#7-chạy-demo)
8. [Màn hình theo dõi](#8-màn-hình-theo-dõi)
9. [Lỗi thường gặp](#9-lỗi-thường-gặp)
10. [Cấu trúc thư mục](#10-cấu-trúc-thư-mục)

Hướng dẫn dùng hai tài khoản trên Ubuntu: **`stack`** để cài và quản trị OpenStack, **`vboxuser`** để chạy mọi thứ còn lại.
Mỗi khối lệnh đều ghi rõ chạy bằng tài khoản nào.

---

## 1. Chuẩn bị máy

Cấu hình đã chạy được: laptop RAM 16 GB, VirtualBox, máy ảo **Ubuntu 22.04** có 6 vCPU, ~9 GB RAM (nên để 11–12 GB), đĩa 80 GB, card mạng NAT.

Nếu `ls /dev/kvm` báo không có, máy không dùng được KVM. Hệ thống vẫn chạy với `LIBVIRT_TYPE=qemu` ở bước 2,
nhưng mỗi VM worker cần 6–9 phút để sẵn sàng.

```bash
# user vboxuser
sudo apt update && sudo apt install -y git curl python3-venv docker.io docker-compose-v2
sudo usermod -aG docker $USER        # đăng xuất rồi đăng nhập lại để có hiệu lực
git clone <url-repo> ~/Cloud
```

## 2. Cài OpenStack

```bash
# tạo user stack (chạy bằng vboxuser)
sudo useradd -s /bin/bash -d /opt/stack -m stack && sudo chmod +x /opt/stack
echo "stack ALL=(ALL) NOPASSWD: ALL" | sudo tee /etc/sudoers.d/stack

# từ đây dùng user stack
sudo -iu stack
git clone https://opendev.org/openstack/devstack -b unmaintained/2024.1
cd devstack
```

Tạo tệp `local.conf`. `HOST_IP` là IP của máy (`ip -4 addr`); **không commit tệp này**:

```ini
[[local|localrc]]
ADMIN_PASSWORD=<mat-khau>
DATABASE_PASSWORD=$ADMIN_PASSWORD
RABBIT_PASSWORD=$ADMIN_PASSWORD
SERVICE_PASSWORD=$ADMIN_PASSWORD
HOST_IP=10.0.2.15
LIBVIRT_TYPE=qemu
disable_service tempest
SERVICE_TIMEOUT=180
Q_ML2_TENANT_NETWORK_TYPE=vxlan
Q_ML2_PLUGIN_TYPE_DRIVERS=local,flat,vlan,geneve,vxlan
```

```bash
# user stack
./stack.sh                                   # 20-40 phút

# chỉ khi dùng qemu: giảm RAM mỗi VM từ ~2,1 GB xuống ~0,6 GB
sudo sed -i '/^\[libvirt\]/a tb_cache_size = 128' /etc/nova/nova-cpu.conf
sudo systemctl restart devstack@n-cpu
```

**Kiểm tra:** `source openrc admin admin && openstack compute service list`, mọi dòng phải là `up`.

> IP khác `10.0.2.15`? Sửa lại trong `source_code/docker-compose/prometheus.yml.tmpl` và `clouds.yaml` ở bước 5.

## 3. Mạng cho máy ảo

DevStack không giữ cấu hình `br-ex` sau khi tắt máy, nên cần script này **sau mỗi lần bật máy**:

```bash
# user stack
cat > /opt/stack/fix-net.sh <<'SH'
#!/bin/bash
IFACE=$(ip route | awk '/default/{print $5; exit}')
sudo ip addr add 172.24.4.1/24 dev br-ex 2>/dev/null
sudo ip link set br-ex up
sudo ip link set br-ex mtu 1450      # bằng MTU mạng ảo, thiếu dòng này VM không tải được gói
sudo sysctl -w net.ipv4.ip_forward=1
sudo iptables -t nat -C POSTROUTING -s 172.24.4.0/24 -o $IFACE -j MASQUERADE 2>/dev/null || \
  sudo iptables -t nat -A POSTROUTING -s 172.24.4.0/24 -o $IFACE -j MASQUERADE
SH
bash /opt/stack/fix-net.sh
```

Đặt DNS, mở cổng và tạo khóa SSH (chỉ làm một lần):

```bash
# user stack, trong ~/devstack
source openrc admin admin
openstack subnet set private-subnet --dns-nameserver 8.8.8.8 --dns-nameserver 1.1.1.1

# nhóm "default" có ở nhiều project nên phải dùng ID
SG=$(openstack security group list --project admin -f value -c ID -c Name | awk '$2=="default"{print $1}')
openstack security group rule create --protocol icmp $SG
openstack security group rule create --protocol tcp --dst-port 22 $SG
openstack security group rule create --protocol tcp --dst-port 9100 $SG
echo "WORKER_SG=$SG"                         # ghi lại, dùng ở bước 7

openstack keypair create mykey > ~/mykey.pem && chmod 600 ~/mykey.pem
```

**Kiểm tra VM ra được Internet:**

```bash
# user stack
openstack server create --flavor m1.tiny --image cirros-0.6.2-x86_64-disk \
  --key-name mykey --network private --security-group $SG --wait vm-test
IP=$(openstack floating ip create public -f value -c floating_ip_address)
openstack server add floating ip vm-test $IP
ssh -i ~/mykey.pem cirros@$IP ping -c 3 8.8.8.8
openstack server stop vm-test                # tắt đi để dành RAM
```

## 4. Chạy Kafka, MySQL, Grafana

Chạy `kafka.yml` trước vì nó tạo mạng Docker dùng chung. Không dùng `--remove-orphans`: các tệp compose nằm chung thư mục nên Docker sẽ xóa nhầm.

```bash
# user vboxuser
cd ~/Cloud/source_code/docker-compose
docker compose -f kafka.yml up -d kafka kafka-exporter
docker compose -f mysql.yml up -d
docker compose -f grafana.yml up -d

docker exec kafka-kraft kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic stock-ticks --partitions 12 --replication-factor 1

# chờ MySQL khởi động khoảng 30 giây rồi tạo bảng
docker exec -i my-mysql mysql -utestuser -ppass123 testdb < ../src/stream/sql/init.sql

# môi trường Python
python3 -m venv ~/venv-worker
~/venv-worker/bin/pip install -r ../src/stream/worker/requirements.txt openstacksdk requests python-openstackclient
```

**Kiểm tra:** `docker ps` có `kafka-kraft`, `kafka-exporter`, `my-mysql` (cổng 3307), `grafana`.

## 5. Giám sát: Prometheus tự tìm VM

Autoscaler và Prometheus dùng một *application credential* riêng, không dùng mật khẩu admin.

```bash
# user stack
cd ~/devstack && source openrc admin admin
openstack application credential create autoscaler -c id -c secret
```

Lưu `id` và `secret` vừa hiện ra vào tệp của `vboxuser` (secret chỉ hiện một lần):

```bash
# user vboxuser
mkdir -p ~/.config/openstack && cat > ~/.config/openstack/clouds.yaml <<'YAML'
clouds:
  devstack-autoscaler:
    auth_type: v3applicationcredential
    auth:
      auth_url: http://10.0.2.15/identity
      application_credential_id: <id>
      application_credential_secret: <secret>
    region_name: RegionOne
    identity_api_version: 3
YAML
chmod 600 ~/.config/openstack/clouds.yaml

cd ~/Cloud/source_code/docker-compose
./gen-prometheus.sh                          # sinh prometheus.yml (có secret, đã bỏ khỏi git)
docker compose -f kafka.yml up -d prometheus
```

**Kiểm tra:** lệnh dưới phải liệt kê được `vm-test`:

```bash
~/venv-worker/bin/openstack --os-cloud devstack-autoscaler server list
```

**Cách VM mới tự được giám sát:**

1. Autoscaler tạo VM, gắn nhãn `role=worker` và gửi kèm [worker-userdata.yaml](source_code/src/stream/vm/worker-userdata.yaml).
2. Khi VM khởi động, cloud-init bật `node_exporter` (cổng 9100) và worker.
3. Prometheus hỏi Nova mỗi 15 giây, thấy VM có nhãn thì tự thu số liệu. VM bị xóa thì tự bỏ khỏi danh sách.

## 6. Tạo image cho VM worker

Image chứa sẵn thư viện Python, `node_exporter` và worker để VM mới không phải tải gì. Làm một lần, mất 15–30 phút nếu không có KVM.

```bash
# user vboxuser: tải Ubuntu và chép sang chỗ user stack đọc được
mkdir -p ~/images && curl -L -o ~/images/ubuntu-24.04-minimal.img \
  https://cloud-images.ubuntu.com/minimal/releases/noble/release/ubuntu-24.04-minimal-cloudimg-amd64.img
sudo mkdir -p /opt/stack/worker-build
sudo cp -r ~/images/ubuntu-24.04-minimal.img ~/Cloud/source_code/src/stream/{vm,worker} /opt/stack/worker-build/
sudo chown -R stack:stack /opt/stack/worker-build

# chạy bằng user stack
sudo -iu stack env IMG_FILE=/opt/stack/worker-build/ubuntu-24.04-minimal.img \
  bash /opt/stack/worker-build/vm/build_worker_image.sh
```

**Kiểm tra:** dòng cuối in `XONG: worker-image đã sẵn sàng.`

Sửa `worker.py` thì **không** cần tạo lại image: autoscaler gửi mã mới nhất vào mỗi VM lúc tạo. Chỉ tạo lại khi đổi thư viện trong `requirements.txt`.

## 7. Chạy demo

**Mỗi lần bật lại máy**, chạy trước:

```bash
sudo bash /opt/stack/fix-net.sh
docker ps
```

**Cửa sổ 1: autoscaler.** Nó tự tạo VM worker đầu tiên, và tự xóa các VM cũ đã tắt.

```bash
# user vboxuser
export WORKER_SG=<ID ghi lại ở bước 3>
cd ~/Cloud/source_code/src/autoscaler
~/venv-worker/bin/python autoscaler.py --min 1 --max 3 --mc-paths 2000
```

Chờ khoảng 10 phút tới khi log hiện `hold:min`, nghĩa là VM đầu tiên đã sẵn sàng.

**Cửa sổ 2: tạo tải** (4 phút thường, 25 phút cao gấp 6, 20 phút thường):

```bash
cd ~/Cloud/source_code/src/demo
bash demo_scenario.sh
```

**Kết quả mong đợi** (số đo ngày 13/12/2026):

| Sau khi tải tăng | Sự kiện |
|---|---|
| ~2 phút | CPU ≥ 80%, log hiện `SCALE OUT ... 1->2 VM` |
| ~8 phút | VM 2 gửi số liệu, bắt đầu nhận việc |
| ~11 phút | `SCALE OUT ... 2->3 VM` |
| ~20 phút | VM 3 nhận việc, số tin tồn giảm dần về 0 |
| ~3 phút sau khi tải giảm | `SCALE IN ... 3->2 VM`, rồi `2->1 VM` sau ~3 phút nữa |

**Tính lượng tài nguyên tiết kiệm:**

```bash
cd ~/Cloud/source_code/src/autoscaler
~/venv-worker/bin/python report.py --since 2026-12-13T20:22:50
```

**Dừng:** nhấn Ctrl+C ở hai cửa sổ. Các VM worker vẫn còn; xóa bằng:

```bash
~/venv-worker/bin/openstack --os-cloud devstack-autoscaler server list
~/venv-worker/bin/openstack --os-cloud devstack-autoscaler server delete <tên-vm-worker>
```

### Đổi thông số

| Muốn | Cách làm |
|---|---|
| Đổi số VM tối đa | `autoscaler.py --max 4` (mỗi VM cần ~0,6 GB RAM trống) |
| Đổi ngưỡng | `--high 80 --low 20 --high-for 60 --low-for 120` |
| Đổi kịch bản tải | `demo_scenario.sh <tin/giây> <hệ số> <giây> <giây> <giây>`, ví dụ `60 9 240 2700 2100` |
| Chạy thử, không tạo VM | `autoscaler.py --dry-run` |

## 8. Màn hình theo dõi

| Màn hình | Địa chỉ | Xem gì |
|---|---|---|
| Horizon | http://localhost/dashboard | Danh sách VM. Đăng nhập `admin`, chọn project **admin** |
| Grafana | http://localhost:3000/d/autoscale | CPU, số VM, thông lượng, số tin tồn (`admin` / `admin123`) |
| Prometheus | http://localhost:9090/targets | Nhóm `openstack-workers`: VM được tự phát hiện |

```bash
tail -f ~/Cloud/source_code/src/autoscaler/logs/autoscaler.log      # quyết định của autoscaler

docker exec kafka-kraft kafka-consumer-groups --bootstrap-server kafka:29092 \
  --describe --group stock-workers                                  # VM nào giữ partition nào
```

## 9. Lỗi thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| Không ping được floating IP, worker không nối được Kafka | Chưa chạy `fix-net.sh` sau khi bật máy |
| VM có mạng nhưng không tải được gói | MTU của `br-ex` phải là 1450: `ip link show br-ex` |
| VM báo `Temporary failure resolving` | Chưa đặt DNS cho `private-subnet` (bước 3) |
| Target trong Prometheus DOWN | Bình thường trong 6–9 phút đầu. Lâu hơn thì SSH vào VM, chạy `cloud-init status --long` |
| Không có target nào trong `openstack-workers` | Kiểm tra `clouds.yaml`, chạy lại `gen-prometheus.sh` và `docker restart prometheus` |
| Horizon trống | Đang ở project `demo`, chuyển sang `admin` |
| `More than one SecurityGroup exists` | Dùng ID của nhóm, không dùng tên `default` |
| Cổng 3306 bị chiếm | Đó là MySQL của DevStack, đừng tắt. MySQL của dự án dùng cổng 3307 |
| VM chậm, mất số liệu liên tục | Máy quá tải. Đóng bớt ứng dụng, kiểm tra bằng `uptime` và `free -m` |

SSH vào VM worker: `ssh -i mykey.pem ubuntu@<floating-ip>` (khóa nằm ở `/opt/stack/mykey.pem`).

## 10. Cấu trúc thư mục

```
report/                          slide, báo cáo PDF và mã nguồn LaTeX
source_code/
├── docker-compose/
│   ├── kafka.yml, mysql.yml, grafana.yml
│   ├── prometheus.yml.tmpl      mẫu cấu hình, gen-prometheus.sh sinh tệp thật
│   └── grafana/                 dashboard nạp tự động
└── src/
    ├── autoscaler/              autoscaler.py, report.py, logs/
    ├── demo/                    demo_scenario.sh, calibrate.sh
    └── stream/
        ├── producer_final.py    sinh dữ liệu giả lập
        ├── worker/              worker.py chạy trong VM
        ├── sql/init.sql         bảng kết quả
        └── vm/                  tạo image và cấu hình cloud-init
```

Các tệp `airflow`, `flink`, `spark`, `minio` trong `docker-compose/` thuộc phiên bản cũ, demo này không dùng tới.

## Hạn chế đã biết

- Không có KVM thì VM mới cần 6–9 phút mới nhận việc.
- Khi bớt VM, worker bị ngắt trước khi kịp ghi xong, có thể mất phần dữ liệu của cửa sổ 2 giây đang tính. Đo thực tế lệch 225 trên 543.702 tin (0,04%).
- Dữ liệu giá là giả lập.

## Bảo mật

Không commit `local.conf`, `mykey.pem`, `clouds.yaml`, `prometheus.yml`. Mật khẩu MySQL và Grafana trong repo chỉ dùng cho demo.
