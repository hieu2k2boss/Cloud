# Demo: tự động co giãn nhóm VM worker

## Luồng xử lý

```
producer_final.py ──> Kafka stock-ticks (12 partition, key=ticker) ──> consumer group "stock-workers"
                                                                       ├─ VM worker-1 ─┐
                                                                       ├─ VM worker-2 ─┼─> MySQL stock_streaming
                                                                       └─ VM worker-3 ─┘
VM worker: node_exporter :9100 ──(openstack_sd_configs, metadata role=worker)──> Prometheus ──> Grafana
                                                                                    │
autoscaler.py ── hỏi CPU TB nhóm mỗi 15s ───────────────────────────────────────────┘
      └── scale out / in qua OpenStack API (Nova + Neutron floating IP), app credential
```

## Luật co giãn

| Luật | Giá trị |
|---|---|
| Chỉ số | CPU trung bình của các VM worker (node_exporter, `rate(...[1m])`) |
| Scale out | CPU TB ≥ 80% liên tục 60 giây, số VM < 3 |
| Scale in | CPU TB ≤ 20% liên tục 120 giây, số VM > 1 (xóa VM mới nhất) |
| Cooldown | 180 giây sau mỗi lần scale; không đánh giá khi còn VM đang boot |
| Tạo VM | `worker-image` + flavor `ds1G` + user-data cloud-init + metadata `role=worker` + floating IP |
| Xóa VM | gọi Nova tắt VM rồi xóa VM và floating IP. Đo 13/12/2026: VM tắt sau 3-4 giây, worker rời nhóm do mất heartbeat (chưa kịp flush), Kafka chia lại việc sau ~15 giây |

## Chuẩn bị (mỗi lần bật lại máy)

```bash
sudo bash /opt/stack/fix-net.sh                          # br-ex 172.24.4.1 + NAT
docker ps                                                # kafka-kraft, my-mysql, prometheus, kafka-exporter, grafana
```

## Chạy demo (3 terminal)

```bash
# Terminal 1: autoscaler (user vboxuser)
cd ~/Cloud/source_code/src/autoscaler
~/venv-worker/bin/python autoscaler.py --mc-paths <giá trị đã chỉnh>

# Terminal 2: chờ autoscaler tạo đủ 1 VM và VM đã có số liệu, rồi chạy kịch bản tải
cd ~/Cloud/source_code/src/demo
bash demo_scenario.sh 200 5            # 5 phút tải thường -> 20 phút x5 -> 15 phút tải thường

# Terminal 3: theo dõi Kafka và OpenStack
watch -n5 'docker exec kafka-kraft kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group stock-workers | sort -k3 -n'
```

Màn hình cần quay:
- Grafana: http://localhost:3000/d/autoscale (admin / admin123)
- Prometheus Targets: http://localhost:9090/targets (job `openstack-workers` tự thêm/bớt VM)
- Horizon: Project > Compute > Instances (VM `worker-MMDD-HHMMSS` xuất hiện/biến mất)
- Log autoscaler: các dòng `SCALE OUT` / `SCALE IN`

## Diễn biến mong đợi

| Thời điểm | Sự kiện |
|---|---|
| Pha 1 | 1 VM, CPU khoảng 30–40%, lag ≈ 0 |
| Pha 2 + 1 phút | CPU > 80%, lag tăng → `SCALE OUT` tạo VM thứ 2 |
| + ~7 phút | VM 2 boot xong, Prometheus tự scrape, Kafka chia lại partition (6/6), CPU giảm nhưng vẫn cao → tạo VM 3 |
| + ~8 phút | 3 VM (4/4/4 partition), CPU ~60%, lag về 0 |
| Pha 3 + 2 phút | CPU < 20% → `SCALE IN` xóa VM mới nhất; sau cooldown tiếp tục về 1 VM |

VM boot chậm (khoảng 6–7 phút) do DevStack chạy `LIBVIRT_TYPE=qemu` (không có nested KVM).
Trên cloud thật có KVM, thời gian này chỉ khoảng 30–60 giây.

## Số liệu cho báo cáo

```bash
cd ~/Cloud/source_code/src/autoscaler
~/venv-worker/bin/python report.py --since 2026-12-13T17:00:00
```

Script in ra VM-phút thực dùng so với cấp cố định 3 VM, cùng danh sách các lần scale.
Số liệu lấy từ `logs/metrics.csv`; log quyết định nằm ở `logs/autoscaler.log`.
