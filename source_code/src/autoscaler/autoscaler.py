"""
Autoscaler cho nhóm VM worker: Prometheus (CPU trung bình) -> quyết định -> OpenStack API (Nova/Neutron).

Luật (mặc định, chỉnh bằng tham số dòng lệnh):
  - scale OUT khi CPU TB nhóm >= 80% liên tục 60s  (và số VM < max)
  - scale IN  khi CPU TB nhóm <= 20% liên tục 120s (và số VM > min)
  - cooldown sau mỗi lần scale; không scale khi còn VM đang boot (chưa gửi số liệu)
  - tạo VM: image worker-image + user-data cloud-init (bật node_exporter + worker) + metadata role=worker
            + floating IP  => Prometheus tự phát hiện qua openstack_sd_configs
  - xóa VM: chọn VM mới nhất, tắt mềm (worker nhận SIGTERM, flush + commit offset) rồi xóa VM
            và giải phóng floating IP

Xác thực bằng application credential trong ~/.config/openstack/clouds.yaml (cloud "devstack-autoscaler").
Mọi quyết định ghi vào logs/autoscaler.log, số liệu từng chu kỳ ghi vào logs/metrics.csv.
"""
import argparse
import base64
import csv
import logging
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import openstack
import requests

HERE = Path(__file__).resolve().parent
DEFAULT_USERDATA = HERE.parent / "stream" / "vm" / "worker-userdata.yaml"
WORKER_PY = HERE.parent / "stream" / "worker" / "worker.py"

# bận / tổng (không dùng 1 - idle: VM qemu không KVM bị mất tick nên tổng các mode < 100%)
Q_CPU = ('100 * sum by (instance) (rate(node_cpu_seconds_total{job="openstack-workers",mode!="idle"}[1m]))'
         ' / sum by (instance) (rate(node_cpu_seconds_total{job="openstack-workers"}[1m]))')
Q_LAG = 'sum(kafka_consumergroup_lag{consumergroup="stock-workers",topic="stock-ticks"})'
Q_RATE = 'sum(rate(kafka_topic_partition_current_offset{topic="stock-ticks"}[1m]))'


def parse_args():
    p = argparse.ArgumentParser(description="Autoscaler nhóm VM worker trên OpenStack")
    a = p.add_argument
    a("--cloud", default="devstack-autoscaler")
    a("--prometheus", default=os.getenv("PROM_URL", "http://localhost:9090"))
    a("--image", default="worker-image")
    a("--flavor", default="ds1G")
    a("--network", default="private")
    a("--security-group", default=os.getenv("WORKER_SG", "abbb3501-6af7-46fc-ab23-1d003f8c9730"),
      help="ID security group (tên 'default' bị trùng giữa các project)")
    a("--key", default="mykey")
    a("--userdata", default=str(DEFAULT_USERDATA))
    a("--mc-paths", default=os.getenv("MC_PATHS", "2000"), help="thay __MC_PATHS__ trong user-data")
    a("--min", type=int, default=1)
    a("--max", type=int, default=3)
    a("--high", type=float, default=80.0)
    a("--low", type=float, default=20.0)
    a("--high-for", type=int, default=60, help="giây CPU phải >= high trước khi scale out")
    a("--low-for", type=int, default=120, help="giây CPU phải <= low trước khi scale in")
    a("--cooldown-out", type=int, default=180)
    a("--cooldown-in", type=int, default=180)
    a("--interval", type=int, default=15)
    a("--warmup", type=int, default=120, help="giây bỏ qua CPU của VM vừa lên (dư âm boot)")
    a("--boot-timeout", type=int, default=1200, help="giây chờ VM mới gửi số liệu trước khi cảnh báo")
    a("--logdir", default=str(HERE / "logs"))
    a("--dry-run", action="store_true", help="chỉ in quyết định, không gọi API tạo/xóa VM")
    return p.parse_args()


class Autoscaler:
    def __init__(self, args):
        self.a = args
        Path(args.logdir).mkdir(parents=True, exist_ok=True)
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
        self.log = logging.getLogger("autoscaler")
        self.log.setLevel(logging.INFO)
        for h in (logging.StreamHandler(sys.stdout),
                  logging.FileHandler(Path(args.logdir) / "autoscaler.log", encoding="utf-8")):
            h.setFormatter(fmt)
            self.log.addHandler(h)
        self.csv_path = Path(args.logdir) / "metrics.csv"
        if not self.csv_path.exists():
            with open(self.csv_path, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(["time", "epoch", "vms", "ready", "booting", "avg_cpu",
                                        "per_vm_cpu", "lag", "in_rate", "action"])
        self.conn = openstack.connect(cloud=args.cloud)
        worker_py = base64.b64encode(WORKER_PY.read_bytes()).decode()
        self.userdata = (Path(args.userdata).read_text(encoding="utf-8")
                         .replace("__MC_PATHS__", str(args.mc_paths))
                         .replace("__WORKER_PY_B64__", worker_py))
        self.high_since = None
        self.low_since = None
        self.last_out = 0.0
        self.last_in = 0.0
        # tên VM -> lúc gửi số liệu lần đầu (phân biệt "đang boot" với "mất số liệu tạm thời")
        self.seen = {}

    # ------------------------------------------------------------ đọc số liệu
    def prom(self, query):
        r = requests.get(f"{self.a.prometheus}/api/v1/query", params={"query": query}, timeout=5)
        r.raise_for_status()
        return r.json()["data"]["result"]

    def prom_scalar(self, query):
        try:
            res = self.prom(query)
            return float(res[0]["value"][1]) if res else None
        except Exception:
            return None

    def workers(self):
        """VM worker theo Nova (nguồn sự thật về số VM), cũ nhất trước."""
        vms = [s for s in self.conn.compute.servers(details=True)
               if (s.metadata or {}).get("role") == "worker"]
        return sorted(vms, key=lambda s: s.created_at)

    # ------------------------------------------------------------ hành động
    def scale_out(self, reason):
        name = "worker-" + datetime.now().strftime("%m%d-%H%M%S")
        self.log.info("SCALE OUT -> tạo %s (%s)", name, reason)
        if self.a.dry_run:
            return name
        t0 = time.time()
        srv = self.conn.create_server(
            name=name, image=self.a.image, flavor=self.a.flavor, network=self.a.network,
            key_name=self.a.key, security_groups=[self.a.security_group],
            userdata=self.userdata, meta={"role": "worker"},
            auto_ip=True, wait=True, timeout=900)
        srv = self.conn.compute.get_server(srv.id)
        ip = ",".join(a["addr"] for net in (srv.addresses or {}).values() for a in net
                      if a.get("OS-EXT-IPS:type") == "floating") or "?"
        self.log.info("  %s ACTIVE sau %.0fs, floating IP %s (đang boot, chờ node_exporter)",
                      name, time.time() - t0, ip)
        return name

    def scale_in(self, vm, reason):
        self.log.info("SCALE IN -> xóa %s (%s)", vm.name, reason)
        if self.a.dry_run:
            return vm.name
        t0 = time.time()
        try:  # tắt mềm: systemd gửi SIGTERM cho worker -> flush cửa sổ + commit offset
            self.conn.compute.stop_server(vm)
            self.conn.compute.wait_for_server(vm, status="SHUTOFF", wait=120)
            self.log.info("  %s đã tắt mềm sau %.0fs", vm.name, time.time() - t0)
        except Exception as e:
            self.log.warning("  tắt mềm %s lỗi/quá hạn (%s) -> xóa luôn", vm.name, e)
        self.conn.delete_server(vm.id, wait=True, timeout=300, delete_ips=True)
        self.log.info("  đã xóa %s và giải phóng floating IP sau %.0fs", vm.name, time.time() - t0)
        return vm.name

    # ------------------------------------------------------------ vòng lặp
    def tick(self):
        a, now = self.a, time.time()
        vms = self.workers()
        # ERROR, hoặc SHUTOFF (vd. sau khi host khởi động lại) -> xóa để thay bằng VM mới
        dead = [v for v in vms if v.status in ("ERROR", "SHUTOFF")]
        for v in dead:
            self.log.warning("VM %s ở trạng thái %s -> xóa", v.name, v.status)
            if not a.dry_run:
                self.conn.delete_server(v.id, wait=True, delete_ips=True)
        vms = [v for v in vms if v not in dead]

        cpu = {}
        try:
            for r in self.prom(Q_CPU):
                cpu[r["metric"]["instance"]] = float(r["value"][1])
        except Exception as e:
            self.log.warning("Không hỏi được Prometheus: %s", e)
        ready = [v for v in vms if v.name in cpu]
        for v in ready:
            self.seen.setdefault(v.name, now)
        # chưa có số liệu, hoặc vừa lên (CPU còn cao do boot) -> chưa dùng để ra quyết định
        booting = [v for v in vms if now - self.seen.get(v.name, now) < a.warmup]
        avg = sum(cpu[v.name] for v in ready) / len(ready) if ready else None
        lag = self.prom_scalar(Q_LAG)
        rate = self.prom_scalar(Q_RATE)

        action = ""
        n = len(vms)
        if n < a.min:
            action = "out:" + self.scale_out(f"số VM {n} < min {a.min}")
            self.last_out = time.time()
        elif booting:
            for v in booting:
                age = now - datetime.fromisoformat(v.created_at.replace("Z", "+00:00")).timestamp()
                if v.name not in self.seen and age > a.boot_timeout:
                    self.log.warning("%s boot đã %.0fs mà chưa có số liệu", v.name, age)
            self.high_since = self.low_since = None  # chờ VM mới sẵn sàng rồi mới đánh giá lại
        elif avg is not None:
            if avg >= a.high:
                self.low_since = None
                self.high_since = self.high_since or now
                held = now - self.high_since
                cool = now - max(self.last_out, self.last_in)
                if n >= a.max:
                    action = "hold:max"
                elif held >= a.high_for and cool >= a.cooldown_out:
                    action = "out:" + self.scale_out(
                        f"CPU TB {avg:.0f}% >= {a.high:.0f}% trong {held:.0f}s, {n}->{n + 1} VM")
                    self.last_out = time.time()
                    self.high_since = None
                elif held >= a.high_for:
                    action = f"cooldown:{a.cooldown_out - cool:.0f}s"
            elif avg <= a.low:
                self.high_since = None
                self.low_since = self.low_since or now
                held = now - self.low_since
                cool = now - max(self.last_out, self.last_in)
                if n <= a.min:
                    action = "hold:min"
                elif held >= a.low_for and cool >= a.cooldown_in:
                    action = "in:" + self.scale_in(
                        vms[-1], f"CPU TB {avg:.0f}% <= {a.low:.0f}% trong {held:.0f}s, {n}->{n - 1} VM")
                    self.last_in = time.time()
                    self.low_since = None
                elif held >= a.low_for:
                    action = f"cooldown:{a.cooldown_in - cool:.0f}s"
            else:
                self.high_since = self.low_since = None

        per_vm = " ".join(f"{k}={v:.0f}" for k, v in sorted(cpu.items()))
        fmt = lambda x, p=0: "-" if x is None else f"{x:.{p}f}"
        self.log.info("VM=%d (sẵn sàng %d, boot %d) | CPU TB=%s%% [%s] | lag=%s | vào=%s msg/s %s",
                      n, len(ready), len(booting), fmt(avg), per_vm, fmt(lag), fmt(rate),
                      f"| {action}" if action else "")
        with open(self.csv_path, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([datetime.now().isoformat(timespec="seconds"), f"{now:.0f}",
                                    n, len(ready), len(booting), fmt(avg, 1), per_vm,
                                    fmt(lag), fmt(rate, 1), action])

    def run(self):
        a = self.a
        self.log.info("Autoscaler bắt đầu: min=%d max=%d | out khi >=%.0f%% %ds | in khi <=%.0f%% %ds"
                      " | cooldown out=%ds in=%ds | chu kỳ %ds%s",
                      a.min, a.max, a.high, a.high_for, a.low, a.low_for,
                      a.cooldown_out, a.cooldown_in, a.interval, " | DRY-RUN" if a.dry_run else "")
        while True:
            t0 = time.time()
            try:
                self.tick()
            except Exception as e:
                self.log.exception("Lỗi trong chu kỳ: %s", e)
            time.sleep(max(1.0, a.interval - (time.time() - t0)))


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")  # log tiếng Việt trên máy có locale khác UTF-8
    try:
        Autoscaler(parse_args()).run()
    except KeyboardInterrupt:
        pass
