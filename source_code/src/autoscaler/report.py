"""
Tính "VM-phút dùng thực tế" so với "cấp cố định ở mức max" từ logs/metrics.csv.
  python report.py [--max 3] [--since 2026-12-13T17:00:00]
"""
import argparse
import csv
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")
p = argparse.ArgumentParser()
p.add_argument("--csv", default=str(Path(__file__).resolve().parent / "logs" / "metrics.csv"))
p.add_argument("--max", type=int, default=3)
p.add_argument("--since", default="")
a = p.parse_args()

rows = [r for r in csv.DictReader(open(a.csv, encoding="utf-8")) if r["time"] >= a.since]
if len(rows) < 2:
    raise SystemExit("Chưa đủ dữ liệu")
used = 0.0
for r0, r1 in zip(rows, rows[1:]):
    dt = float(r1["epoch"]) - float(r0["epoch"])
    if dt < 600:  # bỏ khoảng autoscaler bị tắt
        used += int(r0["vms"]) * dt
total = sum(float(r1["epoch"]) - float(r0["epoch"]) for r0, r1 in zip(rows, rows[1:])
            if float(r1["epoch"]) - float(r0["epoch"]) < 600)
fixed = a.max * total
actions = [r for r in rows if r["action"].startswith(("out:", "in:"))]
print(f"Khoảng thời gian      : {rows[0]['time']} -> {rows[-1]['time']} ({total / 60:.1f} phút)")
print(f"VM-phút autoscale     : {used / 60:.1f}")
print(f"VM-phút cấp cố định {a.max} : {fixed / 60:.1f}")
print(f"Tiết kiệm             : {(1 - used / fixed) * 100:.0f}%")
print(f"Số VM tối đa/TB       : {max(int(r['vms']) for r in rows)} / {used / total:.2f}")
print("Các lần scale:")
for r in actions:
    print(f"  {r['time']}  {r['action']:<28} CPU TB={r['avg_cpu']}%  lag={r['lag']}  vào={r['in_rate']} msg/s")
