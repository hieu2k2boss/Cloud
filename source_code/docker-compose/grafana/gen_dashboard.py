"""Sinh provisioning/dashboards/autoscale.json. Chạy: python3 gen_dashboard.py"""
import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prom"}
CPU = ('100 * sum by (instance) (rate(node_cpu_seconds_total{job="openstack-workers",mode!="idle"}[1m]))'
       ' / sum by (instance) (rate(node_cpu_seconds_total{job="openstack-workers"}[1m]))')
UP = 'count(up{job="openstack-workers"} == 1)'


def panel(i, title, x, y, w, h, targets, unit="short", kind="timeseries", extra=None):
    p = {"id": i, "title": title, "type": kind, "datasource": DS,
         "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [{"refId": chr(65 + k), "datasource": DS, "expr": e, "legendFormat": l}
                     for k, (e, l) in enumerate(targets)],
         "fieldConfig": {"defaults": {"unit": unit, "custom": {"lineWidth": 2, "fillOpacity": 10}},
                         "overrides": []},
         "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                     "tooltip": {"mode": "multi"}}}
    if extra:
        p["fieldConfig"]["defaults"].update(extra)
    return p


THR = {"min": 0, "max": 100,
       "thresholds": {"mode": "absolute", "steps": [{"color": "green", "value": None},
                                                    {"color": "orange", "value": 20},
                                                    {"color": "red", "value": 80}]},
       "custom": {"lineWidth": 2, "fillOpacity": 10, "thresholdsStyle": {"mode": "line+area"}}}

panels = [
    panel(1, "Số VM worker: sẵn sàng / đã tạo", 0, 0, 6, 8, [(UP, "sẵn sàng"), ('count(up{job="openstack-workers"})', "đã tạo")], kind="stat",
          extra={"thresholds": {"mode": "absolute", "steps": [{"color": "blue", "value": None}]}}),
    panel(2, "CPU trung bình nhóm worker (ngưỡng 20% / 80%)", 6, 0, 18, 8,
          [(f"avg({CPU})", "CPU TB")], unit="percent", extra=THR),
    panel(3, "CPU từng VM worker", 0, 8, 12, 9, [(CPU, "{{instance}}")], unit="percent",
          extra={"min": 0, "max": 100}),
    panel(4, "Số VM worker theo thời gian", 12, 8, 12, 9, [(f"{UP} or vector(0)", "VM sẵn sàng"),
           ('count(up{job="openstack-workers"}) or vector(0)', "VM đã tạo (kể cả đang boot)")],
          extra={"min": 0, "max": 4,
                 "custom": {"lineWidth": 3, "fillOpacity": 20, "lineInterpolation": "stepAfter"}}),
    panel(5, "Thông lượng: msg/s vào Kafka vs msg/s worker xử lý", 0, 17, 12, 9,
          [('sum(rate(kafka_topic_partition_current_offset{topic="stock-ticks"}[1m]))', "vào (producer)"),
           ('sum(rate(kafka_consumergroup_current_offset{consumergroup="stock-workers",topic="stock-ticks"}[1m]))',
            "đã xử lý (workers)")]),
    panel(6, "Consumer lag (tin nhắn tồn đọng)", 12, 17, 12, 9,
          [('sum(kafka_consumergroup_lag{consumergroup="stock-workers",topic="stock-ticks"})', "lag")]),
    panel(7, "RAM dùng từng VM", 0, 26, 12, 8,
          [('100*(1 - node_memory_MemAvailable_bytes{job="openstack-workers"}'
            '/node_memory_MemTotal_bytes{job="openstack-workers"})', "{{instance}}")],
          unit="percent", extra={"min": 0, "max": 100}),
    panel(8, "Lag theo partition", 12, 26, 12, 8,
          [('sum by (partition) (kafka_consumergroup_lag{consumergroup="stock-workers",topic="stock-ticks"})',
            "p{{partition}}")]),
]

dash = {"uid": "autoscale", "title": "Stock stream - Autoscale", "refresh": "5s",
        "time": {"from": "now-30m", "to": "now"}, "schemaVersion": 39, "panels": panels, "tags": ["cloud"]}
out = Path(__file__).resolve().parent / "provisioning" / "dashboards" / "autoscale.json"
out.write_text(json.dumps(dash, ensure_ascii=False, indent=1), encoding="utf-8")
print("Đã ghi", out)
