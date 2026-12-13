#!/bin/bash
# Đo CPU của nhóm worker ở nhiều mức tải để chọn RATE cho kịch bản demo.
#   bash calibrate.sh "40 80 120" [giây mỗi mức]
RATES=${1:-"40 80 120"}; DUR=${2:-120}
PY=${PY:-$HOME/venv-worker/bin/python}
PROD=$(cd "$(dirname "$0")/../stream" && pwd)/producer_final.py
q() { curl -s localhost:9090/api/v1/query --data-urlencode "query=$1" | python3 -c "import json,sys; r=json.load(sys.stdin)['data']['result']; print(round(float(r[0]['value'][1]),1) if r else '-')"; }
CPU='avg(100 * sum by (instance) (rate(node_cpu_seconds_total{job="openstack-workers",mode!="idle"}[1m])) / sum by (instance) (rate(node_cpu_seconds_total{job="openstack-workers"}[1m])))'
LAG='sum(kafka_consumergroup_lag{consumergroup="stock-workers",topic="stock-ticks"})'
until [ "$(q 'count(up{job="openstack-workers"}==1)')" != "-" ]; do sleep 10; done
echo "$(date +%T) worker san sang. CPU nen (khong tai): $(q "$CPU")%"
for R in $RATES; do
  $PY $PROD --rate $R --duration $DUR > /dev/null 2>&1
  echo "$(date +%T) rate=$R msg/s -> CPU TB=$(q "$CPU")% lag=$(q "$LAG")"
done
sleep 60; echo "$(date +%T) sau khi tat tai 60s: CPU TB=$(q "$CPU")% lag=$(q "$LAG")"
