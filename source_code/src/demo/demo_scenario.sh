#!/bin/bash
# Kịch bản demo "phiên giao dịch": yên -> mở cửa / tin lớn (tải xR) -> yên trở lại.
#   bash demo_scenario.sh [RATE] [FACTOR] [CALM1_s] [BURST_s] [CALM2_s]
# Chạy song song với autoscaler (terminal khác) và mở Grafana/Prometheus để quay màn hình.
RATE=${1:-200}; FACTOR=${2:-5}; CALM1=${3:-300}; BURST=${4:-1200}; CALM2=${5:-900}
PY=${PY:-$HOME/venv-worker/bin/python}
PROD=$(cd "$(dirname "$0")/../stream" && pwd)/producer_final.py
BURST_RATE=$(python3 -c "print(int($RATE*$FACTOR))")
phase() { echo; echo "===== $(date +%T) PHA $1: $2 msg/s trong $3s ====="; }

phase "1 - TRƯỚC GIỜ MỞ CỬA (tải thường)" $RATE $CALM1
$PY $PROD --rate $RATE --duration $CALM1 | awk 'NR%15==1'
phase "2 - MỞ CỬA / TIN LỚN (x$FACTOR)" $BURST_RATE $BURST
$PY $PROD --rate $BURST_RATE --duration $BURST | awk 'NR%15==1'
phase "3 - THỊ TRƯỜNG LẮNG XUỐNG (tải thường)" $RATE $CALM2
$PY $PROD --rate $RATE --duration $CALM2 | awk 'NR%15==1'
echo "===== $(date +%T) KẾT THÚC KỊCH BẢN ====="
