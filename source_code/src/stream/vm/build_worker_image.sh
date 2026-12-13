#!/bin/bash
# Tạo worker-image: boot VM Ubuntu "worker-base", cloud-init cài venv + thư viện + node_exporter
# + code worker (dịch vụ chưa bật), tự tắt máy -> snapshot thành worker-image -> xóa worker-base.
# Chạy bằng user stack:  bash build_worker_image.sh
set -eo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SRC=$HERE/..
IMG_FILE=${IMG_FILE:-/home/vboxuser/images/ubuntu-24.04-minimal.img}
BASE_IMAGE=ubuntu-24.04-minimal
cd ~/devstack && source openrc admin admin >/dev/null 2>&1
set -u

SG=$(openstack security group list --project admin -f value -c ID -c Name | awk '$2=="default"{print $1}')
echo "Security group default của project admin: $SG"
for rule in "--protocol icmp" "--protocol tcp --dst-port 22" "--protocol tcp --dst-port 9100"; do
  openstack security group rule create $SG --ingress $rule >/dev/null 2>&1 && echo "  + rule $rule" || true
done

if ! openstack image show $BASE_IMAGE >/dev/null 2>&1; then
  echo "Upload $IMG_FILE vào Glance..."
  openstack image create $BASE_IMAGE --file "$IMG_FILE" --disk-format qcow2 \
    --container-format bare --public >/dev/null
fi

UD=$(mktemp)
b64() { base64 -w0 "$1"; }
cat > "$UD" <<CFG
#cloud-config
package_update: true
packages: [python3-venv, curl]
write_files:
  - {path: /opt/worker/worker.py, encoding: b64, content: $(b64 $SRC/worker/worker.py)}
  - {path: /opt/worker/requirements.txt, encoding: b64, content: $(b64 $SRC/worker/requirements.txt)}
  - {path: /etc/systemd/system/worker.service, encoding: b64, content: $(b64 $HERE/worker.service)}
  - {path: /etc/systemd/system/node_exporter.service, encoding: b64, content: $(b64 $HERE/node_exporter.service)}
runcmd:
  - python3 -m venv /opt/worker/venv
  - /opt/worker/venv/bin/pip install --no-cache-dir -r /opt/worker/requirements.txt
  - curl -fsSL https://github.com/prometheus/node_exporter/releases/download/v1.8.2/node_exporter-1.8.2.linux-amd64.tar.gz | tar xz -C /tmp
  - install -m 755 /tmp/node_exporter-1.8.2.linux-amd64/node_exporter /usr/local/bin/node_exporter
  - /opt/worker/venv/bin/python -c "import kafka, numpy, pymysql" && touch /opt/worker/BUILD_OK
  - systemctl daemon-reload
  # tác vụ nền của Ubuntu tranh mất vCPU duy nhất ngay sau khi boot
  - systemctl disable apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service man-db.timer motd-news.timer || true
  - truncate -s 0 /etc/machine-id
power_state: {mode: poweroff, condition: true}
CFG

openstack server delete --wait worker-base >/dev/null 2>&1 || true
echo "Boot worker-base (qemu không KVM nên cài đặt có thể mất 15-30 phút)..."
openstack server create worker-base --image $BASE_IMAGE --flavor ds1G --network private \
  --security-group $SG --key-name mykey --user-data "$UD" --wait -f value -c id
rm -f "$UD"

echo "Chờ cloud-init cài xong và VM tự tắt (SHUTOFF)..."
for i in $(seq 1 180); do
  st=$(openstack server show worker-base -f value -c status)
  [ "$st" = SHUTOFF ] && break
  [ $((i % 6)) = 0 ] && echo "  $(date +%T) status=$st; log: $(openstack console log show worker-base --lines 1 2>/dev/null | tr -d '\r' | cut -c1-120)"
  sleep 10
done
[ "$st" = SHUTOFF ] || { echo "Quá thời gian chờ, xem: openstack console log show worker-base"; exit 1; }
openstack console log show worker-base | grep -E 'BUILD_OK|Error|error' | tail -5 || true

openstack image delete worker-image >/dev/null 2>&1 || true
openstack server image create worker-base --name worker-image --wait
openstack image set worker-image --property role=worker
openstack server delete worker-base
openstack image list
echo "XONG: worker-image đã sẵn sàng."
