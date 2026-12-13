#!/bin/bash
# Sinh prometheus.yml từ prometheus.yml.tmpl + application credential trong ~/.config/openstack/clouds.yaml
# (prometheus.yml chứa secret nên KHÔNG commit). Sau đó: docker restart prometheus
set -e
cd "$(dirname "$0")"
C=~/.config/openstack/clouds.yaml
ID=$(awk '/application_credential_id:/{print $2}' $C)
SEC=$(awk '/application_credential_secret:/{print $2}' $C)
sed -e "s|__APP_CRED_ID__|$ID|" -e "s|__APP_CRED_SECRET__|$SEC|" prometheus.yml.tmpl > prometheus.yml
chmod 644 prometheus.yml
echo "Đã sinh prometheus.yml"
