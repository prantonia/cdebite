#!/usr/bin/env bash
# Deploy (or update) Airflow on the private VM, over IAP. Run from the repo root on your laptop.
#   1. terraform apply with create_airflow_vm = true
#   2. create .env.vm from .env.example (leave AWS keys empty: the VM reads them from Secret Manager)
#   3. DOCKERHUB_USERNAME=<your username> ./scripts/deploy_vm.sh
set -euo pipefail

ZONE="${ZONE:-europe-west3-a}"
VM="${VM:-cdebite-airflow}"
# The public image CD pushes to Docker Hub (set DOCKERHUB_USERNAME, or AIRFLOW_IMAGE for a specific tag)
IMAGE="${AIRFLOW_IMAGE:-docker.io/${DOCKERHUB_USERNAME:?set DOCKERHUB_USERNAME to your Docker Hub username}/cdebite-pipeline:latest}"

[ -f .env.vm ] || { echo "Missing .env.vm (copy .env.example and fill it in)"; exit 1; }

echo "Copying docker-compose.yml and .env to ${VM}..."
gcloud compute scp docker-compose.yml .env.vm "${VM}":/tmp/ --zone "${ZONE}" --tunnel-through-iap

echo "Pulling ${IMAGE} and (re)starting Airflow..."
gcloud compute ssh "${VM}" --zone "${ZONE}" --tunnel-through-iap -- bash -s <<REMOTE
set -euo pipefail
sudo mkdir -p /opt/cdebite
sudo mv /tmp/docker-compose.yml /opt/cdebite/docker-compose.yml
sudo mv /tmp/.env.vm /opt/cdebite/.env
sudo chmod 600 /opt/cdebite/.env
grep -q '^AIRFLOW_IMAGE=' /opt/cdebite/.env || echo 'AIRFLOW_IMAGE=${IMAGE}' | sudo tee -a /opt/cdebite/.env >/dev/null
cd /opt/cdebite
sudo docker compose pull
sudo docker compose up -d
sudo docker compose ps
REMOTE

echo "Done. Open the UI with:"
echo "  gcloud compute ssh ${VM} --zone ${ZONE} --tunnel-through-iap -- -L 8080:localhost:8080"
echo "  then browse to http://localhost:8080"
