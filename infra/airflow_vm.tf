resource "google_compute_network" "airflow_vpc" {
  name                    = "ecom-airflow-vpc"
  auto_create_subnetworks = true
  depends_on              = [google_project_service.apis]
}

# Allow SSH / port-forwarding strictly via Google Cloud Identity-Aware Proxy (IAP)
resource "google_compute_firewall" "airflow_iap_ssh" {
  name    = "allow-iap-ssh-airflow"
  network = google_compute_network.airflow_vpc.name

  allow {
    protocol = "tcp"
    ports    = ["22", "8080"]
  }

  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["airflow-vm"]
}

resource "google_compute_firewall" "airflow_egress" {
  name      = "allow-egress-airflow"
  network   = google_compute_network.airflow_vpc.name
  direction = "EGRESS"

  allow {
    protocol = "all"
  }

  destination_ranges = ["0.0.0.0/0"]
}

# Allow Airflow SA to write structured logs and invoke Cloud Run jobs/services
resource "google_project_iam_member" "airflow_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.sas["airflow"].email}"
}

resource "google_compute_instance" "airflow_vm" {
  name         = "ecom-airflow-vm"
  machine_type = "e2-standard-2"
  zone         = "${var.region}-a"
  tags         = ["airflow-vm"]
  labels       = local.common_labels

  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = 30
      type  = "pd-standard"
    }
  }

  network_interface {
    network = google_compute_network.airflow_vpc.name
    access_config {}
  }

  service_account {
    email  = google_service_account.sas["airflow"].email
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
  }

  metadata_startup_script = <<-EOF
    #!/bin/bash
    set -euo pipefail

    if [ ! -f /opt/airflow/.bootstrapped ]; then
      apt-get update -y
      apt-get install -y docker.io docker-compose-v2 python3-pip
      systemctl enable --now docker
      mkdir -p /opt/airflow/dags /opt/airflow/logs /opt/airflow/plugins /opt/airflow/sql
      touch /opt/airflow/.bootstrapped
    fi

    gcloud storage rsync -r gs://${var.project_id}-artifacts/dags /opt/airflow/dags || true
    gcloud storage rsync -r gs://${var.project_id}-artifacts/sql /opt/airflow/sql || true
    chmod -R 777 /opt/airflow/logs /opt/airflow/dags /opt/airflow/plugins /opt/airflow/sql

    cat <<'COMPOSE' > /opt/airflow/docker-compose.yaml
    x-airflow-common: &airflow-common
      image: apache/airflow:2.10.4-python3.11
      environment:
        &airflow-common-env
        AIRFLOW__CORE__EXECUTOR: LocalExecutor
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
        AIRFLOW__CORE__FERNET_KEY: ''
        AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'false'
        AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
        AIRFLOW__WEBSERVER__SECRET_KEY: 'ecom-platform-webserver-secret'
        _PIP_ADDITIONAL_REQUIREMENTS: "apache-airflow-providers-google==10.26.0 PyYAML==6.0.2"
        PROJECT_ID: "${var.project_id}"
        REGION: "${var.region}"
        RAW_BUCKET: "${var.project_id}-raw"
        PROCESSED_BUCKET: "${var.project_id}-processed"
        QUARANTINE_BUCKET: "${var.project_id}-quarantine"
        ARTIFACTS_BUCKET: "${var.project_id}-artifacts"
        ORDERS_API_URL: "${google_cloud_run_v2_service.orders_api.uri}"
        STATUS_API_URL: "${google_cloud_run_v2_service.status_api.uri}"
      volumes:
        - /opt/airflow/dags:/opt/airflow/dags
        - /opt/airflow/logs:/opt/airflow/logs
        - /opt/airflow/plugins:/opt/airflow/plugins
        - /opt/airflow/sql:/opt/airflow/sql
      depends_on:
        postgres:
          condition: service_healthy

    services:
      postgres:
        image: postgres:15
        environment:
          POSTGRES_USER: airflow
          POSTGRES_PASSWORD: airflow
          POSTGRES_DB: airflow
        healthcheck:
          test: ["CMD", "pg_isready", "-U", "airflow"]
          interval: 5s
          retries: 5
        restart: always

      airflow-init:
        <<: *airflow-common
        entrypoint: /bin/bash
        command:
          - -c
          - |
            airflow db migrate
            airflow users create --username admin --password admin --firstname Omkar --lastname Admin --role Admin --email ${var.alert_email} || true

      airflow-webserver:
        <<: *airflow-common
        command: webserver
        ports:
          - "8080:8080"
        restart: always
        depends_on:
          airflow-init:
            condition: service_completed_successfully

      airflow-scheduler:
        <<: *airflow-common
        command: scheduler
        restart: always
        depends_on:
          airflow-init:
            condition: service_completed_successfully
    COMPOSE

    cd /opt/airflow && docker compose up -d

    # Sync DAGs and SQL every 2 minutes from GCS artifacts bucket
    cat <<'CRON' > /etc/cron.d/sync-airflow-artifacts
    */2 * * * * root gcloud storage rsync -r gs://${var.project_id}-artifacts/dags /opt/airflow/dags && gcloud storage rsync -r gs://${var.project_id}-artifacts/sql /opt/airflow/sql
    CRON
    chmod 644 /etc/cron.d/sync-airflow-artifacts
  EOF

  depends_on = [google_project_service.apis]
}

output "airflow_vm_name" {
  value = google_compute_instance.airflow_vm.name
}