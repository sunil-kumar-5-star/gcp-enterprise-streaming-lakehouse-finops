# Production GCP Lakehouse Infrastructure (Terraform)
# Provisions: Pub/Sub + DLQ, GCS Bronze/DLQ buckets with lifecycle rules,
# BigQuery Bronze/Silver/Gold datasets, and Least-Privilege Service Account.

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

variable "project_id" {
  type        = string
  description = "GCP Project ID"
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "env" {
  type    = string
  default = "prod"
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# 1. Dedicated Least-Privilege Service Account for Dataflow Workers
resource "google_service_account" "dataflow_worker" {
  account_id   = "sa-dataflow-lakehouse-${var.env}"
  display_name = "Dataflow Lakehouse Streaming Worker (${var.env})"
}

# 2. GCS Dead-Letter & Staging Bucket with 90-Day Lifecycle Cost Control
resource "google_storage_bucket" "lakehouse_dlq" {
  name                        = "${var.project_id}-lakehouse-dlq-${var.env}"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = false

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age = 90
    }
    action {
      type = "Delete"
    }
  }
}

# 3. Cloud Pub/Sub Topic + Dead-Letter Topic
resource "google_pubsub_topic" "events_dlq" {
  name = "orders-events-dlq-${var.env}"
}

resource "google_pubsub_topic" "events_raw" {
  name = "orders-events-raw-${var.env}"
}

resource "google_pubsub_subscription" "events_raw_sub" {
  name  = "orders-events-dataflow-sub-${var.env}"
  topic = google_pubsub_topic.events_raw.name

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s" # 7 days

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.events_dlq.id
    max_delivery_attempts = 5
  }
}

# 4. BigQuery Datasets (Bronze, Silver, Gold)
resource "google_bigquery_dataset" "bronze" {
  dataset_id                 = "lakehouse_bronze_${var.env}"
  location                   = "US"
  delete_contents_on_destroy = false
}

resource "google_bigquery_dataset" "silver" {
  dataset_id                 = "lakehouse_silver_${var.env}"
  location                   = "US"
  delete_contents_on_destroy = false
}

resource "google_bigquery_dataset" "gold" {
  dataset_id                 = "lakehouse_gold_${var.env}"
  location                   = "US"
  delete_contents_on_destroy = false
}

# Least-Privilege IAM: Dataflow SA writes to Bronze & DLQ bucket only
resource "google_bigquery_dataset_iam_member" "dataflow_bronze_writer" {
  dataset_id = google_bigquery_dataset.bronze.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dataflow_worker.email}"
}

resource "google_storage_bucket_iam_member" "dataflow_dlq_writer" {
  bucket = google_storage_bucket.lakehouse_dlq.name
  role   = "roles/storage.objectCreator"
  member = "serviceAccount:${google_service_account.dataflow_worker.email}"
}
