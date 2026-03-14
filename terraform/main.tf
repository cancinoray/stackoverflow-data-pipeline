terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "6.28.0"
    }
  }
}

provider "google" {
  project     = var.project
  region      = var.region
  credentials = file(var.credentials_file_path)
}

resource "google_bigquery_dataset" "data-warehouse" {
  dataset_id = var.bq_dataset_name
  project    = var.project
  location   = var.location
}
