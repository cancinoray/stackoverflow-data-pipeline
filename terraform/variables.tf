variable "project" {
  description = "Project"
  default     = "stackoverflow-survey-456106"
}

variable "region" {
  description = "Region"
  default     = "us-central1"
}

variable "location" {
  description = "Project Location"
  default     = "US"
}

variable "bq_dataset_name" {
  description = "My BigQuery Dataset Name"
  default     = "stackoverflow_survey_dataset"
}

variable "credentials_file_path" {
  description = "./keys/my-credentials.json"
  type        = string
}
