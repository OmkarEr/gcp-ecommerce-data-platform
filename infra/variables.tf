variable "project_id" { type = string }
variable "region" {
  type    = string
  default = "us-central1"
}
variable "bq_location" {
  type    = string
  default = "US"
}
variable "alert_email" { type = string }
variable "admin_user_email" { type = string }