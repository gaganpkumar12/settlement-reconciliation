variable "region" {
  type = string
}
variable "name" {
  type    = string
  default = "settlement-demo"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,20}$", var.name))
    error_message = "Choose a short, lowercase project prefix."
  }
}
variable "cell" {
  type    = string
  default = "demo"
}
variable "image_digest" {
  type    = string
  default = null
  validation {
    condition     = var.image_digest == null || can(regex("^sha256:[a-f0-9]{64}$", var.image_digest))
    error_message = "Supply only the image SHA-256 digest produced by ECR."
  }
}
variable "deploy_services" {
  type    = bool
  default = false
}
variable "certificate_arn" {
  type    = string
  default = null
}
variable "api_cidrs" {
  type    = list(string)
  default = []
}
variable "vpc_cidr" {
  type    = string
  default = "10.41.0.0/16"
}
variable "db_class" {
  type    = string
  default = "db.t4g.medium"
}
variable "db_engine_version" {
  type    = string
  default = "17"
}
variable "multi_az" {
  type    = bool
  default = false
}
variable "force_destroy_evidence" {
  type    = bool
  default = false
}
variable "alarm_actions" {
  type    = list(string)
  default = []
}
variable "max_service_tasks" {
  type    = number
  default = 4
}
variable "unmatched_cents_threshold" {
  type    = number
  default = 100000
}
