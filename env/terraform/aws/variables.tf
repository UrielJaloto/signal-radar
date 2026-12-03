variable "region" {
  description = "AWS region of the archive bucket."
  type        = string
  default     = "us-east-1"
}

variable "bucket_name" {
  description = "Globally unique name of the raw archive bucket."
  type        = string
}

variable "oidc_provider_arn" {
  description = "ARN of the EKS cluster OIDC provider trusted by the archive role."
  type        = string
}

variable "archive_namespace" {
  description = "Kubernetes namespace of the radar-archive service account."
  type        = string
  default     = "radar"
}

variable "archive_service_account" {
  description = "Kubernetes service account of radar-archive."
  type        = string
  default     = "radar-archive"
}
