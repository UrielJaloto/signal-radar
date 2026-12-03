variable "classifier_api_key" {
  description = "API key of a hosted classifier; empty keeps the generated key of the local model server."
  type        = string
  sensitive   = true
  default     = ""
}

variable "kubeconfig_path" {
  description = "Kubeconfig file that reaches the kind cluster."
  type        = string
  default     = "~/.kube/config"
}

variable "kubeconfig_context" {
  description = "Kubeconfig context of the kind cluster."
  type        = string
  default     = "kind-radar"
}
