output "executable_namespace" {
  description = "Namespace of the radar executables."
  value       = kubernetes_namespace_v1.executables.metadata[0].name
}

output "data_namespace" {
  description = "Namespace of the stateful dependencies."
  value       = kubernetes_namespace_v1.data.metadata[0].name
}

output "executable_secrets" {
  description = "Secret holding the credentials of each executable, by executable."
  value       = { for name, secret in kubernetes_secret_v1.executable : name => secret.metadata[0].name }
}
