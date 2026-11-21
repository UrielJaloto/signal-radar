output "authority_certificate" {
  description = "PEM certificate of the local certificate authority."
  value       = tls_self_signed_cert.authority.cert_pem
}

output "certificates" {
  description = "Key pair of every dependency and executable, by name."
  sensitive   = true
  value = {
    for name in keys(local.certificate_names) : name => {
      certificate = tls_locally_signed_cert.service[name].cert_pem
      private_key = tls_private_key.service[name].private_key_pem_pkcs8
    }
  }
}

output "executable_environment" {
  description = "Secret variables of every executable, by executable."
  sensitive   = true
  value       = local.executable_environment
}

output "dependency_environment" {
  description = "Secret variables of the dependency containers."
  sensitive   = true
  value       = local.dependency_environment
}

output "redis_acl" {
  description = "Redis ACL file with one least-privilege user per executable."
  sensitive   = true
  value       = local.redis_acl
}

output "archive_credentials" {
  description = "Shared credentials file of the radar_archive object store user."
  sensitive   = true
  value       = local.archive_credentials
}
