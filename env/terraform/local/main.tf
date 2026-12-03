data "terraform_remote_state" "secrets" {
  backend = "local"

  config = {
    path = "${path.module}/../secrets/terraform.tfstate"
  }
}

locals {
  secrets      = data.terraform_remote_state.secrets.outputs
  certificates = nonsensitive(toset(keys(local.secrets.certificates)))
  executables  = nonsensitive(toset(keys(local.secrets.executable_environment)))
  dependencies = local.secrets.dependency_environment

  executable_namespace = "radar"
  data_namespace       = "radar-data"
  dependency_names     = toset(["kafka", "postgres", "redis", "minio", "keycloak", "llama", "mailpit", "jaeger"])

  classifier_override = var.classifier_api_key == "" ? {} : { RADAR_CLASSIFIER_API_KEY = var.classifier_api_key }
  executable_secrets = {
    for name in local.executables : name => merge(
      local.secrets.executable_environment[name],
      name == "radar-enrich" ? local.classifier_override : {},
      name == "radar-archive" ? { AWS_SHARED_CREDENTIALS = local.secrets.archive_credentials } : {},
    )
  }

  database_logins = ["radar_api", "radar_index", "radar_alert", "radar_provision"]
}

resource "kubernetes_namespace_v1" "executables" {
  metadata {
    name = local.executable_namespace
    labels = {
      "pod-security.kubernetes.io/enforce" = "restricted"
      "pod-security.kubernetes.io/audit"   = "restricted"
      "pod-security.kubernetes.io/warn"    = "restricted"
    }
  }
}

resource "kubernetes_namespace_v1" "data" {
  metadata {
    name = local.data_namespace
  }
}

resource "kubernetes_secret_v1" "certificate" {
  for_each = local.certificates

  metadata {
    name      = "${each.key}-tls"
    namespace = contains(local.dependency_names, each.key) ? kubernetes_namespace_v1.data.metadata[0].name : kubernetes_namespace_v1.executables.metadata[0].name
  }

  type = "kubernetes.io/tls"
  data = {
    "tls.crt" = local.secrets.certificates[each.key].certificate
    "tls.key" = local.secrets.certificates[each.key].private_key
    "ca.crt"  = local.secrets.authority_certificate
  }
}

resource "kubernetes_secret_v1" "executable" {
  for_each = local.executables

  metadata {
    name      = each.key
    namespace = kubernetes_namespace_v1.executables.metadata[0].name
  }

  data = local.executable_secrets[each.key]
}

resource "kubernetes_secret_v1" "keda" {
  metadata {
    name      = "radar-keda"
    namespace = kubernetes_namespace_v1.executables.metadata[0].name
  }

  data = {
    sasl     = "scram_sha512"
    username = "radar_keda"
    password = local.dependencies.RADAR_KAFKA_RADAR_KEDA_PASSWORD
    tls      = "enable"
    ca       = local.secrets.authority_certificate
  }
}

resource "kubernetes_secret_v1" "postgres_roles" {
  metadata {
    name      = "postgres-roles"
    namespace = kubernetes_namespace_v1.data.metadata[0].name
  }

  data = merge(
    { POSTGRES_PASSWORD = local.dependencies.RADAR_POSTGRES_OWNER_PASSWORD },
    { for login in local.database_logins : "RADAR_POSTGRES_${upper(login)}_PASSWORD" => local.dependencies["RADAR_POSTGRES_${upper(login)}_PASSWORD"] },
  )
}

resource "kubernetes_secret_v1" "dependencies" {
  metadata {
    name      = "dependencies"
    namespace = kubernetes_namespace_v1.data.metadata[0].name
  }

  data = local.dependencies
}

resource "kubernetes_secret_v1" "redis_acl" {
  metadata {
    name      = "redis-acl"
    namespace = kubernetes_namespace_v1.data.metadata[0].name
  }

  data = {
    "users.acl" = local.secrets.redis_acl
  }
}

resource "kubernetes_config_map_v1" "postgres_init" {
  metadata {
    name      = "postgres-init"
    namespace = kubernetes_namespace_v1.data.metadata[0].name
  }

  data = {
    "postgres-init-roles.sh" = file("${path.module}/../../postgres-init-roles.sh")
  }
}

resource "kubernetes_config_map_v1" "keycloak_realm" {
  metadata {
    name      = "keycloak-realm"
    namespace = kubernetes_namespace_v1.data.metadata[0].name
  }

  data = {
    "radar-realm.json" = file("${path.module}/../../keycloak-realm.json")
  }
}
