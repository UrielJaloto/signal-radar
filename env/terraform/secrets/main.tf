locals {
  environment_directory = abspath("${path.module}/${var.environment_directory}")
  secrets_directory     = "${local.environment_directory}/secrets"

  dependencies = ["kafka", "postgres", "redis", "minio", "keycloak", "llama", "mailpit", "jaeger", "loadgen"]
  executables  = ["radar-api", "radar-ingest", "radar-match", "radar-enrich", "radar-index", "radar-alert", "radar-archive", "radar-provision"]

  dependency_names = {
    for name in local.dependencies : name => concat(
      [name, "${name}.radar-data.svc", "${name}.radar-data.svc.cluster.local", "localhost"],
      name == "keycloak" ? ["kubernetes.docker.internal"] : [],
      name == "loadgen" ? ["host.docker.internal"] : [],
    )
  }
  executable_names = {
    for name in local.executables : name => [name, "${name}.radar.svc", "${name}.radar.svc.cluster.local", "localhost"]
  }
  certificate_names = merge(local.dependency_names, local.executable_names)

  database_logins = ["radar_api", "radar_index", "radar_alert", "radar_provision"]
  kafka_users     = ["radar_api", "radar_ingest", "radar_match", "radar_enrich", "radar_index", "radar_alert", "radar_archive", "radar_admin", "radar_broker", "radar_keda"]

  redis_users = {
    radar_api = {
      keys     = ["radar:rate:*", "radar:revoked-session:*"]
      commands = ["evalsha", "eval", "hmget", "hset", "pexpire", "set", "exists"]
    }
    radar_ingest = {
      keys     = ["radar:cursor:*", "radar:feed-seen:*", "radar:document-history:*", "radar:lease:*"]
      commands = ["get", "set", "del", "exists", "evalsha", "eval"]
    }
    radar_enrich = {
      keys     = ["radar:classification:*"]
      commands = ["evalsha", "eval", "get", "set", "del"]
    }
    radar_match = {
      keys     = ["radar:trend:*", "radar:trend-seen:*", "radar:active-watches", "radar:spike:*"]
      commands = ["evalsha", "eval", "set", "exists", "hincrby", "hmget", "expire", "zadd", "zrangebyscore", "zremrangebyscore"]
    }
  }

  credentials = toset(concat(
    ["postgres/owner", "minio/root", "minio/radar_archive", "keycloak/admin", "keycloak/radar-dashboard", "llama/api-key"],
    [for login in local.database_logins : "postgres/${login}"],
    [for user in local.kafka_users : "kafka/${user}"],
    [for user in concat(keys(local.redis_users), ["radar_admin"]) : "redis/${user}"],
  ))
  symmetric_keys = toset(["session", "secret-storage", "secret-transport"])

  minio_root_user     = "radar-root"
  keycloak_admin_user = "radar-admin"
  passwords           = { for name in local.credentials : name => random_password.credential[name].result }

  kafka_environment = {
    for user in local.kafka_users : user => {
      RADAR_KAFKA_USERNAME = user
      RADAR_KAFKA_PASSWORD = local.passwords["kafka/${user}"]
    }
  }
  redis_environment = {
    for user in keys(local.redis_users) : user => {
      RADAR_REDIS_USERNAME = user
      RADAR_REDIS_PASSWORD = local.passwords["redis/${user}"]
    }
  }
  transport_key_environment = { RADAR_SECRET_TRANSPORT_KEY = random_bytes.key["secret-transport"].hex }

  executable_environment = {
    "radar-api" = merge(local.kafka_environment.radar_api, local.redis_environment.radar_api, local.transport_key_environment, {
      RADAR_DATABASE_PASSWORD  = local.passwords["postgres/radar_api"]
      RADAR_OIDC_CLIENT_SECRET = local.passwords["keycloak/radar-dashboard"]
      RADAR_SESSION_KEY        = random_bytes.key["session"].hex
      RADAR_SECRET_STORAGE_KEY = random_bytes.key["secret-storage"].hex
    })
    "radar-ingest" = merge(local.kafka_environment.radar_ingest, local.redis_environment.radar_ingest)
    "radar-match"  = merge(local.kafka_environment.radar_match, local.redis_environment.radar_match)
    "radar-enrich" = merge(local.kafka_environment.radar_enrich, local.redis_environment.radar_enrich, {
      RADAR_CLASSIFIER_API_KEY = local.passwords["llama/api-key"]
    })
    "radar-index" = merge(local.kafka_environment.radar_index, {
      RADAR_DATABASE_PASSWORD = local.passwords["postgres/radar_index"]
    })
    "radar-alert" = merge(local.kafka_environment.radar_alert, local.transport_key_environment, {
      RADAR_DATABASE_PASSWORD = local.passwords["postgres/radar_alert"]
    })
    "radar-archive" = local.kafka_environment.radar_archive
    "radar-provision" = merge(local.kafka_environment.radar_admin, {
      RADAR_ADMIN_DATABASE_PASSWORD = local.passwords["postgres/radar_provision"]
      RADAR_MINIO_ROOT_USER         = local.minio_root_user
      RADAR_MINIO_ROOT_PASSWORD     = local.passwords["minio/root"]
      RADAR_MINIO_ARCHIVE_PASSWORD  = local.passwords["minio/radar_archive"]
    })
  }

  dependency_environment = merge(
    {
      RADAR_POSTGRES_OWNER_PASSWORD = local.passwords["postgres/owner"]
      RADAR_MINIO_ROOT_USER         = local.minio_root_user
      RADAR_MINIO_ROOT_PASSWORD     = local.passwords["minio/root"]
      RADAR_KEYCLOAK_ADMIN_USERNAME = local.keycloak_admin_user
      RADAR_KEYCLOAK_ADMIN_PASSWORD = local.passwords["keycloak/admin"]
      RADAR_OIDC_CLIENT_SECRET      = local.passwords["keycloak/radar-dashboard"]
      RADAR_REDIS_ADMIN_PASSWORD    = local.passwords["redis/radar_admin"]
      RADAR_LLAMA_API_KEY           = local.passwords["llama/api-key"]
    },
    { for login in local.database_logins : "RADAR_POSTGRES_${upper(login)}_PASSWORD" => local.passwords["postgres/${login}"] },
    { for user in local.kafka_users : "RADAR_KAFKA_${upper(user)}_PASSWORD" => local.passwords["kafka/${user}"] },
  )

  redis_acl = join("", concat(
    ["user default off\n"],
    [
      for user, access in local.redis_users :
      "user ${user} on >${local.passwords["redis/${user}"]} resetkeys resetchannels ${join(" ", [for pattern in access.keys : "~${pattern}"])} -@all +@connection ${join(" ", [for command in access.commands : "+${command}"])}\n"
    ],
    ["user radar_admin on >${local.passwords["redis/radar_admin"]} ~* &* +@all\n"],
  ))

  archive_credentials = "[default]\naws_access_key_id = radar_archive\naws_secret_access_key = ${local.passwords["minio/radar_archive"]}\n"
}

resource "tls_private_key" "authority" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_self_signed_cert" "authority" {
  private_key_pem       = tls_private_key.authority.private_key_pem
  is_ca_certificate     = true
  validity_period_hours = var.authority_validity_hours
  allowed_uses          = ["cert_signing", "crl_signing", "digital_signature"]

  subject {
    common_name  = "signal-radar local authority"
    organization = "signal-radar"
  }
}

resource "tls_private_key" "service" {
  for_each    = local.certificate_names
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_cert_request" "service" {
  for_each        = local.certificate_names
  private_key_pem = tls_private_key.service[each.key].private_key_pem
  dns_names       = each.value
  ip_addresses    = ["127.0.0.1"]

  subject {
    common_name = each.key
  }
}

resource "tls_locally_signed_cert" "service" {
  for_each              = local.certificate_names
  cert_request_pem      = tls_cert_request.service[each.key].cert_request_pem
  ca_private_key_pem    = tls_private_key.authority.private_key_pem
  ca_cert_pem           = tls_self_signed_cert.authority.cert_pem
  validity_period_hours = var.certificate_validity_hours
  allowed_uses          = ["digital_signature", "key_encipherment", "server_auth", "client_auth"]
}

resource "random_password" "credential" {
  for_each = local.credentials
  length   = var.password_length
  special  = false
}

resource "random_bytes" "key" {
  for_each = local.symmetric_keys
  length   = var.key_bytes
}

resource "local_sensitive_file" "authority_certificate" {
  for_each             = local.certificate_names
  filename             = "${local.secrets_directory}/tls/${each.key}/ca.crt"
  content              = tls_self_signed_cert.authority.cert_pem
  file_permission      = "0600"
  directory_permission = "0700"
}

resource "local_sensitive_file" "certificate" {
  for_each             = local.certificate_names
  filename             = "${local.secrets_directory}/tls/${each.key}/tls.crt"
  content              = tls_locally_signed_cert.service[each.key].cert_pem
  file_permission      = "0600"
  directory_permission = "0700"
}

resource "local_sensitive_file" "private_key" {
  for_each             = local.certificate_names
  filename             = "${local.secrets_directory}/tls/${each.key}/tls.key"
  content              = tls_private_key.service[each.key].private_key_pem_pkcs8
  file_permission      = "0600"
  directory_permission = "0700"
}

resource "local_sensitive_file" "redis_acl" {
  filename             = "${local.secrets_directory}/redis/users.acl"
  content              = local.redis_acl
  file_permission      = "0600"
  directory_permission = "0700"
}

resource "local_sensitive_file" "archive_credentials" {
  filename             = "${local.secrets_directory}/minio/credentials"
  content              = local.archive_credentials
  file_permission      = "0600"
  directory_permission = "0700"
}

resource "local_sensitive_file" "executable_environment" {
  for_each             = toset(local.executables)
  filename             = "${local.secrets_directory}/env/${each.key}.env"
  content              = join("", [for name, value in local.executable_environment[each.key] : "${name}=${value}\n"])
  file_permission      = "0600"
  directory_permission = "0700"
}

resource "local_sensitive_file" "dependency_environment" {
  filename             = "${local.environment_directory}/.env"
  content              = join("", [for name, value in local.dependency_environment : "${name}=${value}\n"])
  file_permission      = "0600"
  directory_permission = "0700"
}
