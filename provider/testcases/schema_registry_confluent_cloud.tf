provider "deltastream" {}

resource "random_id" "suffix" {
  byte_length = 4
}

variable "gcp_kafka_uri" {
  type = string
}

variable "gcp_kafka_username" {
  type = string
}

variable "gcp_kafka_password" {
  type = string
}

variable "schema_registry_uris" {
  type = string
}

variable "schema_registry_key" {
  type = string
}

variable "schema_registry_secret" {
  type = string
}

resource "deltastream_schema_registry" "confluent_cloud" {
  name          = "Schema_registry_confluent_cloud_${random_id.suffix.hex}-东西"
  confluent_cloud = {
    uris   = var.schema_registry_uris
    key    = var.schema_registry_key
    secret = var.schema_registry_secret
  }
}

resource "deltastream_store" "kafka_with_sasl" {
  name          = "schema_registry_${random_id.suffix.hex}"
  kafka = {
    uris               = var.gcp_kafka_uri
    sasl_hash_function = "SHA512"
    sasl_username      = var.gcp_kafka_username
    sasl_password      = var.gcp_kafka_password
    schema_registry_name = deltastream_schema_registry.confluent_cloud.name
  }
}

data "deltastream_schema_registries" "all" {
  depends_on = [deltastream_schema_registry.confluent_cloud]
}

data "deltastream_schema_registry" "confluent_cloud" {
  name = deltastream_schema_registry.confluent_cloud.name
}


