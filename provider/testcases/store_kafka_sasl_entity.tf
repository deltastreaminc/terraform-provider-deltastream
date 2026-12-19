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

resource "deltastream_store" "kafka_with_sasl_entity" {
  name          = "Store_kafka_sasl_entity_${random_id.suffix.hex}-东西"
  kafka = {
    uris               = var.gcp_kafka_uri
    sasl_hash_function = "SHA512"
    sasl_username      = var.gcp_kafka_username
    sasl_password      = var.gcp_kafka_password
  }
}

data "deltastream_stores" "all" {
  depends_on = [deltastream_store.kafka_with_sasl_entity]
}

data "deltastream_store" "kafka_with_sasl_entity" {
  name = deltastream_store.kafka_with_sasl_entity.name
}

resource "deltastream_entity" "test_topic" {
  store = data.deltastream_store.kafka_with_sasl_entity.name
  entity_path = ["dbte2e_test_topic_git_${random_id.suffix.hex}"]
}

data "deltastream_entities" "all" {
  depends_on = [deltastream_entity.test_topic]
  store = data.deltastream_store.kafka_with_sasl_entity.name
}
