provider "deltastream" {}

resource "random_id" "suffix" {
  byte_length = 4
}

variable "pub_msk_uri" {
  type = string
}

variable "pub_msk_username" {
  type = string
}

variable "pub_msk_password" {
  type = string
}

resource "deltastream_store" "kafka_with_sasl" {
  name          = "Store_kafka_sasl_entity_${random_id.suffix.hex}-东西"
  kafka = {
    uris               = var.pub_msk_uri
    sasl_hash_function = "SHA512"
    sasl_username      = var.pub_msk_username
    sasl_password      = var.pub_msk_password
  }
}

data "deltastream_stores" "all" {
  depends_on = [deltastream_store.kafka_with_sasl]
}

data "deltastream_store" "kafka_with_sasl" {
  name = deltastream_store.kafka_with_sasl.name
}

resource "deltastream_entity" "test_topic" {
  store = data.deltastream_store.kafka_with_sasl.name
  entity_path = ["dbte2e_test_topic_git_${random_id.suffix.hex}"]
}

data "deltastream_entities" "all" {
  depends_on = [deltastream_entity.test_topic]
  store = data.deltastream_store.kafka_with_sasl.name
}
