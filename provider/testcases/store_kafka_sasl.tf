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

resource "deltastream_store" "kafka_with_sasl" {
  name          = "Store_kafka_sasl_${random_id.suffix.hex}-东西"
  kafka = {
    uris               = var.gcp_kafka_uri
    sasl_hash_function = "SHA512"
    sasl_username      = var.gcp_kafka_username
    sasl_password      = var.gcp_kafka_password
    config = {
      "cleanup.policy"                      = "compact"
    }
  }
}


data "deltastream_stores" "all" {
  depends_on = [deltastream_store.kafka_with_sasl]
}

data "deltastream_store" "kafka_with_sasl" {
  name = deltastream_store.kafka_with_sasl.name
}

data "deltastream_entities" "kafka_with_sasl" {
  store = deltastream_store.kafka_with_sasl.name
}
