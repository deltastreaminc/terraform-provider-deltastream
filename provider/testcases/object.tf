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
  name          = "object_kakfa_source_${random_id.suffix.hex}-东西"
  kafka = {
    uris               = var.gcp_kafka_uri
    sasl_hash_function = "SHA512"
    sasl_username      = var.gcp_kafka_username
    sasl_password      = var.gcp_kafka_password
  }
}

data "deltastream_entities" "kafka_with_sasl" {
  store = deltastream_store.kafka_with_sasl.name
}

resource "deltastream_database" "test" {
  name = "object_test_${random_id.suffix.hex}"
}

resource "deltastream_object" "pageviews" {
  database = deltastream_database.test.name
  namespace = "public"
  store = deltastream_store.kafka_with_sasl.name
  sql = <<EOF
    CREATE STREAM object_pageviews_${random_id.suffix.hex} (viewtime BIGINT, userid VARCHAR, pageid VARCHAR) WITH ('topic'='pageviews', 'value.format'='json');
  EOF
}

resource "deltastream_object" "pageviews_5" {
  database = deltastream_database.test.name
  namespace = "public"
  store = deltastream_store.kafka_with_sasl.name
  sql = <<EOF
    CREATE STREAM object_pageviews_5_${random_id.suffix.hex} (viewtime BIGINT, userid VARCHAR, pageid VARCHAR) WITH ('topic'='pageviews', 'value.format'='json');
  EOF
}

resource "deltastream_object" "user_last_page" {
  database = deltastream_database.test.name
  namespace = "public"
  store = deltastream_store.kafka_with_sasl.name
  sql = <<EOF
    CREATE CHANGELOG object_user_last_page_${random_id.suffix.hex} (viewtime BIGINT, userid VARCHAR, pageid VARCHAR, PRIMARY KEY(userid)) WITH ('topic'='pageviews', 'value.format'='json');
  EOF
}

data "deltastream_object" "pageviews" {
  database = deltastream_database.test.name
  namespace = "public"
  name = deltastream_object.pageviews.name
}

data "deltastream_objects" "all" {
  depends_on = [ deltastream_object.pageviews, deltastream_object.user_last_page]
  database = deltastream_database.test.name
  namespace = "public"
}
