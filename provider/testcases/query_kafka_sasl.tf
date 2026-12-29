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
  name = "query_kafka_sasl_kafka_source_${random_id.suffix.hex}"
  kafka = {
    uris               = var.gcp_kafka_uri
    sasl_hash_function = "SHA512"
    sasl_username      = var.gcp_kafka_username
    sasl_password      = var.gcp_kafka_password
  }
}

resource "deltastream_database" "db" {
  name = "query_kafka_sasl_database_${random_id.suffix.hex}"
}

resource "deltastream_object" "pageviews" {
  database  = deltastream_database.db.name
  namespace = "public"
  store     = deltastream_store.kafka_with_sasl.name
  sql       = <<EOF
    CREATE STREAM "Query_kafka_sasl_pageviews_${random_id.suffix.hex}-东西" (viewtime BIGINT, userid VARCHAR, pageid VARCHAR) WITH ('topic'='pageviews', 'value.format'='json');
  EOF
}

resource "deltastream_entity" "pageviews_6" {
  store       = deltastream_store.kafka_with_sasl.name
  entity_path = ["dbte2e_Query_kafka_sasl_pageviews_6_git_${random_id.suffix.hex}"]
  kafka_properties = {
    topic_partitions = 3
    topic_replicas   = 1
  }
}

resource "deltastream_object" "pageviews_6" {
  database  = deltastream_database.db.name
  namespace = "public"
  store     = deltastream_store.kafka_with_sasl.name
  sql       = <<EOF
    CREATE STREAM "Query_kafka_sasl_pageviews_6_${random_id.suffix.hex}-东西" (viewtime BIGINT, userid VARCHAR, pageid VARCHAR) WITH ('topic'='${deltastream_entity.pageviews_6.entity_path[0]}', 'value.format'='json');
  EOF
}

resource "deltastream_query" "insert_into_pageviews_6" {
  source_relation_fqns = [deltastream_object.pageviews.fqn]
  sink_relation_fqn    = deltastream_object.pageviews_6.fqn
  sql                  = <<EOF
    INSERT INTO ${deltastream_object.pageviews_6.fqn} SELECT * FROM ${deltastream_object.pageviews.fqn} WHERE userid = 'User_6';
  EOF
}

data "deltastream_entity_data" "pageviews_6" {
  depends_on     = [deltastream_query.insert_into_pageviews_6]
  store          = deltastream_store.kafka_with_sasl.name
  entity_path    = deltastream_entity.pageviews_6.entity_path
  num_rows       = 3
  from_beginning = true
}
