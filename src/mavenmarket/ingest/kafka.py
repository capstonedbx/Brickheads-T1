"""Kafka connection options for Confluent Cloud (SASL_SSL / PLAIN)."""


def kafka_options(bootstrap, api_key, api_secret, topic, starting_offsets="earliest"):
    jaas = ("kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{api_key}" password="{api_secret}";')
    return {
        "kafka.bootstrap.servers": bootstrap,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas,
        "subscribe": topic,
        "startingOffsets": starting_offsets,
        "failOnDataLoss": "false",
    }
