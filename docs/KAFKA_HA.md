# Kafka: high availability and ordering

## Production cluster

The local `docker-compose` stack uses a **single broker** for simplicity. In production:

- Run **at least three brokers** across failure domains.
- Set `default.replication.factor=3` and `min.insync.replicas=2` on the cluster or per-topic.
- Use **KRaft** or a supported ZooKeeper topology per your Kafka distribution (Confluent Cloud, MSK, or self-managed).

## Topic design

Event topics in this platform (`orders.events`, `inventory.events`, `payments.events`, …) should use **multiple partitions** for throughput. The producer already sets the message **key** to the aggregate id (for example `order_id`), so all events for one order land in the same partition and keep **per-key ordering**.

## Consumers

- One **consumer group** per service deployment (`orders-service`, `reporting-service`, …).
- Scale consumer pods up to the **number of partitions** for maximum parallelism; beyond that, extra consumers stay idle.
- Monitor **consumer lag** (Prometheus `kafka-exporter`, alerts in `deploy/compose/prometheus/rules/shop-platform-alerts.yml`).

## Kubernetes

Point `kafka-brokers` in `deploy/k8s/base/configmap.yaml` (or a secret) at your broker bootstrap string, for example:

`kafka-0.kafka:9092,kafka-1.kafka:9092,kafka-2.kafka:9092`

Adjust `KAFKA_BROKERS` / secret keys for each environment overlay.
