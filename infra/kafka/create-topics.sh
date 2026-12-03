#!/bin/sh
# Topics are created explicitly (auto-create is off) so partition counts are a deliberate choice.
# Partitions cap consumer-group parallelism: 6 partitions => up to 6 workers per stage.
set -e
BS=kafka:29092
K=/opt/kafka/bin/kafka-topics.sh

for t in nexus.tasks.submitted nexus.documents.extracted nexus.tasks.completed; do
  $K --bootstrap-server $BS --create --if-not-exists --topic "$t" --partitions 6 --replication-factor 1
done
# Dead-letter and retry topics: low volume, fewer partitions.
for t in nexus.tasks.retry nexus.tasks.dlq; do
  $K --bootstrap-server $BS --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1
done
$K --bootstrap-server $BS --list
