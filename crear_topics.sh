#!/bin/bash
echo "Creando topics en kafka-broker-1..."
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-iot
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-bruta
docker exec -it kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic alertas-criticas

echo "Topics disponibles:"
docker exec -it kafka-broker-1 kafka-topics --list --bootstrap-server kafka-broker-1:9092
