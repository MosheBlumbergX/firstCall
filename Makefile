.PHONY: up build demo down clean prereqs
SHELL := /bin/bash
include .env

prereqs:
	@scripts/check-prereqs.sh

build:
	docker run --rm -v "$(CURDIR)/clients/java":/w -v "$$HOME/.m2":/root/.m2 -w /w maven:3.9-eclipse-temurin-21 mvn -q -B package

up: prereqs build
	docker compose --env-file .env up -d
	@echo "Waiting for the brokers..."
	@for n in 1 2 3; do until docker logs firstcall-broker-$$n 2>&1 | grep -q "Kafka Server started"; do sleep 1; done; done
	@echo "Creating topic $(TOPIC) (3 partitions, replication factor 3)"
	@docker exec firstcall-broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker1:29092 --create --if-not-exists --topic $(TOPIC) --partitions 3 --replication-factor 3
	@echo "Cluster ready"

demo:
	@scripts/demo.sh

down:
	docker compose --env-file .env down -v

clean: down
	rm -rf clients/java/target logs/*.log
