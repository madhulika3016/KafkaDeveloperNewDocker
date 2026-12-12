# Apache Kafka (KRaft) & Confluent Schema Registry Setup Guide

A complete reference for running **Apache Kafka in KRaft mode**, **Confluent Schema Registry**, and **Provectus Kafka UI** from scratch—via both standalone `docker` CLI commands and `docker-compose.yml`—along with Avro schema registration, message production/consumption, and schema evolution testing.

---

## 1. Standalone Docker CLI Setup (From Scratch)

### Step 1: Create a Docker Network
Create an isolated bridge network so containers can resolve each other by container name (`kafka`, `schema-registry`).

```bash
docker network create kafka-net
```

### Step 2: Generate a KRaft Cluster ID
Generate a valid 22-character base64-encoded UUID required by KRaft metadata storage.

```bash
export CLUSTER_ID=$(docker run --rm confluentinc/cp-kafka:latest kafka-storage random-uuid)
echo $CLUSTER_ID
```

### Step 3: Start Kafka in KRaft Mode
Launch a combined broker + controller node with internal (`29092`) and host (`9092`) listeners.

```bash
docker run -d \
  --name kafka \
  --network kafka-net \
  -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES='broker,controller' \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS='1@kafka:29093' \
  -e KAFKA_LISTENERS='PLAINTEXT://kafka:29092,CONTROLLER://kafka:29093,PLAINTEXT_HOST://0.0.0.0:9092' \
  -e KAFKA_ADVERTISED_LISTENERS='PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092' \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP='CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT' \
  -e KAFKA_CONTROLLER_LISTENER_NAMES='CONTROLLER' \
  -e KAFKA_INTER_BROKER_LISTENER_NAME='PLAINTEXT' \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e CLUSTER_ID=$CLUSTER_ID \
  confluentinc/cp-kafka:latest
```

### Step 4: Start Confluent Schema Registry
Wait ~10 seconds for Kafka to initialize, then start Schema Registry on port `8081`.

```bash
docker run -d \
  --name schema-registry \
  --network kafka-net \
  -p 8081:8081 \
  -e SCHEMA_REGISTRY_HOST_NAME=schema-registry \
  -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS='PLAINTEXT://kafka:29092' \
  -e SCHEMA_REGISTRY_LISTENERS='[http://0.0.0.0:8081](http://0.0.0.0:8081)' \
  confluentinc/cp-schema-registry:latest
```

### Step 5: Start Provectus Kafka UI
Attach Kafka UI on port `8080` to inspect topics, messages, and schemas visually at `http://localhost:8080`.

```bash
docker run -d \
  --name kafka-ui \
  --network kafka-net \
  -p 8080:8080 \
  -e DYNAMIC_CONFIG_ENABLED=true \
  -e KAFKA_CLUSTERS_0_NAME=local-kraft \
  -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:29092 \
  -e KAFKA_CLUSTERS_0_SCHEMAREGISTRY=http://schema-registry:8081 \
  provectuslabs/kafka-ui:latest
```

### Step 6: Verify the Setup

```bash
# Check Schema Registry subjects (returns [])
curl -X GET http://localhost:8081/subjects

# Verify the internal _schemas topic exists in Kafka
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### Cleanup (Standalone Containers)

```bash
docker stop kafka-ui schema-registry kafka && docker rm kafka-ui schema-registry kafka && docker network rm kafka-net
```

---

## 2. Docker Compose Setup (With Persistent Volumes)

Save the following as `docker-compose.yml` to run the entire stack with health-checked startup ordering and persistent volume storage (`kafka-data`):

```yaml
services:
  kafka:
    image: confluentinc/cp-kafka:latest
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:29093"
      KAFKA_LISTENERS: "PLAINTEXT://kafka:29092,CONTROLLER://kafka:29093,PLAINTEXT_HOST://0.0.0.0:9092"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
    volumes:
      - kafka-data:/var/lib/kafka/data
    networks:
      - kafka-net
    healthcheck:
      test: ["CMD", "kafka-broker-api-versions", "--bootstrap-server", "localhost:9092"]
      interval: 10s
      timeout: 5s
      retries: 5
      start_period: 15s

  schema-registry:
    image: confluentinc/cp-schema-registry:latest
    container_name: schema-registry
    depends_on:
      kafka:
        condition: service_healthy
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: "PLAINTEXT://kafka:29092"
      SCHEMA_REGISTRY_LISTENERS: "[http://0.0.0.0:8081](http://0.0.0.0:8081)"
    networks:
      - kafka-net
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8081/subjects"]
      interval: 10s
      timeout: 5s
      retries: 5
      start_period: 10s

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      kafka:
        condition: service_healthy
      schema-registry:
        condition: service_healthy
    ports:
      - "8080:8080"
    environment:
      DYNAMIC_CONFIG_ENABLED: "true"
      KAFKA_CLUSTERS_0_NAME: local-kraft
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
    networks:
      - kafka-net

volumes:
  kafka-data:
    driver: local

networks:
  kafka-net:
    driver: bridge
```

### Docker Compose Commands

```bash
# Start all services
docker compose up -d

# Stop containers while preserving topics and schemas
docker compose down

# Stop containers and remove volumes (full reset)
docker compose down -v
```

---

## 3. Registering & Testing an Avro Schema

### Register v1 `User` Schema (`users-value`)

```bash
curl -X POST http://localhost:8081/subjects/users-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"com.example\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":[\"null\",\"string\"],\"default\":null}]}"
  }'
```

### Verify Registered Schema

```bash
curl -X GET http://localhost:8081/subjects
curl -X GET http://localhost:8081/subjects/users-value/versions/latest
```

### Produce Avro Messages

```bash
docker exec -i schema-registry kafka-avro-console-producer \
  --bootstrap-server kafka:29092 \
  --topic users \
  --property schema.registry.url=http://schema-registry:8081 \
  --property value.schema.id=1 << 'EOF'
{"id": 101, "name": "Alice", "email": {"string": "alice@example.com"}}
{"id": 102, "name": "Bob", "email": null}
EOF
```

### Consume Avro Messages

```bash
docker exec schema-registry kafka-avro-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic users \
  --from-beginning \
  --max-messages 2 \
  --property schema.registry.url=http://schema-registry:8081
```

---

## 4. Schema Evolution & Compatibility Testing

### Check Current Compatibility Modes

```bash
# Global default (returns {"compatibilityLevel":"BACKWARD"})
curl -X GET http://localhost:8081/config

# Subject-specific override (returns 404 if inheriting global default)
curl -X GET http://localhost:8081/config/users-value
```

### Test a Breaking Change (Missing Default — Fails)

```bash
curl -X POST http://localhost:8081/compatibility/subjects/users-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"com.example\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"role\",\"type\":\"string\"}]}"
  }'
# Output: {"is_compatible":false}
```

### Validate a Backward-Compatible Change (With Default — Passes)

```bash
curl -X POST http://localhost:8081/compatibility/subjects/users-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"com.example\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"role\",\"type\":\"string\",\"default\":\"member\"}]}"
  }'
# Output: {"is_compatible":true}
```

### Register Schema Version 2

```bash
curl -X POST http://localhost:8081/subjects/users-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{
    "schema": "{\"type\":\"record\",\"name\":\"User\",\"namespace\":\"com.example\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"role\",\"type\":\"string\",\"default\":\"member\"}]}"
  }'
# Output: {"id":2}
```

### Manage Subject Versions & Compatibility Level

```bash
# List all registered versions ([1,2])
curl -X GET http://localhost:8081/subjects/users-value/versions

# Update subject compatibility to FULL
curl -X PUT http://localhost:8081/config/users-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "FULL"}'
```

### Compatibility Mode Reference

| Mode | Allowed Changes | Upgrade Order |
| :--- | :--- | :--- |
| **`BACKWARD`** *(default)* | Delete fields; add fields **with defaults** | Upgrade **consumers** first |
| **`FORWARD`** | Add fields; delete fields **with defaults** | Upgrade **producers** first |
| **`FULL`** | Add or delete fields **only with defaults** | Upgrade in **any order** |
| **`NONE`** | Any schema change allowed (no checks) | Not recommended for production |