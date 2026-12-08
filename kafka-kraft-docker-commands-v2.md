# Apache Kafka in KRaft Mode with Docker — Complete Command & Troubleshooting Guide

A comprehensive reference covering single-node KRaft setup, CLI operations (topics, producers, consumers, consumer groups, quorum inspection), a 3-node KRaft cluster with Kafka UI via Docker Compose, high-availability failover testing (`replication-factor=3`, `min.insync.replicas=2`), and solutions to common Docker and Kafka errors on macOS and Windows.

---

## Table of Contents
1. [Single-Node KRaft Broker Setup](#1-single-node-kraft-broker-setup)
2. [Topic Management Commands](#2-topic-management-commands)
3. [Producing & Consuming Messages](#3-producing--consuming-messages)
4. [Consumer Group & KRaft Quorum Inspection](#4-consumer-group--kraft-quorum-inspection)
5. [Container Lifecycle & Cleanup](#5-container-lifecycle--cleanup)
6. [3-Node KRaft Cluster + Kafka UI (Docker Compose)](#6-3-node-kraft-cluster--kafka-ui-docker-compose)
7. [High Availability & Failover Testing](#7-high-availability--failover-testing)
8. [Durability Testing (`min.insync.replicas=2`)](#8-durability-testing-mininsyncreplicas2)
9. [Troubleshooting & Solutions](#9-troubleshooting--solutions)

---

## 1. Single-Node KRaft Broker Setup

Run a single Apache Kafka container acting as both **broker** and **controller** (no ZooKeeper required) on standard port `9092`:

```bash
docker run -d --name kafka-kraft \
  -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
  apache/kafka:latest
```

### Cross-Platform Compatibility Notes (macOS & Windows)
* **Shell Line-Continuation Characters:**
  * **macOS (zsh/bash), Linux, Git Bash, WSL 2:** Use `\` at the end of each line (as shown above).
  * **Windows PowerShell:** Replace `\` with a backtick (`` ` ``).
  * **Windows Command Prompt (`cmd.exe`):** Replace `\` with a caret (`^`).
* **Apple Silicon (M1/M2/M3/M4):** `apache/kafka:latest` includes native `linux/arm64` and `linux/amd64` images—no `--platform` flag required.

### Verify Broker Startup
```bash
# Confirm container is Up
docker ps --filter "name=kafka-kraft"

# Confirm Kafka is listening on port 9092
docker logs kafka-kraft | grep "Awaiting socket connections"
```

---

## 2. Topic Management Commands

All Kafka CLI scripts inside the official `apache/kafka` image are located in `/opt/kafka/bin/`.

* **Create a topic:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-topics.sh \
    --create --topic my-topic \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1
  ```

* **List all topics:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-topics.sh \
    --list --bootstrap-server localhost:9092
  ```

* **Describe a topic (partitions, leaders, replicas, ISR):**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-topics.sh \
    --describe --topic my-topic \
    --bootstrap-server localhost:9092
  ```

* **Alter topic partitions (increase count):**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-topics.sh \
    --alter --topic my-topic \
    --bootstrap-server localhost:9092 \
    --partitions 5
  ```

* **Delete a topic:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-topics.sh \
    --delete --topic my-topic \
    --bootstrap-server localhost:9092
  ```

---

## 3. Producing & Consuming Messages

* **Produce plain messages (type message + `Enter`; `Ctrl + C` to exit):**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-console-producer.sh \
    --topic my-topic \
    --bootstrap-server localhost:9092
  ```

* **Produce keyed messages (format: `key:value`):**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-console-producer.sh \
    --topic my-topic \
    --property "parse.key=true" \
    --property "key.separator=:" \
    --bootstrap-server localhost:9092
  ```

* **Consume all messages from the beginning:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-console-consumer.sh \
    --topic my-topic \
    --from-beginning \
    --bootstrap-server localhost:9092
  ```

* **Consume messages with keys, timestamps, and partition metadata:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-console-consumer.sh \
    --topic my-topic \
    --from-beginning \
    --property print.key=true \
    --property print.timestamp=true \
    --property print.partition=true \
    --bootstrap-server localhost:9092
  ```

* **Consume as part of a consumer group:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-console-consumer.sh \
    --topic my-topic \
    --group my-group \
    --bootstrap-server localhost:9092
  ```

---

## 4. Consumer Group & KRaft Quorum Inspection

* **List all consumer groups:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-consumer-groups.sh \
    --list --bootstrap-server localhost:9092
  ```

* **Inspect consumer group offsets and lag:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-consumer-groups.sh \
    --describe --group my-group \
    --bootstrap-server localhost:9092
  ```

* **Reset consumer group offsets to the earliest message (group must be inactive):**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-consumer-groups.sh \
    --group my-group \
    --topic my-topic \
    --reset-offsets --to-earliest --execute \
    --bootstrap-server localhost:9092
  ```

* **Check KRaft controller quorum status and active leader:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server localhost:9092 describe --status
  ```

* **List KRaft quorum voters and replication state:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server localhost:9092 describe --replication
  ```

* **Inspect broker runtime configurations:**
  ```bash
  docker exec -it kafka-kraft /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server localhost:9092 \
    --entity-type brokers --entity-name 1 --describe
  ```

* **Generate a new random Cluster ID (for fresh clusters):**
  ```bash
  docker run --rm apache/kafka:latest /opt/kafka/bin/kafka-storage.sh random-uuid
  ```

---

## 5. Container Lifecycle & Cleanup

* **Pause container (preserves topics and messages):**
  ```bash
  docker stop kafka-kraft
  ```

* **Restart a stopped container:**
  ```bash
  docker start kafka-kraft
  ```

* **Remove container completely (deletes container and data):**
  ```bash
  docker rm -f kafka-kraft
  ```

---

## 6. 3-Node KRaft Cluster + Kafka UI (Docker Compose)

Save the following as `docker-compose.yml` to run a 3-node KRaft cluster (`kafka-1`, `kafka-2`, `kafka-3`) alongside **Kafka UI** (`http://localhost:8080`):

```yaml
services:
  kafka-1:
    image: apache/kafka:latest
    container_name: kafka-1
    hostname: kafka-1
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,INTERNAL://kafka-1:29092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
    networks:
      - kafka-net

  kafka-2:
    image: apache/kafka:latest
    container_name: kafka-2
    hostname: kafka-2
    ports:
      - "9094:9092"
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9094,INTERNAL://kafka-2:29092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
    networks:
      - kafka-net

  kafka-3:
    image: apache/kafka:latest
    container_name: kafka-3
    hostname: kafka-3
    ports:
      - "9096:9092"
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,INTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9096,INTERNAL://kafka-3:29092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
    networks:
      - kafka-net

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local-kraft-cluster
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka-1:29092,kafka-2:29092,kafka-3:29092
    depends_on:
      - kafka-1
      - kafka-2
      - kafka-3
    networks:
      - kafka-net

networks:
  kafka-net:
    driver: bridge
```

### Cluster Management Commands
```bash
# Start all 4 services
docker compose up -d

# Check container status
docker compose ps

# Verify 3-node KRaft quorum (CurrentVoters: [1, 2, 3])
docker exec -it kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 describe --status

# Stop and remove cluster
docker compose down
```
* **Host Bootstrap Servers:** `localhost:9092,localhost:9094,localhost:9096`
* **Internal Docker Network Bootstrap Servers:** `kafka-1:29092,kafka-2:29092,kafka-3:29092`
* **Web Dashboard:** `http://localhost:8080`

---

## 7. High Availability & Failover Testing

Test automatic leader election when 1 of 3 brokers goes offline:

1. **Create a replicated topic (`replication-factor=3`):**
   ```bash
   docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh \
     --create --topic ha-test-topic \
     --bootstrap-server kafka-1:29092 \
     --partitions 3 \
     --replication-factor 3
   ```

2. **Verify initial leaders and ISR (`Isr: 1,2,3`):**
   ```bash
   docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh \
     --describe --topic ha-test-topic \
     --bootstrap-server kafka-1:29092
   ```

3. **Produce test messages before failover:**
   ```bash
   docker exec -it kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
     --topic ha-test-topic \
     --bootstrap-server kafka-1:29092,kafka-2:29092,kafka-3:29092
   ```

4. **Stop `kafka-1` to simulate broker failure:**
   ```bash
   docker stop kafka-1
   ```

5. **Confirm automatic leader election on surviving nodes (`Isr: 2,3`):**
   ```bash
   docker exec -it kafka-2 /opt/kafka/bin/kafka-topics.sh \
     --describe --topic ha-test-topic \
     --bootstrap-server kafka-2:29092
   ```

6. **Verify zero data loss by consuming messages from surviving brokers:**
   ```bash
   docker exec -it kafka-2 /opt/kafka/bin/kafka-console-consumer.sh \
     --topic ha-test-topic \
     --from-beginning \
     --bootstrap-server kafka-2:29092,kafka-3:29092
   ```

7. **Restart `kafka-1` and confirm ISR recovery (`Isr: 1,2,3`):**
   ```bash
   docker start kafka-1
   docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh \
     --describe --topic ha-test-topic \
     --bootstrap-server kafka-1:29092
   ```

---

## 8. Durability Testing (`min.insync.replicas=2`)

Enforce a minimum of 2 in-sync replicas before acknowledging writes (`acks=all`):

1. **Configure `min.insync.replicas=2` on `ha-test-topic`:**
   ```bash
   docker exec -it kafka-1 /opt/kafka/bin/kafka-configs.sh \
     --bootstrap-server kafka-1:29092 \
     --entity-type topics --entity-name ha-test-topic \
     --alter --add-config min.insync.replicas=2
   ```

2. **Stop 2 out of 3 brokers (`kafka-1` and `kafka-2`):**
   ```bash
   docker stop kafka-1 kafka-2
   ```

3. **Verify only 1 replica remains in ISR (`Isr: 3`):**
   ```bash
   docker exec -it kafka-3 /opt/kafka/bin/kafka-topics.sh \
     --describe --topic ha-test-topic \
     --bootstrap-server kafka-3:29092
   ```

4. **Attempt a producer write with `acks=all` (expected `NotEnoughReplicasException`):**
   ```bash
   docker exec -it kafka-3 /opt/kafka/bin/kafka-console-producer.sh \
     --topic ha-test-topic \
     --bootstrap-server kafka-3:29092 \
     --producer-property acks=all \
     --producer-property delivery.timeout.ms=5000 \
     --producer-property request.timeout.ms=2000
   ```
   *Result:* Writes are rejected because active ISR count (`1`) is less than `min.insync.replicas` (`2`).

5. **Verify consumer reads still succeed while 2 brokers are down:**
   ```bash
   docker exec -it kafka-3 /opt/kafka/bin/kafka-console-consumer.sh \
     --topic ha-test-topic \
     --from-beginning \
     --bootstrap-server kafka-3:29092
   ```

6. **Restart `kafka-1` and `kafka-2` to restore write availability:**
   ```bash
   docker start kafka-1 kafka-2
   ```

---

## 9. Troubleshooting & Solutions

### Error 1: `Cannot connect to the Docker daemon at unix:///var/run/docker.sock`
* **Cause:** The Docker engine is stopped or the user lacks permission to access `/var/run/docker.sock`.
* **Solutions:**
  * **macOS / Windows:** Launch **Docker Desktop** and wait until the status says *"Docker Desktop is running."*
  * **WSL 2:** Enable your Linux distro under **Docker Desktop > Settings > Resources > WSL Integration**.
  * **Linux:** Start the daemon and add your user to the `docker` group:
    ```bash
    sudo systemctl start docker
    sudo systemctl enable docker
    sudo usermod -aG docker $USER && newgrp docker
    ```

### Error 2: `Bind: address already in use` on Port `9092`
* **Cause:** Another container, local process, or Windows Hyper-V port reservation is occupying port `9092`.
* **Solutions:**
  1. **Find and stop the conflicting container or process:**
     ```bash
     # Check Docker containers publishing port 9092
     docker ps --filter "publish=9092"

     # Remove any stopped/conflicting kafka-kraft container
     docker rm -f kafka-kraft

     # Check local processes (macOS/Linux)
     sudo lsof -i :9092

     # Check local processes & Hyper-V excluded port ranges (Windows PowerShell)
     netstat -ano | findstr :9092
     netsh interface ipv4 show excludedportrange protocol=tcp
     ```
  2. **Or remap Kafka to an alternate host port (e.g., `9094`):**
     ```bash
     docker run -d --name kafka-kraft \
       -p 9094:9092 \
       -e KAFKA_NODE_ID=1 \
       -e KAFKA_PROCESS_ROLES=broker,controller \
       -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
       -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9094 \
       -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
       -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
       -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
       -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
       -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
       -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
       -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
       apache/kafka:latest
     ```
     *(Use `localhost:9092` inside `docker exec`, and `localhost:9094` from host applications).*

### Error 3: `Connection to node -1 (localhost/127.0.0.1:9092) could not be established`
* **Cause:** The container exited on startup, is still initializing, or is listening on a custom port (e.g., `9091` instead of `9092`).
* **Solutions:**
  1. **Check container status and logs:**
     ```bash
     docker ps -a --filter "name=kafka-kraft"
     docker logs kafka-kraft
     ```
  2. **Verify the exact bound port in `KAFKA_LISTENERS`:**
     ```bash
     docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' kafka-kraft | grep KAFKA_
     ```
     * If logs show `Awaiting socket connections on 0.0.0.0:9091`, either pass `--bootstrap-server localhost:9091` or recreate the container (`docker rm -f kafka-kraft`) using the standard `9092` configuration in Section 1.
