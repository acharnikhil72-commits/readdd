# Cassandra → Debezium CDC → Kafka → Search Service → Elasticsearch

A copy/paste runbook for bringing up the local infrastructure on **Windows CMD** and checking the connections.

> **Goal:** Open this file, run the commands in order, and verify that Cassandra, Kafka, Elasticsearch and Kibana are reachable.
>
> **Important:** This runbook starts the containers and verifies the infrastructure that appeared in the terminal history. It does not magically start a Debezium connector or implement the Search Service consumer. Those two application-level pieces must be configured separately; see [CDC and Search Service status](#cdc-and-search-service-status).

---

## 0. Your environment

| Component | Value |
|---|---|
| Cassandra container | `cassandra-db` |
| Cassandra image | `cassandra:5.0` |
| Cassandra port | `9042` |
| Cassandra data volume | `cassandra_data` |
| Cassandra CDC keyspace | `cql_pratice` |
| Cassandra CDC table | `events` |
| Kafka Compose project | `kafka-learning` |
| Kafka Compose folder | `C:\Users\LENOVO\kafka-learning` |
| Kafka Compose file | `docker-compose.yml` |
| Kafka container | `kafka-db` |
| Kafka image | `apache/kafka:4.1.2` |
| Kafka host port | `9092` |
| Existing Kafka topic | `event-changes` |
| Docker network | `kafka-learning_default` |
| Elasticsearch container | `elasticsearch9` |
| Elasticsearch image | `docker.elastic.co/elasticsearch/elasticsearch:9.5.6` |
| Elasticsearch URL | `http://localhost:9200` |
| Kibana container | `kibana9` |
| Kibana URL | `http://localhost:5601` |

The keyspace name is **`cql_pratice`** (the spelling shown by Cassandra), not `cql_practice`.

## 1. Start everything

Open **Command Prompt (CMD)**. Run each block separately and check the expected output.

### 1.1 Start Cassandra

```cmd
docker start cassandra-db
```

Expected output:

```text
cassandra-db
```

If it says the container is already running, that is okay.

### 1.2 Start Kafka using its existing Docker Compose file

```cmd
cd /d C:\Users\LENOVO\kafka-learning
docker compose up -d
```

Expected output is similar to:

```text
[+] Running 1/1
 ✔ Container kafka-db Started
```

If it says the container is already running or up to date, that is okay.

**Do not run `docker compose down` as part of normal startup.** `docker compose up -d` is the startup command.

### 1.3 Start Elasticsearch and Kibana

```cmd
docker start elasticsearch9
docker start kibana9
```

Expected output:

```text
elasticsearch9
kibana9
```

### 1.4 Confirm all four containers are running

```cmd
docker ps --format "table {{.Names}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"
```

Expected container names and ports (the exact uptime text will differ):

```text
NAMES            IMAGE                                                 STATUS       PORTS
kafka-db         apache/kafka:4.1.2                                    Up ...       0.0.0.0:9092->9092/tcp
kibana9          docker.elastic.co/kibana/kibana:9.5.6                 Up ...       127.0.0.1:5601->5601/tcp
elasticsearch9   docker.elastic.co/elasticsearch/elasticsearch:9.5.6   Up ...       127.0.0.1:9200->9200/tcp
cassandra-db     cassandra:5.0                                         Up ...       0.0.0.0:9042->9042/tcp
```

If a container is missing, inspect it:

```cmd
docker ps -a
docker logs --tail 80 cassandra-db
docker logs --tail 80 kafka-db
docker logs --tail 80 elasticsearch9
docker logs --tail 80 kibana9
```

---

## 2. Verify Cassandra and CDC

### 2.1 Check Cassandra is responding

```cmd
docker exec cassandra-db cqlsh -e "DESCRIBE KEYSPACES;"
```

Expected output includes system keyspaces and your keyspace:

```text
system
system_auth
system_schema
system_distributed
system_traces
cql_pratice
```

The exact list/order may vary.

### 2.2 Confirm node-level CDC is enabled

```cmd
docker exec cassandra-db grep -n "cdc_enabled" /etc/cassandra/cassandra.yaml
```

Expected output from this setup:

```text
413:cdc_enabled: true
```

The line number may differ between image versions. The important part is `cdc_enabled: true`.

### 2.3 Check the CDC raw directory

```cmd
docker exec cassandra-db ls -lah /var/lib/cassandra/cdc_raw
```

Expected: the directory exists. After CDC-enabled writes, commit-log files may appear, for example:

```text
CommitLog-...log
```

**Correct directory:** `/var/lib/cassandra/cdc_raw`

Do not use `/var/lib/cassandra/data/cdc_raw`; that path did not exist in this setup.

### 2.4 Confirm CDC is enabled for the `events` table

```cmd
docker exec cassandra-db cqlsh -e "SELECT keyspace_name, table_name, cdc FROM system_schema.tables WHERE keyspace_name='cql_pratice' AND table_name='events';"
```

Expected output:

```text
 keyspace_name | table_name | cdc
---------------+------------+------
   cql_pratice |     events | True

(1 rows)
```

If `cdc` is `False`, table-level CDC is not enabled. Do not assume that node-level CDC alone enables CDC for every table.

---

## 3. Verify Kafka

### 3.1 Check Kafka broker logs

```cmd
docker logs --tail 50 kafka-db
```

Look for a successful startup message similar to:

```text
[KafkaRaftServer nodeId=1] Kafka Server started
```

### 3.2 List Kafka topics

```cmd
docker exec kafka-db /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Expected output from the current setup:

```text
event-changes
```

### 3.3 Describe the existing topic

```cmd
docker exec kafka-db /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic event-changes
```

Expected output will show:

```text
Topic: event-changes
PartitionCount: 3
ReplicationFactor: 1
```

It will also show partitions `0`, `1`, and `2`, each with a leader.

**Important:** `event-changes` is one topic. Do not append `-0`, `-1`, or `-2` to the topic name. Those are partition numbers, not separate topic names.

### 3.4 (Optional) Watch messages arriving in the topic

Run this in a separate CMD window and leave it open:

```cmd
docker exec -it kafka-db /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic event-changes --from-beginning
```

Expected behavior:
- The command stays open and waits for records.
- If records exist, they are printed.
- If no records exist yet, it may simply wait.

Press `Ctrl+C` to stop the console consumer.

A topic existing does **not** prove Debezium is publishing into it. You must see actual records or verify the connector's producer/logs.

---

## 4. Connect Cassandra and Kafka to the same Docker network

Kafka Compose created this network:

```text
kafka-learning_default
```

Cassandra must also be attached to it for container-to-container communication.

### 4.1 Check Kafka's Docker network

```cmd
docker inspect kafka-db --format "{{json .NetworkSettings.Networks}}"
```

Expected output includes:

```text
kafka-learning_default
```

### 4.2 Attach Cassandra to the Kafka Compose network (first-time setup only)

```cmd
docker network connect kafka-learning_default cassandra-db
```

Expected output: no text when successful.

**Run this command only once.** If Cassandra is already attached, Docker may report that the endpoint already exists. That is not a reason to recreate the network.

### 4.3 Verify Cassandra is attached

```cmd
docker inspect cassandra-db --format "{{json .NetworkSettings.Networks}}"
```

Expected output includes both networks:

```text
bridge
kafka-learning_default
```

### 4.4 Verify Docker DNS resolves Kafka from Cassandra

```cmd
docker exec cassandra-db getent hosts kafka-db
```

Expected output similar to:

```text
172.20.0.2      kafka-db
```

The IP can change. The important part is that `kafka-db` resolves.

### 4.5 Verify Cassandra can open a TCP connection to Kafka

```cmd
docker exec cassandra-db bash -c "echo > /dev/tcp/kafka-db/9092 && echo CONNECTED || echo FAILED"
```

Expected output:

```text
CONNECTED
```

This confirms DNS and TCP reachability from the Cassandra container to Kafka's port. It does **not** verify Kafka's advertised address or prove that Debezium has published events.

---

## 5. Verify Elasticsearch

### 5.1 Check Elasticsearch HTTP endpoint

```cmd
curl http://localhost:9200
```

Expected JSON contains values similar to:

```json
{
  "name": "....",
  "cluster_name": "docker-cluster",
  "version": {
    "number": "9.5.6"
  },
  "tagline": "You Know, for Search"
}
```

The node name and cluster UUID will differ.

### 5.2 Check Elasticsearch logs if it does not respond

```cmd
docker logs --tail 80 elasticsearch9
```

In the logs from this setup, Elasticsearch reported:

```text
Security is disabled
```

That means this local instance was running without Elasticsearch security enabled. Do not expose this development configuration publicly.

---

## 6. Open Kibana

Open this address in your browser:

```text
http://localhost:5601
```

If Kibana does not load:

```cmd
docker logs --tail 80 kibana9
```

Kibana depends on Elasticsearch being ready. If Elasticsearch has only just started, wait a little and refresh Kibana.

---

## 7. Kafka addresses for Spring Boot

Choose the address based on where the Spring Boot application runs.

### Spring Boot started directly from IntelliJ / Windows

Use:

```properties
spring.kafka.bootstrap-servers=localhost:9092
```

### Spring Boot running inside the same Docker network

Use:

```properties
spring.kafka.bootstrap-servers=kafka-db:9092
```

**Listener warning:** the current Kafka configuration advertises `localhost:9092`:

```text
advertised.listeners=PLAINTEXT://localhost:9092
```

That is suitable for a Windows-host application connecting through the published port. For a Spring Boot consumer running inside Docker, configure Kafka with separate internal and external listeners before relying on container-to-container Kafka clients. Merely changing the Spring property to `kafka-db:9092` may not be sufficient because Kafka returns its advertised address to clients.

The current Compose configuration can be inspected with:

```cmd
type C:\Users\LENOVO\kafka-learning\docker-compose.yml
```

And the effective Kafka listener values can be checked with:

```cmd
docker exec kafka-db grep -E "^(listeners|advertised.listeners|listener.security.protocol.map)=" /opt/kafka/config/server.properties
```

Current expected values include:

```text
advertised.listeners=PLAINTEXT://localhost:9092
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
```

---

## 8. CDC and Search Service status

The intended data flow is:

```text
Cassandra Event Service
        |
        | INSERT / UPDATE / DELETE
        v
Cassandra CDC commit logs
        |
        v
Debezium Cassandra connector
        |
        v
Kafka topic
        |
        v
Search Service (@KafkaListener)
        |
        v
Elasticsearch
```

### What the terminal history has confirmed

- Cassandra container starts and responds to `cqlsh`.
- Node-level CDC is enabled (`cdc_enabled: true`).
- CDC is enabled for `cql_pratice.events` (`cdc=True`).
- Cassandra CDC raw directory exists.
- Kafka broker starts and the `event-changes` topic exists.
- Cassandra resolves `kafka-db` on the shared Docker network and can open TCP port `9092`.
- Elasticsearch responds on `http://localhost:9200`.
- Kibana container starts and is available at `http://localhost:5601`.

### What is not yet confirmed / still needs implementation

- The terminal history does not show a Debezium Cassandra connector process being started or configured.
- The existing `event-changes` topic is not proof that Debezium is publishing CDC events to it.
- The actual Debezium topic name must be read from the connector configuration. Debezium's Cassandra connector commonly uses a topic naming pattern based on topic prefix, keyspace and table; do not assume the topic is `event-changes` until verified.
- The Search Service Kafka consumer (`@KafkaListener`) is still to be implemented.
- The consumer must parse the CDC event and apply the corresponding create/update/delete operation in Elasticsearch.

**Do not mark end-to-end CDC as complete until you can insert/update/delete a Cassandra row, see the corresponding Kafka record, and verify the Elasticsearch document changes.**

---

## 9. Daily quick-start checklist

For a normal next session, open CMD and run:

```cmd
docker start cassandra-db
cd /d C:\Users\LENOVO\kafka-learning
docker compose up -d
docker start elasticsearch9
docker start kibana9
docker ps
```

Then verify:

```cmd
docker exec cassandra-db cqlsh -e "SELECT keyspace_name, table_name, cdc FROM system_schema.tables WHERE keyspace_name='cql_pratice' AND table_name='events';"
docker exec kafka-db /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
curl http://localhost:9200
```

If the Cassandra-to-Kafka Docker network was already connected, you do not need to connect it again. Verify it with:

```cmd
docker exec cassandra-db getent hosts kafka-db
docker exec cassandra-db bash -c "echo > /dev/tcp/kafka-db/9092 && echo CONNECTED || echo FAILED"
```

---

## 10. Stop the services

To stop the existing containers without deleting their data:

```cmd
docker stop kibana9
docker stop elasticsearch9
docker stop kafka-db
docker stop cassandra-db
```

To start them again, follow [Section 1](#1-start-everything).

Avoid these commands unless you intentionally want to remove resources:

```text
docker compose down -v
docker volume prune
docker system prune --volumes
```

They can delete volumes or stored data.

---

## 11. Useful troubleshooting commands

### See running containers

```cmd
docker ps
```

### See all containers, including stopped ones

```cmd
docker ps -a
```

### See logs

```cmd
docker logs --tail 100 cassandra-db
docker logs --tail 100 kafka-db
docker logs --tail 100 elasticsearch9
docker logs --tail 100 kibana9
```

### Inspect container networks

```cmd
docker inspect kafka-db --format "{{json .NetworkSettings.Networks}}"
docker inspect cassandra-db --format "{{json .NetworkSettings.Networks}}"
```

### Inspect Cassandra data volume

```cmd
docker inspect cassandra-db --format "{{json .Mounts}}"
```

Expected output includes a volume named `cassandra_data` mounted at `/var/lib/cassandra`.

### Inspect Kafka configuration and volumes

```cmd
docker inspect kafka-db --format "{{json .Config.Labels}}"
docker inspect kafka-db --format "{{json .HostConfig.Binds}}"
docker inspect kafka-db --format "{{json .Mounts}}"
docker inspect kafka-db --format "{{range .Config.Env}}{{println .}}{{end}}"
```

In the inspected setup, Kafka's data directory `/var/lib/kafka/data` was backed by a Docker volume. The volume was anonymous (its name was a long hash), not explicitly named in the Compose file. Do not delete it if you want to preserve Kafka data.

---

## Final reminder

This file is a **local infrastructure startup and verification runbook**, based on the commands and configuration observed in this setup. It is designed to make the containers and network checks repeatable. It is not a one-command installation for a new computer: the existing containers, images, Compose file, and data volumes must already exist.

**Infrastructure startup is not the same as end-to-end CDC.** Debezium connector startup/configuration and the Search Service consumer are separate remaining steps.
