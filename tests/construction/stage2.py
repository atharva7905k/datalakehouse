"""Smoke-test the empty Stage 2 worker. --restart restarts only Connect and Kafka."""
import argparse
import json
from pathlib import Path
import re
import socket
import struct
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker/docker-compose.yml")]
INTERNAL = "kafka:29092"
TOPIC = "stage2-smoke"
STATE = ("construction-connect-configs", "construction-connect-offsets", "construction-connect-status")


def compose(*args, data=None):
    return subprocess.run([*COMPOSE, *args], input=data, capture_output=True, text=True,
                          check=True, timeout=200).stdout.strip()


def kafka(tool, *args, data=None):
    return compose("exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m", "kafka",
                   f"/opt/kafka/bin/kafka-{tool}.sh", "--bootstrap-server", INTERNAL, *args, data=data)


def rest(path):
    return json.loads(compose("exec", "-T", "connect", "curl", "-fsS", "--max-time", "10",
                              f"http://connect:8083/{path}"))


def host_listener():
    # Metadata v8 on the Windows host verifies the address returned to clients.
    # Request an empty topic list. Only broker metadata is needed for this test.
    request = struct.pack(">hhihi???", 3, 8, 31, 0, 0, False, False, False)
    with socket.create_connection(("127.0.0.1", 9092), timeout=8) as conn:
        conn.sendall(struct.pack(">i", len(request)) + request)
        with conn.makefile("rb") as response:
            size, = struct.unpack(">i", response.read(4))
            assert 0 < size < 1024 * 1024
            payload = response.read(size)
    correlation, _, count, node_id, host_len = struct.unpack_from(">iiiih", payload)
    host = payload[18:18 + host_len].decode()
    port, = struct.unpack_from(">i", payload, 18 + host_len)
    assert (correlation, count, node_id, host, port) == (31, 1, 1, "127.0.0.1", 9092)


def worker_state():
    root = rest("")
    assert root["version"] == "4.1.0" and root["kafka_cluster_id"]
    assert rest("connectors") == [], "Stage 2 requires an empty worker"
    plugins = {p["class"]: p["version"] for p in rest("connector-plugins")}
    assert plugins["io.debezium.connector.postgresql.PostgresConnector"] == "3.3.2.Final"
    info = kafka("topics", "--describe")
    topic_ids = {}
    for name in (*STATE, TOPIC):
        header = next(line for line in info.splitlines() if f"Topic: {name}\tTopicId:" in line)
        assert "ReplicationFactor: 1" in header and "PartitionCount: 1" in header
        if name in STATE:
            assert "cleanup.policy=compact" in header
        topic_ids[name] = re.search(r"TopicId:\s+(\S+)", header)[1]
    return root["kafka_cluster_id"], topic_ids


def listener_bindings():
    for service in ("kafka", "connect"):
        container = compose("ps", "-q", service)
        bindings = json.loads(subprocess.check_output(
            ["docker", "inspect", "--format", "{{json .HostConfig.PortBindings}}", container], text=True
        ))
        expected = {"9092/tcp": [{"HostIp": "127.0.0.1", "HostPort": "9092"}]} if service == "kafka" else {}
        assert (bindings or {}) == expected, f"Unexpected host port bindings for {service}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restart", action="store_true")
    args = parser.parse_args()
    listener_bindings()
    host_listener()
    kafka("topics", "--create", "--if-not-exists", "--topic", TOPIC, "--partitions", "1",
          "--replication-factor", "1")
    before = worker_state()
    config_end = int(kafka("get-offsets", "--topic", STATE[0], "--time", "latest").split(":")[-1])
    offset = kafka("get-offsets", "--topic", TOPIC, "--time", "latest").split(":")[-1]
    marker = "stage2-" + uuid.uuid4().hex
    kafka("console-producer", "--topic", TOPIC, "--producer-property", "acks=all", data=marker + "\n")
    if args.restart:
        compose("stop", "connect")
        compose("restart", "kafka")
        compose("up", "-d", "--no-deps", "--wait", "--wait-timeout", "150", "kafka", "connect")
    host_listener()
    assert before == worker_state(), "Cluster or topic identity changed"
    assert int(kafka("get-offsets", "--topic", STATE[0], "--time", "latest").split(":")[-1]) >= config_end
    read = kafka("console-consumer", "--topic", TOPIC, "--partition", "0", "--offset", offset,
                 "--max-messages", "1", "--timeout-ms", "15000")
    assert read == marker, "Expected durable smoke record"
    print("PASS host metadata, internal Kafka operations, Connect API and PostgreSQL plugin version")
    print("PASS compacted worker topic identities, cluster identity and smoke record"
          + (" across restart" if args.restart else ""))


if __name__ == "__main__":
    main()
