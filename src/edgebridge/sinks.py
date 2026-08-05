from __future__ import annotations

import json
from typing import Mapping


class ConsoleSink:
    def publish(self, payload: Mapping[str, object]) -> None:
        print(json.dumps(payload, sort_keys=True))


class MqttSink:
    def __init__(self, host: str, topic: str, port: int = 1883) -> None:
        import paho.mqtt.client as mqtt

        self.topic = topic
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.client.connect(host, port)
        self.client.loop_start()

    def publish(self, payload: Mapping[str, object]) -> None:
        result = self.client.publish(self.topic, json.dumps(payload, separators=(",", ":")), qos=1)
        result.wait_for_publish(timeout=5)
        if result.rc != 0:
            raise RuntimeError(f"MQTT publish failed with code {result.rc}")


class SqlServerSink:
    def __init__(self, connection_string: str, table: str = "EdgeBridgeReadings") -> None:
        import pyodbc

        if not table.replace("_", "").isalnum():
            raise ValueError("table name contains invalid characters")
        self.connection = pyodbc.connect(connection_string)
        self.table = table

    def publish(self, payload: Mapping[str, object]) -> None:
        with self.connection:
            self.connection.execute(
                f"INSERT INTO {self.table} (CapturedAt, Name, ValueJson, Quality, SourceName, SourceTag) VALUES (?, ?, ?, ?, ?, ?)",
                payload["captured_at"], payload["name"], json.dumps(payload["value"]), payload["quality"], payload["source"], payload["source_tag"],
            )

