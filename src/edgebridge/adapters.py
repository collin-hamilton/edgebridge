from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable, Mapping

from .pipeline import Reading


def _time() -> str:
    return datetime.now(timezone.utc).isoformat()


class SimulatedSource:
    def __init__(self, name: str, values: Mapping[str, object]) -> None:
        self.name, self.values = name, dict(values)

    def poll(self) -> Iterable[Reading]:
        captured_at = _time()
        return [Reading(self.name, tag, value, captured_at) for tag, value in self.values.items()]


class AllenBradleySource:
    def __init__(self, name: str, address: str, tags: list[str]) -> None:
        self.name, self.address, self.tags = name, address, tags

    def poll(self) -> Iterable[Reading]:
        from pycomm3 import LogixDriver

        captured_at = _time()
        with LogixDriver(self.address) as plc:
            responses = plc.read(*self.tags)
        if not isinstance(responses, list):
            responses = [responses]
        return [
            Reading(self.name, response.tag, response.value, captured_at, "good" if response.error is None else "bad")
            for response in responses
        ]


class BeckhoffSource:
    def __init__(self, name: str, ams_net_id: str, port: int, tags: Mapping[str, int]) -> None:
        self.name, self.ams_net_id, self.port, self.tags = name, ams_net_id, port, tags

    def poll(self) -> Iterable[Reading]:
        import pyads

        captured_at = _time()
        with pyads.Connection(self.ams_net_id, self.port) as plc:
            return [Reading(self.name, tag, plc.read_by_name(tag, plc_type), captured_at) for tag, plc_type in self.tags.items()]


class ModbusSource:
    def __init__(self, name: str, host: str, registers: Mapping[str, int], unit: int = 1) -> None:
        self.name, self.host, self.registers, self.unit = name, host, registers, unit

    def poll(self) -> Iterable[Reading]:
        from pymodbus.client import ModbusTcpClient

        captured_at = _time()
        client = ModbusTcpClient(self.host)
        try:
            result = []
            for tag, address in self.registers.items():
                response = client.read_holding_registers(address, count=1, device_id=self.unit)
                quality = "bad" if response.isError() else "good"
                value = None if response.isError() else response.registers[0]
                result.append(Reading(self.name, tag, value, captured_at, quality))
            return result
        finally:
            client.close()


class OpcUaSource:
    def __init__(self, name: str, endpoint: str, nodes: Mapping[str, str]) -> None:
        self.name, self.endpoint, self.nodes = name, endpoint, nodes

    def poll(self) -> Iterable[Reading]:
        from opcua import Client

        captured_at = _time()
        client = Client(self.endpoint)
        client.connect()
        try:
            return [Reading(self.name, tag, client.get_node(node).get_value(), captured_at) for tag, node in self.nodes.items()]
        finally:
            client.disconnect()

