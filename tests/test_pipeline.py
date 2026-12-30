import tempfile
import unittest
from pathlib import Path

from edgebridge.pipeline import MappingRule, Pipeline, Reading
from edgebridge.queue import DurableQueue


class RecordingSink:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.payloads = []

    def publish(self, payload):
        if self.fail:
            raise ConnectionError("offline")
        self.payloads.append(dict(payload))


class PipelineTests(unittest.TestCase):
    def test_mapping_scales_and_renames(self) -> None:
        pipeline = Pipeline(DurableQueue(":memory:"), [MappingRule("plc", "Speed", "line.speed_fpm", 0.1)])
        pipeline.ingest([Reading("plc", "Speed", 420, "2026-01-01T00:00:00Z")])
        sink = RecordingSink()
        result = pipeline.flush(sink)
        self.assertEqual(42.0, sink.payloads[0]["value"])
        self.assertEqual(0, result["pending"])

    def test_failed_delivery_remains_durable(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.sqlite"
            queue = DurableQueue(path)
            pipeline = Pipeline(queue, [MappingRule("plc", "Run", "line.running")])
            pipeline.ingest([Reading.now("plc", "Run", True)])
            self.assertEqual(1, pipeline.flush(RecordingSink(fail=True))["pending"])
            queue.connection.close()
            reopened = DurableQueue(path)
            try:
                self.assertEqual(1, reopened.count())
                sink = RecordingSink()
                Pipeline(reopened, []).flush(sink)
                self.assertEqual(True, sink.payloads[0]["value"])
            finally:
                reopened.connection.close()

    def test_unmapped_reading_is_counted(self) -> None:
        pipeline = Pipeline(DurableQueue(":memory:"), [])
        self.assertEqual(0, pipeline.ingest([Reading.now("plc", "Unknown", 2)]))
        self.assertEqual(1, pipeline.unmapped)


if __name__ == "__main__":
    unittest.main()

