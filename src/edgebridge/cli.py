from __future__ import annotations

import argparse
import json
from pathlib import Path

from .adapters import SimulatedSource
from .pipeline import MappingRule, Pipeline
from .queue import DurableQueue
from .sinks import ConsoleSink


def main() -> None:
    parser = argparse.ArgumentParser(description="map and forward industrial data")
    parser.add_argument("config", nargs="?", default="examples/demo.json")
    parser.add_argument("--database", default=":memory:")
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text(encoding="utf-8"))
    rules = [MappingRule(**rule) for rule in config["mappings"]]
    pipeline = Pipeline(DurableQueue(args.database), rules)
    sources = [SimulatedSource(source["name"], source["values"]) for source in config["simulated_sources"]]
    for source in sources:
        pipeline.ingest(source.poll())
    result = pipeline.flush(ConsoleSink())
    print(json.dumps({"delivery": result, "unmapped": pipeline.unmapped}, sort_keys=True))


if __name__ == "__main__":
    main()

