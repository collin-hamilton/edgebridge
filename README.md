# edgebridge

edgebridge maps industrial controller values into consistent MQTT or SQL records and keeps them durable while the destination is offline. protocol code reads the machine, mapping code gives each value a stable name, and the outbox owns delivery.

the default demo uses a simulated plc and prints delivered records. it needs no broker, database or controller.

## features

- maps source/tag pairs to stable output names.
- applies numeric scale and offset or an explicit enum map.
- preserves source, source tag, quality and UTC capture time.
- stores every mapped record in a sqlite outbox before delivery.
- removes a record only after the sink confirms success.
- stops a flush on destination failure so record order remains stable.
- includes adapters for Allen-Bradley, Beckhoff, Modbus TCP and OPC UA.
- includes MQTT and SQL Server sinks plus a dependency-free console sink.
- ignores and counts unmapped tags instead of leaking unexpected data downstream.

## quick start

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
edgebridge examples/demo.json
```

install only the protocol extras required by the target:

```sh
python -m pip install -e ".[mqtt,modbus]"
python -m pip install -e ".[allen-bradley,sql-server]"
```

## delivery contract

every mapped reading is committed to the sqlite outbox before a sink sees it. a successful sink call acknowledges and removes that one record. an exception increments its attempt count, records a bounded error message and leaves it at the front of the queue for the next connection cycle.

this is at-least-once delivery. a destination should use its own unique key when duplicate suppression matters.

## running tests

```sh
python -m unittest discover -s tests -v
```

the tests verify mapping, persistent recovery after a simulated outage and unmapped-tag handling.

## important limitation

edgebridge is not a safety protocol gateway and does not expose controller writes. real deployments still need network segmentation, credential management, certificate validation, broker or database permissions, clock synchronization and protocol-specific acceptance testing.

