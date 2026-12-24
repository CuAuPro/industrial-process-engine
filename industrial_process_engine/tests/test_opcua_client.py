from datetime import UTC, datetime
from queue import Queue
from threading import Event
from types import SimpleNamespace

import pytest
from industrial_connect.errors import OperationError
from industrial_connect.opcua import OpcUaEvent, OpcUaValue
from industrial_process_engine.config import OpcUaConfig, OpcUaMappingConfig
from industrial_process_engine.input.opcua_client import OpcUaClient


class FakeConnector:
    def __init__(self, config=None, values=()):
        self.connected = False
        self.connection_status = "DISCONNECTED"
        self.last_error = None
        self.dropped_count = 0
        self.notifications = Queue()
        self.values = {value.node_id: value for value in values}
        self.read_calls = []
        self.subscriptions = []
        self.closed = False
        self.fail_read = False

    def subscribe(self, nodes, **settings):
        self.subscriptions.append((nodes, settings))
        return "test"

    def start(self):
        self.connected = True
        self.connection_status = "CONNECTED"

    def close(self):
        self.connected = False
        self.closed = True

    def get_notification(self, timeout):
        return self.notifications.get(timeout=timeout)

    def read_many(self, nodes):
        self.read_calls.append(nodes)
        if self.fail_read:
            raise OperationError("read failed")
        return [self.values[node] for node in nodes]


def value(node, raw, good=True, timestamp=None):
    return OpcUaValue(node, raw, SimpleNamespace(is_good=lambda: good), timestamp)


def test_adapter_preserves_sampling_quality_timestamps_and_explicit_reads():
    mappings = [
        OpcUaMappingConfig(
            source="opcua",
            node_id=node,
            name=name,
            type=kind,
            sampling_interval_ms=rate,
            subscribe=subscribe,
        )
        for node, name, kind, rate, subscribe in (
            ("speed", "speed", "float", 100, True),
            ("lot", "lot", "string", None, True),
            ("recipe", "recipe", "string", None, False),
        )
    ]
    fake = FakeConnector(values=[value("recipe", "R1")])
    adapter = OpcUaClient(
        OpcUaConfig(sampling_interval_ms=500, queue_size=10),
        mappings,
        Queue(),
        connector_factory=lambda config: fake,
    )
    assert fake.subscriptions == [
        (
            ["speed", "lot"],
            dict(
                publishing_interval_ms=250,
                sampling_interval_ms={"speed": 100, "lot": 500},
                queue_size=10,
            ),
        )
    ]
    epoch = datetime.fromtimestamp(0, UTC)
    batch = adapter.parse(
        OpcUaEvent(
            "data", "test", (value("speed", 12, timestamp=epoch), value("lot", None))
        )
    )
    assert batch.updates[0].timestamp_ms == 0
    assert batch.updates[0].source_timestamp_ms == 0
    assert batch.updates[1].value == "" and batch.updates[1].quality
    invalid = adapter.parse(
        OpcUaEvent("disconnect", "test", (value("speed", None, False),))
    )
    assert not invalid.updates[0].quality and invalid.reason == "disconnect"
    assert adapter.read_many(["recipe"]).updates[0].value == "R1"
    fake.fail_read = True
    assert not adapter.read_many(["recipe"]).updates[0].quality
    with pytest.raises(ValueError):
        adapter.read_many(["missing"])


def test_input_drains_on_shutdown_and_reports_connector_and_engine_losses():
    fake = FakeConnector()
    output = Queue(maxsize=1)
    mapping = OpcUaMappingConfig(source="opcua", node_id="x", name="x", type="float")
    adapter = OpcUaClient(OpcUaConfig(), [mapping], output, lambda config: fake)
    fake.notifications.put(OpcUaEvent("data", "test", (value("x", 1),)))
    fake.notifications.put(OpcUaEvent("data", "test", (value("x", 2),)))
    fake.dropped_count = 3
    adapter.start()
    adapter.stop()
    assert fake.closed and fake.notifications.empty()
    assert output.get_nowait().updates[0].value == 1
    assert adapter.dropped_count == 4


@pytest.mark.integration
def test_local_opcua_server_reaches_engine_and_sqlite(config_factory):
    import socket
    import time
    from asyncua.sync import Server
    from industrial_process_engine import ProcessEngine

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    endpoint = f"opc.tcp://127.0.0.1:{port}/ipe-test/"
    server = Server()
    server.set_endpoint(endpoint)
    index = server.register_namespace("urn:ipe:test")
    node = server.nodes.objects.add_variable(index, "Temperature", 25.0)
    raw = config_factory().model_dump()
    raw["opcua"] = dict(
        enabled=True,
        publishing_interval_ms=50,
        connection=dict(
            endpoint=endpoint,
            security_policy="None",
            security_mode="None",
            reconnect_interval=0.1,
        ),
    )
    temperature = next(
        mapping for mapping in raw["mappings"] if mapping["name"] == "temperature"
    )
    temperature.pop("id")
    temperature.pop("topic")
    temperature.update(source="opcua", node_id=node.nodeid.to_string())
    engine = ProcessEngine(
        type(config_factory()).model_validate(raw),
        sqlite_path=config_factory.sqlite_path,
    )
    server.start()
    try:
        engine.start()
        node.write_value(80.0)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            signal = engine.processor.signal_state.get("temperature")
            if signal and signal.value == 80.0:
                break
            time.sleep(0.02)
        assert signal and signal.quality and signal.value == 80.0
        assert engine.store.healthcheck()
        assert engine.opcua.dropped_count == 0
    finally:
        engine.graceful_shutdown()
        server.stop()
    assert not engine.opcua._thread.is_alive()


def test_first_opcua_connection_updates_readiness_without_blocking_signals(config_factory, monkeypatch):
    from industrial_process_engine import ProcessEngine
    from industrial_process_engine.domain import SignalUpdate

    config = config_factory(opcua={"enabled": True})
    fake = FakeConnector()
    fake.start = lambda: None
    engine = ProcessEngine(
        config,
        sqlite_path=config_factory.sqlite_path,
        opcua_connector_factory=lambda config: fake,
    )
    update = SignalUpdate("temperature", 12, True, 1, "test", "test")
    processed = Event()
    handle = engine.processor.handle

    def observe(item):
        handle(item)
        if item is update:
            processed.set()

    monkeypatch.setattr(engine.processor, "handle", observe)
    engine.start()
    try:
        engine.enqueue(update)
        assert processed.wait(3), "An unavailable OPC UA connector blocked the input queue"
        assert engine.processor.signal_state["temperature"].value == 12
        assert not engine.inputs_ready
        assert engine.waiting_for_initial_inputs
        fake.connected = True
        assert engine._inputs_initialized.wait(3), "The worker did not observe the initial connection"
        assert engine.inputs_ready
        assert not engine.waiting_for_initial_inputs

        fake.connected = False
        assert not engine.inputs_ready
        assert not engine.waiting_for_initial_inputs
    finally:
        engine.graceful_shutdown()
