import queue
import sys
import threading
import time

import pytest

from industrial_process_engine import run_service
from industrial_process_engine.domain import CommandType, ControlCommand, SignalBatch, SignalUpdate
from industrial_process_engine.engine import ProcessEngine


def test_service_runner_exits_and_drains_on_restart(config_factory, monkeypatch):
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path)
    exited = threading.Event()

    class Server:
        def __init__(self, config):
            assert (config.host, config.port) == ("127.0.0.2", 8090)

        @property
        def should_exit(self):
            return exited.is_set()

        @should_exit.setter
        def should_exit(self, value):
            assert value is True
            exited.set()

        def run(self):
            engine.command(CommandType.RESTART)
            assert exited.wait(5)

    monkeypatch.setattr("uvicorn.Server", Server)
    monkeypatch.setattr(sys, "argv", ["main.py", "--log-level", "WARNING"])
    monkeypatch.setenv("API_HOST", "127.0.0.2")
    run_service(engine, port=8090)
    assert not engine._worker.is_alive()
    assert engine.queue.unfinished_tasks == 0


def test_subscription_batches_merge_distinct_tags_but_preserve_repeated_tag_transitions(config_factory, monkeypatch):
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path)
    handled = []
    handle = engine.processor.handle

    def process(item):
        handled.append(item)
        handle(item)

    monkeypatch.setattr(engine.processor, "handle", process)
    timestamp = time.time_ns() // 1_000_000
    for name, value, offset in (("temperature", 100, 0), ("position", 0, 0),
                                ("temperature", 200, 0), ("position", 1, 1)):
        update = SignalUpdate(name, value, True, timestamp + offset, "test", "opcua")
        engine.enqueue(SignalBatch((update,), timestamp + offset, "opcua", "subscription"))
    engine.start()
    try:
        engine.queue.join()
        batches = [item for item in handled if isinstance(item, SignalBatch)]
        assert [[(u.name, u.value) for u in item.updates] for item in batches] == [
            [("temperature", 100), ("position", 0)], [("temperature", 200)], [("position", 1)],
        ]
        assert engine.queue.unfinished_tasks == 0
    finally:
        engine.graceful_shutdown()


@pytest.mark.parametrize("state", ["RUNNING", "ERROR", "STOPPED"])
def test_shutdown_waits_for_full_queue_and_processes_signals_before_stop(config_factory, monkeypatch, state):
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path)
    engine.queue = queue.Queue(maxsize=1)
    entered = threading.Event()
    release = threading.Event()
    stop_enqueued = threading.Event()
    handled = []
    errors = []
    handle = engine.processor.handle
    put = engine.queue.put
    join = engine.queue.join

    def process(item):
        if isinstance(item, SignalUpdate) and item.value == 1:
            entered.set()
            assert release.wait(5)
        handled.append(item)
        handle(item)

    def enqueue(item, *args, **kwargs):
        if isinstance(item, ControlCommand) and item.command == CommandType.STOP:
            stop_enqueued.set()
        return put(item, *args, **kwargs)

    def shutdown():
        try:
            engine.graceful_shutdown()
        except Exception as error:
            errors.append(error)

    def drain():
        stop_enqueued.set()
        join()

    monkeypatch.setattr(engine.processor, "handle", process)
    monkeypatch.setattr(engine.queue, "put", enqueue)
    monkeypatch.setattr(engine.queue, "join", drain)
    engine.start()
    thread = threading.Thread(target=shutdown, daemon=True)
    try:
        timestamp = time.time_ns() // 1_000_000
        engine.enqueue(SignalUpdate("temperature", 1, True, timestamp, "test", "test"))
        assert entered.wait(5)
        engine.processor.service_state = state
        engine.enqueue(SignalUpdate("temperature", 2, True, timestamp, "test", "test"))
        assert engine.queue.full()
        thread.start()
        assert stop_enqueued.wait(5)
        release.set()
        thread.join(5)
        assert not thread.is_alive()
        assert errors == []
        assert [item.value for item in handled if isinstance(item, SignalUpdate)] == [1, 2]
        if state == "RUNNING":
            assert isinstance(handled[-1], ControlCommand)
            assert handled[-1].command == CommandType.STOP
        else:
            assert engine.processor.service_state == state
        assert engine.queue_dropped == 0
        assert not engine._worker.is_alive()
    finally:
        release.set()
        if thread.ident is not None:
            thread.join(5)
        if engine._worker.is_alive():
            engine.graceful_shutdown()


def test_overdue_timer_does_not_starve_queued_signals(config_factory, monkeypatch):
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path)
    processed = threading.Event()
    handle = engine.processor.handle

    def process(item):
        handle(item)
        if isinstance(item, SignalUpdate):
            processed.set()

    monkeypatch.setattr(engine.processor, "handle", process)
    monkeypatch.setattr(engine.processor, "next_time_boundary_ms", lambda: 0)
    timestamp = time.time_ns() // 1_000_000
    engine.enqueue(SignalUpdate("temperature", 100, True, timestamp, "test", "test"))
    engine.start()
    try:
        assert processed.wait(5), "An overdue timer must not prevent queue consumption"
    finally:
        monkeypatch.setattr(engine.processor, "next_time_boundary_ms", lambda: None)
        engine.graceful_shutdown()


def test_disconnected_input_does_not_block_signals_or_control(config_factory, monkeypatch):
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path)
    monkeypatch.setattr(ProcessEngine, 'inputs_ready', property(lambda self: False))
    processed = threading.Event()
    handle = engine.processor.handle
    def process(item):
        handle(item)
        if isinstance(item, ControlCommand) and item.command == CommandType.PAUSE:
            processed.set()
    monkeypatch.setattr(engine.processor, 'handle', process)
    engine.start()
    try:
        timestamp = time.time_ns() // 1_000_000
        engine.enqueue(SignalUpdate('temperature', 123, True, timestamp, 'test', 'test'))
        engine.command(CommandType.PAUSE)
        assert processed.wait(2), 'Unavailable source blocked the input queue'
        assert engine.processor.signal_state['temperature'].value == 123
        assert engine.waiting_for_initial_inputs
    finally:
        monkeypatch.setattr(ProcessEngine, 'inputs_ready', property(lambda self: True))
        engine.graceful_shutdown()


def test_startup_retries_only_its_sources_and_live_lifecycle_wins(config_factory, monkeypatch):
    from types import SimpleNamespace
    from industrial_process_engine import ProcessHooks
    import industrial_process_engine.engine as engine_module
    attempts = []
    class Hooks(ProcessHooks):
        startup_sources = frozenset({'opcua'})
        def on_startup(self, services):
            attempts.append(True)
            if len(attempts) == 1:
                raise OSError('temporary read failure')
            return None
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path, hooks=Hooks())
    engine.store.initialize()
    engine.processor.start()
    engine.opcua = SimpleNamespace(connected=False)
    clock = [100.0]
    monkeypatch.setattr(engine_module.time, 'monotonic', lambda: clock[0])
    engine._try_startup()
    assert attempts == []
    engine.opcua.connected = True
    engine._try_startup()
    assert len(attempts) == 1 and not engine._startup_hook_called
    clock[0] = 104.99
    engine._try_startup()
    assert len(attempts) == 1
    clock[0] = 105.0
    engine._try_startup()
    assert len(attempts) == 2 and engine._startup_hook_called


def test_delayed_startup_does_not_reopen_or_end_confirmed_product(config_factory):
    from industrial_process_engine import ProcessHooks, ProcessEvent, EventType
    class Hooks(ProcessHooks):
        startup_sources = frozenset({'opcua'})
        def on_startup(self, services):
            raise AssertionError('A superseded fallback must not run')
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path, hooks=Hooks())
    engine.store.initialize()
    engine.processor.start()
    engine.processor.handle(ProcessEvent(EventType.PROCESS_START, 1000, 'LIVE'))
    run_id = engine.processor.current_product.run_id
    engine._try_startup()
    assert engine._startup_hook_called
    assert engine.processor.current_product.run_id == run_id
    engine.processor.handle(ProcessEvent(EventType.PROCESS_END, 2000, 'LIVE'))
    engine._try_startup()
    assert engine.processor.current_product is None


@pytest.mark.parametrize('connected', [True, False])
def test_every_enabled_source_affects_readiness_but_not_processing(config_factory, connected):
    from types import SimpleNamespace
    from fastapi.testclient import TestClient
    from industrial_process_engine import create_app
    config = config_factory(opcua={'enabled': True})
    engine = ProcessEngine(config, sqlite_path=config_factory.sqlite_path)
    engine.store.initialize()
    engine.processor.start()
    engine.opcua = SimpleNamespace(connected=connected, connection_status='CONNECTED' if connected else 'DISCONNECTED', last_error=None if connected else 'offline')
    # Readiness uses current enabled connections; initial-input state does not gate the worker.
    if engine.inputs_ready:
        engine._inputs_initialized.set()
    response = TestClient(create_app(engine)).get('/health/ready')
    assert response.status_code == (200 if connected else 503)
    assert engine.datasource_status()['opcua']['connected'] is connected


def test_rejected_lifecycle_event_does_not_cancel_pending_startup(config_factory):
    from industrial_process_engine import ProcessHooks, ProcessEvent, EventType
    calls = []
    class Hooks(ProcessHooks):
        def on_startup(self, services):
            calls.append(True)
            return None
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path, hooks=Hooks())
    engine.store.initialize()
    engine.processor.start()
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_ENTER, 1000, ''))
    engine._try_startup()
    assert calls == [True]
