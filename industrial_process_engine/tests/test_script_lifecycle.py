import pytest

from industrial_process_engine import EventType, ProcessEngine, ProcessEvent
from industrial_process_engine.domain import SignalBatch, SignalUpdate


def runtime(config_factory, policy):
    raw = config_factory().model_dump()
    raw["lifecycle"]["source"] = "script"
    raw["lifecycle"]["rules"] = [{"when": "product_active == True", "event": "PROCESS_START"}]
    raw["lifecycle"]["product_id"].update(
        on_change="PROCESS_START", on_clear="PROCESS_END"
    )
    engine = ProcessEngine(
        type(config_factory()).model_validate(raw),
        sqlite_path=config_factory.sqlite_path,
        lifecycle_policy=policy,
    )
    engine.store.initialize()
    engine.processor.start()
    return engine


def batch(timestamp, product="A", quality=True):
    return SignalBatch(
        (
            SignalUpdate("product_id", product, quality, timestamp, "id", "test"),
            SignalUpdate("position", 0, True, timestamp, "pos", "test"),
            SignalUpdate("product_active", True, True, timestamp, "edge", "test"),
        ),
        timestamp,
        "test",
    )


def test_script_policy_receives_immutable_fresh_snapshots_and_suppresses_yaml(
    config_factory,
):
    seen = []

    def policy(context):
        seen.append(context)
        with pytest.raises(TypeError):
            context.signals["injected"] = None
        with pytest.raises(AttributeError):
            context.signals["product_id"].quality = False
        return ()

    engine = runtime(config_factory, policy)
    engine.processor.handle(batch(1000))
    assert (
        engine.processor.current_product is None
    )  # Both mapping edge and on_change are suppressed.
    assert seen[0].signals["product_id"].value == "A"
    assert seen[0].previous_signals == {}
    assert seen[0].changed_signals == {"product_id", "position", "product_active"}
    engine.processor.handle(SignalUpdate("temperature", 1, True, 7001, "temp", "test"))
    assert not seen[-1].signals["product_id"].quality
    assert engine.processor.signal_state["product_id"].quality


@pytest.mark.parametrize("bad", ["timestamp", "type", "exception", "list"])
def test_invalid_entire_policy_result_has_no_partial_lifecycle(config_factory, bad):
    def policy(context):
        start = ProcessEvent(EventType.PROCESS_START, context.timestamp_ms, "A")
        if bad == "exception":
            raise RuntimeError("policy failure")
        if bad == "list":
            return [start]
        return (
            start,
            ProcessEvent(
                "UNKNOWN" if bad == "type" else EventType.PROCESS_END,
                context.timestamp_ms - 1
                if bad == "timestamp"
                else context.timestamp_ms,
            ),
        )

    engine = runtime(config_factory, policy)
    with pytest.raises((ValueError, RuntimeError)):
        engine.processor.handle(batch(1000))
    assert engine.processor.current_product is None
    assert engine.store.list_products() == []


def test_old_run_completion_cannot_close_replacement_in_same_result(config_factory):
    def policy(context):
        lot = context.signals["product_id"].value
        return (
            ProcessEvent(EventType.PROCESS_START, context.timestamp_ms, lot),
            ProcessEvent(EventType.PROCESS_END, context.timestamp_ms),
        )

    engine = runtime(config_factory, policy)
    engine.processor.handle(batch(1000))
    first = engine.processor.current_product.run_id
    starts = [e for e in engine.store.list_events() if e['event_type'] == 'PROCESS_START']
    assert starts and all('script' in e['message'] for e in starts)
    engine.processor.handle(batch(2000, "B"))
    assert engine.processor.current_product.product_id == "B"
    assert engine.processor.current_product.run_id != first


def test_policy_must_be_callable(config_factory):
    raw = config_factory().model_dump()
    raw["lifecycle"]["source"] = "explicit"
    with pytest.raises(ValueError, match="lifecycle_policy must be callable"):
        ProcessEngine(
            type(config_factory()).model_validate(raw),
            sqlite_path=config_factory.sqlite_path, lifecycle_policy=object(),
        )


def test_invalid_rollover_context_preserves_active_run(config_factory):
    def policy(context):
        lot = context.signals["product_id"].value
        fields = {"unregistered": 1} if lot == "B" else {}
        return (ProcessEvent(EventType.PROCESS_START, context.timestamp_ms, lot, fields),)

    engine = runtime(config_factory, policy)
    engine.processor.handle(batch(1000))
    active = engine.processor.current_product
    engine.processor.handle(batch(2000, "B"))

    assert engine.processor.current_product is active
    assert engine.store.get_process(engine.config.process_id, active.run_id)["state"] == "ACTIVE"
    assert any(event["event_type"] == "PROCESS_START_REJECTED" for event in engine.store.list_events())


def test_broker_free_yaml_and_script_lot_replay_are_equivalent():
    from industrial_process_engine.simulators.lot_change import main

    main()


@pytest.mark.parametrize('model', ['cycle', 'transformation'])
def test_script_explicit_runs_accept_api_and_mqtt_product_events(config_factory, model):
    import json
    raw = config_factory().model_dump()
    raw['process'] = {'id': 'TEST_LINE', 'model': model}
    if model == 'cycle':
        raw['process'].update(membership='multiple', close_run='process_end')
    raw['tracking'] = None
    raw['streams']['product_data'] = {'enabled': False}
    raw['mqtt']['payload_format'] = 'flat'
    raw['lifecycle'] = {'source': 'script', 'product_topics': {
        'enter_topic': 'product/enter', 'exit_topic': 'product/exit',
    }}
    engine = ProcessEngine(type(config_factory()).model_validate(raw), sqlite_path=config_factory.sqlite_path,
                           lifecycle_policy=lambda context: ())
    engine.store.initialize()
    engine.processor.start()
    engine.processor.handle(ProcessEvent(EventType.PROCESS_START, 1000))
    engine.processor.handle(engine.adapter.parse('product/enter', json.dumps({'ProductId': 'A', 'Timestamp': 1001})))
    engine.product_enter('B', timestamp_ms=1002)
    engine.processor.handle(engine.queue.get_nowait())
    engine.queue.task_done()
    assert {p.product_id for p in engine.processor.current_products} == {'A', 'B'}


def test_policy_exception_uses_engine_processing_error_path(config_factory):
    import threading
    from industrial_process_engine import ProcessHooks
    from industrial_process_engine.domain import ServiceState
    failed = threading.Event()
    class Hooks(ProcessHooks):
        def after_processing_error(self, error, process):
            failed.set()
    raw = config_factory().model_dump()
    raw['lifecycle']['source'] = 'script'
    def policy(context):
        raise RuntimeError('invalid application policy')
    engine = ProcessEngine(type(config_factory()).model_validate(raw), sqlite_path=config_factory.sqlite_path,
                           hooks=Hooks(), lifecycle_policy=policy)
    engine.start()
    try:
        engine.enqueue(batch(1000))
        assert failed.wait(2)
        assert engine.processor.service_state == ServiceState.ERROR
        assert engine.processor.current_product is None
        assert any(row['event_type'] == 'PROCESSING_ERROR' for row in engine.store.list_events())
    finally:
        engine.graceful_shutdown()


@pytest.mark.parametrize("source,policy,message", [
    ("script", None, "requires a lifecycle_policy function"),
    ("explicit", lambda context: (), "requires lifecycle.source: script"),
])
def test_script_source_and_function_must_be_registered_together(config_factory, source, policy, message):
    raw = config_factory().model_dump()
    raw["lifecycle"]["source"] = source
    with pytest.raises(ValueError, match=message):
        ProcessEngine(type(config_factory()).model_validate(raw),
                      sqlite_path=config_factory.sqlite_path, lifecycle_policy=policy)
