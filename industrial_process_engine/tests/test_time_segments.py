import pytest

from industrial_process_engine.domain import EventType, ProcessEvent, SignalBatch, SignalUpdate
from industrial_process_engine.processing.process_processor import ProcessProcessor
from industrial_process_engine.storage.sqlite import SQLiteStore


def time_config(config_factory):
    raw = config_factory().model_dump()
    raw["tracking"] = None
    raw["streams"]["product_data"] = {"axis": "time", "interval_s": 1, "segment_signal": "pass_number"}
    raw["lifecycle"]["product_id"].update(on_change="PROCESS_START", on_clear=None)
    raw["process"].update(product_kind="plate", stations={"AV5": {"piece_id": "product_id"}})
    raw["mappings"].append({"source": "mqtt", "topic": "process", "id": "pass", "name": "pass_number", "type": "int"})
    return type(config_factory()).model_validate(raw)


def batch(timestamp, **values):
    return SignalBatch(tuple(SignalUpdate(n, v, True, timestamp, n, "process") for n, v in values.items()), timestamp, "mqtt")


def test_time_passes_survive_identity_clear_return_and_checkpoint(config_factory):
    config = time_config(config_factory)
    store = SQLiteStore(config_factory.sqlite_path, config.aggregation_storage_schema)
    store.initialize()
    processor = ProcessProcessor(config, store)
    processor.start()
    processor.handle(batch(1000, pass_number=2, product_id="PLATE", temperature=100))
    run_id = processor.current_product.run_id
    processor.handle(batch(2000, product_id="", temperature=110))
    processor.handle(batch(3000, product_id="PLATE", temperature=120))
    assert processor.current_product.run_id == run_id
    processor.handle(batch(4000, pass_number=3, temperature=130))
    processor.checkpoint(5000)
    restored = ProcessProcessor(config, store)
    restored.start()
    assert restored.lifecycle._recovery_pending
    restored.handle(batch(6000, pass_number=3, product_id="PLATE", temperature=140))
    assert not restored.lifecycle._recovery_pending
    assert restored.current_product.run_id == run_id
    restored.handle(ProcessEvent(EventType.PROCESS_END, 7000, "PLATE"))
    product = store.get_latest_product("TEST_LINE", "PLATE")
    assert {w["segment_no"] for w in product["windows"]} == {2, 3}
    assert product["state"] == "COMPLETE"
    assert all(w["position_start_m"] is None for w in product["windows"])


@pytest.mark.parametrize("change", [{"axis": "distance", "interval_s": None, "interval_m": 1}, {"segment_signal": "temperature"}, {"segment_signal": "missing"}])
def test_time_segment_configuration_rejects_wrong_axis_or_type(config_factory, change):
    config = time_config(config_factory)
    raw = config.model_dump()
    raw["streams"]["product_data"].update(change)
    with pytest.raises(ValueError, match="segment_signal"):
        type(config).model_validate(raw)
