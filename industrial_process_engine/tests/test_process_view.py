import json
import time
import threading

import pytest
from fastapi.testclient import TestClient

from industrial_process_engine import (
    ProcessEngine, ProductFieldRegistry, PresenceUpdate, PresentProduct, create_app,
)
from industrial_process_engine.domain import ProcessEvent, EventType, SignalUpdate
from industrial_process_engine.storage.sqlite import EventCursorGap


def runtime(config_factory, operational=None, fields=None, spatial=None, metadata=None, overrides=None, derived=None):
    raw = config_factory().model_dump()
    for mapping in raw["mappings"]:
        if metadata and mapping["name"] in metadata:
            mapping["semantic"] = metadata[mapping["name"]]
    if spatial:
        raw["spatial"] = spatial
    raw.update(overrides or {})
    raw["process"].update(operational or {})
    engine = ProcessEngine(type(config_factory()).model_validate(raw), sqlite_path=config_factory.sqlite_path,
                           product_fields=fields, derived_signals=derived)
    engine.store.initialize()
    engine.processor.start()
    engine._inputs_initialized.set()
    engine.process_views.restore()
    return engine


def update(engine, name, value, timestamp=1000, quality=True):
    engine.processor.handle(SignalUpdate(name, value, quality, timestamp, name, "test"))


def snapshot(engine, timestamp=1000):
    engine.process_views.refresh(timestamp)
    return engine.snapshot()


def test_catalog_measurement_semantics_and_no_controller_addresses(config_factory):
    engine = runtime(config_factory, metadata={
        "temperature": {"unit": "°C", "category": "product", "attribution": "shared"},
    })
    catalog = engine.process_views.catalog.model_dump()
    assert catalog["label"] == engine.config.service.title
    measurement = next(m for m in catalog["measurements"] if m["id"] == "temperature")
    assert measurement["unit"] == "°C"
    assert measurement["history"][0]["calculation"] == "weighted_mean"
    assert measurement["history"][0]["attribution"] == "shared"
    assert "topic" not in json.dumps(catalog)
    assert "node_id" not in json.dumps(catalog)
    assert "asset" not in json.dumps(catalog)
    assert TestClient(create_app(engine)).get("/api/v1/catalog").status_code == 200


def test_station_samples_separate_occupancy_coverage_and_material_coordinate(config_factory):
    engine = runtime(config_factory, operational={
        "stations": {"AV16": {"name": "MILL RUNOUT TABLE", "piece_id": "product_id", "measurements": ["temperature"]}},
    }, metadata={"product_id": {"stale_after_ms": None}})
    location = next(location for location in engine.process_views.catalog.locations if location.id == "AV16")
    assert location.label == "MILL RUNOUT TABLE"
    update(engine, "product_id", "WAITING", 1000)
    update(engine, "temperature", 900, 1000)
    station = snapshot(engine, 1000).station_observations[0]
    assert station.tracked_product_id == "WAITING" and station.product_id is None
    assert station.sensor_coverage == "UNVERIFIED" and station.attribution == "zone_association"
    assert station.readings["temperature"].value == 900
    events = engine.store.process_events(engine.config.process_id, None, 100)["events"]
    samples = [e for e in events if e["code"] == "STATION_MEASUREMENT_OBSERVED"]
    assert not samples
    assert events[-1]["code"] == "STATION_OCCUPANCY_CHANGED"
    assert events[-1]["details"]["readings"]["temperature"]["value"] == 900
    snapshot(engine, 1001)
    assert len(engine.store.process_events(engine.config.process_id, None, 100)["events"]) == len(events)
    update(engine, "product_id", "NEXT", 2000)
    station = snapshot(engine, 2000).station_observations[0]
    assert station.readings["temperature"].value is None  # Do not relabel the previous plate's sample.
    assert len([e for e in engine.store.process_events(engine.config.process_id, None, 100)["events"]
                if e["code"] == "STATION_MEASUREMENT_OBSERVED"]) == 0
    update(engine, "temperature", 800, 2000, quality=False)
    assert snapshot(engine, 2000).station_observations[0].readings["temperature"].quality == "INVALID"
    update(engine, "product_id", "", 3000)
    assert snapshot(engine, 3000).station_observations[0].tracked_product_id is None


def test_station_product_attribution_requires_good_coverage_evidence(config_factory):
    engine = runtime(config_factory, operational={
        "stations": {"AV16": {"piece_id": "product_id", "measurements": ["temperature"], "coverage_when": "position > 0"}},
    })
    update(engine, "product_id", "PLATE", 1000)
    update(engine, "temperature", 900, 1000)
    assert snapshot(engine, 1000).station_observations[0].sensor_coverage == "UNKNOWN"
    update(engine, "position", 1, 2000)
    update(engine, "temperature", 950, 2000)
    event_count = len(engine.store.process_events(engine.config.process_id, None, 100)["events"])
    station = snapshot(engine, 2000).station_observations[0]
    assert station.product_id == "PLATE" and station.attribution == "direct_product"
    assert station.readings["temperature"].value == 950
    assert len(engine.store.process_events(engine.config.process_id, None, 100)["events"]) == event_count
    update(engine, "position", 0, 3000)
    assert snapshot(engine, 3000).station_observations[0].sensor_coverage == "CLEAR"
    update(engine, "position", 1, 4000, quality=False)
    assert snapshot(engine, 4000).station_observations[0].product_id is None


def test_invalid_semantic_references_rejected_at_construction(config_factory):
    for configuration in (
        {"step": {"name": "missing"}},
        {"conditions": [{"code": "test", "label": "Test", "when": "missing > 1"}]},
    ):
        with pytest.raises(ValueError):
            runtime(config_factory, configuration)
    for override in ({"id": "alias"}, {"meaning": "motor_current"}, {"label": "Motor"}):
        with pytest.raises(ValueError):
            runtime(config_factory, metadata={"temperature": override})
    with pytest.raises(ValueError):
        runtime(config_factory, metadata={"temperature": {"category": "unknown"}})


def test_live_process_context_is_independent_of_product_membership(config_factory):
    engine = runtime(config_factory)
    assert engine.process_views.catalog.context_signals == ["product_id"]
    assert snapshot(engine).readings["product_id"].quality == "MISSING"
    update(engine, "product_id", "")
    assert snapshot(engine).readings["product_id"].value == ""
    assert snapshot(engine).readings["product_id"].quality == "GOOD"
    update(engine, "product_id", "NEXT")
    assert snapshot(engine).readings["product_id"].value == "NEXT"
    assert engine.processor.current_products == ()
    update(engine, "product_id", "NEXT", quality=False)
    assert snapshot(engine).readings["product_id"].quality == "INVALID"
    with pytest.raises(ValueError):
        runtime(config_factory, metadata={"product_id": {"category": "unknown"}})
    aged = runtime(config_factory,
                   metadata={"product_id": {"stale_after_ms": 2000}})
    update(aged, "product_id", "NEXT")
    assert snapshot(aged, 4000).readings["product_id"].quality == "STALE"
    assert snapshot(aged, 4000).readings["product_id"].value is None


def test_measurement_quality_and_snapshot_detachment(config_factory):
    engine = runtime(config_factory)
    update(engine, "temperature", 900)
    first = snapshot(engine)
    def temperature(value):
        return value.readings["temperature"]
    assert temperature(first).quality == "GOOD"
    first.readings.clear()
    assert engine.snapshot().readings
    assert temperature(snapshot(engine, 7000)).quality == "STALE"
    update(engine, "temperature", None, 8000, False)
    assert temperature(snapshot(engine, 8000)).quality == "INVALID"


def test_future_identity_cannot_claim_station_occupancy(config_factory):
    engine = runtime(config_factory, operational={"stations": {"AV5": {"piece_id": "product_id"}}})
    update(engine, "product_id", "FUTURE", 2000)
    view = snapshot(engine, 1000)
    assert view.readings["product_id"].quality == "INVALID"
    assert view.station_observations[0].tracked_product_id is None
    assert view.material_presence[1].observation == "UNKNOWN"
    assert snapshot(engine, 2000).station_observations[0].tracked_product_id == "FUTURE"


@pytest.mark.parametrize("offset, quality", [(600_000, "GOOD"), (600_001, "INVALID")])
def test_live_readings_allow_bounded_clock_skew(config_factory, offset, quality):
    engine = runtime(config_factory, operational={"stale_after_ms": None, "clock_skew_tolerance_ms": 600_000})
    update(engine, "temperature", 900, 1000 + offset)
    reading = snapshot(engine, 1000).readings["temperature"]
    assert reading.quality == quality
    assert reading.observed_ts == 1000 + offset
    update(engine, "temperature", None, 1000 + offset, False)
    assert snapshot(engine, 1000).readings["temperature"].quality == "INVALID"


def test_condition_hysteresis_unknown_persistence_and_cursor(config_factory):
    engine = runtime(config_factory, {"conditions": [{
        "code": "hot", "label": "Temperature deviation", "when": "temperature > 900",
        "clear_when": "temperature < 850", "debounce_ms": 500, "measurement_ids": ["temperature"],
    }]})
    cursor = engine.store.process_event_cursor()
    update(engine, "temperature", 950)
    assert not any(c.code == "hot" and c.status == "ACTIVE" for c in snapshot(engine).conditions)
    assert any(c.code == "hot" and c.status == "ACTIVE" for c in snapshot(engine, 1500).conditions)
    update(engine, "temperature", 875, 1600)
    assert any(c.code == "hot" and c.status == "ACTIVE" for c in snapshot(engine, 1600).conditions)
    assert any(c.code == "hot" and c.status == "UNKNOWN" for c in snapshot(engine, 8000).conditions)
    update(engine, "temperature", 800, 9000)
    assert not any(c.code == "hot" for c in snapshot(engine, 9000).conditions)
    events = engine.store.process_events(engine.config.process_id, cursor, 100)["events"]
    assert [e["code"] for e in events if e["details"].get("code") == "hot"] == [
        "CONDITION_ACTIVE", "CONDITION_UNKNOWN", "CONDITION_CLEARED",
    ]
    engine.process_views.restore()
    assert engine.process_views._conditions["hot"].status == "CLEARED"


def test_recipe_target_progress_eta_and_stale_rate(config_factory):
    fields = ProductFieldRegistry()
    fields.input("expected_length", output_type="double", capture="start")
    fields.input("recipe", output_type="symbol", capture="start")
    engine = runtime(config_factory, {
        "recipe_id": {"kind": "field", "name": "recipe"},
        "progress": {"basis": "distance", "unit": "m", "target": {"kind": "field", "name": "expected_length"},
                     "rate": {"name": "temperature"}, "rate_unit": "m/s"},
    }, fields=fields)
    update(engine, "position", 0)
    update(engine, "temperature", 2)
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_ENTER, 1000, "COIL", {"expected_length": 10, "recipe": "R1"}))
    update(engine, "position", 4, 2000)
    view = snapshot(engine, 2000).products[0]
    assert view.recipe_id == "R1"
    assert view.progress.fraction == 0.4
    assert view.completion.expected_finish_ts == 5000
    assert view.completion.remaining_s == 3
    assert view.completion.quality == "ESTIMATED"
    update(engine, "position", 5, 7000)
    assert snapshot(engine, 7000).products[0].completion.expected_finish_ts is None
    update(engine, "temperature", 0, 8000)
    update(engine, "position", 5, 8000)
    assert snapshot(engine, 8000).products[0].completion.unavailable_reason == "missing_stale_or_stopped_rate"


def test_event_pagination_retention_and_reset(config_factory):
    engine = runtime(config_factory)
    for number in range(3):
        engine.store.log_event(1000, engine.config.process_id, "PRODUCT_ENTER", "Entered", f"P{number}")
    first = engine.store.process_events(engine.config.process_id, None, 1)
    second = engine.store.process_events(engine.config.process_id, first["next_cursor"], 1)
    assert first["has_more"] and second["has_more"]
    assert first["events"][0]["sequence"] < second["events"][0]["sequence"]
    engine.store.retain_process_events(2000)
    with pytest.raises(EventCursorGap):
        engine.store.process_events(engine.config.process_id, first["next_cursor"])
    cursor = engine.store.process_event_cursor()
    engine.store.reset()
    with pytest.raises(EventCursorGap):
        engine.store.process_events(engine.config.process_id, cursor)
    response = TestClient(create_app(engine)).get("/api/v1/events", params={"after": cursor})
    assert response.status_code == 409


def test_overview_selection_and_event_catch_up(config_factory):
    engine = runtime(config_factory, overrides={
        "overview": {"readings": ["temperature"], "idiotism": ["position"]},
    })
    client = TestClient(create_app(engine))
    update(engine, "temperature", 30.0)
    update(engine, "position", 2.0)
    full = snapshot(engine)
    overview = client.get("/api/v1/overview").json()
    assert set(overview["readings"]) == {"temperature"}
    assert overview["readings"]["temperature"]["value"] == 30.0
    assert overview["idiotism"] == {"position": full.readings["position"].model_dump()}
    assert "equipment" not in overview and "utilities" not in overview
    assert (overview["revision"], overview["event_cursor"]) == (full.revision, full.event_cursor)

    engine.store.log_event(1001, engine.config.process_id, "PRODUCT_ENTER", "Entered", "P1")
    engine.store.log_event(1002, engine.config.process_id, "PRODUCT_EXIT", "Exited", "P1")
    page = client.get("/api/v1/events", params={"after": overview["event_cursor"]}).json()
    assert [event["code"] for event in page["events"]] == ["PRODUCT_ENTER", "PRODUCT_EXIT"]
    diagnostics = client.get("/api/v1/diagnostics/events").json()
    assert isinstance(diagnostics, list) and diagnostics

    with pytest.raises(ValueError, match="overview.readings references unknown signals"):
        runtime(config_factory, overrides={"overview": {"readings": ["unmapped_signal"]}})
    with pytest.raises(ValueError, match="invalid overview group name: 'process'"):
        runtime(config_factory, overrides={"overview": {"process": ["temperature"]}})


def test_worker_publishes_atomic_product_transitions_and_presence(config_factory):
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path)
    engine.start()
    try:
        now = time.time_ns() // 1_000_000
        engine.enqueue(SignalUpdate("position", 0, True, now, "pos", "test"))
        engine.product_enter("A", timestamp_ms=now)
        engine.queue.join()
        value = engine.snapshot()
        assert value.process.current_product_ids == ["A"]
        assert value.process.id == "TEST_LINE"
        assert value.process.state is None
        assert value.process.state_quality == "MISSING"
        assert value.material_presence[0].products[0].product_id == "A"
        engine.observe_presence(PresenceUpdate(location_id="process", timestamp_ms=now,
                                              products=[PresentProduct(product_id="BUFFER", identity_kind="coil")]))
        engine.queue.join()
        assert engine.snapshot().material_presence[0].products[0].product_id == "BUFFER"
        assert engine.snapshot().process.current_product_ids == ["A"]
        response = TestClient(create_app(engine)).get("/api/v1/snapshot")
        assert response.status_code == 200
        payload = response.json()
        assert {"runtime", "process", "products", "readings", "material_presence", "conditions"} <= payload.keys()
        assert not {"executions", "measurements", "context", "presence", "operational_state", "process_id"} & payload.keys()
        identities = {(p["run_id"], p["product_id"]) for p in payload["products"]}
        assert all((p["run_id"], p["product_id"]) in identities
                   for location in payload["material_presence"] for p in location["products"])
        assert all("context" not in p for location in payload["material_presence"] for p in location["products"])
    finally:
        engine.graceful_shutdown()


def test_presence_recovery_requires_new_observation(config_factory):
    engine = runtime(config_factory)
    engine.process_views.observe_presence(PresenceUpdate(location_id="process", timestamp_ms=1000,
                                                      products=[PresentProduct(product_id="A", identity_kind="coil")]))
    engine.process_views.restore()
    value = snapshot(engine)
    assert value.material_presence[0].observation == "UNKNOWN"
    assert value.material_presence[0].products[0].product_id == "A"
    assert value.products[0].quality == "UNAVAILABLE"


def test_spatial_catalog_and_product_occupancy_use_existing_station_offsets(config_factory):
    fields = ProductFieldRegistry()
    fields.input("grade", output_type="symbol", capture="start", summary=False)
    engine = runtime(config_factory, fields=fields, spatial={
        "origin": "process_entry", "line_length_m": 5.0, "stations": {"sensor": {"offset_m": 2.0}},
    })
    assert next(location for location in engine.process_views.catalog.locations if location.id == "sensor").offset_m == 2.0
    update(engine, "position", 0)
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_ENTER, 1000, "A", {"grade": "G1"}))
    update(engine, "position", 3, 2000)
    engine.processor.handle(ProcessEvent(EventType.PROCESS_END, 2000))
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_ENTER, 2000, "B", {"grade": "G2"}))
    update(engine, "position", 4, 2500)
    current = snapshot(engine, 2500)
    assert len(current.products) == 2
    assert {e.activity for e in current.products} == {"PROCESSING", "PRESENT"}
    older = next(p for location in current.material_presence if location.location_id == "sensor" for p in location.products if p.product_id == "A")
    assert next(p for p in current.products if p.product_id == older.product_id).context["grade"].value == "G1"
    assert "DRAINING" not in json.dumps(current.model_dump())


def test_multi_product_recipe_targets_remain_per_product(config_factory):
    fields = ProductFieldRegistry()
    fields.input("target_s", output_type="double", capture="start", summary=False)
    fields.input("active_s", output_type="double", summary=False)
    engine = runtime(config_factory, {
        "progress": {"basis": "time", "unit": "s", "completed": {"kind": "field", "name": "active_s"},
                     "target": {"kind": "field", "name": "target_s"}},
    }, fields=fields, overrides={
        "process": {"id": "BATCH", "model": "cycle", "membership": "multiple", "close_run": "last_product_exit"},
        "tracking": None, "streams": {"product_data": {"enabled": False}},
    })
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_ENTER, 1000, "A", {"target_s": 10, "active_s": 3}))
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_ENTER, 1000, "B", {"target_s": 20, "active_s": 3}))
    view = snapshot(engine)
    assert view.process.current_product_ids == ["A", "B"]
    assert [p.progress.total for p in view.products] == [10, 20]
    assert [p.context["target_s"].value for p in view.products] == [10, 20]
    assert [p.completion.expected_finish_ts for p in view.products] == [8000, 18000]


def test_derived_and_registered_metadata_generate_catalog_without_yaml_inventory(config_factory):
    from industrial_process_engine import DerivedSignalRegistry

    derived = DerivedSignalRegistry()

    @derived.register("double_temperature", value_type="float", semantic={"unit": "°C", "category": "product"})
    def calculated(state, timestamp_ms):
        return state["temperature"].value * 2

    fields = ProductFieldRegistry()
    fields.input("recipe_target", output_type="double", capture="start", summary=False, semantic={"unit": "m"})
    engine = runtime(config_factory, fields=fields, derived=derived)
    definitions = {m.id: m for m in engine.process_views.catalog.measurements}
    assert definitions["double_temperature"].unit == "°C"
    assert definitions["double_temperature"].representation == "calculated"
    assert definitions["product.recipe_target"].stale_after_ms is None
    assert definitions["product.recipe_target"].category == "context"


def test_overall_and_current_step_progress_are_independent(config_factory):
    fields = ProductFieldRegistry()
    for name in ("completed_passes", "pass_travel"):
        fields.input(name, output_type="double", summary=False)
    engine = runtime(config_factory, {
        "step": {"name": "temperature"},
        "progress": {"basis": "count", "unit": "pass", "completed": {"kind": "field", "name": "completed_passes"}, "target_value": 3},
        "step_progress": {"basis": "distance", "scope": "step", "unit": "m", "completed": {"kind": "field", "name": "pass_travel"},
                          "target_value": 10, "rate": {"name": "temperature"}, "rate_unit": "m/s"},
    }, fields=fields)
    update(engine, "position", 0)
    update(engine, "temperature", 2)
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_ENTER, 1000, "PLATE", {"completed_passes": 1.25, "pass_travel": 2.5}))
    product = snapshot(engine).products[0]
    assert product.step.occurrence == 2
    assert product.progress.fraction == pytest.approx(1.25 / 3)
    assert product.step_progress.fraction == 0.25
    assert product.completion.expected_finish_ts is None
    assert product.step_completion.remaining_s == 3.75
    engine.processor.handle(ProcessEvent(EventType.PRODUCT_UPDATE, 1000, "PLATE", {"pass_travel": None}))
    product = snapshot(engine).products[0]
    assert product.progress.fraction == pytest.approx(1.25 / 3)
    assert product.step_progress.fraction is None
    assert product.step_completion.expected_finish_ts is None


def test_concurrent_reads_never_mix_product_transition_snapshots(config_factory):
    engine = ProcessEngine(config_factory(), sqlite_path=config_factory.sqlite_path)
    engine.start()
    errors = []
    stop = threading.Event()

    def read():
        while not stop.is_set():
            value = engine.snapshot()
            present = {p.product_id for location in value.material_presence for p in location.products}
            executing = set(value.process.current_product_ids)
            if present != executing:
                errors.append((present, executing))
                return
            stop.wait(0.001)

    reader = threading.Thread(target=read)
    reader.start()
    try:
        now = time.time_ns() // 1_000_000
        engine.enqueue(SignalUpdate("position", 0, True, now, "pos", "test"))
        for number in range(10):
            engine.product_enter(str(number), timestamp_ms=now)
            engine.product_exit(str(number), timestamp_ms=now)
        engine.queue.join()
        assert not errors
    finally:
        stop.set()
        reader.join(timeout=3)
        engine.graceful_shutdown()


def test_shared_freshness_and_context_selection(config_factory):
    engine = runtime(config_factory, {"stale_after_ms": 30000}, metadata={
        "temperature": {"category": "context"},
    })
    assert "temperature" in engine.process_views.catalog.context_signals
    assert next(m for m in engine.process_views.catalog.measurements if m.id == "temperature").stale_after_ms == 30000
    update(engine, "temperature", 850)
    assert snapshot(engine, 31000).readings["temperature"].quality == "GOOD"
    assert snapshot(engine, 31001).readings["temperature"].quality == "STALE"


def test_derived_dependencies_use_shared_freshness_without_mutating_inputs():
    from industrial_process_engine import DerivedSignalRegistry
    from industrial_process_engine.domain import SignalValue
    from industrial_process_engine.processing.derived_signals import DerivedSignalEngine

    registry = DerivedSignalRegistry()

    @registry.register("result", value_type="float")
    def result(signals, timestamp_ms):
        return signals["used"].value

    @registry.register("chained", value_type="float")
    def chained(signals, timestamp_ms):
        return signals["result"].value

    values = {"used": SignalValue(12, True, 1000), "unrelated": SignalValue(99, True, 0)}
    engine = DerivedSignalEngine(registry, stale_after_ms=1000)
    assert all(u.quality for u in engine.evaluate(values, 2000))
    assert all(not u.quality and u.value is None for u in engine.evaluate(values, 2001))
    assert values["used"].quality and values["used"].value == 12
    override = DerivedSignalEngine(registry, stale_after_ms=1000, stale_overrides={"used": None})
    assert all(u.quality for u in override.evaluate(values, 9000))


def test_loading_preserves_shared_timeout_and_omitted_metadata(tmp_path):
    from industrial_process_engine.config import load_config
    path = tmp_path / "settings.yaml"
    path.write_text("""service: {name: test, title: Test, description: Test, version: '0.1.0'}
process: {id: TEST, model: continuous, stale_after_ms: 30000}
streams: {product_data: {enabled: false}}
mqtt: {enabled: false, payload_format: value_array}
questdb: {enabled: false}
mappings:
  - {source: mqtt, topic: test, id: Temp, name: temperature, type: float, semantic: {category: context}}
""", encoding="utf-8")
    config = load_config(path)
    assert config.aggregation.stale_after_ms == 30000
    assert "stale_after_ms" not in config.mapping_by_name["temperature"].semantic.model_fields_set
    engine = ProcessEngine(config, sqlite_path=tmp_path / "state.sqlite")
    definition = next(m for m in engine.process_views.catalog.measurements if m.id == "temperature")
    assert definition.stale_after_ms == 30000
