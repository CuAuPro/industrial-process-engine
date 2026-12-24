"""Opt-in checks against disposable local MQTT and QWP services."""

import json
import os
import time
from datetime import UTC, datetime
from dataclasses import replace
from uuid import uuid4

import pytest
from industrial_connect.db import QuestDbClient, QuestDbConfig as Connection
from industrial_connect.mqtt import MqttClient
from industrial_process_engine import ProcessEngine
from industrial_process_engine.config import QuestDbConfig
from industrial_process_engine.storage.questdb import QuestDBSink


pytestmark = pytest.mark.integration


@pytest.mark.skipif(
    not os.getenv("IPE_TEST_MQTT_PORT"),
    reason="Set IPE_TEST_MQTT_PORT for a disposable broker",
)
def test_mqtt_to_engine_and_sqlite(config_factory):
    raw = config_factory().model_dump()
    raw["mqtt"]["enabled"] = True
    raw["mqtt"]["connection"].update(
        host="127.0.0.1", port=int(os.environ["IPE_TEST_MQTT_PORT"]), tls=False
    )
    topic = "ipe-test/" + uuid4().hex
    for mapping in raw["mappings"]:
        mapping["topic"] = topic
    config = type(config_factory()).model_validate(raw)
    engine = ProcessEngine(config, sqlite_path=config_factory.sqlite_path)
    publisher = MqttClient(
        replace(config.mqtt.connection, client_id="ipe" + uuid4().hex[:20])
    )
    engine.start()
    try:
        deadline = time.monotonic() + 5
        while not engine.mqtt_connected and time.monotonic() < deadline:
            time.sleep(0.02)
        assert engine.mqtt_connected
        publisher.connect()

        def send(values):
            now = time.time_ns() // 1000000
            publisher.publish(
                topic,
                json.dumps(
                    dict(
                        timestamp=now,
                        values=[
                            dict(id=key, v=value, q=True, t=now)
                            for key, value in values.items()
                        ],
                    )
                ),
                qos=1,
                wait=True,
            )

        send(dict(pos=0, temp=25, pid="P1", active=True))
        deadline = time.monotonic() + 5
        while engine.processor.current_product is None and time.monotonic() < deadline:
            time.sleep(0.02)
        assert engine.processor.current_product is not None
        send(dict(pos=2, temp=30))
        send(dict(active=False))
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            saved = engine.store.get_latest_product("TEST_LINE", "P1")
            if saved and saved["state"] == "COMPLETE":
                break
            time.sleep(0.02)
        assert saved and saved["state"] == "COMPLETE" and saved["windows"]
        assert engine.mqtt.dropped_count == 0
    finally:
        publisher.close()
        engine.graceful_shutdown()


@pytest.mark.skipif(
    not os.getenv("IPE_TEST_QUESTDB_CONF"),
    reason="Set IPE_TEST_QUESTDB_CONF for disposable QWP",
)
def test_all_ipe_tables_roundtrip_and_deduplicate():
    prefix = "ipe_test_" + uuid4().hex
    connection = Connection(conf=os.environ["IPE_TEST_QUESTDB_CONF"])
    config = QuestDbConfig(
        connection=connection,
        product_data_table=prefix + "_data",
        product_summary_table=prefix + "_summary",
        process_data_time_table=prefix + "_time",
        product_relation_table=prefix + "_relations",
    )
    tables = [
        config.product_data_table,
        config.product_summary_table,
        config.process_data_time_table,
        config.product_relation_table,
    ]
    sink = QuestDBSink(
        config,
        {"temperature": "double"},
        {"grade": "symbol"},
        {"temperature": "double"},
        product_data_enabled=True,
        process_data_time_enabled=True,
        product_relations_enabled=True,
    )
    window = dict(
        process_id="L",
        run_id="R",
        product_id="P",
        segment_no=1,
        window_no=1,
        axis="distance",
        ts_start=1000,
        ts_end=2000,
        elapsed_start_s=0,
        elapsed_end_s=1,
        position_start_m=0,
        position_end_m=1,
        temperature=25,
        quality="GOOD",
    )
    summary = dict(
        process_id="L",
        run_id="R",
        product_id="P",
        start_ts=1000,
        end_ts=2000,
        processing_time_s=1,
        grade="S355",
        state="COMPLETE",
    )
    relation = dict(
        process_id="L",
        run_id="R",
        parent_product_id="SOURCE",
        child_product_id="P",
        created_ts=1000,
    )
    timed = dict(
        process_id="L", ts_start=1000, ts_end=2000, temperature=25, quality="GOOD"
    )
    with QuestDbClient(connection) as reader:
        try:
            for _ in range(2):
                sink.upload([window], [summary], [relation])
                sink.upload_process_time([timed])
            deadline = time.monotonic() + 10
            while True:
                counts = [
                    reader.query(f"SELECT count(*) AS n FROM {table}")[0]["n"]
                    for table in tables
                ]
                if counts == [1, 1, 1, 1]:
                    break
                assert time.monotonic() < deadline, counts
                time.sleep(0.1)
            assert reader.query(f"SELECT ts_end FROM {tables[0]}")[0][
                "ts_end"
            ] == datetime.fromtimestamp(2, UTC)
            assert reader.query(f"SELECT grade FROM {tables[1]}")[0]["grade"] == "S355"
        finally:
            sink.close()
            for table in tables:
                reader.execute(f"DROP TABLE IF EXISTS {table}")
