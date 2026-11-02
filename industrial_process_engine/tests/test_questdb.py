from datetime import datetime, UTC
import pytest
from industrial_process_engine.config import QuestDbConfig
from industrial_process_engine.storage.questdb import QuestDBSink


class FakeClient:
    def __init__(self, config):
        self.rows = []
        self.sql = []
        self.fail = False
        self.closed = False
        self.confirmed = False

    def execute(self, sql):
        self.sql.append(sql)

    def row(self, table, *, symbols, columns, timestamp_ns):
        self.rows.append((table, symbols, columns, timestamp_ns))

    def flush(self):
        if self.fail:
            raise RuntimeError("server rejection")
        self.confirmed = True

    def close(self, *, flush):
        assert flush is False
        self.closed = True


def test_explicit_output_types_map_to_questdb_schema():
    schema = {
        "average": "double",
        "counter": "int",
        "total": "long",
        "recipe": "symbol",
        "description": "varchar",
        "code": "char",
    }
    sink = QuestDBSink(QuestDbConfig(), schema)
    assert {
        name: sink.QUESTDB_TYPES[value_type] for name, value_type in schema.items()
    } == {
        "average": "DOUBLE",
        "counter": "INT",
        "total": "LONG",
        "recipe": "SYMBOL",
        "description": "VARCHAR",
        "code": "CHAR",
    }


def test_all_streams_keep_schema_keys_and_timestamp_units(monkeypatch):
    fake = FakeClient(None)
    monkeypatch.setattr(
        "industrial_process_engine.storage.questdb.QuestDbClient", lambda config: fake
    )
    rows = fake.rows
    sink = QuestDBSink(
        QuestDbConfig(
            product_data_table="product_data",
            process_data_time_table="process_data_time",
            product_summary_table="product_summary",
            product_relation_table="product_relation",
        ),
        {"temperature": "double"},
        product_data_enabled=True,
        process_data_time_enabled=True,
        product_relations_enabled=True,
    )
    sink.upload(
        [
            {
                "process_id": "L",
                "run_id": "R",
                "product_id": "P",
                "segment_no": 3,
                "window_no": 2,
                "axis": "distance",
                "ts_start": 1000,
                "ts_end": 2000,
                "elapsed_start_s": 1.0,
                "elapsed_end_s": 2.0,
                "position_start_m": 200.0,
                "position_end_m": 300.0,
                "temperature": 800.0,
                "quality": "GOOD",
            }
        ],
        [
            {
                "process_id": "L",
                "run_id": "R",
                "product_id": "P",
                "start_ts": 0,
                "end_ts": 2000,
                "processing_time_s": 2.0,
                "state": "COMPLETE",
            }
        ],
        [
            {
                "process_id": "L",
                "run_id": "R",
                "parent_product_id": "PARENT",
                "child_product_id": "P",
                "created_ts": 1500,
            }
        ],
    )

    assert rows[0][2]["segment_no"] == 3
    assert rows[0][2]["window_no"] == 2
    assert rows[1][1]["start_mode"] == "normal"
    assert rows[2][0] == "product_relation"
    assert rows[2][1]["parent_product_id"] == "PARENT"

    sink.upload_process_time(
        [
            {
                "process_id": "L",
                "ts_start": 5_000,
                "ts_end": 10_000,
                "quality": "DATA_GAP",
            }
        ]
    )
    assert rows[3][0] == "process_data_time"
    assert rows[3][1] == {"process_id": "L", "quality": "DATA_GAP"}
    assert "run_id" not in rows[3][1]
    assert "product_id" not in rows[3][1]

    assert fake.confirmed and len(fake.sql) == 4
    assert rows[0][3] == 1000000000
    assert rows[0][2]["ts_end"] == datetime.fromtimestamp(2, UTC)
    assert all("DEDUP UPSERT KEYS" in statement for statement in fake.sql)
    sink.close()
    assert fake.closed


def test_rejected_packet_discards_client_and_retry_keeps_keys(monkeypatch):
    clients = []

    def create(config):
        client = FakeClient(config)
        clients.append(client)
        return client

    monkeypatch.setattr(
        "industrial_process_engine.storage.questdb.QuestDbClient", create
    )
    sink = QuestDBSink(
        QuestDbConfig(
            process_data_time_table="samples", product_summary_table="summary"
        ),
        {},
        process_data_time_enabled=True,
    )
    sink.initialize()
    clients[0].fail = True
    row = dict(process_id="L", ts_start=1000, ts_end=2000, quality="GOOD")
    with pytest.raises(RuntimeError, match="server rejection"):
        sink.upload_process_time([row])
    assert clients[0].closed and not sink.healthy
    sink.upload_process_time([row])
    assert clients[1].rows == clients[0].rows
    assert clients[1].confirmed and sink.healthy
    sink.close()
