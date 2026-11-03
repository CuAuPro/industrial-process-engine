"""Same lot replay with YAML transitions and a Python lifecycle policy.

Run: python -m industrial_process_engine.simulators.lot_change
No broker, OPC UA server, or historian is used.
"""

from pathlib import Path
from tempfile import TemporaryDirectory
import time

from industrial_process_engine import (
    AppConfig,
    EventType,
    LifecycleContext,
    ProcessEngine,
    ProcessEvent,
    ProcessHooks,
    load_config,
)
from industrial_process_engine.domain import SignalUpdate


def lot_policy(context: LifecycleContext) -> tuple[ProcessEvent, ...]:
    if "lot" not in context.changed_signals:
        return ()
    signal = context.signals.get("lot")
    if signal is None or not signal.quality or signal.value is None:
        return ()
    lot = str(signal.value).strip()
    active = (
        context.process.products[0].product_id
        if context.process and context.process.products
        else None
    )
    if lot and lot != "0":
        if lot != active or context.awaiting_reconciliation:
            return (ProcessEvent(EventType.PROCESS_START, context.timestamp_ms, lot),)
    elif active:
        return (ProcessEvent(EventType.PROCESS_END, context.timestamp_ms, active),)
    return ()


def python_config() -> AppConfig:
    """Direct Python composition; no expressions or module loading from YAML."""
    return AppConfig.model_validate(
        {
            "service": {
                "name": "lot_replay",
                "title": "Lot replay",
                "description": "Python composition",
                "version": "0.1.0",
            },
            "process": {"id": "LOT_REPLAY", "model": "continuous"},
            "mqtt": {"enabled": False, "payload_format": "value_array"},
            "opcua": {"enabled": False},
            "questdb": {"enabled": False},
            "mappings": [
                {
                    "source": "mqtt",
                    "topic": "line",
                    "id": "lot",
                    "name": "lot",
                    "type": "string",
                }
            ],
            "lifecycle": {"source": "python", "product_id": {"signal": "lot"}},
            "streams": {"product_data": {"enabled": False}},
        }
    )


class Transitions(ProcessHooks):
    def __init__(self):
        self.events = []

    def after_process_start(self, process):
        self.events.extend(
            ("start", product.product_id) for product in process.products
        )

    def after_process_end(self, process, end_ts, reason):
        self.events.extend(("end", product.product_id) for product in process.products)


def replay(config: AppConfig, database: str, policy=None) -> list[tuple[str, str]]:
    hooks = Transitions()
    engine = ProcessEngine(
        config, sqlite_path=database, hooks=hooks, lifecycle_policy=policy
    )
    engine.start()
    try:
        timestamp = time.time_ns() // 1_000_000
        for offset, lot in enumerate(("A", "A", "B", "")):
            engine.enqueue(
                SignalUpdate("lot", lot, True, timestamp + offset, "lot", "replay")
            )
            engine.queue.join()
        return hooks.events
    finally:
        engine.graceful_shutdown()


def main():
    with TemporaryDirectory() as directory:
        yaml = replay(
            load_config(Path(__file__).with_suffix(".yaml")),
            str(Path(directory) / "yaml.db"),
        )
        python = replay(python_config(), str(Path(directory) / "python.db"), lot_policy)
        assert (
            yaml
            == python
            == [("start", "A"), ("end", "A"), ("start", "B"), ("end", "B")]
        )
        print("YAML:", yaml)
        print("Python:", python)


if __name__ == "__main__":
    main()
