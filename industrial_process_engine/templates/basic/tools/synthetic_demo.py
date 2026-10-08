"""Synthetic __STARTER__ demo: python tools/synthetic_demo.py --port 8081.

Adapt the simulator when you replace the starter mappings. Uses data/demo.db
and disables external connections; normal application hooks are not invoked.
"""
import argparse
import json
import sys
import threading
import time
from pathlib import Path

import uvicorn

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from application.consumption_metrics import consumption_metrics  # noqa: E402
from application.derived_signals import derived_signals  # noqa: E402
from application.product_fields import product_fields  # noqa: E402
from industrial_process_engine import ProcessEngine, create_app, load_config  # noqa: E402
from industrial_process_engine.simulators.__SIMULATOR_MODULE__ import __SIMULATOR_CLASS__, Settings  # noqa: E402
from industrial_process_engine.simulators.common import retimestamp_value_array  # noqa: E402


def demo_config():
    config = load_config(ROOT / "config/settings.yaml")
    raw = config.model_dump()
    for source in ("mqtt", "opcua", "questdb"):
        raw[source]["enabled"] = False
    raw["process"]["source_id"] = config.process.id + "_DEMO"
    return type(config).model_validate(raw)


def feed(engine, stop):
    settings = Settings(__SIMULATOR_SETTINGS__)
    for message in __SIMULATOR_CLASS__(settings).messages():
        if stop.is_set():
            break
        now = time.time_ns() // 1_000_000
        payload = retimestamp_value_array(message, now).payload if "values" in message.payload else {**message.payload, "Timestamp": now}
        engine.enqueue(engine.adapter.parse(message.topic, json.dumps(payload)))
        engine.queue.join()
        if stop.wait(settings.interval_s):
            break


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8081)
    parser.add_argument("--sqlite", default=str(ROOT / "data/demo.db"))
    args = parser.parse_args()
    engine = ProcessEngine(
        demo_config(), sqlite_path=args.sqlite, product_fields=product_fields,
        derived_signals=derived_signals, consumption_metrics=consumption_metrics,
    )
    engine.start()
    stop = threading.Event()
    worker = threading.Thread(target=feed, args=(engine, stop), daemon=True)
    worker.start()
    try:
        uvicorn.run(create_app(engine), host="127.0.0.1", port=args.port)
    finally:
        stop.set()
        worker.join(timeout=10)
        engine.graceful_shutdown()


if __name__ == "__main__":
    main()
