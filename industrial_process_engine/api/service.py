import argparse
import logging
import os
import threading

import uvicorn

from industrial_process_engine.api.app import create_app
from industrial_process_engine.engine import ProcessEngine


def run_service(engine: ProcessEngine, *, host: str | None = None, port: int = 8080) -> None:
    """Run the HTTP service and drain the engine before returning to its supervisor."""
    parser = argparse.ArgumentParser(description=engine.config.service.description)
    parser.add_argument("--log-level", default=os.getenv("LOG_LEVEL", "INFO"))
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    server = uvicorn.Server(uvicorn.Config(
        create_app(engine), host=host if host is not None else os.getenv("API_HOST", "127.0.0.1"),
        port=port, log_level=args.log_level.lower(),
    ))
    finished = threading.Event()

    def watch_restart() -> None:
        while not finished.wait(0.2):
            if engine.processor.restart_requested:
                server.should_exit = True
                return

    monitor = threading.Thread(target=watch_restart, name="restart-monitor", daemon=True)
    engine.start()
    try:
        monitor.start()
        try:
            server.run()
        finally:
            finished.set()
            monitor.join()
    finally:
        engine.graceful_shutdown()
