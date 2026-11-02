from __future__ import annotations

import logging
import queue
import threading

log = logging.getLogger(__name__)


class NotificationInput:
    """Drain an owned connector queue into the engine, including during shutdown."""

    def __init__(self, client, output):
        self.client = client
        self.output = output
        self._stop = threading.Event()
        self._thread = None
        self._forward_dropped = 0

    @property
    def connected(self):
        return self.client.connected

    @property
    def connection_status(self):
        return self.client.connection_status

    @property
    def last_error(self):
        return self.client.last_error

    @property
    def dropped_count(self):
        return self.client.dropped_count + self._forward_dropped

    def start(self):
        self._thread = threading.Thread(
            target=self._run, name=type(self).__name__, daemon=True
        )
        self._thread.start()
        try:
            self.client.start()
        except BaseException:
            self.stop()
            raise

    def stop(self):
        try:
            self.client.close()
        finally:
            self._stop.set()
            if self._thread is not None:
                self._thread.join(timeout=10)
                if self._thread.is_alive():
                    raise TimeoutError("Input queue did not drain during shutdown")

    def _run(self):
        while not self._stop.is_set() or not self.client.notifications.empty():
            try:
                notification = self.client.get_notification(timeout=0.05)
            except queue.Empty:
                continue
            try:
                item = self.parse(notification)
                if item is not None:
                    self.output.put_nowait(item)
            except queue.Full:
                self._forward_dropped += 1
                log.error("Engine input queue is full; notification lost")
            except ValueError:
                log.warning("Invalid input notification", exc_info=True)
