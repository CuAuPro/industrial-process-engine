from __future__ import annotations

from industrial_connect.mqtt import MqttClient
from .notification_input import NotificationInput


class MqttInput(NotificationInput):
    """Application payload decoding over the shared MQTT connector."""

    def __init__(self, config, adapter, output):
        super().__init__(MqttClient(config.mqtt.connection), output)
        self.adapter = adapter
        for topic in config.topics:
            self.client.subscribe(topic, qos=config.mqtt.qos)

    def parse(self, notification):
        return self.adapter.parse(notification.topic, notification.payload)
