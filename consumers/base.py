"""
Base consumer.

Consumer groups are Kafka's unit of parallelism. All consumers sharing a
group_id split the topic's partitions between them — so 3 partitions + 3
consumers = 1 partition per consumer. Adding a 4th consumer would leave it
idle. This is why partition count is a capacity planning decision.

Each consumer in a *different* group gets its own copy of every message.
That's how the console, file, and DB sinks all see the same logs independently.
"""
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from abc import ABC, abstractmethod

from kafka import KafkaConsumer

import config
from models import LogEntry


class BaseLogConsumer(ABC):
    def __init__(self, group_id: str, levels: set[str] | None = None):
        self.filter_levels = levels or set(config.LOG_LEVELS)
        self.consumer = KafkaConsumer(
            config.TOPIC,
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            group_id=group_id,
            # 'earliest' means: on first run, read from the start of the topic.
            # After the first run the committed offset takes over.
            auto_offset_reset='earliest',
            enable_auto_commit=True,
        )

    def run(self):
        for msg in self.consumer:
            entry = LogEntry.from_bytes(msg.value)
            if entry.level in self.filter_levels:
                self.handle(entry, partition=msg.partition, offset=msg.offset)

    @abstractmethod
    def handle(self, entry: LogEntry, partition: int, offset: int):
        pass

    def close(self):
        self.consumer.close()
