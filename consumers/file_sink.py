"""
File sink — writes WARNING and above to per-service rotating log files.

Only high-severity logs are written. In a real system you'd use a separate
Kafka topic for this, but filtering at the consumer level works fine for
low-to-medium volume and avoids the overhead of an extra topic.
"""
import os
import sys
from base import BaseLogConsumer
from models import LogEntry
import config

LOG_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'logs')


class FileSinkConsumer(BaseLogConsumer):
    def __init__(self):
        super().__init__(group_id='file-sink', levels=config.HIGH_SEVERITY_LEVELS)
        os.makedirs(LOG_DIR, exist_ok=True)

    def handle(self, entry: LogEntry, partition: int, offset: int):
        path = os.path.join(LOG_DIR, f'{entry.service}.log')
        line = (
            f"[{entry.formatted_time()}] [{entry.level:8}] "
            f"{entry.message} | host={entry.metadata.get('host')} "
            f"partition={partition} offset={offset}\n"
        )
        with open(path, 'a') as f:
            f.write(line)
        print(f"[FILE SINK] wrote {entry.level} from {entry.service} → logs/{entry.service}.log")


if __name__ == '__main__':
    consumer = FileSinkConsumer()
    print(f"File sink started. Writing WARNING+ logs to {LOG_DIR}/. Press Ctrl+C to stop.\n")
    try:
        consumer.run()
    except KeyboardInterrupt:
        consumer.close()
        print("\nFile sink stopped.")
