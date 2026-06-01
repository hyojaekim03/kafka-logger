"""Console sink — pretty-prints every log with color and partition info."""
import sys
from base import BaseLogConsumer
from models import LogEntry

COLORS = {
    'DEBUG':    '\033[37m',   # grey
    'INFO':     '\033[32m',   # green
    'WARNING':  '\033[33m',   # yellow
    'ERROR':    '\033[31m',   # red
    'CRITICAL': '\033[35m',   # magenta
}
RESET = '\033[0m'
BOLD = '\033[1m'


class ConsoleConsumer(BaseLogConsumer):
    def __init__(self):
        super().__init__(group_id='console-sink')

    def handle(self, entry: LogEntry, partition: int, offset: int):
        color = COLORS.get(entry.level, '')
        ts = entry.formatted_time()
        meta = f"(partition={partition} offset={offset})"
        print(f"{color}{BOLD}[{ts}] [{entry.level:8}] [{entry.service}]{RESET}{color} {entry.message}  {meta}{RESET}")


if __name__ == '__main__':
    consumer = ConsoleConsumer()
    print("Console consumer started. Press Ctrl+C to stop.\n")
    try:
        consumer.run()
    except KeyboardInterrupt:
        consumer.close()
        print("\nConsole consumer stopped.")
