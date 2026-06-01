"""
Producer + app simulator.

Design notes:
- Each log entry is keyed by service name. Kafka's default partitioner hashes
  the key, so the same service always lands on the same partition. This gives
  you ordering guarantees per service without a global ordering cost.
- flush() before exit ensures in-flight messages are not dropped.
"""
import random
import sys
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

import config
from models import LogEntry

SAMPLE_MESSAGES = {
    'DEBUG':    ['Cache miss for key={0}', 'DB query plan changed for table={0}'],
    'INFO':     ['User {0} authenticated', 'Request {0} processed in 45ms'],
    'WARNING':  ['Slow query on table={0}: 800ms', 'Retry attempt {0} for downstream call'],
    'ERROR':    ['DB connection refused (attempt={0})', 'Payment declined for order={0}'],
    'CRITICAL': ['OOM killer triggered on pid={0}', 'Corrupt index detected in shard={0}'],
}

# Weighted so the distribution looks realistic: mostly INFO/DEBUG, rare CRITICAL
LEVEL_WEIGHTS = [20, 45, 20, 12, 3]


class LogProducer:
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            # Linger lets the producer batch messages that arrive within 5ms,
            # reducing round-trips at the cost of a small latency increase.
            linger_ms=5,
            acks='all',  # wait for all in-sync replicas to confirm (durability)
        )

    def send(self, entry: LogEntry):
        self.producer.send(
            config.TOPIC,
            key=entry.service.encode('utf-8'),
            value=entry.to_bytes(),
        )

    def close(self):
        self.producer.flush()
        self.producer.close()


def simulate(interval: float = 0.5):
    try:
        producer = LogProducer()
    except NoBrokersAvailable:
        print("ERROR: Kafka not reachable at localhost:9092. Start it with: docker compose up -d")
        sys.exit(1)

    print(f"Simulating logs from: {config.SERVICES}")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            service = random.choice(config.SERVICES)
            level = random.choices(config.LOG_LEVELS, weights=LEVEL_WEIGHTS)[0]
            message = random.choice(SAMPLE_MESSAGES[level]).format(random.randint(1, 9999))

            entry = LogEntry(
                timestamp=time.time(),
                service=service,
                level=level,
                message=message,
                metadata={'host': 'prod-1', 'version': '2.4.1'},
            )
            producer.send(entry)
            print(f"  [PRODUCER] {service:16} | {level:8} | {message}")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nShutting down producer...")
        producer.close()


if __name__ == '__main__':
    interval = float(sys.argv[1]) if len(sys.argv) > 1 else 0.5
    simulate(interval)
