"""
DB sink — persists all logs to SQLite, including Kafka metadata.

Storing kafka_partition + kafka_offset lets you replay or deduplicate
events later. In production you'd use this to implement exactly-once
semantics: before committing the Kafka offset, write to the DB in the
same transaction so a crash doesn't double-process a message.
"""
import os
import sqlite3
import sys
from base import BaseLogConsumer
from models import LogEntry

DB_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'logs.db')


class DBSinkConsumer(BaseLogConsumer):
    def __init__(self):
        super().__init__(group_id='db-sink')
        self.conn = sqlite3.connect(DB_PATH)
        self._init_schema()

    def _init_schema(self):
        self.conn.execute('''
            CREATE TABLE IF NOT EXISTS logs (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                ts        REAL    NOT NULL,
                service   TEXT    NOT NULL,
                level     TEXT    NOT NULL,
                message   TEXT    NOT NULL,
                host      TEXT,
                partition INTEGER NOT NULL,
                offset    INTEGER NOT NULL
            )
        ''')
        self.conn.execute('CREATE INDEX IF NOT EXISTS idx_service ON logs(service)')
        self.conn.execute('CREATE INDEX IF NOT EXISTS idx_level   ON logs(level)')
        self.conn.commit()

    def handle(self, entry: LogEntry, partition: int, offset: int):
        self.conn.execute(
            'INSERT INTO logs (ts, service, level, message, host, partition, offset) '
            'VALUES (?, ?, ?, ?, ?, ?, ?)',
            (entry.timestamp, entry.service, entry.level, entry.message,
             entry.metadata.get('host'), partition, offset),
        )
        self.conn.commit()
        print(f"[DB SINK] stored {entry.level} from {entry.service}")

    def close(self):
        self.conn.close()
        super().close()


if __name__ == '__main__':
    consumer = DBSinkConsumer()
    print(f"DB sink started. Writing all logs to {DB_PATH}. Press Ctrl+C to stop.\n")
    try:
        consumer.run()
    except KeyboardInterrupt:
        consumer.close()
        print("\nDB sink stopped.")
