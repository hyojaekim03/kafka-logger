import json
import time
from dataclasses import dataclass, asdict


@dataclass
class LogEntry:
    timestamp: float
    service: str
    level: str
    message: str
    metadata: dict

    def to_bytes(self) -> bytes:
        return json.dumps(asdict(self)).encode('utf-8')

    @classmethod
    def from_bytes(cls, data: bytes) -> 'LogEntry':
        d = json.loads(data.decode('utf-8'))
        return cls(**d)

    def formatted_time(self) -> str:
        return time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(self.timestamp))
