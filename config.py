KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'

TOPIC = 'application-logs'

# Each service maps to its own partition, guaranteeing ordering per service.
# Key insight: Kafka routes messages with the same key to the same partition.
SERVICES = ['auth-service', 'payment-service', 'api-gateway']

LOG_LEVELS = ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL']

# Consumers that only care about high-severity logs don't need to filter
# at runtime — they filter at the application layer after deserializing.
# For production you'd use separate topics or Kafka Streams for this.
HIGH_SEVERITY_LEVELS = {'WARNING', 'ERROR', 'CRITICAL'}
