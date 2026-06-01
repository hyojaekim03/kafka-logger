"""Run this once after Kafka starts to create the topic with the right partition count."""
import time
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import config


def wait_for_kafka(retries: int = 10, delay: float = 2.0):
    from kafka import KafkaClient
    for attempt in range(retries):
        try:
            client = KafkaClient(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS)
            client.close()
            print("Kafka is ready.")
            return
        except Exception:
            print(f"Waiting for Kafka... ({attempt + 1}/{retries})")
            time.sleep(delay)
    raise RuntimeError("Kafka did not become ready in time.")


def create_topic():
    wait_for_kafka()
    admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS)
    num_partitions = len(config.SERVICES)
    topic = NewTopic(
        name=config.TOPIC,
        num_partitions=num_partitions,
        replication_factor=1,
    )
    try:
        admin.create_topics([topic])
        print(f"Created topic '{config.TOPIC}' with {num_partitions} partitions.")
    except TopicAlreadyExistsError:
        print(f"Topic '{config.TOPIC}' already exists.")
    finally:
        admin.close()


if __name__ == '__main__':
    create_topic()
