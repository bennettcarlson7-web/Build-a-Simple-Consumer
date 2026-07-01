"""
Simple Kafka Producer
Sends text messages to a Kafka topic and prints confirmation for each message.
"""

from kafka import KafkaProducer
from kafka.errors import KafkaError

# Kafka broker address (default local setup)
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "test-topic"


def create_producer() -> KafkaProducer:
    """Create and return a Kafka producer connected to the broker."""
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: v.encode("utf-8"),
    )


def send_message(producer: KafkaProducer, message: str) -> None:
    """Send a single text message and wait for broker acknowledgment."""
    future = producer.send(TOPIC, value=message)
    record_metadata = future.get(timeout=10)
    print(
        f"Message sent successfully | "
        f"topic={record_metadata.topic} | "
        f"partition={record_metadata.partition} | "
        f"offset={record_metadata.offset} | "
        f"message='{message}'"
    )


def main() -> None:
    print("Connecting to Kafka...")
    producer = create_producer()
    print(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
    print(f"Publishing to topic: {TOPIC}\n")

    # Send one simple text message
    print("--- Sending simple text message ---")
    send_message(producer, "Hello Kafka!")

    # Send 10 test messages
    print("\n--- Sending 10 test messages ---")
    for i in range(1, 11):
        send_message(producer, f"Test message #{i}")

    producer.flush()
    producer.close()
    print("\nAll messages sent successfully. Producer closed.")


if __name__ == "__main__":
    try:
        main()
    except KafkaError as e:
        print(f"Kafka error: {e}")
        raise SystemExit(1)
    except Exception as e:
        print(f"Error: {e}")
        raise SystemExit(1)
